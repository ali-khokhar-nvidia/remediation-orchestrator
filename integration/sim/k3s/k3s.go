// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package k3s

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	coreV1 "k8s.io/api/core/v1"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sclient "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

var (
	k3sOciTarball  string
	k3sOciDigest   string
	imageLoadMutex sync.Mutex
	disableRyuk    = sync.OnceValue(func() error {
		return os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	})
)

const (
	// Startup/readiness values are caps; NewK3s clamps them to the caller's
	// context deadline so the test-level timeout remains the outer bound.
	k3sStartupTimeout        = 120 * time.Second
	k3sReadinessTimeout      = 90 * time.Second
	k3sReadinessProbeTimeout = 10 * time.Second

	// Diagnostics and cleanup run after failure, so they are also capped by
	// the remaining testing deadline before using these fallback budgets.
	k3sDiagnosticsTimeout = 10 * time.Second
	k3sCleanupTimeout     = 30 * time.Second
	k3sTestTimeoutBuffer  = 2 * time.Second
)

type K3s struct {
	KubeConfig     []byte
	KubeConfigPath string
	clusterName    string
	nodeName       string
}

func ensureK3sImage(ctx context.Context, t *testing.T) (string, error) {
	imageLoadMutex.Lock()
	defer imageLoadMutex.Unlock()

	dockerClient, err := client.New(client.FromEnv)
	if err != nil {
		return "", fmt.Errorf("create Docker client: %w", err)
	}
	defer func() {
		if closeErr := dockerClient.Close(); closeErr != nil {
			t.Errorf("close Docker client: %v", closeErr)
		}
	}()

	existing, err := findImageByDigest(ctx, dockerClient)
	if err != nil {
		return "", err
	}
	if existing != "" {
		t.Logf("k3s image already loaded: %s", existing)
		return existing, nil
	}

	loaded, err := loadK3sImage(ctx, dockerClient, t)
	if err != nil {
		return "", fmt.Errorf("load embedded k3s image: %w", err)
	}
	return loaded, nil
}

func findImageByDigest(ctx context.Context, dockerClient *client.Client) (string, error) {
	digestPath, err := runfiles.Rlocation(k3sOciDigest)
	if err != nil {
		return "", fmt.Errorf("resolve k3s image digest: %w", err)
	}
	digestContent, err := os.ReadFile(digestPath)
	if err != nil {
		return "", fmt.Errorf("read k3s image digest %q: %w", digestPath, err)
	}
	digest := strings.TrimSpace(string(digestContent))
	if digest == "" {
		return "", fmt.Errorf("k3s image digest %q is empty", digestPath)
	}

	imageList, err := dockerClient.ImageList(ctx, client.ImageListOptions{})
	if err != nil {
		return "", fmt.Errorf("list Docker images: %w", err)
	}
	images := imageList.Items

	for _, img := range images {
		for _, repoDigest := range img.RepoDigests {
			if strings.Contains(repoDigest, digest) && len(img.RepoTags) > 0 {
				return img.RepoTags[0], nil
			}
		}
		if strings.HasPrefix(digest, "sha256:") && img.ID == digest && len(img.RepoTags) > 0 {
			return img.RepoTags[0], nil
		}
	}
	return "", nil
}

func loadK3sImage(ctx context.Context, dockerClient *client.Client, t *testing.T) (string, error) {
	tarballPath, err := runfiles.Rlocation(k3sOciTarball)
	if err != nil {
		return "", fmt.Errorf("failed to resolve k3s tarball path: %w", err)
	}

	tarFile, err := os.Open(tarballPath)
	if err != nil {
		return "", fmt.Errorf("failed to open k3s tarball: %w", err)
	}
	defer tarFile.Close()

	t.Logf("Loading embedded k3s image from tarball...")
	loadResp, err := dockerClient.ImageLoad(ctx, tarFile)
	if err != nil {
		return "", fmt.Errorf("failed to load k3s image: %w", err)
	}
	defer loadResp.Close()

	respBody, err := io.ReadAll(loadResp)
	if err != nil {
		return "", fmt.Errorf("failed to read load response: %w", err)
	}

	for _, line := range strings.Split(string(respBody), "\n") {
		if line == "" {
			continue
		}
		var resp struct {
			Stream string `json:"stream"`
		}
		if err := json.Unmarshal([]byte(line), &resp); err != nil {
			continue
		}
		if strings.HasPrefix(resp.Stream, "Loaded image:") {
			loaded := strings.TrimSpace(strings.TrimPrefix(resp.Stream, "Loaded image:"))
			t.Logf("Successfully loaded k3s image: %s", loaded)
			return loaded, nil
		}
	}

	existing, findErr := findImageByDigest(ctx, dockerClient)
	if findErr != nil {
		return "", findErr
	}
	if existing != "" {
		return existing, nil
	}

	return "", fmt.Errorf("failed to determine loaded k3s image name")
}

func NewK3s(ctx context.Context, t *testing.T) (*K3s, error) {
	// The test owns container termination. Ryuk cannot mount a macOS Colima socket
	// inside its Linux sidecar and is unnecessary with per-test containers.
	if err := disableRyuk(); err != nil {
		return nil, fmt.Errorf("disable Testcontainers Ryuk: %w", err)
	}

	startupTimeout := timeoutFromContext(ctx, k3sStartupTimeout)
	readinessTimeout := timeoutFromContext(ctx, k3sReadinessTimeout)

	imageCtx, imageCancel := context.WithTimeout(ctx, startupTimeout)
	k3sImage, err := ensureK3sImage(imageCtx, t)
	imageCancel()
	if err != nil {
		return nil, err
	}
	containerName := fmt.Sprintf("k3s-integration-%d-%d", os.Getpid(), time.Now().UnixNano())

	k3sAPIPort := network.MustParsePort("6443/tcp")
	t.Logf("Creating K3s cluster: %s (image: %s)", containerName, k3sImage)

	req := testcontainers.ContainerRequest{
		Name:         containerName,
		Image:        k3sImage,
		ExposedPorts: []string{k3sAPIPort.String()},
		Cmd: []string{
			"server",
			"--disable=traefik",        // No ingress needed
			"--disable=metrics-server", // No metrics needed
			"--disable=servicelb",      // No LoadBalancer needed
			"--disable=local-storage",  // No local storage needed
		},
		Privileged: true,
		Tmpfs: map[string]string{
			"/run":     "rw",
			"/var/run": "rw",
		},
		HostConfigModifier: func(hc *container.HostConfig) {
			hc.Privileged = true
			hc.Ulimits = []*container.Ulimit{
				{Name: "nofile", Soft: 1048576, Hard: 1048576},
			}
			hc.CgroupnsMode = "host"
		},
		WaitingFor: wait.ForAll(
			wait.ForLog("k3s is up and running").WithStartupTimeout(startupTimeout),
			wait.ForListeningPort(k3sAPIPort.String()).WithStartupTimeout(startupTimeout),
		),
	}

	startupCtx, startupCancel := context.WithTimeout(ctx, startupTimeout)
	ctr, err := testcontainers.GenericContainer(startupCtx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	startupCancel()
	if err != nil {
		return nil, fmt.Errorf("couldn't start k3s container: %w", err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			dumpK3sDiagnostics(t, ctr)
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), timeoutBeforeTestDeadline(t, k3sCleanupTimeout))
		defer cleanupCancel()
		if termErr := ctr.Terminate(cleanupCtx); termErr != nil {
			t.Errorf("terminate K3s container %s: %v", containerName, termErr)
		}
	})

	host, err := ctr.Host(ctx)
	if err != nil {
		return nil, fmt.Errorf("couldn't get k3s host: %w", err)
	}

	mappedPort, err := ctr.MappedPort(ctx, k3sAPIPort.String())
	if err != nil {
		return nil, fmt.Errorf("couldn't get mapped k3s port: %w", err)
	}

	t.Logf("Waiting for K3s kubeconfig...")
	kubeconfigCtx, kubeconfigCancel := context.WithTimeout(ctx, readinessTimeout)
	defer kubeconfigCancel()
	var rawOutput []byte
	kubeconfigTicker := time.NewTicker(200 * time.Millisecond)
	defer kubeconfigTicker.Stop()
	for {
		exitCode, reader, execErr := ctr.Exec(kubeconfigCtx, []string{"cat", "/etc/rancher/k3s/k3s.yaml"})
		if execErr == nil && exitCode == 0 {
			var readErr error
			rawOutput, readErr = io.ReadAll(reader)
			if readErr == nil && strings.Contains(string(rawOutput), "apiVersion:") {
				break
			}
		}
		select {
		case <-kubeconfigCtx.Done():
			return nil, fmt.Errorf("wait for K3s kubeconfig: %w", kubeconfigCtx.Err())
		case <-kubeconfigTicker.C:
		}
	}
	t.Logf("Kubeconfig ready")

	kubeConfigStr := string(rawOutput)
	yamlStart := strings.Index(kubeConfigStr, "apiVersion:")
	if yamlStart == -1 {
		return nil, fmt.Errorf("couldn't find YAML content in kubeconfig output")
	}
	kubeConfigStr = kubeConfigStr[yamlStart:]

	// K3s kubeconfig uses 127.0.0.1:6443 internally, we need to replace with the mapped port
	kubeConfigStr = strings.ReplaceAll(kubeConfigStr, "127.0.0.1:6443", fmt.Sprintf("%s:%d", host, mappedPort.Num()))
	kubeConfigStr = strings.ReplaceAll(kubeConfigStr, "localhost:6443", fmt.Sprintf("%s:%d", host, mappedPort.Num()))

	tmpDir := t.TempDir()
	kubeConfigPath := filepath.Join(tmpDir, "kubeconfig")
	if writeErr := os.WriteFile(kubeConfigPath, []byte(kubeConfigStr), 0o600); writeErr != nil {
		return nil, fmt.Errorf("couldn't write kubeconfig: %w", writeErr)
	}

	clientSet, err := newKubeClient([]byte(kubeConfigStr))
	if err != nil {
		return nil, err
	}

	t.Logf("Waiting for default service account...")
	serviceAccountCtx, serviceAccountCancel := context.WithTimeout(ctx, readinessTimeout)
	defer serviceAccountCancel()
	if serviceAccountErr := waitForDefaultServiceAccount(serviceAccountCtx, clientSet); serviceAccountErr != nil {
		return nil, serviceAccountErr
	}
	t.Logf("Default service account ready")

	nodeCtx, nodeCancel := context.WithTimeout(ctx, readinessTimeout)
	defer nodeCancel()
	nodeName, err := waitForReadyNodeName(nodeCtx, clientSet)
	if err != nil {
		return nil, err
	}

	t.Logf("K3s cluster ready: %s (node: %s)", containerName, nodeName)

	return &K3s{
		KubeConfig:     []byte(kubeConfigStr),
		KubeConfigPath: kubeConfigPath,
		clusterName:    containerName,
		nodeName:       nodeName,
	}, nil
}

func newKubeClient(kubeConfig []byte) (k8sclient.Interface, error) {
	restConfig, err := clientcmd.RESTConfigFromKubeConfig(kubeConfig)
	if err != nil {
		return nil, fmt.Errorf("build K3s rest config: %w", err)
	}
	clientSet, err := k8sclient.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("create K3s client: %w", err)
	}
	return clientSet, nil
}

func waitForDefaultServiceAccount(ctx context.Context, clientSet k8sclient.Interface) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	var lastErr error
	for {
		probeCtx, probeCancel := context.WithTimeout(ctx, k3sReadinessProbeTimeout)
		_, err := clientSet.CoreV1().ServiceAccounts("default").Get(probeCtx, "default", metaV1.GetOptions{})
		probeCancel()
		if err == nil {
			return nil
		}
		lastErr = err

		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for default service account: %v: %w", lastErr, ctx.Err())
		case <-ticker.C:
		}
	}
}

func waitForReadyNodeName(ctx context.Context, clientSet k8sclient.Interface) (string, error) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	var lastErr error
	for {
		probeCtx, probeCancel := context.WithTimeout(ctx, k3sReadinessProbeTimeout)
		nodes, err := clientSet.CoreV1().Nodes().List(probeCtx, metaV1.ListOptions{})
		probeCancel()
		if err == nil {
			nodeName, readyErr := readyNodeName(nodes)
			if readyErr == nil {
				return nodeName, nil
			}
			err = readyErr
		}
		lastErr = err

		select {
		case <-ctx.Done():
			return "", fmt.Errorf("wait for K3s Ready node: %v: %w", lastErr, ctx.Err())
		case <-ticker.C:
		}
	}
}

func readyNodeName(nodes *coreV1.NodeList) (string, error) {
	for _, node := range nodes.Items {
		if isNodeReady(node) {
			return node.Name, nil
		}
	}
	if len(nodes.Items) == 0 {
		return "", fmt.Errorf("K3s returned no nodes")
	}
	return "", fmt.Errorf("K3s nodes are not Ready")
}

func isNodeReady(node coreV1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == coreV1.NodeReady && condition.Status == coreV1.ConditionTrue {
			return true
		}
	}
	return false
}

func dumpK3sDiagnostics(t *testing.T, container testcontainers.Container) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), timeoutBeforeTestDeadline(t, k3sDiagnosticsTimeout))
	defer cancel()

	logs, err := container.Logs(ctx)
	if err != nil {
		t.Logf("read K3s container logs: %v", err)
	} else {
		defer func() {
			if closeErr := logs.Close(); closeErr != nil {
				t.Logf("close K3s container logs: %v", closeErr)
			}
		}()
		output, readErr := io.ReadAll(io.LimitReader(logs, 1<<20))
		if readErr != nil {
			t.Logf("read K3s container log output: %v", readErr)
		} else {
			t.Logf("K3s container logs:\n%s", output)
		}
	}

	for _, command := range [][]string{
		{"kubectl", "get", "nodes", "-o", "wide"},
		{"kubectl", "get", "pods", "-A", "-o", "wide"},
		{"kubectl", "get", "events", "-A", "--sort-by=.lastTimestamp"},
	} {
		exitCode, reader, execErr := container.Exec(ctx, command)
		if execErr != nil {
			t.Logf("run K3s diagnostic %q: %v", strings.Join(command, " "), execErr)
			continue
		}
		output, readErr := io.ReadAll(reader)
		if readErr != nil {
			t.Logf("read K3s diagnostic %q: %v", strings.Join(command, " "), readErr)
			continue
		}
		t.Logf("K3s diagnostic %q (exit %d):\n%s", strings.Join(command, " "), exitCode, output)
	}
}

func timeoutBeforeTestDeadline(t *testing.T, fallback time.Duration) time.Duration {
	deadline, ok := t.Deadline()
	if !ok {
		return fallback
	}

	remaining := time.Until(deadline) - k3sTestTimeoutBuffer
	if remaining <= 0 {
		return time.Second
	}
	if remaining < fallback {
		return remaining
	}
	return fallback
}

func timeoutFromContext(ctx context.Context, max time.Duration) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return max
	}

	remaining := time.Until(deadline)
	if remaining <= 0 {
		return time.Nanosecond
	}
	if remaining < max {
		return remaining
	}
	return max
}

func (k *K3s) ServeHTTP(w http.ResponseWriter, r *http.Request) {}

func (k *K3s) AdditionalModuleConfig(handlerAddress string) (string, string) {
	return "kubernetes", fmt.Sprintf(`
sync_nodes_interval = "5m"
kube_config_path = "%s"
idle_blocker_enabled = true
`, k.KubeConfigPath)
}

func (k *K3s) NodeName() string {
	return k.nodeName
}

func (k *K3s) ClusterName() string {
	return "default"
}
