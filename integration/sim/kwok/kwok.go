// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kwok

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kwait "k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/cli-runtime/pkg/resource"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	kwokImage = "registry.k8s.io/kwok/cluster:v0.4.0-k8s.v1.28.0"
)

type Kwok struct {
	KubeConfig     []byte
	KubeConfigPath string
}

func NewKwok(t *testing.T) (*Kwok, error) {
	return newKwokWithClusterCount(t, 2)
}

// NewKwokSingleCluster launches one KWOK cluster. Use when the test only exercises a
// single kube context and duplicate hostnames across clusters would be misleading.
func NewKwokSingleCluster(t *testing.T) (*Kwok, error) {
	return newKwokWithClusterCount(t, 1)
}

func newKwokWithClusterCount(t *testing.T, clusterCount int) (*Kwok, error) {
	// KWOK has a limit of 1K nodes per cluster (according to their docs: https://kwok.sigs.k8s.io).
	nodeCount := 10

	spec, err := setupKwokClusters(t, clusterCount, nodeCount)
	if err != nil {
		return nil, fmt.Errorf("couldn't setup kwok clusters: %w", err)
	}

	return &Kwok{
		KubeConfig:     spec.KubeConfig,
		KubeConfigPath: spec.KubeConfigPath,
	}, nil
}

func (k *Kwok) ServeHTTP(w http.ResponseWriter, r *http.Request) {}

func (k *Kwok) AdditionalModuleConfig(handlerAddress string) (string, string) {
	return "kubernetes", fmt.Sprintf(`
sync_nodes_interval = "5m"
kube_config_path = "%s"
`, k.KubeConfigPath)
}

func createKwokNode(ctx context.Context, clientSet *kubernetes.Clientset, specStr, ns string, nodeIndex int, rh *resource.Helper) error {
	nodeName := fmt.Sprintf("kwok-node-%d", nodeIndex)

	spec := fmt.Sprintf(specStr, nodeIndex, nodeIndex)
	obj, _, err := scheme.Codecs.UniversalDeserializer().Decode([]byte(spec), nil, nil)
	if err != nil {
		return fmt.Errorf("couldn't deserialize node spec: %w", err)
	}

	_, err = rh.Create(ns, false, obj)
	if err != nil && !errors.IsAlreadyExists(err) {
		return fmt.Errorf("couldn't create node object %s: %w", nodeName, err)
	}

	// Wait for the node to appear in the API server
	pollInterval := 100 * time.Millisecond // Check every 100ms
	pollTimeout := 10 * time.Second        // Wait up to 10s

	waitCtx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()

	err = kwait.PollUntilContextCancel(waitCtx, pollInterval, true, func(ctx context.Context) (bool, error) {
		_, getErr := clientSet.CoreV1().Nodes().Get(ctx, nodeName, metaV1.GetOptions{})
		if getErr == nil {
			return true, nil
		}
		if errors.IsNotFound(getErr) {
			return false, nil
		}
		return false, getErr
	})
	if err != nil {
		return fmt.Errorf("failed waiting for node %s to be created: %w", nodeName, err)
	}

	return nil
}

func waitForAPIServerReady(ctx context.Context, clientSet *kubernetes.Clientset) error {
	const (
		pollInterval = 200 * time.Millisecond
		pollTimeout  = 60 * time.Second
	)

	waitCtx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()

	return kwait.PollUntilContextCancel(waitCtx, pollInterval, true, func(ctx context.Context) (bool, error) {
		if _, err := clientSet.Discovery().ServerGroups(); err != nil {
			return false, nil
		}
		return true, nil
	})
}

func newK8sRestClient(restCfg rest.Config, gv schema.GroupVersion) (rest.Interface, error) {
	restCfg.ContentConfig = resource.UnstructuredPlusDefaultContentConfig()
	restCfg.GroupVersion = &gv
	restCfg.Timeout = 30 * time.Second
	restCfg.QPS = 200
	restCfg.Burst = 1000
	if len(gv.Group) == 0 {
		restCfg.APIPath = "/api"
	} else {
		restCfg.APIPath = "/apis"
	}
	return rest.RESTClientFor(&restCfg)
}

func setupKwokCluster(t *testing.T, clusterName string, nodeCount int) (string, error) {
	ctx := t.Context()

	port, err := network.ParsePort("8080/tcp")
	if err != nil {
		return "", fmt.Errorf("couldn't create kwok port: %w", err)
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Name:         clusterName,
			Image:        kwokImage,
			ExposedPorts: []string{port.String()},
			WaitingFor:   wait.ForListeningPort(port.String()).WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		return "", fmt.Errorf("couldn't start kwok container: %w", err)
	}
	t.Cleanup(func() {
		container.Terminate(ctx)
	})

	host, err := container.Host(ctx)
	if err != nil {
		return "", fmt.Errorf("couldn't get kwok host: %w", err)
	}

	mappedPort, err := container.MappedPort(ctx, port.String())
	if err != nil {
		return "", fmt.Errorf("couldn't get mapped kwok port: %w", err)
	}

	address := fmt.Sprintf("http://%s:%d", host, mappedPort.Num())
	t.Logf("KWOK address: %s", address)

	kubeConfigStr := fmt.Sprintf(`
apiVersion: v1
clusters:
- cluster:
    server: %s
  name: kwok
contexts:
- context:
    cluster: kwok
  name: kwok
current-context: kwok
kind: Config
preferences: {}
users: null`, address)

	kubeConfig, err := clientcmd.RESTConfigFromKubeConfig([]byte(kubeConfigStr))
	if err != nil {
		return "", fmt.Errorf("couldn't get kube config: %w", err)
	}
	clientSet, err := kubernetes.NewForConfig(kubeConfig)
	if err != nil {
		return "", fmt.Errorf("couldn't get kubernetes clientSet: %w", err)
	}
	if err = waitForAPIServerReady(ctx, clientSet); err != nil {
		return "", fmt.Errorf("kwok API server not ready: %w", err)
	}

	nodeSpecStr := `
apiVersion: v1
kind: Node
metadata:
  annotations:
    node.alpha.kubernetes.io/ttl: "0"
    kwok.x-k8s.io/node: fake
  labels:
    beta.kubernetes.io/arch: amd64
    beta.kubernetes.io/os: linux
    kubernetes.io/arch: amd64
    kubernetes.io/hostname: kwok-node-%d
    kubernetes.io/os: linux
    kubernetes.io/role: agent
    node-role.kubernetes.io/agent: ""
    type: kwok
  name: kwok-node-%d
spec:
  taints: # Avoid scheduling actual running pods to fake Node
  - effect: NoSchedule
    key: kwok.x-k8s.io/node
    value: fake
status:
  allocatable:
    cpu: 32
    memory: 256Gi
    pods: 110
  capacity:
    cpu: 32
    memory: 256Gi
    pods: 110
  nodeInfo:
    architecture: amd64
    bootID: ""
    containerRuntimeVersion: ""
    kernelVersion: ""
    kubeProxyVersion: fake
    kubeletVersion: fake
    machineID: ""
    operatingSystem: linux
    osImage: ""
    systemUUID: ""
  phase: Running`

	obj, gvk, err := scheme.Codecs.UniversalDeserializer().Decode([]byte(fmt.Sprintf(nodeSpecStr, 0, 0)), nil, nil)
	if err != nil {
		return "", fmt.Errorf("couldn't deserialize node spec: %w", err)
	}

	gk := schema.GroupKind{Group: gvk.Group, Kind: gvk.Kind}
	groupRes, err := restmapper.GetAPIGroupResources(clientSet.Discovery())
	if err != nil {
		return "", fmt.Errorf("couldn't get group resources: %w", err)
	}

	rm := restmapper.NewDiscoveryRESTMapper(groupRes)
	mapping, err := rm.RESTMapping(gk, gvk.Version)
	if err != nil {
		return "", fmt.Errorf("couldn't get REST mapping: %w", err)
	}

	ns, err := meta.NewAccessor().Namespace(obj)
	if err != nil {
		return "", fmt.Errorf("couldn't get namespace: %w", err)
	}

	numClients := 10
	ch := make(chan int, 100)
	var eg errgroup.Group
	eg.SetLimit(numClients)

	for i := 0; i < numClients; i++ {
		eg.Go(func() error {
			restClient, gerr := newK8sRestClient(*kubeConfig, mapping.GroupVersionKind.GroupVersion())
			if gerr != nil {
				return gerr
			}

			restHelper := resource.NewHelper(restClient, mapping)
			for index := range ch {
				gerr = createKwokNode(ctx, clientSet, nodeSpecStr, ns, index, restHelper)
				if gerr != nil {
					return gerr
				}
			}
			return nil
		})
	}

	for nodeIndex := 0; nodeIndex < nodeCount; nodeIndex++ {
		ch <- nodeIndex
	}
	close(ch)

	err = eg.Wait()
	if err != nil {
		return "", fmt.Errorf("couldn't create nodes: %w", err)
	}

	nodes, err := clientSet.CoreV1().Nodes().List(ctx, metaV1.ListOptions{})
	if err != nil {
		return "", fmt.Errorf("couldn't list nodes: %w", err)
	}
	t.Logf("Found %d nodes", len(nodes.Items))

	if len(nodes.Items) != nodeCount {
		return "", fmt.Errorf("got %d nodes, want %d", len(nodes.Items), nodeCount)
	}

	return address, nil
}

type clusterSpec struct {
	KubeConfig     []byte
	KubeConfigPath string
}

// setupKwokClusters launches multiple KWOK clusters, creates nodes for those clusters,
// and writes and returns the kube config.
func setupKwokClusters(t *testing.T, clusterCount, nodeCount int) (*clusterSpec, error) {
	// Store results from parallel cluster setup
	type clusterResult struct {
		index   int
		name    string
		address string
	}
	results := make([]clusterResult, clusterCount)

	// Setup clusters in parallel
	var eg errgroup.Group
	for i := 0; i < clusterCount; i++ {
		i := i
		eg.Go(func() error {
			clusterName := fmt.Sprintf("kwok-cluster-%d", i)
			clusterAddress, err := setupKwokCluster(t, fmt.Sprintf("%s-%s", clusterName, uuid.New().String()), nodeCount)
			if err != nil {
				return fmt.Errorf("couldn't setup kwok cluster %d: %w", i, err)
			}
			results[i] = clusterResult{index: i, name: clusterName, address: clusterAddress}
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	clustersStr := ""
	contextsStr := ""
	for _, r := range results {
		clusterStr := `
- cluster:
    server: %s
  name: %s`
		clustersStr += fmt.Sprintf(clusterStr, r.address, r.name)

		contextStr := `
- context:
    cluster: %s
  name: %s`
		contextsStr += fmt.Sprintf(contextStr, r.name, r.name)
	}

	kubeConfigStr := `
apiVersion: v1
clusters:
%s
contexts:
%s
current-context: kwok-cluster-0
kind: Config
preferences: {}
users: null
`

	kubeConfig := fmt.Sprintf(kubeConfigStr, clustersStr, contextsStr)

	tmpDir := t.TempDir()
	tmpFile, err := os.Create(filepath.Join(tmpDir, "kubeconfig"))
	if err != nil {
		t.Fatalf("couldn't create temp file for kube config: %v", err)
	}
	t.Cleanup(func() {
		os.Remove(tmpFile.Name())
	})

	if _, err := tmpFile.Write([]byte(kubeConfig)); err != nil {
		t.Fatalf("couldn't write kube config to temp file: %v", err)
	}
	defer tmpFile.Close()

	return &clusterSpec{
		KubeConfig:     []byte(kubeConfig),
		KubeConfigPath: tmpFile.Name(),
	}, nil
}
