// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	pgx "github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	coreV1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	k8sjson "k8s.io/apimachinery/pkg/util/json"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/tools/pager"
	"k8s.io/client-go/tools/remotecommand"
	watchtools "k8s.io/client-go/tools/watch"
	executil "k8s.io/client-go/util/exec"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	topo "github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

// Activities holds the kubeconfig path and provides helpers for interacting
// with the Kubernetes API. The kubeconfig is read from disk on every call so
// that a periodically refreshed file is always used.
type Activities struct {
	kubeConfigPath      string
	domainLabelKey      string
	allowedClusterNames map[string]struct{}

	store           store.Store
	executeWorkflow func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error)

	p *pgxpool.Pool

	idleBlockerEnabled   bool
	idleBlockerNamespace string

	// clientsetFactory, when set, is used instead of reading kubeconfig (tests only).
	clientsetFactory func(clusterName string) (kubernetes.Interface, error)
}

// NewActivities creates an Activities with the given kubeconfig path.
func NewActivities(kubeConfigPath string) *Activities {
	return &Activities{kubeConfigPath: kubeConfigPath}
}

// SetClusterNames sets the kubeconfig contexts this activity may use.
func (a *Activities) SetClusterNames(clusterNames []string) {
	a.allowedClusterNames = newAllowedClusterNames(clusterNames)
}

// SetDomainLabelKey sets the K8s node label key used for domain lookups.
func (a *Activities) SetDomainLabelKey(key string) {
	a.domainLabelKey = key
}

func newAllowedClusterNames(clusterNames []string) map[string]struct{} {
	if len(clusterNames) == 0 {
		return nil
	}
	allowedClusterNames := make(map[string]struct{}, len(clusterNames))
	for _, clusterName := range clusterNames {
		allowedClusterNames[clusterName] = struct{}{}
	}
	return allowedClusterNames
}

func (a *Activities) validateClusterAllowed(clusterName string) error {
	if len(a.allowedClusterNames) == 0 {
		return nil
	}
	if _, ok := a.allowedClusterNames[clusterName]; ok {
		return nil
	}
	return temporal.NewNonRetryableApplicationError(
		unconfiguredClusterMessage(clusterName),
		nonRetryableErrorTypeInvalidArgs,
		nil)
}

// readKubeConfig reads the kubeconfig file from disk. Called just before each
// interaction with the API server so that a periodically refreshed kubeconfig is used.
func (a *Activities) readKubeConfig() ([]byte, error) {
	b, err := os.ReadFile(a.kubeConfigPath)
	if err != nil {
		return nil, fmt.Errorf("couldn't read kube config: %w", err)
	}
	return b, nil
}

func (a *Activities) readRawKubeConfig() (clientcmdapi.Config, error) {
	b, err := a.readKubeConfig()
	if err != nil {
		return clientcmdapi.Config{}, err
	}
	clientCfg, err := clientcmd.NewClientConfigFromBytes(b)
	if err != nil {
		return clientcmdapi.Config{}, fmt.Errorf("couldn't get new client config: %w", err)
	}
	rawCfg, err := clientCfg.RawConfig()
	if err != nil {
		return clientcmdapi.Config{}, fmt.Errorf("couldn't get raw client config: %w", err)
	}
	return rawCfg, nil
}

const (
	defaultExecutorContainerName = "executor"
	defaultMaxLogBytes           = 1 << 20 // 1MB
	defaultPodTTL                = 3 * 24 * time.Hour

	retryableErrorTypePodStillRunning           = "KubernetesPodStillRunningError"
	nonRetryableErrorTypeUserTimeout            = "KubernetesUserTimeoutError"
	nonRetryableErrorTypeDuplicateSessionPod    = "KubernetesDuplicateSessionPodError"
	nonRetryableErrorTypePodCreation            = "KubernetesPodCreationError"
	nonRetryableErrorTypeExecExceedsPodLifetime = "KubernetesExecTimeoutExceedsPodLifetime"
	nonRetryableErrorTypePodNotRunning          = "KubernetesPodNotRunningError"
	nonRetryableErrorTypeInvalidArgs            = "KubernetesInvalidArgsError"
	nonRetryableErrorTypeCRIdentity             = "KubernetesCRIdentityError"
	nonRetryableErrorTypeExecSecretNotFound     = "KubernetesExecSecretNotFoundError"
)

var errPodStillRunning = errors.New("pod is still running")

type (
	executeOnNodeArgs struct {
		ClusterName string
		Namespace   string
		NodeName    string
		Image       string
		Command     string
		Args        []string
		Timeout     time.Duration
		Environment map[string]string
	}
	executeOnNodeResult struct {
		ExitCode           int
		Logs               string
		TerminationMessage string
	}
)

// executeOnNode creates an ephemeral pod on the specified node that runs the command directly,
// waits for completion, retrieves logs, and cleans up.
//
// This function is idempotent: if the activity is retried due to Temporal timeouts, it will
// find the existing pod and continue watching it rather than creating a new one. The pod name
// is derived from the workflow run ID and activity ID to ensure determinism across retries.
func (a *Activities) executeOnNode(ctx context.Context, args executeOnNodeArgs) (*executeOnNodeResult, error) {
	logger := activity.GetLogger(ctx)
	activityInfo := activity.GetInfo(ctx)

	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	// Generate a deterministic pod name based on workflow run ID for idempotency.
	// This ensures that retries find the same pod instead of creating duplicates.
	// The prefix is live state: a retry must compute the name a running pod already has.
	podName := fmt.Sprintf("maestro-exec-%s", activityInfo.WorkflowExecution.RunID)

	// Check if user timeout has expired (based on when the activity was first scheduled, not this attempt)
	if args.Timeout > 0 && time.Since(activityInfo.ScheduledTime) > args.Timeout {
		logger.Warn("User timeout expired", "timeout", args.Timeout, "scheduled_at", activityInfo.ScheduledTime)

		// Clean up the pod from a previous attempt if it exists
		deleteCtx, deleteCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer deleteCancel()
		if deleteErr := clientset.CoreV1().Pods(args.Namespace).Delete(deleteCtx, podName, metaV1.DeleteOptions{}); deleteErr != nil && !k8serrors.IsNotFound(deleteErr) {
			logger.Error("Failed to delete pod after timeout", "error", deleteErr, "pod_name", podName)
		}

		return nil, temporal.NewNonRetryableApplicationError(
			"user timeout expired",
			nonRetryableErrorTypeUserTimeout,
			fmt.Errorf("command timed out after %v", args.Timeout))
	}

	// Set a context deadline for the remaining user timeout so operations automatically cancel when time expires
	if args.Timeout > 0 {
		remaining := args.Timeout - time.Since(activityInfo.ScheduledTime)
		if remaining > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, remaining)
			defer cancel()
		}
	}

	// Try to get the existing pod first (in case of activity retry)
	existingPod, err := clientset.CoreV1().Pods(args.Namespace).Get(ctx, podName, metaV1.GetOptions{})
	podExists := err == nil
	if err != nil && !k8serrors.IsNotFound(err) {
		return nil, fmt.Errorf("couldn't check for existing pod: %w", err)
	}

	var pod *coreV1.Pod
	if podExists {
		logger.Info("Found existing pod from previous attempt", "pod_name", podName, "phase", existingPod.Status.Phase)
		pod = existingPod
	} else {
		pod, err = a.createExecutorPod(ctx, clientset, podName, args)
		if err != nil {
			return nil, err
		}
		logger.Info("Created executor pod", "pod_name", podName, "node", args.NodeName)
	}

	// Wait for pod to complete
	podCompletionResult, err := a.waitForPodComplete(ctx, waitForPodCompleteArgs{
		ClientSet: clientset,
		Namespace: args.Namespace,
		PodName:   pod.Name,
	})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && args.Timeout > 0 {
			logger.Warn("User timeout expired during execution", "timeout", args.Timeout)

			deleteCtx, deleteCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer deleteCancel()
			if deleteErr := clientset.CoreV1().Pods(args.Namespace).Delete(deleteCtx, pod.Name, metaV1.DeleteOptions{}); deleteErr != nil {
				logger.Error("Failed to delete pod after timeout", "error", deleteErr, "pod_name", pod.Name)
			}
			return nil, temporal.NewNonRetryableApplicationError(
				"user timeout expired",
				nonRetryableErrorTypeUserTimeout,
				fmt.Errorf("command timed out after %v", args.Timeout))
		}
		if errors.Is(err, errPodStillRunning) {
			// Pod is still running - return a retryable error so Temporal will retry the activity
			return nil, temporal.NewApplicationError(
				"pod is still running",
				retryableErrorTypePodStillRunning,
				err)
		}
		return nil, fmt.Errorf("error waiting for pod completion: %w", err)
	}

	// Get logs from the pod (may be empty if container crashed early)
	podLogsResult, err := a.getPodLogs(ctx, getPodLogsArgs{
		ClientSet: clientset,
		Namespace: args.Namespace,
		PodName:   pod.Name,
		Container: defaultExecutorContainerName,
	})
	if err != nil {
		return nil, fmt.Errorf("error getting pod logs: %w", err)
	}

	// Clean up the pod now that we have the results
	deleteCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if deleteErr := clientset.CoreV1().Pods(args.Namespace).Delete(deleteCtx, pod.Name, metaV1.DeleteOptions{}); deleteErr != nil {
		logger.Error("error deleting pod", "error", deleteErr, "pod_name", pod.Name, "namespace", args.Namespace)
		// TODO: add a metric and alert if the pod deletion fails
	}

	return &executeOnNodeResult{
		ExitCode:           podCompletionResult.ExitCode,
		Logs:               podLogsResult.Log,
		TerminationMessage: podCompletionResult.TerminationMessage,
	}, nil
}

func podShellCommand(command string, args []string) []string {
	// Command intentionally supports shell programs; Args must remain literal data.
	for _, arg := range args {
		command += " " + shellquote.Quote(arg)
	}
	return []string{"/bin/sh", "-c", command}
}

var podEnvVarName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Names go into shell export lines unquoted, so a bad name could run code or change a command's
// options. A NUL byte ends a C string, so the shell would silently cut the value short.
// Same contract as prepareBashEnvironment in sdk/sshexec. The two exec bookkeeping names are
// reserved: a caller overwriting the tag or the stored pid could redirect or disarm the kill.
func validatePodEnv(env map[string]string) error {
	for _, name := range slices.Sorted(maps.Keys(env)) {
		if !podEnvVarName.MatchString(name) {
			return fmt.Errorf("invalid environment variable name %q", name)
		}
		if name == execTagEnvName || name == execPidEnvName {
			return fmt.Errorf("environment variable name %q is reserved for the exec transport", name)
		}
		if strings.IndexByte(env[name], 0) >= 0 {
			return fmt.Errorf("environment variable %q contains NUL", name)
		}
	}
	return nil
}

// podEnvScript exports env, then execs cmd so the command keeps stdin. Sent on stdin so secret
// values stay out of the exec URL and the process arguments.
func podEnvScript(cmd []string, env map[string]string) string {
	var script strings.Builder
	for _, k := range slices.Sorted(maps.Keys(env)) {
		fmt.Fprintf(&script, "export %s=%s\n", k, shellquote.Quote(env[k]))
	}
	script.WriteString("exec")
	for _, word := range cmd {
		script.WriteString(" " + shellquote.Quote(word))
	}
	script.WriteString("\n")
	return script.String()
}

// createExecutorPod creates an ephemeral pod that runs the specified command on a node.
func (a *Activities) createExecutorPod(ctx context.Context, clientset kubernetes.Interface, podName string, args executeOnNodeArgs) (*coreV1.Pod, error) {
	cmd := podShellCommand(args.Command, args.Args)

	env := make([]coreV1.EnvVar, 0, len(args.Environment))
	for k, v := range args.Environment {
		env = append(env, coreV1.EnvVar{
			Name:  k,
			Value: v,
		})
	}

	pod := &coreV1.Pod{
		ObjectMeta: metaV1.ObjectMeta{
			Name:      podName,
			Namespace: args.Namespace,
		},
		Spec: coreV1.PodSpec{
			NodeName:      args.NodeName,
			RestartPolicy: coreV1.RestartPolicyNever,
			Containers: []coreV1.Container{
				{
					Name:    defaultExecutorContainerName,
					Image:   args.Image,
					Command: cmd,
					Env:     env,
				},
			},
			// Tolerate all taints so we can run on tainted nodes
			Tolerations: []coreV1.Toleration{
				{
					Operator: coreV1.TolerationOpExists,
				},
			},
		},
	}

	createdPod, err := clientset.CoreV1().Pods(args.Namespace).Create(ctx, pod, metaV1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't create executor pod: %w", err)
	}
	return createdPod, nil
}

type (
	waitForPodCompleteArgs struct {
		ClientSet kubernetes.Interface
		Namespace string
		PodName   string
	}
	waitForPodCompleteResult struct {
		ExitCode           int
		TerminationMessage string
	}
)

// waitForPodComplete uses a watch to wait until the pod completes (Succeeded or Failed).
// Returns the exit code and termination message. This follows the same pattern as kubectl run.
// Sends heartbeats to Temporal while waiting to prevent heartbeat timeout.
func (a *Activities) waitForPodComplete(ctx context.Context, args waitForPodCompleteArgs) (*waitForPodCompleteResult, error) {
	// Set up field selector for this specific pod
	fieldSelector := fields.OneTermEqualSelector("metadata.name", args.PodName).String()

	// Create a list watch for the pod
	lw := &cache.ListWatch{
		ListFunc: func(options metaV1.ListOptions) (runtime.Object, error) {
			options.FieldSelector = fieldSelector
			return args.ClientSet.CoreV1().Pods(args.Namespace).List(ctx, options)
		},
		WatchFunc: func(options metaV1.ListOptions) (watch.Interface, error) {
			options.FieldSelector = fieldSelector
			return args.ClientSet.CoreV1().Pods(args.Namespace).Watch(ctx, options)
		},
	}

	// Send heartbeats while watching to prevent Temporal heartbeat timeout.
	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()

	go func() {
		ticker := time.NewTicker(1 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				activity.RecordHeartbeat(ctx, args.PodName)
			case <-heartbeatCtx.Done():
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	// Wait for pod to complete using watchtools.UntilWithSync (same pattern as kubectl)
	event, err := watchtools.UntilWithSync(ctx, lw, &coreV1.Pod{}, nil, hasPodCompleted)
	if err != nil {
		// If the context was cancelled/timed out, the pod is still running
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %v", errPodStillRunning, err)
		}
		return nil, fmt.Errorf("error watching pod: %w", err)
	}

	// Extract exit code and termination info from the completed pod
	pod, ok := event.Object.(*coreV1.Pod)
	if !ok {
		return nil, fmt.Errorf("unexpected object type: %T", event.Object)
	}

	if pod.Status.Phase == coreV1.PodSucceeded {
		return &waitForPodCompleteResult{ExitCode: 0}, nil
	}

	result := &waitForPodCompleteResult{}

	// Pod did not succeed - get the exit code and termination details from container status
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == defaultExecutorContainerName {
			// Container is terminated - get the exit code and termination details
			if cs.State.Terminated != nil {
				result.ExitCode = int(cs.State.Terminated.ExitCode)
				msg := cs.State.Terminated.Message
				if msg == "" && cs.State.Terminated.Reason != "" {
					msg = cs.State.Terminated.Reason
				}
				result.TerminationMessage = msg
				return result, nil
			}
		}
	}

	result.ExitCode = -1 // Default to exit code -1 if we can't find details
	return result, nil
}

// hasPodCompleted is the condition function for watchtools.UntilWithSync.
// Returns true when the pod has completed (succeeded or failed).
func hasPodCompleted(event watch.Event) (bool, error) {
	switch event.Type {
	case watch.Deleted:
		return false, fmt.Errorf("pod was deleted")
	}
	switch t := event.Object.(type) {
	case *coreV1.Pod:
		switch t.Status.Phase {
		case coreV1.PodFailed, coreV1.PodSucceeded:
			return true, nil
		}
	}
	return false, nil
}

type (
	getPodLogsArgs struct {
		ClientSet kubernetes.Interface
		Namespace string
		PodName   string
		Container string
	}
	getPodLogsResult struct {
		Log string
	}
)

// getPodLogs retrieves logs from a container in a pod.
// Logs are limited to defaultMaxLogBytes (1MB) to prevent memory issues.
func (a *Activities) getPodLogs(ctx context.Context, args getPodLogsArgs) (*getPodLogsResult, error) {
	limitBytes := int64(defaultMaxLogBytes)
	req := args.ClientSet.CoreV1().Pods(args.Namespace).GetLogs(args.PodName, &coreV1.PodLogOptions{
		Container:  args.Container,
		LimitBytes: &limitBytes,
	})

	stream, err := req.Stream(ctx)
	if err != nil {
		return nil, fmt.Errorf("couldn't get log stream: %w", err)
	}
	defer stream.Close()

	var buf bytes.Buffer
	if _, err := buf.ReadFrom(stream); err != nil {
		return nil, fmt.Errorf("couldn't read logs: %w", err)
	}

	return &getPodLogsResult{
		Log: buf.String(),
	}, nil
}

type (
	removeTaintArgs struct {
		ClusterName string `json:"cluster_name"`
		NodeName    string `json:"node_name"`
		TaintKey    string `json:"taint_key"`
	}
	removeTaintResult struct {
		removeTaintArgs
		Success bool `json:"success"`
	}
)

func (a *Activities) removeTaint(ctx context.Context, args removeTaintArgs) (*removeTaintResult, error) {
	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	node, err := clientset.CoreV1().Nodes().Get(ctx, args.NodeName, metaV1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't get node: %w", err)
	}

	taints := make([]coreV1.Taint, 0)
	for _, taint := range node.Spec.Taints {
		if taint.Key != args.TaintKey {
			taints = append(taints, taint)
		}
	}

	node.Spec.Taints = taints
	if _, err := clientset.CoreV1().Nodes().Update(ctx, node, metaV1.UpdateOptions{}); err != nil {
		return nil, fmt.Errorf("couldn't update node: %w", err)
	}

	return &removeTaintResult{
		removeTaintArgs: args,
		Success:         true,
	}, nil
}

type (
	uncordonArgs struct {
		ClusterName string `json:"cluster_name"`
		NodeName    string `json:"node_name"`
	}
	uncordonResult struct {
		uncordonArgs
		Success bool `json:"success"`
	}
)

func (a *Activities) uncordon(ctx context.Context, args uncordonArgs) (*uncordonResult, error) {
	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	node, err := clientset.CoreV1().Nodes().Get(ctx, args.NodeName, metaV1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't get node: %w", err)
	}

	node.Spec.Unschedulable = false
	if _, err := clientset.CoreV1().Nodes().Update(ctx, node, metaV1.UpdateOptions{}); err != nil {
		return nil, fmt.Errorf("couldn't update node: %w", err)
	}

	return &uncordonResult{
		uncordonArgs: args,
		Success:      true,
	}, nil
}

// getCRForMutation checks a supplied original identity on every activity attempt.
// Cluster-scoped calls can omit expectedUID while legacy scripts migrate.
// Callers retain the fetched UID and resourceVersion on writes so the API server
// also rejects replacement or concurrent changes after GET.
func (a *Activities) getCRForMutation(ctx context.Context, clusterName, crName string, gvr *GVR, expectedUID, namespace string) (dynamic.ResourceInterface, *unstructured.Unstructured, error) {
	if namespace != "" && expectedUID == "" {
		return nil, nil, temporal.NewNonRetryableApplicationError(
			"expected_uid is required for namespaced CR mutations; pass the original request UID",
			nonRetryableErrorTypeInvalidArgs, nil)
	}
	if gvr == nil {
		return nil, nil, temporal.NewNonRetryableApplicationError(
			"GVR is required but was nil", nonRetryableErrorTypeInvalidArgs, nil)
	}
	dynamicClient, err := a.DynamicClientForContext(clusterName)
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}
	resource := dynamicClient.Resource(gvr.GroupVersionResource).Namespace(namespace)
	cr, err := resource.Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't get CR %s: %w", crName, err)
	}
	if err := checkCRIdentity(cr, clusterName, expectedUID); err != nil {
		return nil, nil, err
	}
	return resource, cr, nil
}

func checkCRIdentity(cr *unstructured.Unstructured, clusterName, expectedUID string) error {
	if expectedUID == "" || string(cr.GetUID()) == expectedUID {
		return nil
	}
	name := cr.GetName()
	if namespace := cr.GetNamespace(); namespace != "" {
		name = namespace + "/" + name
	}
	return temporal.NewNonRetryableApplicationError(
		fmt.Sprintf("CR %q in cluster %q has UID %q; expected %q", name, clusterName, cr.GetUID(), expectedUID),
		nonRetryableErrorTypeCRIdentity, nil)
}

type (
	markCRCompleteArgs struct {
		ClusterName string `json:"cluster_name"`
		CRName      string `json:"cr_name"`
		GVR         *GVR   `json:"gvr"` // The GroupVersionResource for the CR type
		ExpectedUID string `json:"expected_uid,omitempty"`
	}
	markCRCompleteResult struct {
		markCRCompleteArgs
		Success bool `json:"success"`
	}
)

func (a *Activities) markCRComplete(ctx context.Context, args markCRCompleteArgs) (*markCRCompleteResult, error) {
	resource, cr, err := a.getCRForMutation(ctx, args.ClusterName, args.CRName, args.GVR, args.ExpectedUID, "")
	if err != nil {
		return nil, err
	}

	_, alreadyComplete, err := unstructured.NestedFieldNoCopy(cr.Object, "status", "completionTime")
	if err != nil {
		return nil, fmt.Errorf("couldn't check completionTime field: %w", err)
	}
	if alreadyComplete {
		return &markCRCompleteResult{
			markCRCompleteArgs: args,
			Success:            true,
		}, nil
	}

	if setErr := unstructured.SetNestedField(cr.Object, time.Now().UTC().Format(time.RFC3339), "status", "completionTime"); setErr != nil {
		return nil, fmt.Errorf("couldn't set completionTime: %w", setErr)
	}

	_, err = resource.UpdateStatus(ctx, cr, metaV1.UpdateOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't update CR status: %w", err)
	}

	return &markCRCompleteResult{
		markCRCompleteArgs: args,
		Success:            true,
	}, nil
}

type (
	updateCRMetadataArgs struct {
		ClusterName      string            `json:"cluster_name"`
		CRName           string            `json:"cr_name"`
		GVR              *GVR              `json:"gvr"`
		AddFinalizers    []string          `json:"add_finalizers,omitempty"`
		RemoveFinalizers []string          `json:"remove_finalizers,omitempty"`
		Labels           map[string]string `json:"labels,omitempty"`
		Annotations      map[string]string `json:"annotations,omitempty"`
		ExpectedUID      string            `json:"expected_uid,omitempty"`
	}
	updateCRMetadataResult struct {
		updateCRMetadataArgs
		Success bool `json:"success"`
	}
)

func (a *Activities) updateCRMetadata(ctx context.Context, args updateCRMetadataArgs) (*updateCRMetadataResult, error) {
	resource, cr, err := a.getCRForMutation(ctx, args.ClusterName, args.CRName, args.GVR, args.ExpectedUID, "")
	if err != nil {
		return nil, err
	}

	hasFinalizerChanges := len(args.AddFinalizers) > 0 || len(args.RemoveFinalizers) > 0
	hasLabelChanges := len(args.Labels) > 0
	hasAnnotationChanges := len(args.Annotations) > 0
	if !hasFinalizerChanges && !hasLabelChanges && !hasAnnotationChanges {
		return &updateCRMetadataResult{
			updateCRMetadataArgs: args,
			Success:              true,
		}, nil
	}

	if hasFinalizerChanges {
		finalizers := cr.GetFinalizers()

		existing := make(map[string]struct{}, len(finalizers))
		for _, f := range finalizers {
			existing[f] = struct{}{}
		}
		for _, f := range args.AddFinalizers {
			if _, exists := existing[f]; !exists {
				finalizers = append(finalizers, f)
				existing[f] = struct{}{}
			}
		}

		if len(args.RemoveFinalizers) > 0 {
			removeSet := make(map[string]struct{}, len(args.RemoveFinalizers))
			for _, f := range args.RemoveFinalizers {
				removeSet[f] = struct{}{}
			}
			filtered := make([]string, 0, len(finalizers))
			for _, f := range finalizers {
				if _, exists := removeSet[f]; !exists {
					filtered = append(filtered, f)
				}
			}
			finalizers = filtered
		}

		cr.SetFinalizers(finalizers)
	}

	if hasLabelChanges {
		labels := cr.GetLabels()
		if labels == nil {
			labels = make(map[string]string)
		}
		for k, v := range args.Labels {
			labels[k] = v
		}
		cr.SetLabels(labels)
	}

	if hasAnnotationChanges {
		annotations := cr.GetAnnotations()
		if annotations == nil {
			annotations = make(map[string]string)
		}
		for k, v := range args.Annotations {
			annotations[k] = v
		}
		cr.SetAnnotations(annotations)
	}

	if _, err = resource.Update(ctx, cr, metaV1.UpdateOptions{}); err != nil {
		return nil, fmt.Errorf("couldn't update CR metadata: %w", err)
	}

	return &updateCRMetadataResult{
		updateCRMetadataArgs: args,
		Success:              true,
	}, nil
}

type (
	updateCRStatusArgs struct {
		ClusterName string `json:"cluster_name"`
		CRName      string `json:"cr_name"`
		GVR         *GVR   `json:"gvr"`
		Field       string `json:"field"` // Status field name (e.g. "phase", "trackingId")
		Value       string `json:"value"` // Value to set
		ExpectedUID string `json:"expected_uid,omitempty"`
	}
	updateCRStatusResult struct {
		updateCRStatusArgs
		Success bool `json:"success"`
	}
)

func (a *Activities) updateCRStatus(ctx context.Context, args updateCRStatusArgs) (*updateCRStatusResult, error) {
	if args.Field == "" {
		return nil, temporal.NewNonRetryableApplicationError(
			"field is required but was empty",
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	resource, cr, err := a.getCRForMutation(ctx, args.ClusterName, args.CRName, args.GVR, args.ExpectedUID, "")
	if err != nil {
		return nil, err
	}

	if setErr := unstructured.SetNestedField(cr.Object, args.Value, "status", args.Field); setErr != nil {
		return nil, fmt.Errorf("couldn't set status.%s: %w", args.Field, setErr)
	}

	_, err = resource.UpdateStatus(ctx, cr, metaV1.UpdateOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't update CR status: %w", err)
	}

	return &updateCRStatusResult{
		updateCRStatusArgs: args,
		Success:            true,
	}, nil
}

type (
	getCRStatusArgs struct {
		ClusterName string `json:"cluster_name"`
		CRName      string `json:"cr_name"`
		GVR         *GVR   `json:"gvr"`
		Field       string `json:"field"` // Status field name to read (e.g. "phase", "trackingId")
	}
	getCRStatusResult struct {
		Value string `json:"value"`
		Found bool   `json:"found"`
	}
)

type (
	getCRArgs struct {
		ClusterName string `json:"cluster_name"`
		CRName      string `json:"cr_name"`
		GVR         *GVR   `json:"gvr"`
		Namespace   string `json:"namespace,omitempty"`
		ExpectedUID string `json:"expected_uid,omitempty"`
	}
	getCRResult struct {
		Object map[string]interface{} `json:"object"`
	}
)

type (
	setCRStatusConditionArgs struct {
		ClusterName          string           `json:"cluster_name"`
		CRName               string           `json:"cr_name"`
		GVR                  *GVR             `json:"gvr"`
		Condition            metaV1.Condition `json:"condition"`
		Namespace            string           `json:"namespace,omitempty"`
		ExpectedUID          string           `json:"expected_uid,omitempty"`
		AdditionalConditions []map[string]any `json:"additional_conditions,omitempty"`
		StatusFields         json.RawMessage  `json:"status_fields,omitempty"`
	}
	setCRStatusConditionResult struct {
		setCRStatusConditionArgs
		Success bool `json:"success"`
	}
)

func (a *Activities) getCRStatus(ctx context.Context, args getCRStatusArgs) (*getCRStatusResult, error) {
	dynamicClient, err := a.DynamicClientForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}

	if args.GVR == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"GVR is required but was nil",
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	if args.Field == "" {
		return nil, temporal.NewNonRetryableApplicationError(
			"field is required but was empty",
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	gvr := args.GVR.GroupVersionResource

	cr, err := dynamicClient.Resource(gvr).Get(ctx, args.CRName, metaV1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't get CR %s: %w", args.CRName, err)
	}

	value, found, err := unstructured.NestedString(cr.Object, "status", args.Field)
	if err != nil {
		return nil, fmt.Errorf("couldn't read status.%s: %w", args.Field, err)
	}

	return &getCRStatusResult{
		Value: value,
		Found: found,
	}, nil
}

func (a *Activities) getCR(ctx context.Context, args getCRArgs) (*getCRResult, error) {
	dynamicClient, err := a.DynamicClientForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}

	if args.GVR == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"GVR is required but was nil",
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	gvr := args.GVR.GroupVersionResource

	cr, err := dynamicClient.Resource(gvr).Namespace(args.Namespace).Get(ctx, args.CRName, metaV1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't get CR %s: %w", args.CRName, err)
	}

	if identityErr := checkCRIdentity(cr, args.ClusterName, args.ExpectedUID); identityErr != nil {
		return nil, identityErr
	}

	return &getCRResult{
		Object: cr.Object,
	}, nil
}

func (a *Activities) setCRStatusCondition(ctx context.Context, args setCRStatusConditionArgs) (*setCRStatusConditionResult, error) {
	updates := make([]metaV1.Condition, 1+len(args.AdditionalConditions))
	updates[0] = args.Condition
	for i, fields := range args.AdditionalConditions {
		if err := runtime.DefaultUnstructuredConverter.FromUnstructuredWithValidation(fields, &updates[i+1], true); err != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("invalid additional_conditions[%d]", i), nonRetryableErrorTypeInvalidArgs, err)
		}
	}
	seenTypes := make(map[string]struct{}, len(updates))
	for _, cond := range updates {
		if cond.Type == "" {
			return nil, temporal.NewNonRetryableApplicationError("condition type is required but was empty", nonRetryableErrorTypeInvalidArgs, nil)
		}
		if cond.Status != metaV1.ConditionTrue && cond.Status != metaV1.ConditionFalse && cond.Status != metaV1.ConditionUnknown {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("condition status must be True, False, or Unknown, got %q", cond.Status), nonRetryableErrorTypeInvalidArgs, nil)
		}
		if _, duplicate := seenTypes[cond.Type]; duplicate {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("condition type %q was specified more than once", cond.Type), nonRetryableErrorTypeInvalidArgs, nil)
		}
		seenTypes[cond.Type] = struct{}{}
	}

	var statusFields map[string]any
	if len(args.StatusFields) > 0 {
		if err := k8sjson.Unmarshal(args.StatusFields, &statusFields); err != nil {
			return nil, temporal.NewNonRetryableApplicationError("status_fields must be a JSON object", nonRetryableErrorTypeInvalidArgs, err)
		}
		if _, hasConditions := statusFields["conditions"]; hasConditions {
			return nil, temporal.NewNonRetryableApplicationError("use the condition arguments to update status.conditions", nonRetryableErrorTypeInvalidArgs, nil)
		}
	}

	resource, cr, err := a.getCRForMutation(ctx, args.ClusterName, args.CRName, args.GVR, args.ExpectedUID, args.Namespace)
	if err != nil {
		return nil, err
	}

	if cr.GetResourceVersion() == "" {
		return nil, temporal.NewNonRetryableApplicationError("resource version is required for a guarded condition write", nonRetryableErrorTypeInvalidArgs, nil)
	}

	conditions, _, err := unstructured.NestedSlice(cr.Object, "status", "conditions")
	if err != nil {
		return nil, fmt.Errorf("couldn't read status.conditions: %w", err)
	}

	now := time.Now().UTC().Format(time.RFC3339)
	for _, cond := range updates {
		conditions = upsertCRStatusCondition(conditions, cond, now)
	}
	if setErr := unstructured.SetNestedSlice(cr.Object, conditions, "status", "conditions"); setErr != nil {
		return nil, fmt.Errorf("couldn't set status.conditions: %w", setErr)
	}
	for field, value := range statusFields {
		if setErr := unstructured.SetNestedField(cr.Object, value, "status", field); setErr != nil {
			return nil, fmt.Errorf("couldn't set status.%s: %w", field, setErr)
		}
	}

	if _, err = resource.UpdateStatus(ctx, cr, metaV1.UpdateOptions{}); err != nil {
		return nil, fmt.Errorf("couldn't update CR status: %w", err)
	}

	return &setCRStatusConditionResult{
		setCRStatusConditionArgs: args,
		Success:                  true,
	}, nil
}

func upsertCRStatusCondition(conditions []any, cond metaV1.Condition, now string) []any {
	newCondition := map[string]any{
		"type":               cond.Type,
		"status":             string(cond.Status),
		"reason":             cond.Reason,
		"message":            cond.Message,
		"lastTransitionTime": now,
	}

	for i, c := range conditions {
		condMap, ok := c.(map[string]any)
		if !ok || condMap["type"] != cond.Type {
			continue
		}
		if condMap["status"] == string(cond.Status) {
			if existing, ok := condMap["lastTransitionTime"].(string); ok {
				newCondition["lastTransitionTime"] = existing
			}
		}
		conditions[i] = newCondition
		return conditions
	}
	return append(conditions, newCondition)
}

type (
	syncNodesToDBArgs struct {
		ClusterName string `json:"cluster_name"`
	}
	syncNodesToDBResult struct {
		syncNodesToDBArgs
		NumNodes           int      `json:"num_nodes"`
		NumNodesWithTaints int      `json:"num_nodes_with_taints"`
		NumCordonedNodes   int      `json:"num_cordoned_nodes"`
		PendingCRs         []*CR    `json:"pending_crs"`
		PendingExtRRs      []*ExtRR `json:"pending_extrrs"`
		Errors             []string `json:"errors,omitempty"`

		// Keep these snapshots so Temporal can replay histories written before compact
		// sync results without changing workflow decisions or activity inputs.
		Nodes         []*Node             `json:"nodes,omitempty"`
		NodeUIDByName map[string]string   `json:"node_uid_by_name,omitempty"`
		CordonedNodes []*Node             `json:"cordoned_nodes,omitempty"`
		TaintedNodes  map[string][]*Taint `json:"tainted_nodes,omitempty"`
	}
)

func (a *Activities) syncNodesToDB(ctx context.Context, args syncNodesToDBArgs) (*syncNodesToDBResult, error) {
	result, err := a.listNodes(ctx, listNodesArgs(args))
	if err != nil {
		return nil, fmt.Errorf("couldn't get nodes: %w", err)
	}
	nodes := result.Nodes

	if upsertErr := a.upsertNodes(ctx, nodes, args.ClusterName); upsertErr != nil {
		return nil, fmt.Errorf("couldn't upsert nodes: %w", upsertErr)
	}

	numNodesWithTaints := 0
	numCordonedNodes := 0
	for _, node := range nodes {
		if node.Unschedulable {
			numCordonedNodes++
		}

		if hasTaints(node.Taints) {
			numNodesWithTaints++
		}
	}

	pendingCRs, pollErrors, err := a.getPendingCRs(ctx, args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get pending CRs: %w", err)
	}

	pendingExtRRs, err := a.getPendingExtRRs(ctx, args.ClusterName)
	if err != nil {
		// ExtRR polling failures must not discard other successfully collected work.
		pollErrors = append(pollErrors, fmt.Sprintf("couldn't get pending ExtRRs for cluster %s: %v", args.ClusterName, err))
	}

	return &syncNodesToDBResult{
		syncNodesToDBArgs:  args,
		NumNodes:           len(nodes),
		NumNodesWithTaints: numNodesWithTaints,
		NumCordonedNodes:   numCordonedNodes,
		PendingCRs:         pendingCRs,
		PendingExtRRs:      pendingExtRRs,
		Errors:             pollErrors,
	}, nil
}

type (
	listNodesArgs struct {
		ClusterName string `json:"cluster_name"`
	}
	listNodesResult struct {
		Nodes []*Node `json:"nodes"`
	}
)

func (a *Activities) listNodes(ctx context.Context, args listNodesArgs) (*listNodesResult, error) {
	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	rawNodes, err := clientset.CoreV1().Nodes().List(ctx, metaV1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't list nodes: %w", err)
	}

	nodes := make([]*Node, 0)

	for _, node := range rawNodes.Items {
		nodes = append(nodes, a.nodeFromK8sNode(args.ClusterName, node))
	}

	return &listNodesResult{Nodes: nodes}, nil
}

type (
	listNodeDetailsArgs struct {
		ClusterName   string   `json:"cluster_name"`
		LabelKeys     []string `json:"label_keys"`
		LabelSelector string   `json:"label_selector"`
		TaintKey      string   `json:"taint_key"`
		PageSize      int64    `json:"page_size"`
	}
	listNodeDetailsResult struct {
		Nodes []*NodeDetail `json:"nodes"`
	}
)

const (
	defaultNodeListPageSize int64 = 500
	maxNodeListPageSize     int64 = 2000
	// maxNodeListResults bounds the single activity result, which must stay
	// under Temporal's 2 MB payload limit.
	maxNodeListResults = 5000
)

// normalizeNodeListPageSize exists so a caller can tune the apiserver chunk
// size but can never make one read pull arbitrarily large pages into worker
// memory, which is why values above the max are capped rather than honored.
func normalizeNodeListPageSize(pageSize int64) (int64, error) {
	switch {
	case pageSize <= 0:
		return 0, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("page size must be positive, got %d", pageSize),
			nonRetryableErrorTypeInvalidArgs,
			nil)
	case pageSize > maxNodeListPageSize:
		return maxNodeListPageSize, nil
	}
	return pageSize, nil
}

// listNodeDetails lists the tenant's nodes with the requested label
// values, which the registry sync does not mirror (only domain_label_key is
// read there). LabelKeys is projection only: it trims each node's returned
// labels and never changes which nodes return. Full label maps would pass
// Temporal's payload limit at cluster scale, so only requested keys return.
// LabelSelector filters on the API server; TaintKey filters here, because
// the server cannot select on taints. Both are optional, compose, and need
// not appear in LabelKeys. Taints and cordon state come back unfiltered so
// callers can tell their own markers from someone else's. The read is
// paginated to cap worker memory, but the result is one payload, so a
// cluster past maxNodeListResults is an error.
func (a *Activities) listNodeDetails(ctx context.Context, args listNodeDetailsArgs) (*listNodeDetailsResult, error) {
	selector, err := labels.Parse(args.LabelSelector)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("invalid label selector %q: %v", args.LabelSelector, err),
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}
	// A malformed key can never match or project anything, so reject it
	// instead of silently returning an empty read.
	for _, key := range args.LabelKeys {
		if errs := utilvalidation.IsQualifiedName(key); len(errs) > 0 {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("invalid label key %q: %s", key, strings.Join(errs, ", ")),
				nonRetryableErrorTypeInvalidArgs,
				nil)
		}
	}
	if args.TaintKey != "" {
		if errs := utilvalidation.IsQualifiedName(args.TaintKey); len(errs) > 0 {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("invalid taint key %q: %s", args.TaintKey, strings.Join(errs, ", ")),
				nonRetryableErrorTypeInvalidArgs,
				nil)
		}
	}
	pageSize, err := normalizeNodeListPageSize(args.PageSize)
	if err != nil {
		return nil, err
	}

	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	nodes := make([]*NodeDetail, 0)
	listPager := &pager.ListPager{
		PageFn: func(ctx context.Context, opts metaV1.ListOptions) (runtime.Object, error) {
			return clientset.CoreV1().Nodes().List(ctx, opts)
		},
		PageSize:       pageSize,
		PageBufferSize: 0,
	}
	listErr := listPager.EachListItem(ctx, metaV1.ListOptions{LabelSelector: selector.String()}, func(obj runtime.Object) error {
		node := obj.(*coreV1.Node)
		if args.TaintKey != "" && !nodeHasTaintKey(node, args.TaintKey) {
			return nil
		}
		// fail before materializing past the limit so an oversized cluster
		// cannot fill worker memory first
		if len(nodes) >= maxNodeListResults {
			return temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("cluster %s has more than %d nodes, over the result limit", args.ClusterName, maxNodeListResults),
				nonRetryableErrorTypeInvalidArgs,
				nil)
		}
		nodes = append(nodes, nodeDetailFromK8sNode(node, args.LabelKeys))
		return nil
	})
	if listErr != nil {
		return nil, fmt.Errorf("couldn't list nodes: %w", listErr)
	}

	return &listNodeDetailsResult{Nodes: nodes}, nil
}

func nodeHasTaintKey(node *coreV1.Node, key string) bool {
	for _, taint := range node.Spec.Taints {
		if taint.Key == key {
			return true
		}
	}
	return false
}

type (
	getNodeArgs struct {
		ClusterName string `json:"cluster_name"`
		NodeName    string `json:"node_name"`
	}
	getNodeResult struct {
		Node *Node `json:"node"`
	}
)

func (a *Activities) getNode(ctx context.Context, args getNodeArgs) (*getNodeResult, error) {
	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	rawNode, err := clientset.CoreV1().Nodes().Get(ctx, args.NodeName, metaV1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't get node %s: %w", args.NodeName, err)
	}

	return &getNodeResult{Node: a.nodeFromK8sNode(args.ClusterName, *rawNode)}, nil
}

// GetNode returns the current kubernetes node state for direct module-to-module calls.
func (a *Activities) GetNode(ctx context.Context, clusterName, nodeName string) (*Node, error) {
	result, err := a.getNode(ctx, getNodeArgs{
		ClusterName: clusterName,
		NodeName:    nodeName,
	})
	if err != nil {
		return nil, err
	}
	return result.Node, nil
}

func (a *Activities) nodeFromK8sNode(clusterName string, node coreV1.Node) *Node {
	taints := make([]*Taint, 0)
	for _, taint := range node.Spec.Taints {
		t := &Taint{
			Key:    taint.Key,
			Value:  taint.Value,
			Effect: string(taint.Effect),
		}
		if taint.TimeAdded != nil {
			t.TimeAdded = taint.TimeAdded.Time
		}
		taints = append(taints, t)
	}

	updatedAt := node.CreationTimestamp.Time
	readyStatus := ""
	for _, condition := range node.Status.Conditions {
		if condition.LastHeartbeatTime.After(updatedAt) {
			updatedAt = condition.LastHeartbeatTime.Time
		}
		if condition.Type == coreV1.NodeReady {
			readyStatus = string(condition.Status)
		}
	}

	domainLabel := ""
	if a.domainLabelKey != "" {
		domainLabel = node.Labels[a.domainLabelKey]
	}

	var internalIP netip.Addr
	for _, addr := range node.Status.Addresses {
		if addr.Type == coreV1.NodeInternalIP {
			parsed, err := netip.ParseAddr(addr.Address)
			if err == nil {
				internalIP = parsed
			}
			break
		}
	}

	return &Node{
		UID:           string(node.UID),
		Name:          node.Name,
		Cluster:       clusterName,
		ProviderID:    node.Spec.ProviderID,
		BootID:        node.Status.NodeInfo.BootID,
		ReadyStatus:   readyStatus,
		InternalIP:    internalIP,
		Taints:        taints,
		Unschedulable: node.Spec.Unschedulable,
		DomainLabel:   domainLabel,
		UpdatedAt:     updatedAt,
		Conditions:    append([]coreV1.NodeCondition(nil), node.Status.Conditions...),
	}
}

// getPendingCRs gets all pending CRs that don't have completionTime set.
// It reports invalid node fields separately so one CR cannot block discovery for the cluster.
func (a *Activities) getPendingCRs(ctx context.Context, clusterName string) ([]*CR, []string, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String()
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)

	dynamicClient, err := a.DynamicClientForContext(clusterName)
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}

	// Get all registered on_cr_created entrypoints to discover which CR types to watch
	entrypoints, err := a.store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnCRCreated)
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't get on_cr_created entrypoints: %w", err)
	}

	gvrMap := getWatchedCRTypes(entrypoints, clusterName)

	crs := make([]*CR, 0)
	var pollErrors []string

	for _, gvrPtr := range gvrMap {
		gvr := gvrPtr.GroupVersionResource
		crList, err := dynamicClient.Resource(gvr).List(ctx, metaV1.ListOptions{})
		if err != nil {
			// CRD might not exist - this is expected for clusters not using this CR type
			continue
		}

		for _, item := range crList.Items {
			// Skip CRs that already have completionTime set
			_, found, err := unstructured.NestedFieldNoCopy(item.Object, "status", "completionTime")
			if err != nil {
				// Skip malformed CRs - continue processing others
				continue
			}
			if found {
				continue
			}

			nodeNames, err := nodeNamesForWatchedCR(&item, gvrPtr)
			if err != nil {
				name := item.GetName()
				if namespace := item.GetNamespace(); namespace != "" {
					name = namespace + "/" + name
				}
				pollErrors = append(pollErrors, fmt.Sprintf("couldn't read nodes for %s %q: %v", gvr, name, err))
				continue
			}
			if len(nodeNames) == 0 {
				continue
			}
			nodeName := ""
			if len(nodeNames) == 1 {
				nodeName = nodeNames[0]
			}

			crs = append(crs, &CR{
				Name:      item.GetName(),
				Namespace: item.GetNamespace(),
				NodeName:  nodeName,
				NodeNames: nodeNames,
				UID:       string(item.GetUID()),
				GVR:       gvrPtr,
			})
		}
	}

	return crs, pollErrors, nil
}

func (a *Activities) upsertNodes(ctx context.Context, nodes []*Node, clusterName string) error {
	syncStartTime := time.Now()
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	rows := make([][]any, 0, len(nodes))

	for _, node := range nodes {
		if node.UID == "" {
			continue
		}
		var internalIP any
		if node.InternalIP.IsValid() {
			internalIP = node.InternalIP
		}
		var providerID any
		if node.ProviderID != "" {
			providerID = node.ProviderID
		}
		var bootID any
		if node.BootID != "" {
			bootID = node.BootID
		}
		var readyStatus any
		if node.ReadyStatus != "" {
			readyStatus = node.ReadyStatus
		}
		taints, err := json.Marshal(node.Taints)
		if err != nil {
			return fmt.Errorf("couldn't marshal taints for node %s: %w", node.Name, err)
		}
		rows = append(rows, []any{
			node.Name,
			node.UID,
			providerID,
			bootID,
			readyStatus,
			internalIP,
			taints,
			node.Unschedulable,
			node.DomainLabel,
		})
	}

	tx, err := a.p.Begin(ctx)
	if err != nil {
		return fmt.Errorf("couldn't begin db transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `
		CREATE TEMP TABLE kubernetes_nodes_sync (
			name text NOT NULL,
			uid text NOT NULL,
			provider_id text,
			boot_id text,
			ready_status text,
			internal_ip inet,
			taints jsonb NOT NULL,
			unschedulable boolean NOT NULL,
			domain_label text NOT NULL
		) ON COMMIT DROP
	`); err != nil {
		return fmt.Errorf("couldn't create node sync staging table: %w", err)
	}

	if len(rows) > 0 {
		if _, err := tx.CopyFrom(ctx,
			pgx.Identifier{"kubernetes_nodes_sync"},
			[]string{
				"name", "uid", "provider_id", "boot_id", "ready_status",
				"internal_ip", "taints", "unschedulable", "domain_label",
			},
			pgx.CopyFromRows(rows),
		); err != nil {
			return fmt.Errorf("couldn't copy nodes into sync staging table: %w", err)
		}
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO kubernetes_nodes (
			tenant_uuid, name, cluster_name, uid, provider_id, boot_id,
			ready_status, internal_ip, taints, unschedulable, domain_label, updated_at
		)
		SELECT
			@tenant_uuid, staged.name, @cluster, staged.uid, staged.provider_id, staged.boot_id,
			staged.ready_status, staged.internal_ip, staged.taints, staged.unschedulable,
			staged.domain_label, @sync_start_time
		FROM kubernetes_nodes_sync AS staged
		ON CONFLICT (tenant_uuid, cluster_name, uid)
		DO UPDATE SET
			name = EXCLUDED.name,
			provider_id = EXCLUDED.provider_id,
			boot_id = EXCLUDED.boot_id,
			ready_status = EXCLUDED.ready_status,
			internal_ip = EXCLUDED.internal_ip,
			taints = EXCLUDED.taints,
			unschedulable = EXCLUDED.unschedulable,
			domain_label = EXCLUDED.domain_label,
			updated_at = EXCLUDED.updated_at
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"cluster":         clusterName,
		"sync_start_time": syncStartTime,
	}); err != nil {
		return fmt.Errorf("couldn't merge staged nodes: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		DELETE FROM kubernetes_nodes AS existing
		WHERE existing.tenant_uuid = @tenant_uuid
			AND existing.cluster_name = @cluster
			AND NOT EXISTS (
				SELECT 1
				FROM kubernetes_nodes_sync AS staged
				WHERE staged.uid = existing.uid
			)
	`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster":     clusterName,
		}); err != nil {
		return fmt.Errorf("couldn't delete stale nodes: %w", err)
	}

	// Record domain presence via last_seen_at; state and metadata are operator-asserted via setDomain.
	seen := make(map[string]bool, len(nodes))
	currentDomains := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if name := node.DomainLabel; name != "" && !seen[name] {
			seen[name] = true
			currentDomains = append(currentDomains, name)
		}
	}

	if len(currentDomains) > 0 {
		if _, err := tx.Exec(ctx,
			`INSERT INTO domains (tenant_uuid, cluster_id, name, last_seen_at)
			 SELECT @tenant_uuid, @cluster_id, name, now() FROM unnest(@domains::text[]) AS t(name)
			 ON CONFLICT (tenant_uuid, cluster_id, name) DO UPDATE SET last_seen_at = now()`,
			pgx.NamedArgs{
				"tenant_uuid": tenantUUID,
				"cluster_id":  clusterName,
				"domains":     currentDomains,
			}); err != nil {
			return fmt.Errorf("couldn't upsert domains: %w", err)
		}
	}

	return tx.Commit(ctx)
}

func hasTaints(taints []*Taint) bool {
	if len(taints) == 0 {
		return false
	}

	for _, taint := range taints {
		if _, ok := taintsToIgnore[taint.Key]; !ok {
			return true
		}
	}

	return false
}

// restConfigForContext reads the kubeconfig from disk and returns a REST config for the given cluster.
func (a *Activities) restConfigForContext(clusterName string) (*rest.Config, error) {
	if err := a.validateClusterAllowed(clusterName); err != nil {
		return nil, err
	}
	rawCfg, err := a.readRawKubeConfig()
	if err != nil {
		return nil, err
	}
	restCfg, err := clientcmd.NewDefaultClientConfig(rawCfg,
		&clientcmd.ConfigOverrides{CurrentContext: clusterName}).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("couldn't get rest client config: %w", err)
	}
	return restCfg, nil
}

// ClientsetForContext reads the kubeconfig from disk and returns a clientset for the given cluster.
// Reads the file on each call so a periodically refreshed kubeconfig is always used.
func (a *Activities) ClientsetForContext(clusterName string) (kubernetes.Interface, error) {
	if err := a.validateClusterAllowed(clusterName); err != nil {
		return nil, err
	}
	if a.clientsetFactory != nil {
		return a.clientsetFactory(clusterName)
	}
	restCfg, err := a.restConfigForContext(clusterName)
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(restCfg)
}

// GetHostnamesInDomain returns all node names that share the same domain label
// value as the given hostname. The domain label key is configured via
// domain_label_key in the kubernetes module config.
func (a *Activities) GetHostnamesInDomain(ctx context.Context, clusterID, hostname string) ([]string, error) {
	if a.domainLabelKey == "" {
		return nil, temporal.NewNonRetryableApplicationError(
			"domain_label_key is not configured in [modules.kubernetes]; cannot look up domain membership",
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	clientset, err := a.ClientsetForContext(clusterID)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset for cluster %s: %w", clusterID, err)
	}

	node, err := clientset.CoreV1().Nodes().Get(ctx, hostname, metaV1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't get node %s: %w", hostname, err)
	}

	domainValue, ok := node.Labels[a.domainLabelKey]
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("node %s does not have domain label %q", hostname, a.domainLabelKey),
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	nodeList, err := clientset.CoreV1().Nodes().List(ctx, metaV1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s", a.domainLabelKey, domainValue),
	})
	if err != nil {
		return nil, fmt.Errorf("couldn't list nodes with label %s=%s: %w", a.domainLabelKey, domainValue, err)
	}

	hostnames := make([]string, 0, len(nodeList.Items))
	for _, n := range nodeList.Items {
		hostnames = append(hostnames, n.Name)
	}
	return hostnames, nil
}

// GetTopologyHierarchyCtx returns Kubernetes domain membership as a hierarchy.
// Kubernetes has no configured Rack tier, so nodes are direct Domain children.
func (a *Activities) GetTopologyHierarchyCtx(ctx context.Context) (*topo.Hierarchy, error) {
	nodes, err := a.getNodesFromDB(ctx)
	if err != nil {
		return nil, fmt.Errorf("couldn't get nodes for topology hierarchy: %w", err)
	}

	locations := make([]topo.NodeLocation, 0, len(nodes))
	for _, node := range nodes {
		locations = append(locations, topo.NodeLocation{
			NodeName:   node.Name,
			DomainName: node.DomainLabel,
		})
	}

	hierarchy, err := topo.NewHierarchy(locations)
	if err != nil {
		return nil, fmt.Errorf("couldn't build topology hierarchy: %w", err)
	}
	return hierarchy, nil
}

// DynamicClientForContext reads the kubeconfig from disk and returns a dynamic client for the given cluster.
// Reads the file on each call so a periodically refreshed kubeconfig is always used.
func (a *Activities) DynamicClientForContext(clusterName string) (dynamic.Interface, error) {
	restCfg, err := a.restConfigForContext(clusterName)
	if err != nil {
		return nil, err
	}
	dynamicClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create dynamic client: %w", err)
	}
	return dynamicClient, nil
}

type (
	listCRsArgs struct {
		ClusterName string `json:"cluster_name"`
		GVR         *GVR   `json:"gvr"`
	}
	listCRsResult struct {
		CRs []*CRDetail `json:"crs"`
	}
)

// CRDetail is a richer view of a CR for listing, including status conditions.
type CRDetail struct {
	Name           string             `json:"name"`
	NodeName       string             `json:"node_name"`
	GVR            *GVR               `json:"gvr"`
	Conditions     []metaV1.Condition `json:"conditions"`
	CompletionTime string             `json:"completion_time"`
	CreatedAt      string             `json:"created_at"`
}

func (a *Activities) listCRs(ctx context.Context, args listCRsArgs) (*listCRsResult, error) {
	if args.GVR == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"GVR is required but was nil",
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	dynamicClient, err := a.DynamicClientForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic client: %w", err)
	}

	gvr := args.GVR.GroupVersionResource
	crs := make([]*CRDetail, 0)
	// Starlark callers choose the GVR, so this can list every pod in a cluster.
	// the full objects are pretty big, so a plain List() call can use GBs of
	// memory. Paginate to cap worker memory usage.
	listPager := &pager.ListPager{
		PageFn: func(ctx context.Context, opts metaV1.ListOptions) (runtime.Object, error) {
			return dynamicClient.Resource(gvr).List(ctx, opts)
		},
		PageSize:       2000,
		PageBufferSize: 0,
	}
	listErr := listPager.EachListItem(ctx, metaV1.ListOptions{}, func(obj runtime.Object) error {
		item := obj.(*unstructured.Unstructured)

		cr := &CRDetail{
			Name: item.GetName(),
			GVR:  args.GVR,
		}

		if created := item.GetCreationTimestamp(); !created.IsZero() {
			cr.CreatedAt = created.Format(time.RFC3339)
		}

		nodeName, _, _ := unstructured.NestedString(item.Object, "spec", "nodeName")
		cr.NodeName = nodeName

		completionTime, _, _ := unstructured.NestedString(item.Object, "status", "completionTime")
		cr.CompletionTime = completionTime

		rawConditions, found, err := unstructured.NestedSlice(item.Object, "status", "conditions")
		if err != nil {
			return fmt.Errorf("couldn't read conditions for CR %s: %w", cr.Name, err)
		}
		if found {
			condJSON, err := json.Marshal(rawConditions)
			if err != nil {
				return fmt.Errorf("couldn't marshal conditions for CR %s: %w", cr.Name, err)
			}
			if err := json.Unmarshal(condJSON, &cr.Conditions); err != nil {
				return fmt.Errorf("couldn't unmarshal conditions for CR %s: %w", cr.Name, err)
			}
		}

		crs = append(crs, cr)
		return nil
	})
	if listErr != nil {
		return nil, fmt.Errorf("couldn't list CRs for %s: %w", gvr.Resource, listErr)
	}

	return &listCRsResult{CRs: crs}, nil
}

type (
	getClustersFromConfigArgs   struct{}
	getClustersFromConfigResult struct {
		Clusters []string `json:"clusters"`
	}
)

func (a *Activities) getClustersFromConfig(_ context.Context, _ getClustersFromConfigArgs) (*getClustersFromConfigResult, error) {
	rawCfg, err := a.readRawKubeConfig()
	if err != nil {
		return nil, err
	}
	clusters := make([]string, 0, len(rawCfg.Contexts))
	for name := range rawCfg.Contexts {
		clusters = append(clusters, name)
	}
	sort.Strings(clusters)
	return &getClustersFromConfigResult{Clusters: clusters}, nil
}

func (a *Activities) getNodesFromDB(ctx context.Context) ([]*Node, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	rows, err := a.p.Query(ctx, `
		SELECT name, cluster_name, COALESCE(uid, ''), COALESCE(provider_id, ''), COALESCE(boot_id, ''),
			COALESCE(ready_status, ''), internal_ip, taints, unschedulable, domain_label, updated_at
		FROM kubernetes_nodes
		WHERE tenant_uuid = @tenant_uuid
		ORDER BY cluster_name, name
	`, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("couldn't query nodes: %w", err)
	}
	defer rows.Close()

	var nodes []*Node
	for rows.Next() {
		var node Node
		if err := rows.Scan(&node.Name, &node.Cluster, &node.UID, &node.ProviderID, &node.BootID, &node.ReadyStatus, &node.InternalIP, &node.Taints, &node.Unschedulable, &node.DomainLabel, &node.UpdatedAt); err != nil {
			return nil, fmt.Errorf("couldn't scan node: %w", err)
		}
		nodes = append(nodes, &node)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating nodes: %w", err)
	}

	return nodes, nil
}

type (
	createPodArgs struct {
		ClusterName string
		Namespace   string
		NodeName    string
		Name        string
		Image       string
		Environment map[string]string
		TTL         time.Duration
		GPUCount    int64
	}
	createPodResult struct {
		PodName string
	}
)

// createPod creates a long-running pod on the specified node for subsequent exec calls.
// The pod runs "sleep <ttl>" and exits cleanly when the TTL expires.
// Idempotent: if retried, finds the existing pod by deterministic name.
func (a *Activities) createPod(ctx context.Context, args createPodArgs) (*createPodResult, error) {
	logger := activity.GetLogger(ctx)
	activityInfo := activity.GetInfo(ctx)

	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	podName := fmt.Sprintf("maestro-session-%s-%s", args.Name, activityInfo.WorkflowExecution.RunID)

	activityID := activityInfo.ActivityID

	// Check if pod already exists
	existingPod, err := clientset.CoreV1().Pods(args.Namespace).Get(ctx, podName, metaV1.GetOptions{})
	if err == nil {
		// Pod exists -- only allow if this is a Temporal retry of the same activity
		if existingPod.Annotations["maestro.nvidia.com/activity-id"] != activityID {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("session pod with name %q already exists (created by a different create_pod call)", args.Name),
				nonRetryableErrorTypeDuplicateSessionPod,
				nil)
		}
		logger.Info("Found existing session pod from activity retry", "pod_name", podName, "phase", existingPod.Status.Phase)
		if waitErr := a.waitForPodRunning(ctx, clientset, args.Namespace, podName); waitErr != nil {
			return nil, temporalutil.WrapAsNonRetryable(waitErr, "existing pod failed to reach Running state")
		}
		return &createPodResult{PodName: podName}, nil
	}
	if !k8serrors.IsNotFound(err) {
		return nil, fmt.Errorf("couldn't check for existing pod: %w", err)
	}

	env := make([]coreV1.EnvVar, 0, len(args.Environment))
	for k, v := range args.Environment {
		env = append(env, coreV1.EnvVar{Name: k, Value: v})
	}

	ttl := args.TTL
	if ttl == 0 {
		ttl = defaultPodTTL
	}
	ttlSeconds := int64(ttl.Seconds())

	container := coreV1.Container{
		Name:    defaultExecutorContainerName,
		Image:   args.Image,
		Command: []string{"/bin/sh", "-c", fmt.Sprintf("sleep %d", ttlSeconds)},
		Env:     env,
	}
	if args.GPUCount > 0 {
		container.Resources = coreV1.ResourceRequirements{
			Limits: coreV1.ResourceList{
				"nvidia.com/gpu": *resource.NewQuantity(args.GPUCount, resource.DecimalSI),
			},
		}
	}

	pod := &coreV1.Pod{
		ObjectMeta: metaV1.ObjectMeta{
			Name:      podName,
			Namespace: args.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "maestro",
				"maestro.nvidia.com/session":   args.Name,
			},
			Annotations: map[string]string{
				"maestro.nvidia.com/activity-id": activityID,
				"maestro.nvidia.com/workflow-id": activityInfo.WorkflowExecution.ID,
				"maestro.nvidia.com/run-id":      activityInfo.WorkflowExecution.RunID,
				"maestro.nvidia.com/ttl":         ttl.String(),
			},
		},
		Spec: coreV1.PodSpec{
			NodeName:      args.NodeName,
			RestartPolicy: coreV1.RestartPolicyNever,
			Containers:    []coreV1.Container{container},
			Tolerations: []coreV1.Toleration{
				{Operator: coreV1.TolerationOpExists},
			},
		},
	}

	if _, createErr := clientset.CoreV1().Pods(args.Namespace).Create(ctx, pod, metaV1.CreateOptions{}); createErr != nil {
		if k8serrors.IsInvalid(createErr) || k8serrors.IsForbidden(createErr) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("couldn't create session pod: %v", createErr),
				nonRetryableErrorTypePodCreation,
				createErr)
		}
		return nil, fmt.Errorf("couldn't create session pod: %w", createErr)
	}
	logger.Info("Created session pod", "pod_name", podName, "node", args.NodeName)

	if err := a.waitForPodRunning(ctx, clientset, args.Namespace, podName); err != nil {
		return nil, temporalutil.WrapAsNonRetryable(err, "pod failed to reach Running state")
	}

	return &createPodResult{PodName: podName}, nil
}

// waitForPodRunning blocks until the pod reaches the Running phase.
func (a *Activities) waitForPodRunning(ctx context.Context, clientset kubernetes.Interface, namespace, podName string) error {
	fieldSelector := fields.OneTermEqualSelector("metadata.name", podName).String()

	lw := &cache.ListWatch{
		ListFunc: func(options metaV1.ListOptions) (runtime.Object, error) {
			options.FieldSelector = fieldSelector
			return clientset.CoreV1().Pods(namespace).List(ctx, options)
		},
		WatchFunc: func(options metaV1.ListOptions) (watch.Interface, error) {
			options.FieldSelector = fieldSelector
			return clientset.CoreV1().Pods(namespace).Watch(ctx, options)
		},
	}

	_, err := watchtools.UntilWithSync(ctx, lw, &coreV1.Pod{}, nil, func(event watch.Event) (bool, error) {
		switch event.Type {
		case watch.Deleted:
			return false, temporal.NewNonRetryableApplicationError(
				"pod was deleted before reaching Running state",
				nonRetryableErrorTypePodNotRunning,
				nil)
		}
		pod, ok := event.Object.(*coreV1.Pod)
		if !ok {
			return false, nil
		}
		switch pod.Status.Phase {
		case coreV1.PodRunning:
			return true, nil
		case coreV1.PodFailed, coreV1.PodSucceeded:
			return false, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("pod reached terminal phase %s before Running", pod.Status.Phase),
				nonRetryableErrorTypePodNotRunning,
				nil)
		}
		return false, nil
	})
	return err
}

type (
	execInPodArgs struct {
		ClusterName string
		Namespace   string
		PodName     string
		Command     string
		Args        []string
		// Placeholders stay unresolved here so secret values never enter workflow history.
		Env       map[string]string
		Container string
		Timeout   time.Duration
		// When true, every kill this call issues (the timeout kill, the retry sweep, the
		// failure cleanup) signals only the command and spares what it spawned. A detached
		// submit needs this so the run it started keeps going.
		KeepDescendantsAlive bool
	}
	execInPodResult struct {
		ExitCode int
		Stdout   string
		Stderr   string
		// The stream was cut at the output cap; the tail is lost, not pending.
		StdoutTruncated bool
		StderrTruncated bool
	}
)

// execAttemptTag returns a unique name for one attempt's command. It is computed from
// Temporal ids alone, so a later attempt or the timeout path can compute the same name
// without storing it. It is hashed so the raw ids do not appear in process listings.
func execAttemptTag(info activity.Info) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s|%s|%d",
		info.WorkflowExecution.RunID, info.ActivityID, info.Attempt))
	return "nro-exec-" + hex.EncodeToString(sum[:8])
}

// The wrapper exports these two variables before the command starts, and every child
// inherits them. EXEC_IN_POD_TAG marks a process as belonging to this attempt. EXEC_IN_POD_PID
// holds the command's pid, so the kill can tell the command apart from its children and from
// a run the command detached. Group leadership cannot do that, because a detached run also
// leads its own group. validatePodEnv rejects caller env using these names.
const (
	execTagEnvName = "EXEC_IN_POD_TAG"
	execPidEnvName = "EXEC_IN_POD_PID"
)

// killablePodStdin builds the script the inner shell runs. The shell stores its own pid in
// EXEC_IN_POD_PID, then podEnvScript's exec replaces the shell with the command. exec keeps
// the pid, so only in the command's environment does the stored pid equal the real pid.
// Children inherit the stored value but have different pids, so the kill can pick out the
// command with that one comparison and no file in the pod. Two known limits: the kill cannot
// find a command that clears its own environment, and after the command dies the kernel can
// assign its old pid to a new process under a spared descendant.
func killablePodStdin(cmd []string, env map[string]string) string {
	return "export " + execPidEnvName + "=$$\n" + podEnvScript(cmd, env)
}

// killablePodWrapper is the exec argv. It exports the attempt tag, so the command and every
// child inherit it and a later kill can read it from /proc/<pid>/environ. The tag also sits
// in this wrapper's own command line, which covers the time before the inner shell starts.
// The wrapper then runs the stdin shell under setsid when the image has it, so the command
// gets its own process group and one group kill takes the command and its children. The
// wrapper itself must not read stdin: a shell reading a script from a pipe may read ahead
// (dash does) and consume input meant for the inner shell.
//
// setsid must stay a waited child, never "exec setsid". setsid(1) forks and exits 0 when its
// own process leads a group. As a child of the wrapper it is not a leader, so it does not
// fork. With "exec setsid" it would replace the wrapper, which does lead a group (a container
// exec always does), so it would fork, exit 0, and end the stream while the command keeps
// running.
func killablePodWrapper(tag string) []string {
	return []string{
		"/bin/sh", "-c",
		fmt.Sprintf(`export %s=%s; if command -v setsid >/dev/null 2>&1; then setsid /bin/sh -s; exit $?; fi; exec /bin/sh -s`,
			execTagEnvName, shellquote.Quote(tag)),
	}
}

// execKillerMarker appears in the command line of every kill script and of every grep the
// script runs. The kill skips processes whose command line contains it, so two kills running
// at the same time never target each other.
const execKillerMarker = "nro-exec-killer"

// killTaggedProcessesScript finds our processes by reading /proc and matching the tag in
// each process's environment or command line. It reads and writes no files in the pod. The
// script's own comments explain each step.
//
//go:embed kill_tagged_processes.sh
var killTaggedProcessesScript string

// killPodCommand builds the exec argv for the kill. All variable input is passed as
// arguments, never inserted into the script text, so the script stays one fixed, lintable
// shell program. graceSeconds is the wait between TERM and KILL, a parameter so tests do not
// wait the production ten seconds.
func killPodCommand(tags []string, keepDescendantsAlive bool, graceSeconds int) []string {
	return append([]string{
		"/bin/sh", "-c", killTaggedProcessesScript, "sh",
		strconv.FormatBool(keepDescendantsAlive), strconv.Itoa(graceSeconds), execPidEnvName,
	}, tags...)
}

// execKillGraceSeconds is how long a TERM gets before the KILL escalation.
const execKillGraceSeconds = 10

// cappedBuffer stops keeping bytes past the result payload cap at write time, so a command
// that streams gigabytes cannot grow the worker's memory before the cap applies. The flag is
// the caller's only sign the tail is gone.
type cappedBuffer struct {
	buf       bytes.Buffer
	truncated bool
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if room := defaultMaxLogBytes - b.buf.Len(); room < len(p) {
		b.truncated = true
		if room > 0 {
			b.buf.Write(p[:room])
		}
		return len(p), nil
	}
	return b.buf.Write(p)
}

// expiredUserDeadline says the user timeout fired. After expiry, any stream error counts as
// the timeout (the transport hides the real cause behind i/o timeouts); the clock check only
// keeps the activity's own StartToClose deadline from being mislabelled a user timeout.
func expiredUserDeadline(ctx context.Context, err error, userDeadline time.Time) bool {
	if userDeadline.IsZero() || time.Now().Before(userDeadline) {
		return false
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded)
}

// killPodExec runs the kill script with one short exec in the container. It is best effort:
// if the pod is gone, nothing is running, so that counts as success. If the script ran and a
// target survived, the script exits non-zero and the failure is logged. The heartbeat covers
// the kill's one minute budget, which can otherwise exceed the heartbeat timeout when the
// kill runs right after a lost stream.
func (a *Activities) killPodExec(ctx context.Context, restCfg *rest.Config, clientset kubernetes.Interface, args execInPodArgs, tags []string) {
	activity.RecordHeartbeat(ctx, fmt.Sprintf("killing %d exec tag(s) in %s", len(tags), args.PodName))
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	req := clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(args.PodName).
		Namespace(args.Namespace).
		SubResource("exec").
		VersionedParams(&coreV1.PodExecOptions{
			Container: args.Container,
			Command:   killPodCommand(tags, args.KeepDescendantsAlive, execKillGraceSeconds),
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)

	executor, err := remotecommand.NewSPDYExecutor(restCfg, "POST", req.URL())
	var stderr bytes.Buffer
	if err == nil {
		var stdout bytes.Buffer
		err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr})
	}
	// A pod that refuses the exec runs nothing, so there is nothing to report.
	if err != nil && !commandNeverStarted(err) {
		activity.GetLogger(ctx).Warn("kill in pod failed; could not confirm the command stopped",
			"pod", args.PodName, "stderr", truncateFailureReason(stderr.String()), "error", err)
	}
}

// maxSweptPriorAttempts caps how many earlier attempts one sweep names. The tags travel in
// the exec URL, and the default retry policy allows hundreds of attempts. A command older
// than this many attempts already survived that many sweeps, so the kill path is broken and
// one more tag would not help.
const maxSweptPriorAttempts = 16

// killPriorAttempts kills commands that earlier attempts may have left running. A command
// keeps running after its stream is lost, and only its own attempt would have killed it. The
// recent attempts' tags are recomputed from Temporal state and sent in one exec. An attempt
// that never started a command matches nothing, which is fine.
func (a *Activities) killPriorAttempts(ctx context.Context, restCfg *rest.Config, clientset kubernetes.Interface, args execInPodArgs, info activity.Info) {
	first := int32(1)
	if info.Attempt-first > maxSweptPriorAttempts {
		first = info.Attempt - maxSweptPriorAttempts
	}
	tags := make([]string, 0, info.Attempt-first)
	for attempt := first; attempt < info.Attempt; attempt++ {
		prior := info
		prior.Attempt = attempt
		tags = append(tags, execAttemptTag(prior))
	}
	if len(tags) == 0 {
		return
	}
	a.killPodExec(ctx, restCfg, clientset, args, tags)
}

// commandNeverStarted reports that the exec failed before the connection upgraded, so no
// command ran in the pod and there is nothing to kill. The SPDY round tripper returns a
// refused upgrade as a plain "unable to upgrade connection" error with no error type to
// check, so the string match is the only test available. Upstream's own IsHTTPSProxyError
// does the same.
func commandNeverStarted(err error) bool {
	var status *k8serrors.StatusError
	return errors.As(err, &status) ||
		strings.Contains(err.Error(), "unable to upgrade connection")
}

// execInPod runs a command inside an existing running pod using the Kubernetes exec API.
// Supports a user-specified timeout and sends heartbeats to Temporal for long-running commands.
func (a *Activities) execInPod(ctx context.Context, args execInPodArgs) (*execInPodResult, error) {
	activityInfo := activity.GetInfo(ctx)

	env, err := secrets.ResolveEnvironment(ctx, args.Env, secrets.Get)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"secret not authorized or loaded",
			nonRetryableErrorTypeExecSecretNotFound,
			err)
	}
	if vErr := validatePodEnv(env); vErr != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			vErr.Error(),
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	if args.Container == "" {
		args.Container = defaultExecutorContainerName
	}

	// The kill must outlive the deadline that triggers it, so it runs on the pre-timeout context.
	killCtx := context.WithoutCancel(ctx)

	restCfg, err := a.restConfigForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get rest config: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	// Check if user timeout has expired across retries
	if args.Timeout > 0 && time.Since(activityInfo.ScheduledTime) > args.Timeout {
		// Best effort: an earlier attempt's command may still run, and no later attempt comes.
		a.killPriorAttempts(killCtx, restCfg, clientset, args, activityInfo)
		return nil, temporal.NewNonRetryableApplicationError(
			"user timeout expired",
			nonRetryableErrorTypeUserTimeout,
			fmt.Errorf("exec timed out after %v", args.Timeout))
	}

	// Apply remaining user timeout as context deadline. The deadline is kept so the error path
	// can tell the user timeout from the activity's own StartToClose deadline.
	var userDeadline time.Time
	if args.Timeout > 0 {
		remaining := args.Timeout - time.Since(activityInfo.ScheduledTime)
		if remaining > 0 {
			userDeadline = time.Now().Add(remaining)
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, userDeadline)
			defer cancel()
		}
	}

	// A retry means the previous attempt lost its stream, not that its command stopped. An old
	// copy never survives into a retry.
	a.killPriorAttempts(killCtx, restCfg, clientset, args, activityInfo)

	// Validate timeout against the pod's remaining lifetime (first attempt only)
	if args.Timeout > 0 && activityInfo.Attempt == 1 {
		pod, podErr := clientset.CoreV1().Pods(args.Namespace).Get(ctx, args.PodName, metaV1.GetOptions{})
		if podErr == nil {
			if ttlStr, ok := pod.Annotations["maestro.nvidia.com/ttl"]; ok {
				if podTTL, parseErr := time.ParseDuration(ttlStr); parseErr == nil {
					remaining := time.Until(pod.CreationTimestamp.Add(podTTL))
					if args.Timeout > remaining {
						return nil, temporal.NewNonRetryableApplicationError(
							fmt.Sprintf("timeout %v exceeds pod's remaining lifetime of %v", args.Timeout, remaining.Round(time.Second)),
							nonRetryableErrorTypeExecExceedsPodLifetime,
							nil)
					}
				}
			}
		}
	}

	// The wrapper tags the command so the deadline and every retry can kill a copy left
	// running after a lost stream. The env exports and the command travel on stdin, so secret
	// values stay out of the exec URL.
	tag := execAttemptTag(activityInfo)
	stdin := strings.NewReader(killablePodStdin(podShellCommand(args.Command, args.Args), env))
	cmd := killablePodWrapper(tag)

	req := clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(args.PodName).
		Namespace(args.Namespace).
		SubResource("exec").
		VersionedParams(&coreV1.PodExecOptions{
			Container: args.Container,
			Command:   cmd,
			Stdin:     true,
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)

	executor, err := remotecommand.NewSPDYExecutor(restCfg, "POST", req.URL())
	if err != nil {
		return nil, fmt.Errorf("couldn't create SPDY executor: %w", err)
	}

	// Heartbeat while the exec is running to prevent Temporal heartbeat timeout
	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()
	go func() {
		ticker := time.NewTicker(1 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				activity.RecordHeartbeat(ctx, fmt.Sprintf("exec in %s: %s", args.PodName, args.Command))
			case <-heartbeatCtx.Done():
				return
			}
		}
	}()

	var stdout, stderr cappedBuffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: &stdout, Stderr: &stderr})

	result := &execInPodResult{
		Stdout: stdout.buf.String(), StdoutTruncated: stdout.truncated,
		Stderr: stderr.buf.String(), StderrTruncated: stderr.truncated,
	}

	if err != nil {
		var codeErr executil.CodeExitError
		switch {
		case errors.As(err, &codeErr):
			// A real exit code always wins over a deadline that raced the command's end.
			result.ExitCode = codeErr.Code
			return result, nil
		case expiredUserDeadline(ctx, err, userDeadline):
			if !commandNeverStarted(err) {
				a.killPodExec(killCtx, restCfg, clientset, args, []string{tag})
			}
			if result.Stdout != "" || result.Stderr != "" {
				// The output goes to the log, not the error. ssh.bash's timeout error carries
				// no output, and error text lands in workflow history, which is kept.
				activity.GetLogger(ctx).Warn("exec output at user timeout",
					"pod", args.PodName,
					"stdout", truncateFailureReason(result.Stdout),
					"stderr", truncateFailureReason(result.Stderr))
			}
			return nil, temporal.NewNonRetryableApplicationError(
				"user timeout expired during exec",
				nonRetryableErrorTypeUserTimeout,
				fmt.Errorf("exec timed out after %v", args.Timeout))
		}
		// Any other failed stream may be terminal (bounded attempts, cancellation), so nothing
		// may outlive this attempt on trust that a retry will sweep it — unless the stream
		// never upgraded, in which case no command ran and there is nothing to kill.
		if !commandNeverStarted(err) {
			a.killPodExec(killCtx, restCfg, clientset, args, []string{tag})
		}
		return nil, fmt.Errorf("exec failed: %w", err)
	}

	return result, nil
}

type (
	deletePodArgs struct {
		ClusterName     string `json:"cluster_name"`
		Namespace       string `json:"namespace"`
		PodName         string `json:"pod_name"`
		WaitForDeletion bool   `json:"wait_for_deletion"`
	}
	deletePodResult struct{}
)

// deletePod deletes a pod by name. No-op if the pod doesn't exist.
// When WaitForDeletion is true, blocks until the pod is fully gone.
func (a *Activities) deletePod(ctx context.Context, args deletePodArgs) (*deletePodResult, error) {
	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	gracePeriod := int64(0)
	if err := clientset.CoreV1().Pods(args.Namespace).Delete(ctx, args.PodName, metaV1.DeleteOptions{
		GracePeriodSeconds: &gracePeriod,
	}); err != nil {
		if k8serrors.IsNotFound(err) {
			return &deletePodResult{}, nil
		}
		return nil, fmt.Errorf("couldn't delete pod %s: %w", args.PodName, err)
	}

	if args.WaitForDeletion {
		if err := a.waitForPodDeleted(ctx, clientset, args.Namespace, args.PodName); err != nil {
			return nil, fmt.Errorf("error waiting for pod %s deletion: %w", args.PodName, err)
		}
	}

	return &deletePodResult{}, nil
}

// waitForPodDeleted blocks until the pod no longer exists.
func (a *Activities) waitForPodDeleted(ctx context.Context, clientset kubernetes.Interface, namespace, podName string) error {
	fieldSelector := fields.OneTermEqualSelector("metadata.name", podName).String()

	lw := &cache.ListWatch{
		ListFunc: func(options metaV1.ListOptions) (runtime.Object, error) {
			options.FieldSelector = fieldSelector
			return clientset.CoreV1().Pods(namespace).List(ctx, options)
		},
		WatchFunc: func(options metaV1.ListOptions) (watch.Interface, error) {
			options.FieldSelector = fieldSelector
			return clientset.CoreV1().Pods(namespace).Watch(ctx, options)
		},
	}

	_, err := watchtools.UntilWithSync(ctx, lw, &coreV1.Pod{}, func(store cache.Store) (bool, error) {
		// If the store is empty, the pod is already gone
		return len(store.List()) == 0, nil
	}, func(event watch.Event) (bool, error) {
		return event.Type == watch.Deleted, nil
	})
	return err
}

type (
	listNodePodsArgs struct {
		ClusterName string `json:"cluster_name"`
		Namespace   string `json:"namespace"`
		NodeName    string `json:"node_name"`
	}
	listNodePodsResult struct {
		Pods []coreV1.Pod `json:"pods"`
	}
)

// listNodePods lists all Remediation Orchestrator session pods scheduled on a specific node.
func (a *Activities) listNodePods(ctx context.Context, args listNodePodsArgs) (*listNodePodsResult, error) {
	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	podList, err := clientset.CoreV1().Pods(args.Namespace).List(ctx, metaV1.ListOptions{
		LabelSelector: "app.kubernetes.io/managed-by=maestro",
		FieldSelector: "spec.nodeName=" + args.NodeName,
	})
	if err != nil {
		return nil, fmt.Errorf("couldn't list pods on node %s: %w", args.NodeName, err)
	}

	return &listNodePodsResult{Pods: podList.Items}, nil
}

type (
	listPodsArgs struct {
		ClusterName   string `json:"cluster_name"`
		Namespace     string `json:"namespace"`
		LabelSelector string `json:"label_selector"`
		NodeName      string `json:"node_name"`
		Limit         int    `json:"limit"`
	}
	listPodsResult struct {
		Pods []*PodDetail `json:"pods"`
	}
)

// errListPodsLimitReached stops the pager once the caller's limit is hit. It
// never leaves listPods.
var errListPodsLimitReached = errors.New("list_pods limit reached")

// listPodsMaxPageSize caps how many pods one API request may return.
const listPodsMaxPageSize = 2000

// listPods lists pods in a namespace, optionally filtered by a label
// selector and a node name. The namespace must be set because an empty one
// means the whole cluster in client-go. The limit must be positive and caps
// how many pods are returned. The list is paginated and projected to PodDetail to cap
// worker memory and activity payload size.
func (a *Activities) listPods(ctx context.Context, args listPodsArgs) (*listPodsResult, error) {
	if args.Namespace == "" {
		return nil, temporal.NewNonRetryableApplicationError(
			"namespace must not be empty",
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}
	if args.Limit <= 0 {
		return nil, temporal.NewNonRetryableApplicationError(
			"limit must be positive",
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}
	selector, err := labels.Parse(args.LabelSelector)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("invalid label selector %q: %v", args.LabelSelector, err),
			nonRetryableErrorTypeInvalidArgs,
			nil)
	}

	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	listOpts := metaV1.ListOptions{LabelSelector: selector.String()}
	if args.NodeName != "" {
		listOpts.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", args.NodeName).String()
	}

	pageSize := int64(listPodsMaxPageSize)
	if int64(args.Limit) < pageSize {
		pageSize = int64(args.Limit)
	}

	pods := make([]*PodDetail, 0)
	listPager := &pager.ListPager{
		PageFn: func(ctx context.Context, opts metaV1.ListOptions) (runtime.Object, error) {
			return clientset.CoreV1().Pods(args.Namespace).List(ctx, opts)
		},
		PageSize:       pageSize,
		PageBufferSize: 0,
	}
	listErr := listPager.EachListItem(ctx, listOpts, func(obj runtime.Object) error {
		pods = append(pods, podDetailFromPod(obj.(*coreV1.Pod)))
		if len(pods) >= args.Limit {
			return errListPodsLimitReached
		}
		return nil
	})
	if listErr != nil && !errors.Is(listErr, errListPodsLimitReached) {
		return nil, fmt.Errorf("couldn't list pods: %w", listErr)
	}

	return &listPodsResult{Pods: pods}, nil
}

type (
	getSessionPodArgs struct {
		ClusterName string `json:"cluster_name"`
		Namespace   string `json:"namespace"`
		PodName     string `json:"pod_name"`
	}
	getSessionPodResult struct {
		Pod coreV1.Pod `json:"pod"`
	}
)

// getSessionPod fetches details about a single session pod.
func (a *Activities) getSessionPod(ctx context.Context, args getSessionPodArgs) (*getSessionPodResult, error) {
	clientset, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get clientset: %w", err)
	}

	p, err := clientset.CoreV1().Pods(args.Namespace).Get(ctx, args.PodName, metaV1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't get pod %s: %w", args.PodName, err)
	}

	return &getSessionPodResult{Pod: *p}, nil
}

// getWatchedCRTypes extracts unique GVRs from on_cr_created entrypoints for a specific cluster.
// Returns a map of GVR key (group/version/resource) to GVR pointer for deduplication.
func getWatchedCRTypes(entrypoints []*scriptrt.Entrypoint, clusterName string) map[string]*GVR {
	gvrMap := make(map[string]*GVR)

	for _, e := range entrypoints {
		opts, err := scriptrt.GetEntrypointOpt[onCRCreatedOpts](e, "opts")
		if err != nil {
			continue // Skip entrypoints with invalid opts
		}

		if opts.ClusterName != clusterName {
			continue
		}

		if opts.GVR == nil {
			continue // Skip entrypoints without GVR
		}

		key := fmt.Sprintf("%s/%s/%s", opts.GVR.Group, opts.GVR.Version, opts.GVR.Resource)
		if _, exists := gvrMap[key]; !exists {
			gvrMap[key] = opts.GVR
		}
	}

	return gvrMap
}
