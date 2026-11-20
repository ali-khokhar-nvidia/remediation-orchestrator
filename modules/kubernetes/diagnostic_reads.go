// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const podLogFileSourceName = "kubernetes-pod-logs"

type readPodLogsArgs struct {
	ClusterName string
	Namespace   string
	PodName     string
	Container   string
	Previous    bool
	SinceTime   string
	TailLines   int64
	MaxBytes    int64
	Timestamps  bool
}

type podLogFileRef struct {
	Args        readPodLogsArgs `json:"args"`
	PodUID      string          `json:"pod_uid"`
	ContainerID string          `json:"container_id"`
}

func invalidDiagnosticArgs(message string) error {
	return temporal.NewNonRetryableApplicationError(message, nonRetryableErrorTypeInvalidArgs, nil)
}

func wrapDiagnosticReadError(err error, format string, args ...any) error {
	message := fmt.Sprintf(format, args...)
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		code := status.Status().Code
		if code >= 400 && code < 500 && code != 408 && code != 429 {
			return temporal.NewNonRetryableApplicationError(message+": "+err.Error(), "KubernetesDiagnosticReadError", err)
		}
	}
	return fmt.Errorf("%s: %w", message, err)
}

func podLogOptions(args readPodLogsArgs) (*corev1.PodLogOptions, error) {
	if args.ClusterName == "" {
		return nil, invalidDiagnosticArgs("cluster context is required")
	}
	if len(validation.IsDNS1123Label(args.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(args.PodName)) != 0 || len(validation.IsDNS1123Label(args.Container)) != 0 {
		return nil, invalidDiagnosticArgs("valid namespace, pod name and explicit container are required")
	}
	if args.MaxBytes < 0 || args.TailLines < 0 {
		return nil, invalidDiagnosticArgs("max_bytes and tail_lines must be nonnegative")
	}
	options := &corev1.PodLogOptions{Container: args.Container, Previous: args.Previous, Timestamps: args.Timestamps}
	// Kubernetes permits short responses for LimitBytes; only the consuming reader
	// can enforce the caller's bound without accepting server-truncated logs.
	if args.TailLines > 0 {
		options.TailLines = &args.TailLines
	}
	if args.SinceTime != "" {
		since, err := time.Parse(time.RFC3339Nano, args.SinceTime)
		if err != nil {
			return nil, invalidDiagnosticArgs("since_time must be RFC3339: " + err.Error())
		}
		options.SinceTime = &metav1.Time{Time: since}
	}
	return options, nil
}

func podLogContainerID(pod *corev1.Pod, container string, previous bool) (string, error) {
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses, pod.Status.EphemeralContainerStatuses} {
		for _, status := range statuses {
			if status.Name != container {
				continue
			}
			var id string
			// Match kubelet's state-based log selection so restart transitions do not
			// attribute the last terminated instance's logs to a newly created container.
			switch {
			case previous:
				if status.LastTerminationState.Terminated == nil {
					return "", invalidDiagnosticArgs("previous container instance is unavailable")
				}
				id = status.LastTerminationState.Terminated.ContainerID
			case status.State.Running != nil:
				id = status.ContainerID
			case status.State.Terminated != nil && status.State.Terminated.ContainerID != "":
				id = status.State.Terminated.ContainerID
			case status.LastTerminationState.Terminated != nil:
				id = status.LastTerminationState.Terminated.ContainerID
			}
			if id == "" {
				return "", invalidDiagnosticArgs("container instance ID is unavailable")
			}
			return id, nil
		}
	}
	return "", invalidDiagnosticArgs("container status is unavailable")
}

func (a *Activities) preparePodLogs(ctx context.Context, args readPodLogsArgs) (*scriptrt.File, error) {
	if _, err := podLogOptions(args); err != nil {
		return nil, err
	}
	client, err := a.ClientsetForContext(args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get Kubernetes client: %w", err)
	}
	pod, err := client.CoreV1().Pods(args.Namespace).Get(ctx, args.PodName, metav1.GetOptions{})
	if err != nil {
		return nil, wrapDiagnosticReadError(err, "couldn't inspect pod for log reference")
	}
	if pod.UID == "" {
		return nil, invalidDiagnosticArgs("pod UID is unavailable")
	}
	id, err := podLogContainerID(pod, args.Container, args.Previous)
	if err != nil {
		return nil, err
	}
	ref, err := json.Marshal(podLogFileRef{Args: args, PodUID: string(pod.UID), ContainerID: id})
	if err != nil {
		return nil, fmt.Errorf("couldn't encode log reference: %w", err)
	}
	instance := "current"
	if args.Previous {
		instance = "previous"
	}
	// Upload consumers commonly key objects by File.Name; identity and filters must distinguish captures.
	fingerprint := sha256.Sum256(ref)
	name := fmt.Sprintf("%.48s-%.80s-%.48s-%s-%x.txt", args.Namespace, args.PodName, args.Container, instance, fingerprint[:12])
	return scriptrt.NewFile(name, podLogFileSourceName, string(ref)), nil
}

func (m *Module) addDiagnosticReadFunctions(members scriptrt.StarDict) {
	m.addDiagnosticExportFunctions(members)
	members["get_pod_logs"] = scriptrt.MakeStarFn(
		"Prepare a lazy File for current or previous container logs. Example: f = kubernetes.get_pod_logs(kubernetes.tenant_pod_handle(\"default\", \"worker-pod\"), \"worker\"); key = objectstore.upload_file(f, \"diagnostics/run-unique-id\"). Only reference metadata enters history; bytes stream when a File consumer opens it. Requires get on pods and pods/log. No content redaction. The observed Pod/container identity is checked at open time; retained logs can still grow or rotate. Upload promptly for a durable snapshot and use a distinct workflow/collection destination prefix for each snapshot.",
		[]scriptrt.Param{
			{Name: "pod", Doc: "PodHandle selecting the pod."},
			{Name: "container", Doc: "Explicit regular, init or ephemeral container name."},
			{Name: "previous", Doc: "Select the previous terminated container instance; default false.", Optional: true, Default: false},
			{Name: "since_time", Doc: "RFC3339 lower time bound; empty selects all retained history within the other filters.", Optional: true, Default: ""},
			{Name: "tail_lines", Doc: "Positive line limit; zero leaves the line count unbounded.", Optional: true, Default: int64(0)},
			{Name: "max_bytes", Doc: "Optional byte limit; zero (the default) adds no byte limit. A positive value fails the consumer read if exceeded instead of silently truncating.", Optional: true, Default: int64(0)},
			{Name: "timestamps", Doc: "Include Kubernetes log timestamps; default true.", Optional: true, Default: true},
		},
		[]scriptrt.Return{{Name: "file", Doc: "File with unknown size until consumed. Pass to objectstore.upload_file or a File-based attachment API; no log text is returned to Starlark. Native retention and explicit time/line filters can omit history."}},
		func(ctx workflow.Context, pod *PodHandle, container string, previous bool, sinceTime string, tailLines, maxBytes int64, timestamps bool) (*scriptrt.File, error) {
			if pod == nil {
				return nil, invalidDiagnosticArgs("pod is required")
			}
			if err := m.config.validateClusterAllowedInWorkflow(ctx, pod.Cluster); err != nil {
				return nil, err
			}
			return m.preparePodLogsFn(ctx, readPodLogsArgs{ClusterName: pod.Cluster, Namespace: pod.Namespace, PodName: pod.PodName, Container: container, Previous: previous, SinceTime: sinceTime, TailLines: tailLines, MaxBytes: maxBytes, Timestamps: timestamps}).Get(ctx)
		},
	)
}
