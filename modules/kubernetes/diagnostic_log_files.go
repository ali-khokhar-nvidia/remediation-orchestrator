// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"go.temporal.io/sdk/temporal"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type podLogFileSource struct{ activities *Activities }

type podLogFileReader struct {
	body      io.ReadCloser
	remaining int64
	limited   bool
}

// FileSourceSpecs keeps diagnostic contents inside File-consuming activities rather than recorded workflow results.
func (m *Module) FileSourceSpecs() []scriptrt.FileSourceSpec {
	return []scriptrt.FileSourceSpec{
		{Name: podLogFileSourceName, Source: &podLogFileSource{activities: m.acts}},
		{Name: resourceExportFileSourceName, Source: &resourceExportFileSource{activities: m.acts}},
	}
}

func validatePodLogIdentity(ref podLogFileRef, pod *corev1.Pod) error {
	if string(pod.UID) != ref.PodUID {
		return temporal.NewNonRetryableApplicationError("pod was replaced after log reference creation", "KubernetesStaleLogFile", nil)
	}
	id, err := podLogContainerID(pod, ref.Args.Container, ref.Args.Previous)
	if err != nil {
		return err
	}
	if id != ref.ContainerID {
		return temporal.NewNonRetryableApplicationError("container instance changed after log reference creation", "KubernetesStaleLogFile", nil)
	}
	return nil
}

func (s *podLogFileSource) OpenFile(ctx context.Context, _ string, internalID string) (io.ReadCloser, error) {
	var ref podLogFileRef
	if err := json.Unmarshal([]byte(internalID), &ref); err != nil {
		return nil, invalidDiagnosticArgs("invalid pod log file reference")
	}
	if ref.PodUID == "" || ref.ContainerID == "" {
		return nil, invalidDiagnosticArgs("pod and container identities are required in log reference")
	}
	options, err := podLogOptions(ref.Args)
	if err != nil {
		return nil, err
	}
	if s.activities == nil {
		return nil, fmt.Errorf("Kubernetes log source is not configured")
	}
	client, err := s.activities.ClientsetForContext(ref.Args.ClusterName)
	if err != nil {
		return nil, fmt.Errorf("couldn't get Kubernetes client: %w", err)
	}
	pods := client.CoreV1().Pods(ref.Args.Namespace)
	pod, err := pods.Get(ctx, ref.Args.PodName, metav1.GetOptions{})
	if err != nil {
		return nil, wrapDiagnosticReadError(err, "couldn't inspect pod before opening logs")
	}
	if identityErr := validatePodLogIdentity(ref, pod); identityErr != nil {
		return nil, identityErr
	}
	body, err := pods.GetLogs(ref.Args.PodName, options).Stream(ctx)
	if err != nil {
		return nil, wrapDiagnosticReadError(err, "couldn't open pod log stream")
	}
	// A second identity check rejects an observed replacement during the two separate Kubernetes reads.
	after, err := pods.Get(ctx, ref.Args.PodName, metav1.GetOptions{})
	if err != nil {
		body.Close()
		return nil, wrapDiagnosticReadError(err, "couldn't confirm pod log identity")
	}
	if identityErr := validatePodLogIdentity(ref, after); identityErr != nil {
		body.Close()
		return nil, identityErr
	}
	return &podLogFileReader{body: body, remaining: ref.Args.MaxBytes, limited: ref.Args.MaxBytes > 0}, nil
}

func (r *podLogFileReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if !r.limited {
		n, err := r.body.Read(p)
		return n, podLogStreamError(err)
	}
	if r.remaining == 0 {
		var probe [1]byte
		n, err := r.body.Read(probe[:])
		if n > 0 {
			return 0, temporal.NewNonRetryableApplicationError("pod log artifact exceeds max_bytes; narrow since_time or tail_lines", "KubernetesLogFileTooLarge", nil)
		}
		return 0, podLogStreamError(err)
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.body.Read(p)
	r.remaining -= int64(n)
	return n, podLogStreamError(err)
}

func (r *podLogFileReader) Close() error { return r.body.Close() }

// File uploaders can treat io.ReadFull's ErrUnexpectedEOF as a normal final chunk;
// wrapping transport errors keeps an interrupted HTTP body distinguishable from that case.
func podLogStreamError(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	return fmt.Errorf("reading pod log stream: %w", err)
}
