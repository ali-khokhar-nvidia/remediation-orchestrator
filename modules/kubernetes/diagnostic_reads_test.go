// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/temporal"
	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func diagnosticLogPodJSON() string {
	return `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"worker-pod","namespace":"default","uid":"pod-instance"},"status":{"containerStatuses":[{"name":"worker","containerID":"containerd://current","state":{"running":{}},"lastState":{"terminated":{"containerID":"containerd://previous"}}}],"initContainerStatuses":[{"name":"init-worker","containerID":"containerd://init","state":{"terminated":{"containerID":"containerd://init"}}}],"ephemeralContainerStatuses":[{"name":"debug-worker","containerID":"containerd://debug","state":{"running":{}}}]}}`
}

func TestDiagnosticLogContainerSelection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, want string
		state      corev1.ContainerState
		last       string
		previous   bool
	}{
		{name: "running", state: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, last: "old", want: "new"},
		{name: "terminated", state: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: "terminated"}}, last: "old", want: "terminated"},
		{name: "waiting after restart", state: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}, last: "old", want: "old"},
		{name: "terminated without new instance", state: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}, last: "old", want: "old"},
		{name: "previous", state: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, last: "old", previous: true, want: "old"},
		{name: "waiting without prior instance", state: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}},
		{name: "unidentified state"},
		{name: "previous unavailable", state: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, previous: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := corev1.ContainerStatus{Name: "worker", ContainerID: "new", State: tc.state}
			if tc.last != "" {
				status.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{ContainerID: tc.last}
			}
			pod := &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{status}}}
			id, err := podLogContainerID(pod, "worker", tc.previous)
			if tc.want == "" {
				if err == nil {
					t.Fatal("unidentified log instance must fail")
				}
			} else if err != nil || id != tc.want {
				t.Fatalf("selected %q, want %q: %v", id, tc.want, err)
			}
		})
	}
}

func TestDiagnosticLogFileStreamsOnlyWhenConsumed(t *testing.T) {
	t.Parallel()
	for _, container := range []string{"worker", "init-worker", "debug-worker"} {
		t.Run(container, func(t *testing.T) {
			var logRequests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Errorf("unexpected method %s", r.Method)
				}
				switch r.URL.Path {
				case "/api/v1/namespaces/default/pods/worker-pod":
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, diagnosticLogPodJSON())
				case "/api/v1/namespaces/default/pods/worker-pod/log":
					logRequests.Add(1)
					if r.URL.Query().Get("container") != container {
						t.Errorf("container query %v", r.URL.Query())
					}
					fmt.Fprint(w, "private-log-marker")
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			acts := &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL), allowedClusterNames: newAllowedClusterNames([]string{"test"})}
			file, err := acts.preparePodLogs(context.Background(), readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: container, MaxBytes: 100})
			if err != nil {
				t.Fatal(err)
			}
			payload, err := json.Marshal(file)
			if err != nil {
				t.Fatal(err)
			}
			if logRequests.Load() != 0 || strings.Contains(string(payload), "private-log-marker") || file.Size != 0 {
				t.Fatalf("preparation must only return metadata: %s", payload)
			}
			registry := scriptrt.NewFileSourceRegistry()
			mod := &Module{acts: acts}
			for _, source := range mod.FileSourceSpecs() {
				registry.Register(source.Name, source.Source)
			}
			reader, err := file.Open(scriptrt.WithFileSourceRegistry(context.Background(), registry))
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			content, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}
			if string(content) != "private-log-marker" || logRequests.Load() != 1 {
				t.Fatalf("streamed content %q; requests %d", content, logRequests.Load())
			}
		})
	}
}

func TestDiagnosticLogFileByteBoundsAndOptions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		oversize   bool
	}{
		{"below limit", "abc", false}, {"exact limit", "abcd", false}, {"over limit", "abcde-more", true}, {"raw bytes preserved", string([]byte{'a', 255}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/log") {
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, diagnosticLogPodJSON())
					return
				}
				q := r.URL.Query()
				if q.Has("limitBytes") {
					t.Error("server byte limit can silently truncate selected logs")
				}
				for key, want := range map[string]string{"container": "worker", "previous": "true", "timestamps": "true", "sinceTime": "2026-01-01T00:00:00Z", "tailLines": "20"} {
					if q.Get(key) != want {
						t.Errorf("%s=%q, want %q", key, q.Get(key), want)
					}
				}
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			acts := &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}
			file, err := acts.preparePodLogs(context.Background(), readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: "worker", Previous: true, SinceTime: "2026-01-01T00:00:00Z", TailLines: 20, MaxBytes: 4, Timestamps: true})
			if err != nil {
				t.Fatal(err)
			}
			reader, err := (&podLogFileSource{activities: acts}).OpenFile(context.Background(), file.Name, file.FileSourceInternalID)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			content, readErr := io.ReadAll(reader)
			if tc.oversize {
				var app *temporal.ApplicationError
				if !errors.As(readErr, &app) || !app.NonRetryable() || app.Type() != "KubernetesLogFileTooLarge" || len(content) > 4 {
					t.Fatalf("oversized stream must fail: content %q error %v", content, readErr)
				}
			} else if readErr != nil || string(content) != tc.body {
				t.Fatalf("stream content %q error %v", content, readErr)
			}
		})
	}
}

func TestDiagnosticLogFileWithoutByteCeiling(t *testing.T) {
	t.Parallel()
	const size = 65 * 1024 * 1024
	chunk := strings.Repeat("x", 32*1024)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/log") {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, diagnosticLogPodJSON())
			return
		}
		if r.URL.Query().Has("limitBytes") {
			t.Error("unbounded log request included limitBytes")
		}
		for sent := 0; sent < size; sent += len(chunk) {
			if _, err := io.WriteString(w, chunk); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	defer server.Close()
	acts := &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}
	file, err := acts.preparePodLogs(context.Background(), readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := (&podLogFileSource{activities: acts}).OpenFile(context.Background(), file.Name, file.FileSourceInternalID)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	n, err := io.Copy(io.Discard, reader)
	if err != nil || n != size {
		t.Fatalf("streamed %d bytes, want %d: %v", n, size, err)
	}
}

func TestDiagnosticPodLogByteOptions(t *testing.T) {
	t.Parallel()
	for _, maxBytes := range []int64{0, 65 * 1024 * 1024, math.MaxInt64} {
		t.Run(fmt.Sprint(maxBytes), func(t *testing.T) {
			options, err := podLogOptions(readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: "worker", MaxBytes: maxBytes})
			if err != nil {
				t.Fatal(err)
			}
			if options.LimitBytes != nil {
				t.Errorf("unexpected API byte limit %d", *options.LimitBytes)
			}
		})
	}
}

func TestDiagnosticPodLogValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		update func(*readPodLogsArgs)
	}{
		{"cluster required", func(a *readPodLogsArgs) { a.ClusterName = "" }},
		{"container required", func(a *readPodLogsArgs) { a.Container = "" }},
		{"namespace required", func(a *readPodLogsArgs) { a.Namespace = "" }},
		{"invalid pod", func(a *readPodLogsArgs) { a.PodName = "../pod" }},
		{"negative bytes", func(a *readPodLogsArgs) { a.MaxBytes = -1 }},
		{"negative lines", func(a *readPodLogsArgs) { a.TailLines = -1 }},
		{"invalid time", func(a *readPodLogsArgs) { a.SinceTime = "yesterday" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: "worker", MaxBytes: 100}
			tc.update(&args)
			_, err := (&Activities{kubeConfigPath: "missing-test-config"}).preparePodLogs(context.Background(), args)
			var app *temporal.ApplicationError
			if !errors.As(err, &app) || !app.NonRetryable() {
				t.Fatalf("expected validation before client construction: %v", err)
			}
		})
	}
}

func TestDiagnosticLogFileRejectsReplacedInstances(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		afterOpen bool
		from, to  string
	}{
		{"pod replaced before open", false, "pod-instance", "replacement-pod"},
		{"container replaced before open", false, "containerd://current", "containerd://replacement"},
		{"pod replaced while opening", true, "pod-instance", "replacement-pod"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var changed atomic.Bool
			var logs atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/log") {
					logs.Add(1)
					changed.Store(true)
					fmt.Fprint(w, "private-log-marker")
					return
				}
				body := diagnosticLogPodJSON()
				if changed.Load() {
					body = strings.ReplaceAll(body, tc.from, tc.to)
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, body)
			}))
			defer server.Close()
			acts := &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}
			file, err := acts.preparePodLogs(context.Background(), readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: "worker", MaxBytes: 100})
			if err != nil {
				t.Fatal(err)
			}
			if !tc.afterOpen {
				changed.Store(true)
			}
			reader, err := (&podLogFileSource{activities: acts}).OpenFile(context.Background(), file.Name, file.FileSourceInternalID)
			var app *temporal.ApplicationError
			if reader != nil || !errors.As(err, &app) || app.Type() != "KubernetesStaleLogFile" || !app.NonRetryable() {
				t.Fatalf("stale reference must fail: %v", err)
			}
			if !tc.afterOpen && logs.Load() != 0 {
				t.Fatal("log request made after known replacement")
			}
		})
	}
}

func TestDiagnosticLogFileConsumerFailures(t *testing.T) {
	t.Parallel()
	for _, code := range []int{http.StatusForbidden, http.StatusOK} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/log") {
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, diagnosticLogPodJSON())
					return
				}
				if code == http.StatusForbidden {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(code)
					fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","code":403,"reason":"Forbidden","message":"logs forbidden"}`)
					return
				}
				w.Header().Set("Content-Length", "100")
				fmt.Fprint(w, "incomplete")
			}))
			defer server.Close()
			acts := &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}
			file, err := acts.preparePodLogs(context.Background(), readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: "worker"})
			if err != nil {
				t.Fatal(err)
			}
			source := &podLogFileSource{activities: acts}
			reader, openErr := source.OpenFile(context.Background(), file.Name, file.FileSourceInternalID)
			if code == http.StatusForbidden {
				var app *temporal.ApplicationError
				if reader != nil || !errors.As(openErr, &app) || !app.NonRetryable() {
					t.Fatalf("consumer must see permission denial: %v", openErr)
				}
			} else {
				if openErr != nil {
					t.Fatal(openErr)
				}
				_, readErr := io.ReadFull(reader, make([]byte, 200))
				reader.Close()
				if !errors.Is(readErr, io.ErrUnexpectedEOF) || readErr == io.ErrUnexpectedEOF {
					t.Fatalf("partial stream reported success: %v", readErr)
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, cancelErr := source.OpenFile(ctx, file.Name, file.FileSourceInternalID)
			if !errors.Is(cancelErr, context.Canceled) {
				t.Fatalf("canceled open: %v", cancelErr)
			}
		})
	}
}

func TestDiagnosticLogFileRejectsUntrustedMetadata(t *testing.T) {
	t.Parallel()
	acts := &Activities{kubeConfigPath: "missing-test-config", allowedClusterNames: newAllowedClusterNames([]string{"allowed"})}
	source := &podLogFileSource{activities: acts}
	for _, ref := range []string{"not-json", `{}`, `{"pod_uid":"pod","container_id":"container","args":{"ClusterName":"other","Namespace":"default","PodName":"worker-pod","Container":"worker","MaxBytes":100}}`} {
		_, err := source.OpenFile(context.Background(), "logs.txt", ref)
		var app *temporal.ApplicationError
		if !errors.As(err, &app) || !app.NonRetryable() {
			t.Fatalf("invalid or unauthorized reference must fail: %v", err)
		}
	}
}

func TestDiagnosticLogFileNamesDistinguishReferences(t *testing.T) {
	t.Parallel()
	var replaced atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := diagnosticLogPodJSON()
		if replaced.Load() {
			body = strings.ReplaceAll(body, "containerd://current", "containerd://replacement")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, body)
	}))
	defer server.Close()
	acts := &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}
	base := readPodLogsArgs{ClusterName: "test", Namespace: "default", PodName: "worker-pod", Container: "worker", MaxBytes: 100}
	first, err := acts.preparePodLogs(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{first.Name: true}
	otherNamespace := base
	otherNamespace.Namespace = "other"
	otherWindow := base
	otherWindow.SinceTime = "2026-01-01T00:00:00Z"
	for _, args := range []readPodLogsArgs{otherNamespace, otherWindow} {
		file, prepareErr := acts.preparePodLogs(context.Background(), args)
		if prepareErr != nil {
			t.Fatal(prepareErr)
		}
		if names[file.Name] {
			t.Fatalf("different log references reused upload filename %q", file.Name)
		}
		names[file.Name] = true
	}
	replaced.Store(true)
	replacement, err := acts.preparePodLogs(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	if names[replacement.Name] {
		t.Fatalf("new container instance reused upload filename %q", replacement.Name)
	}
	if len(replacement.Name) > 255 || !strings.HasSuffix(replacement.Name, ".txt") {
		t.Fatalf("invalid artifact filename %q", replacement.Name)
	}
}
