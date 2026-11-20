// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const largeResourceFixtureBytes = 256 * 1024

func TestResourceExportCompleteJSON(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, resource, kind, namespace, objectName, node, path string
	}{
		{"single Pod", "pods", "Pod", "default", "worker", "", "/api/v1/namespaces/default/pods/worker"},
		{"single Node", "nodes", "Node", "", "worker-1", "", "/api/v1/nodes/worker-1"},
		{"namespaced Pods", "pods", "Pod", "default", "", "", "/api/v1/namespaces/default/pods"},
		{"Pods across namespaces", "pods", "Pod", "", "", "worker-1", "/api/v1/pods"},
		{"DaemonSets", "daemonsets", "DaemonSet", "agents", "", "", "/apis/apps/v1/namespaces/agents/daemonsets"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := strings.Repeat("x", largeResourceFixtureBytes+1)
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != tc.path {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				w.Header().Set("Content-Type", "application/json")
				apiVersion := "v1"
				if tc.resource == "daemonsets" {
					apiVersion = "apps/v1"
				}
				podSpec := map[string]any{
					"nodeName":            "worker-1",
					"containers":          []any{map[string]any{"name": "worker", "env": []any{map[string]any{"name": "EXAMPLE_SETTING", "value": "fixture-env"}}}},
					"initContainers":      []any{map[string]any{"name": "init", "image": "example/init:v1"}},
					"ephemeralContainers": []any{map[string]any{"name": "debug", "image": "example/debug:v1"}},
				}
				spec := podSpec
				switch tc.resource {
				case "daemonsets":
					spec = map[string]any{"template": map[string]any{"spec": podSpec}}
				case "nodes":
					spec = map[string]any{"providerID": "example://worker-1"}
				}
				object := map[string]any{"apiVersion": apiVersion, "kind": tc.kind, "metadata": map[string]any{"name": "worker", "uid": "instance-1", "annotations": map[string]any{"example.test/payload": payload}}, "spec": spec, "status": map[string]any{"futureField": "preserved"}}
				if tc.objectName != "" {
					json.NewEncoder(w).Encode(object)
					return
				}
				query := r.URL.Query()
				wantField := ""
				if tc.node != "" {
					wantField = "spec.nodeName=" + tc.node
				}
				if query.Get("limit") != "50" || query.Get("labelSelector") != "app=agent" || query.Get("fieldSelector") != wantField {
					t.Errorf("unexpected export filters: %s", r.URL.RawQuery)
				}
				metadata := map[string]any{"resourceVersion": "42"}
				items := []any{}
				switch query.Get("continue") {
				case "":
					// Empty intermediate pages are possible with filtered lists.
					metadata["continue"] = "empty-next"
				case "empty-next":
					items = append(items, object)
					metadata["continue"] = "last-page"
				case "last-page":
					items = append(items, object)
				default:
					t.Errorf("unexpected continuation token %q", query.Get("continue"))
				}
				json.NewEncoder(w).Encode(map[string]any{"apiVersion": apiVersion, "kind": tc.kind + "List", "metadata": metadata, "items": items})
			}))
			defer server.Close()
			args := resourceExportArgs{ClusterName: "test", Resource: tc.resource, Namespace: tc.namespace, Name: tc.objectName, NodeName: tc.node}
			if tc.objectName == "" {
				args.LabelSelector = "app=agent"
			}
			file, err := newResourceExportFile(args)
			if err != nil {
				t.Fatal(err)
			}
			metadata, err := json.Marshal(file)
			if err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 0 || strings.Contains(string(metadata), payload) || len(metadata) > 2048 {
				t.Fatal("constructing a File fetched or embedded resource contents")
			}
			source := &resourceExportFileSource{activities: &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}}
			reader, err := source.OpenFile(t.Context(), file.Name, file.FileSourceInternalID)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			contents, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}
			var exported map[string]any
			if err := json.Unmarshal(contents, &exported); err != nil {
				t.Fatalf("invalid export JSON: %v", err)
			}
			if len(contents) <= largeResourceFixtureBytes {
				t.Fatal("export did not exercise data larger than structured response cap")
			}
			objects := []any{exported}
			if tc.objectName == "" {
				objects = exported["items"].([]any)
				if len(objects) != 2 || calls.Load() != 3 || exported["kind"] != tc.kind+"List" || exported["metadata"].(map[string]any)["resourceVersion"] != "42" {
					t.Fatalf("list metadata or pagination incorrect: %d items, %d requests", len(objects), calls.Load())
				}
				if _, ok := exported["metadata"].(map[string]any)["continue"]; ok {
					t.Error("complete export retained a continuation token")
				}
			} else if calls.Load() != 1 || exported["kind"] != tc.kind {
				t.Error("unexpected named resource result")
			}
			for _, item := range objects {
				obj := item.(map[string]any)
				if obj["metadata"].(map[string]any)["annotations"].(map[string]any)["example.test/payload"] != payload || obj["status"].(map[string]any)["futureField"] != "preserved" {
					t.Error("export lost resource fields")
				}
			}
			if tc.resource != "nodes" && (!strings.Contains(string(contents), "fixture-env") || !strings.Contains(string(contents), "ephemeralContainers") || !strings.Contains(string(contents), "initContainers")) {
				t.Error("export redacted or omitted container fields")
			}
		})
	}
}

func TestResourceExportConsumerErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		status       int
		resource     string
		version      string
		token        string
		nonRetryable bool
	}{
		{name: "forbidden", resource: "pods", status: http.StatusForbidden, nonRetryable: true},
		{name: "expired page", resource: "pods", status: http.StatusGone, nonRetryable: true},
		{name: "temporary provider failure", resource: "pods", status: http.StatusInternalServerError},
		{name: "changed snapshot", resource: "pods", version: "43", nonRetryable: true},
		{name: "repeated cursor", resource: "pods", version: "42", token: "next", nonRetryable: true},
		{name: "event read forbidden", resource: "events", status: http.StatusForbidden, nonRetryable: true},
		{name: "event page expired", resource: "events", status: http.StatusGone, nonRetryable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Query().Get("continue") == "" {
					fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"42","continue":"next"},"items":[{"apiVersion":"v1","kind":"Pod","metadata":{"name":"worker"}}]}`)
					return
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
					fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","message":"fixture error","code":%d}`, tc.status)
					return
				}
				fmt.Fprintf(w, `{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":%q,"continue":%q},"items":[]}`, tc.version, tc.token)
			}))
			defer server.Close()
			file, err := newResourceExportFile(resourceExportArgs{ClusterName: "test", Resource: tc.resource, Namespace: "default"})
			if err != nil {
				t.Fatal(err)
			}
			source := &resourceExportFileSource{activities: &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}}
			reader, err := source.OpenFile(t.Context(), file.Name, file.FileSourceInternalID)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			_, err = io.ReadAll(reader)
			if err == nil {
				t.Fatal("partial export was accepted as complete")
			}
			var appErr *temporal.ApplicationError
			permanent := errors.As(err, &appErr) && appErr.NonRetryable()
			if permanent != tc.nonRetryable {
				t.Errorf("non-retryable=%v, want %v: %v", permanent, tc.nonRetryable, err)
			}
		})
	}
}

func TestResourceExportRejectsInvalidReferences(t *testing.T) {
	t.Parallel()
	for _, args := range []resourceExportArgs{
		{ClusterName: "test", Resource: "secrets", Namespace: "default", Name: "credential"},
		{ClusterName: "test", Resource: "nodes", Name: "worker", Namespace: "default"},
		{ClusterName: "test", Resource: "pods", Name: "worker"},
		{ClusterName: "test", Resource: "pods", Namespace: "../default"},
		{ClusterName: "test", Resource: "pods", NodeName: "worker,other"},
		{ClusterName: "test", Resource: "pods", Namespace: "default", LabelSelector: "app in ("},
		{ClusterName: "test", Resource: "daemonsets"},
		{ClusterName: "test", Resource: "daemonsets", Namespace: "agents", NodeName: "worker"},
		{ClusterName: "test", Resource: "events", Namespace: "default", Name: "event"},
		{ClusterName: "test", Resource: "events", Namespace: "default", LabelSelector: "app=worker"},
		{ClusterName: "test", Resource: "events", Namespace: "default", NodeName: "worker"},
		{ClusterName: "test", Resource: "pods", Namespace: "default", ObjectUID: "pod-1"},
		{Resource: "pods"},
	} {
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatal(err)
		}
		_, openErr := (&resourceExportFileSource{}).OpenFile(t.Context(), "ignored.json", string(raw))
		var appErr *temporal.ApplicationError
		if !errors.As(openErr, &appErr) || !appErr.NonRetryable() || appErr.Type() != nonRetryableErrorTypeInvalidArgs {
			t.Errorf("invalid reference did not fail argument validation: %#v: %v", args, openErr)
		}
	}
	file := scriptrt.NewFile("export.json", resourceExportFileSourceName, `{"cluster_name":"other","resource":"pods","namespace":"default"}`)
	source := &resourceExportFileSource{activities: &Activities{allowedClusterNames: newAllowedClusterNames([]string{"test"})}}
	if _, err := source.OpenFile(t.Context(), file.Name, file.FileSourceInternalID); err == nil {
		t.Error("export bypassed configured cluster allowlist")
	}
}

func TestResourceExportCloseCancelsKubernetesRead(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, canceled := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(canceled)
	}))
	defer server.Close()
	source := &resourceExportFileSource{activities: &Activities{kubeConfigPath: writeTestKubeconfig(t, server.URL)}}
	reader, err := source.OpenFile(ctx, "ignored.json", `{"cluster_name":"test","resource":"nodes","name":"worker"}`)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("Kubernetes request did not start")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("closing the File did not cancel the Kubernetes request")
	}
}
