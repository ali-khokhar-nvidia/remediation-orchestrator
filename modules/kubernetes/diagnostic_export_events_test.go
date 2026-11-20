// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/temporal"
	"k8s.io/apimachinery/pkg/fields"
)

func TestEventExportScopeAndPagination(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace, objectName, objectKind, objectUID string
	}{
		{name: "namespace", namespace: "default"},
		{name: "Pod instance", namespace: "default", objectName: "worker", objectKind: "Pod", objectUID: "pod-1"},
		{name: "Node instance across namespaces", objectKind: "Node", objectUID: "node-1"},
		{name: "escaped field value", objectUID: "uid,other=value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			message := strings.Repeat("event evidence ", largeResourceFixtureBytes/10)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				path := "/api/v1/events"
				if tc.namespace != "" {
					path = "/api/v1/namespaces/" + tc.namespace + "/events"
				}
				if r.Method != http.MethodGet || r.URL.Path != path || r.URL.Query().Get("limit") != "50" || r.URL.Query().Get("labelSelector") != "" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				selector, err := fields.ParseSelector(r.URL.Query().Get("fieldSelector"))
				if err != nil {
					t.Errorf("invalid field selector: %v", err)
					return
				}
				wantFields := fields.Set{}
				for key, value := range map[string]string{"involvedObject.name": tc.objectName, "involvedObject.kind": tc.objectKind, "involvedObject.uid": tc.objectUID} {
					if value != "" {
						wantFields[key] = value
						if got, ok := selector.RequiresExactMatch(key); !ok || got != value {
							t.Errorf("filter %s = %q, %v; want %q", key, got, ok, value)
						}
					}
				}
				if len(selector.Requirements()) != len(wantFields) {
					t.Errorf("unexpected selector %s", selector)
				}
				w.Header().Set("Content-Type", "application/json")
				metadata := map[string]any{"resourceVersion": "42"}
				items := []any{}
				switch r.URL.Query().Get("continue") {
				case "":
					metadata["continue"] = "next+/="
					items = append(items, map[string]any{"apiVersion": "v1", "kind": "Event", "message": message, "futureField": "preserved"})
				case "next+/=":
				default:
					t.Errorf("unexpected continuation token %q", r.URL.Query().Get("continue"))
				}
				json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "EventList", "metadata": metadata, "items": items})
			}))
			defer server.Close()
			args := resourceExportArgs{ClusterName: "test", Resource: "events", Namespace: tc.namespace, ObjectName: tc.objectName, ObjectKind: tc.objectKind, ObjectUID: tc.objectUID}
			file, err := newResourceExportFile(args)
			if err != nil {
				t.Fatal(err)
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
			var result struct {
				Kind     string
				Metadata map[string]string
				Items    []map[string]any
			}
			if err := json.Unmarshal(contents, &result); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 2 || result.Kind != "EventList" || result.Metadata["resourceVersion"] != "42" || result.Metadata["continue"] != "" || len(result.Items) != 1 {
				t.Fatalf("incomplete export: %d requests, %+v", calls.Load(), result.Metadata)
			}
			if result.Items[0]["message"] != message || result.Items[0]["futureField"] != "preserved" || len(contents) <= largeResourceFixtureBytes {
				t.Error("event export lost diagnostic contents")
			}
		})
	}
}

func TestResourceExportRejectsUnscopedSelections(t *testing.T) {
	t.Parallel()
	for _, args := range []resourceExportArgs{
		{ClusterName: "test", Resource: "pods"},
		{ClusterName: "test", Resource: "pods", LabelSelector: "app=worker"},
		{ClusterName: "test", Resource: "events"},
		{ClusterName: "test", Resource: "events", ObjectName: "worker", ObjectKind: "Node"},
	} {
		t.Run(fmt.Sprintf("%s/%s/%s", args.Resource, args.LabelSelector, args.ObjectName), func(t *testing.T) {
			_, createErr := newResourceExportFile(args)
			encoded, err := json.Marshal(args)
			if err != nil {
				t.Fatal(err)
			}
			// Opening a supplied reference must enforce the same scope even when
			// the caller bypasses the Starlark constructor entirely.
			_, openErr := (&resourceExportFileSource{}).OpenFile(t.Context(), "ignored.json", string(encoded))
			for _, err := range []error{createErr, openErr} {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Type() != nonRetryableErrorTypeInvalidArgs || !strings.Contains(err.Error(), "requires a namespace or") {
					t.Errorf("unscoped export did not fail before API access: %v", err)
				}
			}
		})
	}
}
