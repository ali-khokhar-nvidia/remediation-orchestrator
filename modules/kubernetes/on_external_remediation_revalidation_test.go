// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestExternalRemediationDispatchRevalidatesPolledRequests(t *testing.T) {
	for _, tt := range []struct {
		name, wantNode, wantError string
	}{
		{name: "unchanged", wantNode: "worker-old"},
		{name: "completed"},
		{name: "failed"},
		{name: "closed"},
		{name: "deleting"},
		{name: "ownership revoked"},
		{name: "replaced with same UID prefix"},
		{name: "deleted"},
		{name: "read failure", wantError: "revalidation denied"},
		{name: "malformed event", wantError: "parse"},
		{name: "missing node"},
		{name: "changed node"},
		{name: "changed health event"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const basePath = "/alpha/apis/nvsentinel.dgxc.nvidia.com/v1/externalremediationrequests"
			const uid = "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
			original := externalRemediationObject("candidate", uid, "worker-old")
			current := externalRemediationObject("candidate", uid, "worker-old")
			control := externalRemediationObject("control", "22222222-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-control")
			status := current["status"].(map[string]any)
			switch tt.name {
			case "completed", "failed":
				completion := "True"
				if tt.name == "failed" {
					completion = "False"
				}
				status["conditions"].([]any)[1].(map[string]any)["status"] = completion
			case "closed":
				status["completionTime"] = "2026-10-02T03:00:00Z"
			case "deleting":
				current["metadata"].(map[string]any)["deletionTimestamp"] = "2026-10-02T03:00:00Z"
			case "ownership revoked":
				status["conditions"].([]any)[0].(map[string]any)["status"] = "False"
			case "replaced with same UID prefix":
				current["metadata"].(map[string]any)["uid"] = "11111111-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
			case "malformed event":
				current["spec"].(map[string]any)["healthEvent"] = "invalid"
			case "missing node":
				current["spec"].(map[string]any)["healthEvent"] = map[string]any{"checkName": "maintenance"}
			case "changed node":
				current["spec"].(map[string]any)["healthEvent"] = map[string]any{"nodeName": "worker-current", "checkName": "maintenance"}
			case "changed health event":
				current["spec"].(map[string]any)["healthEvent"] = map[string]any{"nodeName": "worker-old", "checkName": "updated"}
			}
			a := externalRemediationTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method != http.MethodGet {
					t.Errorf("unexpected Kubernetes method: %s", r.Method)
				}
				var response any
				switch r.URL.Path {
				case basePath:
					response = map[string]any{"apiVersion": "nvsentinel.dgxc.nvidia.com/v1", "kind": "ExternalRemediationRequestList", "items": []any{original, control}}
				case basePath + "/candidate":
					if tt.name == "deleted" {
						http.NotFound(w, r)
						return
					}
					if tt.name == "read failure" {
						w.WriteHeader(http.StatusForbidden)
						response = map[string]any{"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": "Forbidden", "code": 403, "message": "revalidation denied"}
					} else {
						response = current
					}
				case basePath + "/control":
					response = control
				default:
					t.Errorf("unexpected Kubernetes path: %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				if err := json.NewEncoder(w).Encode(response); err != nil {
					t.Error(err)
				}
			})
			a.store = &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{testExternalRemediationEntrypoint(t, "handoff", false, DefaultExternalRemediationGVR(), false)}}
			var calls []core.WorkflowExecutionRequest
			a.executeWorkflow = func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				calls = append(calls, req)
				return nil, nil
			}
			pending, err := a.getPendingExtRRs(t.Context(), "alpha")
			if err != nil || len(pending) != 2 || pending[0].NodeName != "worker-old" {
				t.Fatalf("poll = %+v, error = %v", pending, err)
			}
			result := runExternalRemediationDispatch(t, t.Context(), a, "alpha", pending)
			wantIDs := []string{"on_external_remediation_remediate.star-handoff-alpha-control-22222222"}
			if tt.wantNode != "" {
				wantIDs = append([]string{"on_external_remediation_remediate.star-handoff-alpha-candidate-11111111"}, wantIDs...)
			}
			if !reflect.DeepEqual(result.WorkflowsLaunched, wantIDs) || result.NumWorkflowsLaunched != len(wantIDs) || len(calls) != len(wantIDs) {
				t.Fatalf("dispatch = %+v, calls = %d, want IDs %v", result, len(calls), wantIDs)
			}
			if tt.wantError != "" {
				if len(result.Errors) != 1 || !strings.Contains(result.Errors[0], "candidate") || !strings.Contains(result.Errors[0], tt.wantError) {
					t.Fatalf("errors = %v, want candidate and %q", result.Errors, tt.wantError)
				}
			} else if len(result.Errors) != 0 {
				t.Fatalf("unexpected errors: %v", result.Errors)
			}
			if tt.wantNode != "" {
				wantEvent := map[string]any{"nodeName": tt.wantNode, "checkName": "maintenance"}
				var opts core.ExecuteWorkflowOptions
				for _, option := range calls[0].Options {
					option(&opts)
				}
				if calls[0].Args["node_name"] != tt.wantNode || opts.Hostname != tt.wantNode || !reflect.DeepEqual(calls[0].Args["health_event"], wantEvent) {
					t.Fatalf("stale callback arguments: %#v, hostname = %q", calls[0].Args, opts.Hostname)
				}
			}
		})
	}
}

func TestExternalRemediationDispatchRevalidatesEachLaunch(t *testing.T) {
	var launched atomic.Bool
	request := externalRemediationObject("request", "11111111", "worker-1")
	a := externalRemediationTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/alpha/apis/nvsentinel.dgxc.nvidia.com/v1/externalremediationrequests/request" {
			t.Errorf("unexpected Kubernetes request: %s %s", r.Method, r.URL.Path)
		}
		current := externalRemediationObject("request", "11111111", "worker-1")
		if launched.Load() {
			current["status"].(map[string]any)["completionTime"] = "2026-10-02T03:00:00Z"
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(current); err != nil {
			t.Error(err)
		}
	})
	a.store = &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{
		testExternalRemediationEntrypoint(t, "handoff", false, DefaultExternalRemediationGVR(), false),
		testExternalRemediationEntrypoint(t, "later", false, DefaultExternalRemediationGVR(), false),
	}}
	a.executeWorkflow = func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
		launched.Store(true)
		return nil, nil
	}
	pending := []*ExtRR{{Name: "request", UID: "11111111", NodeName: "worker-1", GVR: DefaultExternalRemediationGVR(), HealthEvent: request["spec"].(map[string]any)["healthEvent"].(map[string]any)}}
	for _, want := range []int{1, 0} {
		result := runExternalRemediationDispatch(t, t.Context(), a, "alpha", pending)
		if result.NumWorkflowsLaunched != want || len(result.Errors) != 0 {
			t.Fatalf("dispatch = %+v, want %d starts", result, want)
		}
	}
}
