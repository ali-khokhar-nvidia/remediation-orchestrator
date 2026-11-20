// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/client"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestExternalRemediationPollingErrorsPreserveHealthyRequests(t *testing.T) {
	for _, tt := range []struct {
		code    int
		reason  string
		isError func(error) bool
	}{
		{http.StatusNotFound, "NotFound", nil},
		{http.StatusUnauthorized, "Unauthorized", k8serrors.IsUnauthorized},
		{http.StatusForbidden, "Forbidden", k8serrors.IsForbidden},
		{http.StatusInternalServerError, "InternalError", k8serrors.IsInternalError},
		{http.StatusGatewayTimeout, "Timeout", k8serrors.IsTimeout},
	} {
		t.Run(tt.reason, func(t *testing.T) {
			good := DefaultExternalRemediationGVR()
			entrypoints := []*scriptrt.Entrypoint{testExternalRemediationEntrypoint(t, "handoff", true, good, false)}
			for _, resource := range []string{"blocked-first", "blocked-second"} {
				entrypoints = append(entrypoints, testExternalRemediationEntrypoint(t, resource, true, &GVR{schema.GroupVersionResource{Group: "remediation.example.com", Version: "v1", Resource: resource}}, false))
			}
			ready := externalRemediationObject("ready", "11111111-original", "worker-1")
			a := externalRemediationTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				cluster, path, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
				if r.Method != http.MethodGet || (cluster != "alpha" && cluster != "beta") {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				var response any
				switch path {
				case "apis/nvsentinel.dgxc.nvidia.com/v1/externalremediationrequests":
					response = map[string]any{"apiVersion": "nvsentinel.dgxc.nvidia.com/v1", "kind": "ExternalRemediationRequestList", "items": []any{ready}}
				case "apis/nvsentinel.dgxc.nvidia.com/v1/externalremediationrequests/ready":
					response = ready
				case "apis/remediation.example.com/v1/blocked-first", "apis/remediation.example.com/v1/blocked-second":
					if cluster == "alpha" {
						w.WriteHeader(tt.code)
						response = map[string]any{"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": tt.reason, "code": tt.code, "message": "polling failed for " + path}
					} else {
						response = map[string]any{"apiVersion": "remediation.example.com/v1", "kind": "ExternalRemediationRequestList", "items": []any{}}
					}
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				if err := json.NewEncoder(w).Encode(response); err != nil {
					t.Error(err)
				}
			})
			a.store = &recordingEntrypointStore{entrypoints: entrypoints}
			var launched []string
			a.executeWorkflow = func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				launched = append(launched, req.Args["cluster_name"].(string)+"/"+req.Args["cr_name"].(string))
				return nil, nil
			}
			for _, cluster := range []string{"alpha", "beta"} {
				pending, err := a.getPendingExtRRs(t.Context(), cluster)
				if cluster == "alpha" && tt.isError != nil {
					if !tt.isError(err) {
						t.Errorf("poll error = %v, want original %s cause", err, tt.reason)
					} else {
						for _, detail := range []string{"remediation.example.com", "blocked-first", "blocked-second", "polling failed"} {
							if !strings.Contains(err.Error(), detail) {
								t.Errorf("poll error %q missing %q", err, detail)
							}
						}
					}
				} else if err != nil {
					t.Errorf("poll error = %v, want none", err)
				}
				result := runExternalRemediationDispatch(t, t.Context(), a, cluster, pending)
				if result.NumWorkflowsLaunched != 1 || len(result.Errors) != 0 {
					t.Errorf("healthy dispatch = %+v", result)
				}
			}
			if !reflect.DeepEqual(launched, []string{"alpha/ready", "beta/ready"}) {
				t.Errorf("launched = %v, want healthy requests from both clusters", launched)
			}
		})
	}
}

func TestSyncNodesToDBReportsExternalRemediationPollingFailure(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	for _, withHealthy := range []bool{false, true} {
		t.Run(fmt.Sprintf("healthy requests=%t", withHealthy), func(t *testing.T) {
			bad := &GVR{schema.GroupVersionResource{Group: "remediation.example.com", Version: "v1", Resource: "blocked-first"}}
			entrypoints := []*scriptrt.Entrypoint{testExternalRemediationEntrypoint(t, "blocked", false, bad, false)}
			var want []*ExtRR
			if withHealthy {
				entrypoints = append(entrypoints, testExternalRemediationEntrypoint(t, "handoff", false, DefaultExternalRemediationGVR(), false))
				want = []*ExtRR{{Name: "ready", UID: "11111111-original", NodeName: "worker-1", GVR: DefaultExternalRemediationGVR(), HealthEvent: map[string]any{"nodeName": "worker-1", "checkName": "maintenance"}}}
			}
			a := externalRemediationTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Errorf("unexpected method %s", r.Method)
				}
				w.Header().Set("Content-Type", "application/json")
				var response any
				switch r.URL.Path {
				case "/alpha/apis/remediation.example.com/v1/blocked-first":
					w.WriteHeader(http.StatusForbidden)
					response = map[string]any{"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": "Forbidden", "code": 403, "message": "polling denied"}
				case "/alpha/apis/nvsentinel.dgxc.nvidia.com/v1/externalremediationrequests":
					response = map[string]any{"apiVersion": "nvsentinel.dgxc.nvidia.com/v1", "kind": "ExternalRemediationRequestList", "items": []any{externalRemediationObject("ready", "11111111-original", "worker-1")}}
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				if err := json.NewEncoder(w).Encode(response); err != nil {
					t.Error(err)
				}
			})
			a.p, a.store = pool, &recordingEntrypointStore{entrypoints: entrypoints}
			a.clientsetFactory = func(string) (kubernetes.Interface, error) { return fake.NewClientset(), nil }
			result, err := a.syncNodesToDB(t.Context(), syncNodesToDBArgs{ClusterName: "alpha"})
			if err != nil {
				t.Fatalf("polling failure aborted node sync: %v", err)
			}
			if len(result.PendingExtRRs) != len(want) || (withHealthy && !reflect.DeepEqual(result.PendingExtRRs, want)) {
				t.Fatalf("pending requests = %+v, want %+v despite polling error", result.PendingExtRRs, want)
			}
			payload, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			var reported struct {
				Errors []string `json:"errors"`
			}
			if err := json.Unmarshal(payload, &reported); err != nil {
				t.Fatal(err)
			}
			if len(reported.Errors) != 1 {
				t.Fatalf("sync errors = %v, want polling failure", reported.Errors)
			}
			for _, detail := range []string{"alpha", "remediation.example.com", "v1", "blocked-first", "polling denied"} {
				if !strings.Contains(reported.Errors[0], detail) {
					t.Errorf("sync error %q missing %q", reported.Errors[0], detail)
				}
			}
		})
	}
}
