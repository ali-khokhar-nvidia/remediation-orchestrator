// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestSetCRConditionUpdatesJobStatusAtomically(t *testing.T) {
	const (
		jobPath      = "/alpha/apis/batch/v1/namespaces/team-a/jobs/validation"
		startTime    = "2026-10-02T03:00:00Z"
		completeTime = "2026-10-02T03:05:00Z"
	)
	original := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "validation", "namespace": "team-a", "uid": "job-uid", "resourceVersion": "7"},
		"status": map[string]any{
			"startTime":  startTime,
			"failed":     int64(0),
			"conditions": []any{map[string]any{"type": "Suspended", "status": "False", "lastTransitionTime": startTime}},
		},
	}}
	var mu sync.Mutex
	gets, puts := 0, 0
	a := externalRemediationTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == jobPath:
			gets++
			if err := json.NewEncoder(w).Encode(original); err != nil {
				t.Error(err)
			}
		case r.Method == http.MethodPut && r.URL.Path == jobPath+"/status":
			puts++
			var submitted unstructured.Unstructured
			if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if submitted.GetUID() != original.GetUID() || submitted.GetResourceVersion() != original.GetResourceVersion() {
				t.Errorf("submitted Job UID/version = %q/%q, want %q/%q", submitted.GetUID(), submitted.GetResourceVersion(), original.GetUID(), original.GetResourceVersion())
			}
			status, _, err := unstructured.NestedMap(submitted.Object, "status")
			if err != nil || status["startTime"] != startTime || status["completionTime"] != completeTime || status["succeeded"] != int64(1) || status["failed"] != int64(0) {
				t.Errorf("submitted Job status = %#v, error = %v", status, err)
			}
			conditions, _, err := unstructured.NestedSlice(submitted.Object, "status", "conditions")
			conditionStatuses := make(map[string]string, len(conditions))
			for _, condition := range conditions {
				fields := condition.(map[string]any)
				conditionStatuses[fields["type"].(string)] = fields["status"].(string)
			}
			want := map[string]string{"Suspended": "False", "SuccessCriteriaMet": "True", "Complete": "True"}
			if err != nil || len(conditions) != len(want) || !reflect.DeepEqual(conditionStatuses, want) {
				t.Errorf("submitted Job conditions = %#v, error = %v, want statuses %v", conditions, err, want)
			}
			if err := json.NewEncoder(w).Encode(&submitted); err != nil {
				t.Error(err)
			}
		default:
			t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	})
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.setCRStatusCondition, activity.RegisterOptions{Name: ModuleName + "/set_cr_status_condition"})
	module := &Module{
		setCRStatusConditionFn: temporalutil.NewExecuteActivityFunc[setCRStatusConditionArgs, setCRStatusConditionResult](ModuleName, "set_cr_status_condition", nil, temporalutil.DefaultFastTimeout),
	}
	runtime, session := nodeMutationScript(t, module, fmt.Sprintf(`
    kubernetes.set_cr_condition(
        "alpha", "validation", kubernetes.gvr("batch", "v1", "jobs"),
        "Complete", "True", "WorkloadCompleted", "Workload completed",
        namespace="team-a", expected_uid="job-uid",
        additional_conditions=[{"type": "SuccessCriteriaMet", "status": "True", "reason": "WorkloadSucceeded", "message": "Workload met its criteria"}],
        status_fields={"startTime": %q, "completionTime": %q, "succeeded": 1},
    )
`, startTime, completeTime))
	env.ExecuteWorkflow(func(ctx workflow.Context) error { return executeNodeMutationScript(ctx, runtime, session) })
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gets != 1 || puts != 1 {
		t.Errorf("Kubernetes GET/PUT = %d/%d, want 1/1", gets, puts)
	}
}

func TestSetCRConditionRejectsConflictingUpdates(t *testing.T) {
	complete := metaV1.Condition{Type: "Complete", Status: metaV1.ConditionTrue}
	for _, tc := range []struct {
		name string
		args setCRStatusConditionArgs
		want string
	}{
		{name: "duplicate condition type", args: setCRStatusConditionArgs{Condition: complete, AdditionalConditions: []map[string]any{{"type": "Complete", "status": "True"}}}, want: "specified more than once"},
		{name: "reserved conditions field", args: setCRStatusConditionArgs{Condition: complete, StatusFields: json.RawMessage(`{"conditions":[]}`)}, want: "use the condition arguments"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := (&Activities{}).setCRStatusCondition(t.Context(), tc.args)
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || !appErr.NonRetryable() || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("condition write error = %v, want non-retryable error containing %q", err, tc.want)
			}
		})
	}
}

func TestCRMutationsUIDCompatibility(t *testing.T) {
	const originalUID = "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	const replacementUID = "11111111-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	const basePath = "/alpha/apis/nvsentinel.dgxc.nvidia.com/v1/externalremediationrequests/request"
	for _, operation := range []string{"mark_cr_complete", "update_cr_status", "set_cr_status_condition", "update_cr_metadata"} {
		for _, scenario := range []string{"matching", "missing UID", "replacement", "replacement during update", "replacement before retry", "same UID conflict", "read failure", "write failure", "no-op matching", "no-op replacement"} {
			if strings.HasPrefix(scenario, "no-op") && operation != "mark_cr_complete" && operation != "update_cr_metadata" {
				continue
			}
			t.Run(operation+"/"+scenario, func(t *testing.T) {
				original := externalRemediationObject("request", originalUID, "worker-1")
				metadata := original["metadata"].(map[string]any)
				metadata["resourceVersion"] = "7"
				metadata["labels"] = map[string]any{"keep": "value"}
				metadata["annotations"] = map[string]any{"keep": "note"}
				metadata["finalizers"] = []any{"keep.example/finalizer", "remove.example/finalizer"}
				if strings.HasPrefix(scenario, "no-op") && operation == "mark_cr_complete" {
					original["status"].(map[string]any)["completionTime"] = "2026-10-02T03:00:00Z"
				}
				current := (&unstructured.Unstructured{Object: original}).DeepCopy().Object
				replace := func() {
					current = (&unstructured.Unstructured{Object: original}).DeepCopy().Object
					current["metadata"].(map[string]any)["uid"] = replacementUID
					current["metadata"].(map[string]any)["resourceVersion"] = "8"
				}
				if scenario == "replacement" || scenario == "no-op replacement" {
					replace()
				}
				var mu sync.Mutex
				gets, puts := 0, 0
				a := externalRemediationTestServer(t, func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					writeError := func(code int, reason, message string) {
						w.WriteHeader(code)
						if err := json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "Status", "status": "Failure", "code": code, "reason": reason, "message": message}); err != nil {
							t.Error(err)
						}
					}
					switch r.Method {
					case http.MethodGet:
						gets++
						if r.URL.Path != basePath {
							t.Errorf("GET path = %s", r.URL.Path)
						}
						if scenario == "read failure" {
							writeError(503, "ServiceUnavailable", "read unavailable")
							return
						}
					case http.MethodPut:
						puts++
						wantPath := basePath + "/status"
						if operation == "update_cr_metadata" {
							wantPath = basePath
						}
						if r.URL.Path != wantPath {
							t.Errorf("PUT path = %s, want %s", r.URL.Path, wantPath)
						}
						var submitted unstructured.Unstructured
						if err := json.NewDecoder(r.Body).Decode(&submitted.Object); err != nil {
							t.Error(err)
							return
						}
						wantVersion := "7"
						if scenario == "same UID conflict" && puts == 2 {
							wantVersion = "8"
						}
						if submitted.GetUID() != originalUID || submitted.GetResourceVersion() != wantVersion {
							t.Errorf("PUT identity = %s/%s, want original UID and resourceVersion %s", submitted.GetUID(), submitted.GetResourceVersion(), wantVersion)
						}
						if puts == 1 {
							switch scenario {
							case "replacement during update":
								replace()
								writeError(409, "Conflict", "request replaced after GET")
								return
							case "replacement before retry":
								replace()
								writeError(503, "ServiceUnavailable", "write unavailable")
								return
							case "same UID conflict":
								current["metadata"].(map[string]any)["resourceVersion"] = "8"
								writeError(409, "Conflict", "request changed after GET")
								return
							case "write failure":
								writeError(503, "ServiceUnavailable", "write unavailable")
								return
							}
						}
						current = submitted.Object
					default:
						t.Errorf("unexpected method %s", r.Method)
					}
					if err := json.NewEncoder(w).Encode(current); err != nil {
						t.Error(err)
					}
				})
				payload := map[string]any{"cluster_name": "alpha", "cr_name": "request", "gvr": DefaultExternalRemediationGVR()}
				if scenario != "missing UID" {
					payload["expected_uid"] = originalUID
				}
				switch operation {
				case "update_cr_status":
					payload["field"], payload["value"] = "phase", "Done"
				case "set_cr_status_condition":
					payload["condition"] = map[string]any{"type": "ExternalRemediationComplete", "status": "True", "reason": "Done", "message": "completed"}
				case "update_cr_metadata":
					if !strings.HasPrefix(scenario, "no-op") {
						payload["labels"], payload["annotations"] = map[string]string{"updated": "true"}, map[string]string{"updated": "note"}
						payload["add_finalizers"], payload["remove_finalizers"] = []string{"new.example/finalizer"}, []string{"remove.example/finalizer"}
					}
				}
				var suite testsuite.WorkflowTestSuite
				env := suite.NewTestWorkflowEnvironment()
				fn := map[string]any{"mark_cr_complete": a.markCRComplete, "update_cr_status": a.updateCRStatus, "set_cr_status_condition": a.setCRStatusCondition, "update_cr_metadata": a.updateCRMetadata}[operation]
				env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: operation})
				attempts := int32(1)
				if scenario == "replacement during update" || scenario == "replacement before retry" || scenario == "same UID conflict" {
					attempts = 2
				}
				env.ExecuteWorkflow(func(ctx workflow.Context) (bool, error) {
					ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: attempts}})
					var result struct {
						Success bool `json:"success"`
					}
					err := workflow.ExecuteActivity(ctx, operation, payload).Get(ctx, &result)
					return result.Success, err
				})
				err := env.GetWorkflowError()
				wantSuccess := scenario == "missing UID" || scenario == "matching" || scenario == "same UID conflict" || scenario == "no-op matching"
				if wantSuccess {
					if err != nil {
						t.Fatalf("mutation failed: %v", err)
					}
					var success bool
					if resultErr := env.GetWorkflowResult(&success); resultErr != nil || !success {
						t.Fatalf("success = %t, error = %v", success, resultErr)
					}
				} else {
					if err == nil {
						t.Fatal("mutation succeeded, want error")
					}
					if scenario == "read failure" || scenario == "write failure" {
						if !strings.Contains(err.Error(), strings.TrimSuffix(scenario, "failure")+"unavailable") {
							t.Errorf("lost API error: %v", err)
						}
					} else {
						var appErr *temporal.ApplicationError
						if !errors.As(err, &appErr) || !appErr.NonRetryable() {
							t.Errorf("identity failure must be nonretryable: %v", err)
						}
						if !strings.Contains(err.Error(), originalUID) || !strings.Contains(err.Error(), replacementUID) {
							t.Errorf("mismatch error lacks full identities: %v", err)
						}
					}
				}
				mu.Lock()
				defer mu.Unlock()
				wantGets, wantPuts := 1, 0
				switch scenario {
				case "missing UID", "matching", "write failure":
					wantPuts = 1
				case "replacement during update", "replacement before retry":
					wantGets, wantPuts = 2, 1
				case "same UID conflict":
					wantGets, wantPuts = 2, 2
				}
				if gets != wantGets || puts != wantPuts {
					t.Errorf("GET/PUT = %d/%d, want %d/%d", gets, puts, wantGets, wantPuts)
				}
				if !wantSuccess || scenario == "no-op matching" {
					want := (&unstructured.Unstructured{Object: original}).DeepCopy().Object
					if strings.Contains(scenario, "replacement") {
						want["metadata"].(map[string]any)["uid"], want["metadata"].(map[string]any)["resourceVersion"] = replacementUID, "8"
					}
					if !reflect.DeepEqual(current, want) {
						t.Errorf("failed/no-op mutation changed resource: %#v", current)
					}
					return
				}
				if !reflect.DeepEqual(current["spec"], original["spec"]) {
					t.Error("mutation changed spec")
				}
				status := current["status"].(map[string]any)
				meta := current["metadata"].(map[string]any)
				if meta["labels"].(map[string]any)["keep"] != "value" || meta["annotations"].(map[string]any)["keep"] != "note" {
					t.Error("mutation lost unrelated metadata")
				}
				switch operation {
				case "mark_cr_complete":
					if status["completionTime"] == nil {
						t.Error("completionTime not set")
					}
				case "update_cr_status":
					if status["phase"] != "Done" {
						t.Error("status field not set")
					}
				case "set_cr_status_condition":
					conditions := status["conditions"].([]any)
					if len(conditions) != 2 || conditions[1].(map[string]any)["status"] != "True" {
						t.Errorf("conditions = %v", conditions)
					}
				case "update_cr_metadata":
					if meta["labels"].(map[string]any)["updated"] != "true" || meta["annotations"].(map[string]any)["updated"] != "note" || !reflect.DeepEqual(meta["finalizers"], []any{"keep.example/finalizer", "new.example/finalizer"}) {
						t.Errorf("metadata = %v", meta)
					}
				}
			})
		}
	}
}

// Keep legacy command payloads intact while callers migrate to UID checks.
func TestCRMutationBindingsCarryUID(t *testing.T) {
	for _, expectedUID := range []string{"", "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa"} {
		t.Run("uid="+expectedUID, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			calls := map[string]map[string]any{}
			for _, name := range []string{"mark_cr_complete", "update_cr_status", "set_cr_status_condition", "update_cr_metadata", "delete_maintenance_request"} {
				env.RegisterActivityWithOptions(func(_ context.Context, args map[string]any) (map[string]any, error) {
					if _, exists := calls[name]; exists {
						t.Errorf("duplicate activity %s", name)
					}
					calls[name] = args
					return map[string]any{"success": true, "deleted": true}, nil
				}, activity.RegisterOptions{Name: ModuleName + "/" + name})
			}
			module := &Module{
				markCRCompleteFn:           temporalutil.NewExecuteActivityFunc[markCRCompleteArgs, markCRCompleteResult](ModuleName, "mark_cr_complete", nil, temporalutil.DefaultFastTimeout),
				updateCRStatusFn:           temporalutil.NewExecuteActivityFunc[updateCRStatusArgs, updateCRStatusResult](ModuleName, "update_cr_status", nil, temporalutil.DefaultFastTimeout),
				setCRStatusConditionFn:     temporalutil.NewExecuteActivityFunc[setCRStatusConditionArgs, setCRStatusConditionResult](ModuleName, "set_cr_status_condition", nil, temporalutil.DefaultFastTimeout),
				updateCRMetadataFn:         temporalutil.NewExecuteActivityFunc[updateCRMetadataArgs, updateCRMetadataResult](ModuleName, "update_cr_metadata", nil, temporalutil.DefaultFastTimeout),
				deleteMaintenanceRequestFn: temporalutil.NewExecuteActivityFunc[deleteMaintenanceRequestArgs, deleteMaintenanceRequestResult](ModuleName, "delete_maintenance_request", nil, temporalutil.DefaultFastTimeout),
			}
			uidArg := ""
			versionArg := ""
			if expectedUID != "" {
				uidArg = fmt.Sprintf(", expected_uid=%q", expectedUID)
				versionArg = `, expected_resource_version="7"`
			}
			runtime, session := nodeMutationScript(t, module, strings.NewReplacer("UID_ARG", uidArg, "VERSION_ARG", versionArg).Replace(`
    gvr = kubernetes.external_remediation_gvr
    kubernetes.mark_cr_complete("alpha", "request", gvrUID_ARG)
    kubernetes.update_cr_status("alpha", "request", gvr, "phase", "Done"UID_ARG)
    kubernetes.set_cr_condition("alpha", "request", gvr, "Complete", "True", "Done", "finished"UID_ARG)
    kubernetes.update_cr_metadata("alpha", "request", gvr, add_finalizers=["keep.example/finalizer"], remove_finalizers=[], labels={"keep": "value"}, annotations={"keep": "note"}UID_ARG)
    kubernetes.delete_maintenance_request("alpha", "request"UID_ARG VERSION_ARG)
`))
			env.ExecuteWorkflow(func(ctx workflow.Context) error { return executeNodeMutationScript(ctx, runtime, session) })
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			want := map[string]map[string]any{
				"mark_cr_complete":        {},
				"update_cr_status":        {"field": "phase", "value": "Done"},
				"set_cr_status_condition": {"condition": map[string]any{"type": "Complete", "status": "True", "lastTransitionTime": nil, "reason": "Done", "message": "finished"}},
				"update_cr_metadata":      {"add_finalizers": []any{"keep.example/finalizer"}, "labels": map[string]any{"keep": "value"}, "annotations": map[string]any{"keep": "note"}},
			}
			for _, args := range want {
				args["cluster_name"], args["cr_name"] = "alpha", "request"
				args["gvr"] = map[string]any{"Group": "nvsentinel.dgxc.nvidia.com", "Version": "v1", "Resource": "externalremediationrequests"}
				if expectedUID != "" {
					args["expected_uid"] = expectedUID
				}
			}
			want["delete_maintenance_request"] = map[string]any{"cluster_name": "alpha", "name": "request"}
			if expectedUID != "" {
				want["delete_maintenance_request"]["expected_uid"] = expectedUID
				want["delete_maintenance_request"]["expected_resource_version"] = "7"
			}
			if !reflect.DeepEqual(calls, want) {
				t.Errorf("activity payloads = %#v, want %#v", calls, want)
			}
		})
	}
}
