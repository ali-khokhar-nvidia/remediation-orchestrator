// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestDefaultMaintenanceRequestGVR(t *testing.T) {
	gvr := DefaultMaintenanceRequestGVR()
	if gvr.Group != "nvsentinel.dgxc.nvidia.com" || gvr.Version != "v1" || gvr.Resource != "maintenancerequests" {
		t.Fatalf("DefaultMaintenanceRequestGVR() = %s/%s/%s", gvr.Group, gvr.Version, gvr.Resource)
	}
}

func TestMaintenanceRequestObject(t *testing.T) {
	object, err := maintenanceRequestObject(
		"planned-worker-01",
		map[string]any{
			"version":                 1,
			"agent":                   "maestro",
			"componentClass":          "node",
			"checkName":               "planned-maintenance",
			"isFatal":                 false,
			"isHealthy":               false,
			"message":                 "planned maintenance",
			"recommendedAction":       "CUSTOM",
			"customRecommendedAction": "external-remediation",
			"nodeName":                "worker-01",
		},
		"2026-10-02T03:00:00Z",
	)
	if err != nil {
		t.Fatalf("maintenanceRequestObject() error = %v", err)
	}

	if got := object.GetAPIVersion(); got != "nvsentinel.dgxc.nvidia.com/v1" {
		t.Fatalf("apiVersion = %q, want nvsentinel.dgxc.nvidia.com/v1", got)
	}
	if got := object.GetKind(); got != "MaintenanceRequest" {
		t.Fatalf("kind = %q, want MaintenanceRequest", got)
	}
	if got := object.GetName(); got != "planned-worker-01" {
		t.Fatalf("name = %q, want planned-worker-01", got)
	}

	spec, ok := object.Object["spec"].(map[string]any)
	if !ok {
		t.Fatalf("spec = %#v, want object", object.Object["spec"])
	}
	if got := spec["startTime"]; got != "2026-10-02T03:00:00Z" {
		t.Fatalf("startTime = %v, want 2026-10-02T03:00:00Z", got)
	}
	healthEvent, ok := spec["healthEvent"].(map[string]any)
	if !ok {
		t.Fatalf("healthEvent = %#v, want object", spec["healthEvent"])
	}
	if got := healthEvent["nodeName"]; got != "worker-01" {
		t.Fatalf("nodeName = %v, want worker-01", got)
	}
	if got := healthEvent["recommendedAction"]; got != "CUSTOM" {
		t.Fatalf("recommendedAction = %v, want CUSTOM", got)
	}
}

func TestMaintenanceRequestObjectRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name        string
		requestName string
		healthEvent map[string]any
		startTime   string
		wantError   string
	}{
		{
			name:        "missing request name",
			healthEvent: map[string]any{"nodeName": "worker-01"},
			startTime:   "2026-10-02T03:00:00Z",
			wantError:   "name is required",
		},
		{
			name:        "missing health event",
			requestName: "planned-worker-01",
			startTime:   "2026-10-02T03:00:00Z",
			wantError:   "health event is required",
		},
		{
			name:        "missing node name",
			requestName: "planned-worker-01",
			healthEvent: map[string]any{"checkName": "planned-maintenance"},
			startTime:   "2026-10-02T03:00:00Z",
			wantError:   "nodeName is required",
		},
		{
			name:        "invalid start time",
			requestName: "planned-worker-01",
			healthEvent: map[string]any{"nodeName": "worker-01"},
			startTime:   "tomorrow",
			wantError:   "invalid maintenance request start time",
		},
		{
			name:        "unknown health event field",
			requestName: "planned-worker-01",
			healthEvent: map[string]any{"nodeName": "worker-01", "unknown": true},
			startTime:   "2026-10-02T03:00:00Z",
			wantError:   "invalid maintenance request health event",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := maintenanceRequestObject(tt.requestName, tt.healthEvent, tt.startTime)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("maintenanceRequestObject() error = %v, want containing %q", err, tt.wantError)
			}
		})
	}
}

func TestMaintenanceRequestCreateDeleteLifecycle(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	args := validMaintenanceRequestArgs()

	result, err := createMaintenanceRequestWithClient(t.Context(), client, args)
	if err != nil {
		t.Fatalf("createMaintenanceRequestWithClient() error = %v", err)
	}
	if result.Name != args.Name {
		t.Fatalf("created name = %q, want %q", result.Name, args.Name)
	}

	gvr := DefaultMaintenanceRequestGVR().GroupVersionResource
	created, err := client.Resource(gvr).Get(t.Context(), args.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get created MaintenanceRequest: %v", err)
	}
	spec, ok := created.Object["spec"].(map[string]any)
	if !ok || spec["startTime"] != args.StartTime {
		t.Fatalf("created spec = %#v, want startTime %q", created.Object["spec"], args.StartTime)
	}

	healthEvent, ok := spec["healthEvent"].(map[string]any)
	if !ok {
		t.Fatalf("created healthEvent = %#v, want object", spec["healthEvent"])
	}
	healthEvent["version"] = int64(1) // Kubernetes decodes JSON integer fields as int64.
	created.SetUID("existing-request-uid")
	created.SetResourceVersion("7")
	if _, updateErr := client.Resource(gvr).Update(t.Context(), created, metav1.UpdateOptions{}); updateErr != nil {
		t.Fatalf("update MaintenanceRequest with Kubernetes numeric representation: %v", updateErr)
	}

	before := created.DeepCopy()
	result, err = createMaintenanceRequestWithClient(t.Context(), client, args)
	if err != nil || result == nil || result.Name != args.Name || result.UID != "existing-request-uid" {
		t.Fatalf("idempotent create result = %+v, error = %v", result, err)
	}
	after, err := client.Resource(gvr).Get(t.Context(), args.Name, metav1.GetOptions{})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("idempotent creation changed request: before=%+v after=%+v error=%v", before, after, err)
	}

	for _, conflict := range []string{"health event", "start time"} {
		t.Run(conflict, func(t *testing.T) {
			conflicting := args
			if conflict == "health event" {
				conflicting.HealthEvent = map[string]any{"nodeName": "worker-01", "checkName": "different-maintenance"}
			} else {
				conflicting.StartTime = "2026-10-03T03:00:00Z"
			}
			result, err := createMaintenanceRequestWithClient(t.Context(), client, conflicting)
			if result != nil || err == nil || !strings.Contains(err.Error(), "different spec") {
				t.Fatalf("conflicting create result = %+v, error = %v, want nil result and different spec", result, err)
			}
			after, err := client.Resource(gvr).Get(t.Context(), args.Name, metav1.GetOptions{})
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatalf("conflicting creation changed request: before=%+v after=%+v error=%v", before, after, err)
			}
		})
	}

	deleteArgs := deleteMaintenanceRequestArgs{Name: args.Name, ExpectedUID: string(before.GetUID()), ExpectedResourceVersion: before.GetResourceVersion()}
	if result, err := deleteMaintenanceRequestWithClient(t.Context(), client, deleteArgs); err != nil || result == nil || !result.Deleted {
		t.Fatalf("deleteMaintenanceRequestWithClient() error = %v", err)
	}
	if _, err := client.Resource(gvr).Get(t.Context(), args.Name, metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		t.Fatalf("get after delete error = %v, want not found", err)
	}
	if result, err := deleteMaintenanceRequestWithClient(t.Context(), client, deleteArgs); err != nil || result == nil || !result.Deleted {
		t.Fatalf("idempotent delete error = %v", err)
	}
}

func TestDeleteMaintenanceRequestPreconditions(t *testing.T) {
	const originalUID, inspectedVersion = "original-uid", "7"
	gvr := DefaultMaintenanceRequestGVR().GroupVersionResource
	for _, tt := range []struct {
		name, currentUID, currentVersion string
	}{
		{name: "matching request", currentUID: originalUID, currentVersion: inspectedVersion},
		{name: "replacement request", currentUID: "replacement-uid", currentVersion: "8"},
		{name: "updated request", currentUID: originalUID, currentVersion: "8"},
		{name: "already absent"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodDelete || r.URL.Path != "/apis/nvsentinel.dgxc.nvidia.com/v1/maintenancerequests/request" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				var opts metav1.DeleteOptions
				if err := json.NewDecoder(r.Body).Decode(&opts); err != nil {
					t.Errorf("decode delete options: %v", err)
					http.Error(w, "invalid delete options", http.StatusBadRequest)
					return
				}
				p := opts.Preconditions
				if p == nil || p.UID == nil || string(*p.UID) != originalUID || p.ResourceVersion == nil || *p.ResourceVersion != inspectedVersion {
					t.Errorf("delete preconditions = %+v, want original UID and inspected resource version", p)
					http.Error(w, "missing delete preconditions", http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				switch {
				case tt.currentUID == "":
					w.WriteHeader(http.StatusNotFound)
					_ = json.NewEncoder(w).Encode(k8serrors.NewNotFound(gvr.GroupResource(), "request").ErrStatus)
				case string(*p.UID) != tt.currentUID || *p.ResourceVersion != tt.currentVersion:
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(k8serrors.NewConflict(gvr.GroupResource(), "request", errors.New("precondition failed")).ErrStatus)
				default:
					_ = json.NewEncoder(w).Encode(metav1.Status{Status: metav1.StatusSuccess})
				}
			}))
			t.Cleanup(server.Close)
			a := NewActivities(writeTestKubeconfig(t, server.URL))
			result, err := a.deleteMaintenanceRequest(t.Context(), deleteMaintenanceRequestArgs{
				ClusterName: "test", Name: "request", ExpectedUID: originalUID, ExpectedResourceVersion: inspectedVersion,
			})
			if tt.currentUID == "" || (tt.currentUID == originalUID && tt.currentVersion == inspectedVersion) {
				if err != nil || result == nil || !result.Deleted {
					t.Fatalf("delete result = %+v, error = %v, want success", result, err)
				}
				return
			}
			var appErr *temporal.ApplicationError
			if result != nil || !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Type() != nonRetryableErrorTypeCRIdentity {
				t.Fatalf("delete result = %+v, error = %v, want non-retryable identity error", result, err)
			}
		})
	}
}

func TestDeleteMaintenanceRequestRejectsMissingPreconditions(t *testing.T) {
	for _, args := range []deleteMaintenanceRequestArgs{
		{Name: "request"},
		{Name: "request", ExpectedUID: "original-uid"},
		{Name: "request", ExpectedResourceVersion: "7"},
	} {
		result, err := (&Activities{}).deleteMaintenanceRequest(t.Context(), args)
		var appErr *temporal.ApplicationError
		if result != nil || !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Type() != nonRetryableErrorTypeInvalidArgs {
			t.Fatalf("delete with args %+v = %+v, %v, want non-retryable input error before client setup", args, result, err)
		}
	}
}

func TestMaintenanceRequestAPIErrorsPreserveState(t *testing.T) {
	for _, tt := range []struct {
		name        string
		verb        string
		exists      bool
		wantActions []string
	}{
		{name: "create", verb: "create", wantActions: []string{"create"}},
		{name: "create with existing request", verb: "create", exists: true, wantActions: []string{"create"}},
		{name: "get after already exists", verb: "get", exists: true, wantActions: []string{"create", "get"}},
		{name: "delete", verb: "delete", exists: true, wantActions: []string{"delete"}},
	} {
		for _, apiErr := range []error{errors.New("API unavailable"), context.Canceled, context.DeadlineExceeded} {
			t.Run(tt.name+"/"+apiErr.Error(), func(t *testing.T) {
				args := validMaintenanceRequestArgs()
				existing, err := maintenanceRequestObject(args.Name, args.HealthEvent, args.StartTime)
				if err != nil {
					t.Fatal(err)
				}
				existing.SetUID("existing-request-uid")
				existing.SetResourceVersion("7")
				objects := []runtime.Object{}
				if tt.exists {
					objects = append(objects, existing)
				}
				client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), objects...)
				client.PrependReactor(tt.verb, "maintenancerequests", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, apiErr })
				if tt.verb == "delete" {
					result, deleteErr := deleteMaintenanceRequestWithClient(t.Context(), client, deleteMaintenanceRequestArgs{
						Name: args.Name, ExpectedUID: string(existing.GetUID()), ExpectedResourceVersion: existing.GetResourceVersion(),
					})
					if result != nil || !errors.Is(deleteErr, apiErr) {
						t.Fatalf("delete result = %+v, error = %v, want nil result and %v", result, deleteErr, apiErr)
					}
				} else {
					result, createErr := createMaintenanceRequestWithClient(t.Context(), client, args)
					if result != nil || !errors.Is(createErr, apiErr) {
						t.Fatalf("create result = %+v, error = %v, want nil result and %v", result, createErr, apiErr)
					}
				}
				var verbs []string
				for _, action := range client.Actions() {
					verbs = append(verbs, action.GetVerb())
				}
				if !reflect.DeepEqual(verbs, tt.wantActions) {
					t.Errorf("API operations = %v, want %v", verbs, tt.wantActions)
				}
				// Read the tracker directly so the injected retrieval error cannot hide a mutation.
				retained, err := client.Tracker().Get(DefaultMaintenanceRequestGVR().GroupVersionResource, "", args.Name)
				if tt.exists {
					if err != nil || !reflect.DeepEqual(existing, retained) {
						t.Errorf("failed operation changed request: before=%+v after=%+v error=%v", existing, retained, err)
					}
				} else if !k8serrors.IsNotFound(err) {
					t.Errorf("failed creation left a request: %+v, error=%v", retained, err)
				}
			})
		}
	}
}

func validMaintenanceRequestArgs() createMaintenanceRequestArgs {
	return createMaintenanceRequestArgs{
		ClusterName: "cluster-a",
		Name:        "planned-worker-01",
		HealthEvent: map[string]any{
			"version":                 1,
			"agent":                   "maestro",
			"componentClass":          "node",
			"checkName":               "planned-maintenance",
			"recommendedAction":       "CUSTOM",
			"customRecommendedAction": "external-remediation",
			"nodeName":                "worker-01",
		},
		StartTime: "2026-10-02T03:00:00Z",
	}
}

func TestCreateMaintenanceRequestsReportsEachRequest(t *testing.T) {
	t.Parallel()

	gvr := DefaultMaintenanceRequestGVR().GroupVersionResource
	existing, err := maintenanceRequestObject("planned-worker-02", maintenanceRequestHealthEvent("worker-02"), "2026-10-02T03:00:00Z")
	if err != nil {
		t.Fatalf("maintenanceRequestObject() error = %v", err)
	}
	conflicting, err := maintenanceRequestObject("planned-worker-03", maintenanceRequestHealthEvent("worker-03"), "2026-10-03T03:00:00Z")
	if err != nil {
		t.Fatalf("maintenanceRequestObject() error = %v", err)
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "MaintenanceRequestList"},
		existing,
		conflicting,
	)

	requests := []MaintenanceRequest{
		{Name: "planned-worker-01", HealthEvent: maintenanceRequestHealthEvent("worker-01"), StartTime: "2026-10-02T03:00:00Z"},
		{Name: "planned-worker-02", HealthEvent: maintenanceRequestHealthEvent("worker-02"), StartTime: "2026-10-02T03:00:00Z"},
		{Name: "planned-worker-03", HealthEvent: maintenanceRequestHealthEvent("worker-03"), StartTime: "2026-10-02T03:00:00Z"},
		{Name: "planned-worker-04", HealthEvent: maintenanceRequestHealthEvent("worker-04"), StartTime: "tomorrow"},
		{Name: "planned-worker-05", HealthEvent: maintenanceRequestHealthEvent("worker-05"), StartTime: "2026-10-02T03:00:00Z"},
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(
		func(ctx context.Context, args createMaintenanceRequestsArgs) (*createMaintenanceRequestsResult, error) {
			return createMaintenanceRequestsWithClient(ctx, client, args)
		},
		activity.RegisterOptions{Name: "kubernetes/create_maintenance_requests"},
	)
	val, err := env.ExecuteActivity("kubernetes/create_maintenance_requests", createMaintenanceRequestsArgs{
		ClusterName: "cluster-a",
		Requests:    requests,
	})
	if err != nil {
		t.Fatalf("create_maintenance_requests error = %v", err)
	}
	var result createMaintenanceRequestsResult
	if err := val.Get(&result); err != nil {
		t.Fatalf("decode create_maintenance_requests result: %v", err)
	}

	wantFailures := map[string]string{
		"planned-worker-03": "already exists with a different spec",
		"planned-worker-04": "invalid maintenance request start time",
	}
	if len(result.Failures) != len(wantFailures) {
		t.Fatalf("Failures = %v, want only %v", result.Failures, wantFailures)
	}
	for name, want := range wantFailures {
		if !strings.Contains(result.Failures[name], want) {
			t.Fatalf("Failures[%s] = %q, want containing %q", name, result.Failures[name], want)
		}
	}

	for _, name := range []string{"planned-worker-01", "planned-worker-05"} {
		if _, err := client.Resource(gvr).Get(t.Context(), name, metav1.GetOptions{}); err != nil {
			t.Fatalf("get %s: %v", name, err)
		}
	}
	if _, err := client.Resource(gvr).Get(t.Context(), "planned-worker-04", metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		t.Fatalf("get planned-worker-04 error = %v, want not found", err)
	}
}

func TestCreateMaintenanceRequestsFailsWhenCancelled(t *testing.T) {
	t.Parallel()

	gvr := DefaultMaintenanceRequestGVR().GroupVersionResource
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "MaintenanceRequestList"},
	)
	var cancel context.CancelFunc
	creates := 0
	client.PrependReactor("create", "maintenancerequests", func(k8stesting.Action) (bool, runtime.Object, error) {
		creates++
		if creates == 1 {
			cancel()
		}
		return false, nil, nil
	})

	var gotErr error
	runCreateMaintenanceRequestsActivity(t, func(ctx context.Context) {
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		_, gotErr = createMaintenanceRequestsWithClient(ctx, client, createMaintenanceRequestsArgs{
			ClusterName: "cluster-a",
			Requests: []MaintenanceRequest{
				{Name: "planned-worker-01", HealthEvent: maintenanceRequestHealthEvent("worker-01"), StartTime: "2026-10-02T03:00:00Z"},
				{Name: "planned-worker-02", HealthEvent: maintenanceRequestHealthEvent("worker-02"), StartTime: "2026-10-02T03:00:00Z"},
			},
		})
	})

	if !errors.Is(gotErr, context.Canceled) {
		t.Fatalf("createMaintenanceRequestsWithClient() error = %v, want context canceled", gotErr)
	}
	if creates != 1 {
		t.Fatalf("creates = %d, want 1", creates)
	}
	if _, err := client.Resource(gvr).Get(t.Context(), "planned-worker-02", metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		t.Fatalf("get planned-worker-02 error = %v, want not found", err)
	}
}

func TestCreateMaintenanceRequestsRetriesTransientErrors(t *testing.T) {
	t.Parallel()

	gvr := DefaultMaintenanceRequestGVR().GroupVersionResource
	tests := []struct {
		name        string
		failWith    error
		wantCreates int
		wantFailure string
	}{
		{
			name:        "succeeds after a transient error",
			failWith:    k8serrors.NewServiceUnavailable("apiserver restarting"),
			wantCreates: 2,
		},
		{
			name:        "does not retry a non-transient error",
			failWith:    k8serrors.NewForbidden(gvr.GroupResource(), "planned-worker-01", errors.New("denied")),
			wantCreates: 1,
			wantFailure: "forbidden",
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
				runtime.NewScheme(),
				map[schema.GroupVersionResource]string{gvr: "MaintenanceRequestList"},
			)
			creates := 0
			client.PrependReactor("create", "maintenancerequests", func(k8stesting.Action) (bool, runtime.Object, error) {
				creates++
				if creates == 1 {
					return true, nil, tt.failWith
				}
				return false, nil, nil
			})

			var result *createMaintenanceRequestsResult
			var err error
			runCreateMaintenanceRequestsActivity(t, func(ctx context.Context) {
				result, err = createMaintenanceRequestsWithClient(ctx, client, createMaintenanceRequestsArgs{
					ClusterName: "cluster-a",
					Requests: []MaintenanceRequest{
						{Name: "planned-worker-01", HealthEvent: maintenanceRequestHealthEvent("worker-01"), StartTime: "2026-10-02T03:00:00Z"},
					},
				})
			})
			if err != nil {
				t.Fatalf("createMaintenanceRequestsWithClient() error = %v", err)
			}

			if creates != tt.wantCreates {
				t.Fatalf("creates = %d, want %d", creates, tt.wantCreates)
			}
			got, failed := result.Failures["planned-worker-01"]
			if tt.wantFailure == "" {
				if failed {
					t.Fatalf("Failures = %v, want none", result.Failures)
				}
				return
			}
			if !strings.Contains(got, tt.wantFailure) {
				t.Fatalf("Failures[planned-worker-01] = %q, want containing %q", got, tt.wantFailure)
			}
		})
	}
}

// runCreateMaintenanceRequestsActivity runs fn with an activity context, which heartbeats need
func runCreateMaintenanceRequestsActivity(t *testing.T, fn func(ctx context.Context)) {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(
		func(ctx context.Context) error {
			fn(ctx)
			return nil
		},
		activity.RegisterOptions{Name: "run"},
	)
	if _, err := env.ExecuteActivity("run"); err != nil {
		t.Fatalf("run activity: %v", err)
	}
}

func TestCreateMaintenanceRequestsFailsForUnconfiguredCluster(t *testing.T) {
	t.Parallel()

	a := &Activities{allowedClusterNames: newAllowedClusterNames([]string{"alpha"})}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(a.createMaintenanceRequests)

	_, err := env.ExecuteActivity(a.createMaintenanceRequests, createMaintenanceRequestsArgs{
		ClusterName: "beta",
		Requests: []MaintenanceRequest{
			{Name: "planned-worker-01", HealthEvent: maintenanceRequestHealthEvent("worker-01"), StartTime: "2026-10-02T03:00:00Z"},
		},
	})
	if err == nil || !strings.Contains(err.Error(), `cluster "beta" is not configured`) {
		t.Fatalf("create_maintenance_requests error = %v, want unconfigured cluster error", err)
	}
}

func TestModuleCreateMaintenanceRequests(t *testing.T) {
	t.Parallel()

	requests := []MaintenanceRequest{
		{Name: "planned-worker-01", HealthEvent: maintenanceRequestHealthEvent("worker-01"), StartTime: "2026-10-02T03:00:00Z"},
		{Name: "planned-worker-02", HealthEvent: maintenanceRequestHealthEvent("worker-02"), StartTime: "2026-10-02T03:00:00Z"},
	}
	failures := map[string]string{"planned-worker-02": "invalid maintenance request health event"}
	tests := []struct {
		name         string
		clusters     []string
		requests     []MaintenanceRequest
		wantFailures map[string]string
		wantError    string
		wantCalls    int
	}{
		{
			name:         "returns the activity's failures",
			clusters:     []string{"alpha"},
			requests:     requests,
			wantFailures: failures,
			wantCalls:    1,
		},
		{
			name:      "refuses a tenant with more than one cluster before calling the activity",
			clusters:  []string{"alpha", "beta"},
			requests:  requests,
			wantError: "exactly one kubernetes cluster; got 2",
		},
		{
			// two clusters would fail resolution, so success shows no cluster was resolved
			name:     "returns no failures for no requests without resolving the cluster",
			clusters: []string{"alpha", "beta"},
			requests: []MaintenanceRequest{},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			suite := &testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			mod := &Module{
				config: &ModuleConfig{ClusterNames: tt.clusters},
				createMaintenanceRequestsFn: temporalutil.NewExecuteActivityFunc[createMaintenanceRequestsArgs, createMaintenanceRequestsResult](
					"kubernetes",
					"create_maintenance_requests",
					nil,
					temporalutil.DefaultFastTimeout,
				),
			}
			calls := 0
			env.RegisterActivityWithOptions(
				func(_ context.Context, args createMaintenanceRequestsArgs) (*createMaintenanceRequestsResult, error) {
					calls++
					if args.ClusterName != "alpha" || !reflect.DeepEqual(args.Requests, tt.requests) {
						return nil, fmt.Errorf("unexpected activity args %+v", args)
					}
					return &createMaintenanceRequestsResult{Failures: tt.wantFailures}, nil
				},
				activity.RegisterOptions{Name: "kubernetes/create_maintenance_requests"},
			)

			type workflowResult struct {
				Failures map[string]string
				Error    string
			}
			wf := func(ctx workflow.Context) (*workflowResult, error) {
				result, err := mod.CreateMaintenanceRequests(ctx, tt.requests)
				if err != nil {
					return &workflowResult{Error: err.Error()}, nil
				}
				return &workflowResult{Failures: result.Failures}, nil
			}
			env.RegisterWorkflow(wf)
			env.ExecuteWorkflow(wf)
			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}
			var got workflowResult
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatalf("GetWorkflowResult() error = %v", err)
			}

			if calls != tt.wantCalls {
				t.Fatalf("activity calls = %d, want %d", calls, tt.wantCalls)
			}
			if tt.wantError != "" {
				if !strings.Contains(got.Error, tt.wantError) {
					t.Fatalf("CreateMaintenanceRequests() error = %q, want containing %q", got.Error, tt.wantError)
				}
				return
			}
			if got.Error != "" {
				t.Fatalf("CreateMaintenanceRequests() error = %q", got.Error)
			}
			if !maps.Equal(got.Failures, tt.wantFailures) {
				t.Fatalf("CreateMaintenanceRequests() failures = %v, want %v", got.Failures, tt.wantFailures)
			}
		})
	}
}

func maintenanceRequestHealthEvent(nodeName string) map[string]any {
	return map[string]any{
		"agent":                   "maestro",
		"checkName":               "planned-maintenance",
		"recommendedAction":       "CUSTOM",
		"customRecommendedAction": "external-remediation",
		"nodeName":                nodeName,
	}
}

// the activity holds these checks, so a workflow scheduling it by name cannot skip them
func TestCreateMaintenanceRequestsActivityRefusesInvalidBatches(t *testing.T) {
	t.Parallel()

	request := func(name string) MaintenanceRequest {
		return MaintenanceRequest{Name: name, HealthEvent: maintenanceRequestHealthEvent("worker-01"), StartTime: "2026-10-02T03:00:00Z"}
	}
	tests := []struct {
		name      string
		requests  []MaintenanceRequest
		wantError string
	}{
		{name: "empty", requests: nil, wantError: "maintenance requests are required"},
		{name: "over the cap", requests: make([]MaintenanceRequest, maxBulkNodes+1), wantError: "1001 exceeds the max of 1000"},
		{name: "empty name", requests: []MaintenanceRequest{request("")}, wantError: "names must not be empty"},
		{
			name:      "duplicate name",
			requests:  []MaintenanceRequest{request("planned-worker-01"), request("planned-worker-01")},
			wantError: `duplicate maintenance request name "planned-worker-01"`,
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// no clusters are configured, so reaching the client would fail differently
			_, err := (&Activities{}).createMaintenanceRequests(t.Context(), createMaintenanceRequestsArgs{
				ClusterName: "alpha",
				Requests:    tt.requests,
			})
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || !appErr.NonRetryable() || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("createMaintenanceRequests() error = %v, want a non-retryable error containing %q", err, tt.wantError)
			}
		})
	}
}
