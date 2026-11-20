// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/remediation-orchestrator/internal/nexusidentity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type endpointOperatorStub struct {
	operatorservice.OperatorServiceClient
	response *operatorservice.ListNexusEndpointsResponse
	err      error
	calls    int
}

func (o *endpointOperatorStub) ListNexusEndpoints(context.Context, *operatorservice.ListNexusEndpointsRequest, ...grpc.CallOption) (*operatorservice.ListNexusEndpointsResponse, error) {
	o.calls++
	return o.response, o.err
}

// A failed lookup must neither authorize a Nexus call nor be cached as proof
// that the endpoint exists. Permanent failures must not consume activity retries.
func TestCallFailsWhenEndpointCannotBeValidated(t *testing.T) {
	for _, code := range []codes.Code{codes.PermissionDenied, codes.Unimplemented} {
		t.Run(code.String(), func(t *testing.T) {
			operator := &endpointOperatorStub{err: status.Error(code, "endpoint lookup refused")}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			registerAdmission(env)
			env.RegisterActivityWithOptions(func(ctx context.Context, in checkEndpointArgs) (*checkEndpointResult, error) {
				return lookupEndpoint(ctx, operator, in)
			}, activity.RegisterOptions{Name: "nexus/check_endpoint"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				tls := scriptrt.NewThreadLocalStorage("", "")
				ctx = scriptrt.WithThreadLocalStorageInContext(ctx, tls)
				ctx = tenantcontext.WithTenantUUID(ctx, testTenantUUID)
				for range 2 {
					_, err := testModule.call(ctx, validArgs())
					if err == nil || !strings.Contains(err.Error(), "check nexus endpoint") || !strings.Contains(err.Error(), code.String()) {
						return fmt.Errorf("call error = %v, want endpoint validation failure with %s", err, code)
					}
					appErr, ok := errors.AsType[*temporal.ApplicationError](err)
					if !ok || !appErr.NonRetryable() {
						return fmt.Errorf("call error = %v, want a non-retryable endpoint validation failure", err)
					}
					if len(stateOf(ctx).endpoints) != 0 {
						return fmt.Errorf("failed endpoint validation was cached")
					}
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}
			if operator.calls != 2 {
				t.Fatalf("endpoint lookup calls = %d, want two independent checks without retries", operator.calls)
			}
		})
	}
}

const (
	testEndpoint   = "test-modules"
	testService    = "inventory"
	testOperation  = "get_stock"
	testTenantID   = "tenant-a"
	testTenantUUID = "6f1b9a1e-0000-4000-8000-000000000001"
)

// testModule dispatches the endpoint check by name, so a test decides what the
// cluster says with registerEndpointCheck instead of running a server.
var testModule = &Module{
	acquire: temporalutil.NewExecuteActivityFunc[nexuslifecycle.AcquireArgs, nexuslifecycle.AcquireResult]("nexus", "acquire", nil,
		temporalutil.Timeout{StartToClose: 10 * time.Second, ScheduleToClose: time.Minute}, temporalutil.WithActivityRetryPolicy(nil)),
	lookup:        temporalutil.NewExecuteActivityFunc("nexus", "lookup", defaultLookup, temporalutil.DefaultFastTimeout),
	checkEndpoint: temporalutil.NewExecuteActivityFunc("nexus", "check_endpoint", checkEndpoint, checkEndpointTimeout),
}

// callWorkflow exercises call() with the tenant identity a real script run would
// carry. An empty tenantUUID stands in for a workflow that never got one.
func callWorkflow(ctx workflow.Context, in callArgs, tenantUUID string) (string, error) {
	if tenantUUID != "" {
		ctx = tenantcontext.WithTenantUUID(ctx, tenantUUID)
		ctx = tenantcontext.WithTenantID(ctx, testTenantID)
	}
	return testModule.call(ctx, in)
}

func defaultLookup(_ context.Context, in nexusdiscovery.LookupRequest) (*lookupResult, error) {
	methods := []string{testOperation, "failed_method"}
	allowed := in.Endpoint == testEndpoint && in.Service == testService
	if in.Endpoint == testEndpoint && in.Service == strings.Repeat("s", 1000) {
		allowed = true
		methods = []string{strings.Repeat("o", 1000)}
	}
	return &lookupResult{Allowed: allowed, LookupResult: nexusdiscovery.LookupResult{Ready: true, Description: nexusdiscovery.Description{ProtocolVersion: 1, Service: in.Service, Methods: methods}}}, nil
}

func registerLookup(env *testsuite.TestWorkflowEnvironment, fn func(context.Context, nexusdiscovery.LookupRequest) (*lookupResult, error)) {
	env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "nexus/lookup"})
}

func registerAdmission(env *testsuite.TestWorkflowEnvironment) {
	registerLookup(env, defaultLookup)
	env.RegisterActivityWithOptions(func(context.Context, nexuslifecycle.AcquireArgs) (struct{}, error) {
		return struct{}{}, nil
	}, activity.RegisterOptions{Name: "nexus/acquire"})
}

func registerEndpointCheck(env *testsuite.TestWorkflowEnvironment, missing bool) {
	env.RegisterActivityWithOptions(
		func(context.Context, checkEndpointArgs) (*checkEndpointResult, error) {
			return &checkEndpointResult{Missing: missing}, nil
		},
		activity.RegisterOptions{Name: "nexus/check_endpoint"},
	)
}

func validArgs() callArgs {
	return callArgs{
		Endpoint:  testEndpoint,
		Service:   testService,
		Operation: testOperation,
		Args:      map[string]any{"part_number": "ABC-123"},
	}
}

// newEnv builds a test environment with the identity interceptor installed, the
// same way the production worker has it.
func newEnv(t *testing.T) *testsuite.TestWorkflowEnvironment {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(worker.Options{
		Interceptors: []interceptor.WorkerInterceptor{nexusidentity.NewInterceptor()},
	})
	env.RegisterWorkflow(callWorkflow)
	registerAdmission(env)
	registerEndpointCheck(env, false)
	return env
}

func TestCallRejectsBadArguments(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*callArgs)
		wantErr string
	}{
		{
			name:    "missing endpoint",
			mutate:  func(a *callArgs) { a.Endpoint = "" },
			wantErr: "endpoint is required",
		},
		{
			name:    "missing service",
			mutate:  func(a *callArgs) { a.Service = "" },
			wantErr: "service is required",
		},
		{
			name:    "missing operation",
			mutate:  func(a *callArgs) { a.Operation = "" },
			wantErr: "operation is required",
		},
		{
			name:    "service over byte limit",
			mutate:  func(a *callArgs) { a.Service = strings.Repeat("s", 1001) },
			wantErr: "service is 1001 bytes; maximum is 1000 bytes",
		},
		{
			name:    "operation over byte limit",
			mutate:  func(a *callArgs) { a.Operation = strings.Repeat("o", 1001) },
			wantErr: "operation is 1001 bytes; maximum is 1000 bytes",
		},
		{
			name:    "multibyte service over byte limit",
			mutate:  func(a *callArgs) { a.Service = strings.Repeat("é", 501) },
			wantErr: "service is 1002 bytes; maximum is 1000 bytes",
		},
		{
			name:    "multibyte operation over byte limit",
			mutate:  func(a *callArgs) { a.Operation = strings.Repeat("é", 501) },
			wantErr: "operation is 1002 bytes; maximum is 1000 bytes",
		},
		{
			name:    "negative timeout",
			mutate:  func(a *callArgs) { a.TimeoutSeconds = -1 },
			wantErr: "timeout_seconds is -1",
		},
		{
			name:    "overflowing timeout",
			mutate:  func(a *callArgs) { a.TimeoutSeconds = 9223372037 },
			wantErr: "timeout_seconds exceeds maximum of 9223372036 seconds",
		},
		{
			name:    "overflowing start timeout",
			mutate:  func(a *callArgs) { a.StartTimeoutSeconds = 9223372037 },
			wantErr: "start_timeout_seconds exceeds maximum of 9223372036 seconds",
		},
		{
			name:    "timeout wrapping to positive duration",
			mutate:  func(a *callArgs) { a.TimeoutSeconds = 18446744074 },
			wantErr: "timeout_seconds exceeds maximum of 9223372036 seconds",
		},
		{
			name:    "start timeout wrapping to positive duration",
			mutate:  func(a *callArgs) { a.StartTimeoutSeconds = 18446744074 },
			wantErr: "start_timeout_seconds exceeds maximum of 9223372036 seconds",
		},
		{
			name:    "negative start timeout",
			mutate:  func(a *callArgs) { a.StartTimeoutSeconds = -1 },
			wantErr: "start_timeout_seconds is -1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t)
			activityCalls, nexusCalls := 0, 0
			env.SetOnActivityStartedListener(func(*activity.Info, context.Context, converter.EncodedValues) { activityCalls++ })
			env.SetOnNexusOperationStartedListener(func(string, string, converter.EncodedValue) { nexusCalls++ })
			args := validArgs()
			tt.mutate(&args)

			env.ExecuteWorkflow(callWorkflow, args, testTenantUUID)

			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}
			err := env.GetWorkflowError()
			if err == nil {
				t.Fatalf("expected error containing %q, got none", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
			}
			if activityCalls != 0 || nexusCalls != 0 {
				t.Fatalf("invalid arguments started %d activities and %d Nexus operations; want neither", activityCalls, nexusCalls)
			}
		})
	}
}

func TestCallAcceptsNamesAtTheServerLimit(t *testing.T) {
	env := newEnv(t)
	args := validArgs()
	args.Service = strings.Repeat("s", 1000)
	args.Operation = strings.Repeat("o", 1000)
	handled := false
	op := nexusrpc.NewSyncOperation(args.Operation,
		func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (nexusrpc.NoValue, error) {
			handled = true
			return nil, nil
		})
	if err := nexusdiscovery.RegisterService(env, args.Service, op); err != nil {
		t.Fatal(err)
	}

	env.ExecuteWorkflow(callWorkflow, args, testTenantUUID)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed for names at the byte limit: %v", err)
	}
	if !handled {
		t.Fatal("operation was not called for names at the byte limit")
	}
}

// A module service that cannot tell which tenant is asking has no safe way to
// scope its work, so an unidentified call must not leave the process at all.
func TestCallRefusesWithoutTenantIdentity(t *testing.T) {
	env := newEnv(t)

	env.ExecuteWorkflow(callWorkflow, validArgs(), "")

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("expected the call to be refused, but it succeeded")
	}
	if !strings.Contains(err.Error(), "anonymously") {
		t.Fatalf("error = %v, want it to mention calling anonymously", err)
	}
}

func TestCallReachesHandlerWithCallerIdentity(t *testing.T) {
	env := newEnv(t)

	var seen nexusidentity.Caller
	var seenArgs map[string]any

	op := nexusrpc.NewSyncOperation(testOperation,
		func(ctx context.Context, in map[string]any, opts nexusrpc.StartOperationOptions) (map[string]any, error) {
			seen = nexusidentity.Read(opts.Header)
			seenArgs = in
			return map[string]any{"on_hand": 4}, nil
		})

	if err := nexusdiscovery.RegisterService(env, testService, op); err != nil {
		t.Fatal(err)
	}

	env.ExecuteWorkflow(callWorkflow, validArgs(), testTenantUUID)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	var raw string
	if err := env.GetWorkflowResult(&raw); err != nil {
		t.Fatalf("failed to read workflow result: %v", err)
	}
	// The module hands back JSON text so Starlark's json.decode can preserve integers.
	if !strings.Contains(raw, `"on_hand":4`) {
		t.Fatalf("result = %q, want it to carry on_hand=4", raw)
	}

	if got := seenArgs["part_number"]; got != "ABC-123" {
		t.Fatalf("handler saw part_number = %v, want ABC-123", got)
	}
	if seen.TenantUUID != testTenantUUID {
		t.Fatalf("handler saw tenant uuid %q, want %q", seen.TenantUUID, testTenantUUID)
	}
	if seen.TenantID != testTenantID {
		t.Fatalf("handler saw tenant id %q, want %q", seen.TenantID, testTenantID)
	}
	if seen.WorkflowID == "" {
		t.Fatal("handler saw no workflow id")
	}
}

// Starlark's json.decode refuses an empty string, so an operation that returns
// nothing must come back as JSON null.
func TestCallReturnsNullForAnOperationWithNoResult(t *testing.T) {
	env := newEnv(t)
	op := nexusrpc.NewSyncOperation(testOperation,
		func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (nexusrpc.NoValue, error) {
			return nil, nil
		})
	if err := nexusdiscovery.RegisterService(env, testService, op); err != nil {
		t.Fatal(err)
	}

	env.ExecuteWorkflow(callWorkflow, validArgs(), testTenantUUID)

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	var raw string
	if err := env.GetWorkflowResult(&raw); err != nil {
		t.Fatalf("failed to read workflow result: %v", err)
	}
	if raw != "null" {
		t.Fatalf("result = %q, want null", raw)
	}
}

type countedCall struct {
	delta int64
	name  string
	tags  map[string]string
}

// countingHandler keeps every counter increment with the tags it carried.
type countingHandler struct {
	mu    *sync.Mutex
	tags  map[string]string
	calls *[]countedCall
}

func (h countingHandler) WithTags(tags map[string]string) client.MetricsHandler {
	merged := maps.Clone(h.tags)
	maps.Copy(merged, tags)
	return countingHandler{mu: h.mu, tags: merged, calls: h.calls}
}

func (h countingHandler) Counter(name string) client.MetricsCounter {
	return countingCounter(func(delta int64) {
		h.mu.Lock()
		defer h.mu.Unlock()
		*h.calls = append(*h.calls, countedCall{name: name, tags: h.tags, delta: delta})
	})
}

func (countingHandler) Gauge(string) client.MetricsGauge { return client.MetricsNopHandler.Gauge("") }

func (h countingHandler) Timer(name string) client.MetricsTimer {
	return countingTimer(func(time.Duration) {
		h.mu.Lock()
		defer h.mu.Unlock()
		*h.calls = append(*h.calls, countedCall{name: name, tags: h.tags})
	})
}

type countingTimer func(time.Duration)

func (timer countingTimer) Record(elapsed time.Duration) { timer(elapsed) }

type countingCounter func(int64)

func (c countingCounter) Inc(delta int64) { c(delta) }
