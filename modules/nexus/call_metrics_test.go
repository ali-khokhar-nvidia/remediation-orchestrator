// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// Repeating each call in one run also catches counters accidentally attached to
// cached admission, discovery, or endpoint checks instead of individual calls.
func TestCallCounterIncludesFailuresBeforeDispatch(t *testing.T) {
	for _, tc := range []struct {
		name           string
		wantError      string
		operation      string
		outcome        string
		dispatch       bool
		operationError error
	}{
		{name: "not enabled", wantError: "not enabled for this tenant", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "admission", wantError: "admission refused", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "discovery pending", wantError: "never been successfully discovered", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "discovery exhausted", wantError: "four-hour retry budget", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "discovery activity", wantError: "cache read failed", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "invalid description", wantError: "invalid Nexus module description", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "missing endpoint", wantError: `nexus endpoint "test-modules" does not exist`, operation: testOperation, outcome: "error"},
		{name: "endpoint validation", wantError: "endpoint check refused", operation: testOperation, outcome: "error"},
		{name: "capacity", wantError: "already has 30 Nexus calls in flight", operation: testOperation, outcome: "error"},
		{name: "unknown operation", wantError: "not exposed", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "success", operation: testOperation, outcome: "ok", dispatch: true},
		{name: "empty result", operation: testOperation, outcome: "ok", dispatch: true},
		{
			name: "handler failure", wantError: "no such part", operation: testOperation, outcome: "error", dispatch: true,
			operationError: nexusrpc.NewHandlerErrorf(nexusrpc.HandlerErrorTypeNotFound, "no such part"),
		},
		{name: "timeout", wantError: "timed out", operation: testOperation, outcome: "timeout", dispatch: true},
		{
			name: "cancellation", wantError: "canceled", operation: testOperation, outcome: "canceled", dispatch: true,
			operationError: nexusrpc.NewOperationCanceledErrorf("operation canceled"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var samples []countedCall
			mu := &sync.Mutex{}
			var suite testsuite.WorkflowTestSuite
			suite.SetMetricsHandler(countingHandler{mu: mu, tags: map[string]string{}, calls: &samples})
			env := suite.NewTestWorkflowEnvironment()
			m := *testModule
			registerLookup(env, defaultLookup)
			env.RegisterActivityWithOptions(func(context.Context, nexuslifecycle.AcquireArgs) (struct{}, error) {
				if tc.name == "admission" {
					return struct{}{}, temporal.NewNonRetryableApplicationError("admission refused", "test", nil)
				}
				return struct{}{}, nil
			}, activity.RegisterOptions{Name: "nexus/acquire"})
			args := validArgs()
			switch tc.name {
			case "not enabled":
				registerLookup(env, func(context.Context, nexusdiscovery.LookupRequest) (*lookupResult, error) {
					return &lookupResult{}, nil
				})
			case "discovery pending", "discovery exhausted", "discovery activity", "invalid description":

				env.RegisterActivityWithOptions(func(context.Context, nexusdiscovery.LookupRequest) (*lookupResult, error) {
					switch tc.name {
					case "discovery exhausted":
						return &lookupResult{Allowed: true, LookupResult: nexusdiscovery.LookupResult{Exhausted: true}}, nil
					case "discovery activity":
						return nil, temporal.NewNonRetryableApplicationError("cache read failed", "test", nil)
					case "invalid description":
						return &lookupResult{Allowed: true, LookupResult: nexusdiscovery.LookupResult{Ready: true}}, nil
					default:
						return &lookupResult{Allowed: true}, nil
					}
				}, activity.RegisterOptions{Name: "nexus/lookup"})
			case "unknown operation":
				args.Operation = "script_supplied_invalid_operation"
			}
			env.RegisterActivityWithOptions(func(context.Context, checkEndpointArgs) (*checkEndpointResult, error) {
				if tc.name == "endpoint validation" {
					return nil, temporal.NewNonRetryableApplicationError("endpoint check refused", "test", nil)
				}
				return &checkEndpointResult{Missing: tc.name == "missing endpoint"}, nil
			}, activity.RegisterOptions{Name: "nexus/check_endpoint"})
			if tc.dispatch {
				var result any = &nexusrpc.HandlerStartOperationResultSync[map[string]any]{Value: map[string]any{"ok": true}}
				if tc.name == "empty result" {
					result = &nexusrpc.HandlerStartOperationResultSync[map[string]any]{}
				}
				if tc.operationError != nil {
					result = nil
				}
				options := workflow.NexusOperationOptions{CancellationType: workflow.NexusOperationCancellationTypeWaitCompleted}
				if tc.name == "timeout" {
					// Let the SDK's virtual clock produce a real operation timeout.
					args.TimeoutSeconds = 1
					options.ScheduleToCloseTimeout = time.Second
					result = &nexusrpc.HandlerStartOperationResultAsync{OperationToken: "pending"}
				}
				env.OnNexusOperation(testService, nexusrpc.NewOperationReference[map[string]any, map[string]any](testOperation), args.Args, options).
					Return(result, tc.operationError).Times(2)
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx = tenantcontext.WithTenantUUID(ctx, testTenantUUID)
				ctx = tenantcontext.WithTenantID(ctx, testTenantID)
				ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
				if tc.name == "capacity" {
					for range maxConcurrentCalls {
						future, _ := workflow.NewFuture(ctx)
						stateOf(ctx).pending = append(stateOf(ctx).pending, future)
					}
				}
				for i := range 2 {
					if tc.name == "not enabled" {
						args.Endpoint = fmt.Sprintf("unregistered-endpoint-%d", i)
						args.Service = fmt.Sprintf("unregistered-service-%d", i)
						args.Operation = fmt.Sprintf("unregistered-operation-%d", i)
					}
					_, err := m.call(ctx, args)
					if tc.name == "discovery exhausted" && (err == nil || !strings.Contains(err.Error(), "misconfigured")) {
						return fmt.Errorf("exhaustion was not a normal configuration error: %v", err)
					}
					if tc.wantError == "" {
						if err != nil {
							return err
						}
					} else if err == nil || !strings.Contains(err.Error(), tc.wantError) {
						return fmt.Errorf("call error=%v, want %q", err, tc.wantError)
					}
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			env.AssertExpectations(t)
			mu.Lock()
			defer mu.Unlock()
			count := 0
			for _, sample := range samples {
				if sample.name != metricCallTotal {
					continue
				}
				count++
				if sample.delta != 1 {
					t.Errorf("counter increment=%d, want 1", sample.delta)
				}
				wantTags := map[string]string{
					"nexus_endpoint": testEndpoint, "nexus_service": testService,
					"nexus_operation": tc.operation, "tenant": testTenantID, "outcome": tc.outcome,
				}
				if tc.name == "not enabled" || tc.name == "discovery activity" {
					wantTags["nexus_endpoint"] = "unknown_endpoint"
					wantTags["nexus_service"] = "unknown_service"
				}
				for key, want := range wantTags {
					if got := sample.tags[key]; got != want {
						t.Errorf("counter tag %s=%q, want %q", key, got, want)
					}
				}
			}
			if count != 2 {
				t.Fatalf("counter increments=%d, want exactly one per call (2)", count)
			}
		})
	}
}
