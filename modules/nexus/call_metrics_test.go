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
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/internal/nexusidentity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// Repeating each call in one run also catches counters that count a run or a
// service instead of individual calls.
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
		{name: "admission", wantError: "not available in the current deployment", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "discovery pending", wantError: "never been successfully discovered", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "discovery exhausted", wantError: "four-hour retry budget", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "lookup activity", wantError: "cache read failed", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "invalid description", wantError: "invalid Nexus module description", operation: nexusdiscovery.UnknownOperation, outcome: "error"},
		{name: "missing endpoint", wantError: `nexus endpoint "test-modules" does not exist`, operation: testOperation, outcome: "error"},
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
			args := validArgs()
			registerLookup(env, func(ctx context.Context, in nexuslifecycle.AcquireArgs) (*lookupResult, error) {
				found, err := defaultLookup(ctx, in)
				switch tc.name {
				case "admission":
					found.Unavailable = true
				case "discovery pending":
					found.LookupResult = nexusdiscovery.LookupResult{}
				case "discovery exhausted":
					found.LookupResult = nexusdiscovery.LookupResult{Exhausted: true}
				case "lookup activity":
					return nil, temporal.NewNonRetryableApplicationError("cache read failed", "test", nil)
				case "invalid description":
					found.Description = nexusdiscovery.Description{}
				case "missing endpoint":
					found.EndpointMissing = true
				}
				return found, err
			})
			switch tc.name {
			case "capacity":
				env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{nexusidentity.NewInterceptor()}})
				env.OnNexusOperation(testService, nexusrpc.NewOperationReference[string, string]("occupy"), "", mock.Anything).
					Return(&nexusrpc.HandlerStartOperationResultAsync{OperationToken: "pending"}, nil)
			case "unknown operation":
				args.Operation = "script_supplied_invalid_operation"
			}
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
				if tc.name == "capacity" {
					for range 30 {
						workflow.NewNexusClient(testEndpoint, testService).ExecuteOperation(ctx, "occupy", "", workflow.NexusOperationOptions{})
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
				if tc.name == "not enabled" || tc.name == "lookup activity" {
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
