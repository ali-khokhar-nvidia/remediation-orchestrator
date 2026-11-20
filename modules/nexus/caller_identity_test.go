// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"sync"
	"testing"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/internal/nexusidentity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// Header scope must agree with dependency admission and metrics even when
// actor identity and legacy propagation carry different tenant selections.
func TestCallUsesOneExecutionTenantAcrossBoundaries(t *testing.T) {
	propagated := identity.TenantIdentity{TenantUUID: testTenantUUID, TenantID: testTenantID}
	actor := identity.TenantIdentity{
		TenantUUID: "6f1b9a1e-0000-4000-8000-000000000002",
		TenantID:   "tenant-b",
	}
	for _, test := range []struct {
		name             string
		actor            identity.TenantIdentity
		propagated       identity.TenantIdentity
		workflowTenantID string
		want             identity.TenantIdentity
	}{
		{name: "complete actor overrides conflicting propagation", actor: actor, propagated: propagated, want: actor},
		{name: "complete actor without propagation", actor: actor, want: actor},
		{name: "actor UUID alone retains propagation", actor: identity.TenantIdentity{TenantUUID: actor.TenantUUID}, propagated: propagated, want: propagated},
		{name: "actor ID alone retains propagation", actor: identity.TenantIdentity{TenantID: actor.TenantID}, propagated: propagated, want: propagated},
		{name: "legacy propagation without actor", propagated: propagated, want: propagated},
		{name: "workflow metadata supplies missing ID", propagated: identity.TenantIdentity{TenantUUID: testTenantUUID}, workflowTenantID: testTenantID, want: propagated},
		{name: "legacy UUID alone remains usable", propagated: identity.TenantIdentity{TenantUUID: testTenantUUID}, want: identity.TenantIdentity{TenantUUID: testTenantUUID}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var metrics []countedCall
			var suite testsuite.WorkflowTestSuite
			suite.SetMetricsHandler(countingHandler{mu: &sync.Mutex{}, tags: map[string]string{}, calls: &metrics})
			env := suite.NewTestWorkflowEnvironment()
			env.SetWorkerOptions(worker.Options{
				Interceptors: []interceptor.WorkerInterceptor{nexusidentity.NewInterceptor()},
			})
			registerEndpointCheck(env, false)
			registerLookup(env, defaultLookup)
			var admitted nexuslifecycle.AcquireArgs
			env.RegisterActivityWithOptions(func(_ context.Context, in nexuslifecycle.AcquireArgs) (struct{}, error) {
				admitted = in
				return struct{}{}, nil
			}, activity.RegisterOptions{Name: "nexus/acquire"})
			var caller nexusidentity.Caller
			op := nexusrpc.NewSyncOperation(testOperation, func(_ context.Context, _ map[string]any, options nexusrpc.StartOperationOptions) (map[string]any, error) {
				caller = nexusidentity.Read(options.Header)
				return map[string]any{"ok": true}, nil
			})
			if err := nexusdiscovery.RegisterService(env, testService, op); err != nil {
				t.Fatal(err)
			}
			service := nexuslifecycle.Service{Endpoint: testEndpoint, Name: testService}
			module := *testModule
			env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
				ctx = tenantcontext.WithTenantUUID(ctx, test.propagated.TenantUUID)
				ctx = tenantcontext.WithTenantID(ctx, test.propagated.TenantID)
				ctx = tenant.WithWorkflowTenantInfo(ctx, tenant.WorkflowTenantInfo{TenantID: test.workflowTenantID})
				ctx = identity.WithIdentityInWorkflow(ctx, identity.ForWorkflow("caller").WithTenant(test.actor))
				ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
				return module.call(ctx, validArgs())
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if caller.TenantUUID != test.want.TenantUUID || caller.TenantID != test.want.TenantID {
				t.Fatalf("remote caller=%+v, want tenant %+v", caller, test.want)
			}
			if caller.WorkflowID == "" || caller.RunID == "" {
				t.Fatalf("remote caller lost workflow identity: %+v", caller)
			}
			if admitted.Tenant != test.want.TenantUUID || admitted.Service != service {
				t.Fatalf("dependency admission=%+v, want tenant %q and service %+v", admitted, test.want.TenantUUID, service)
			}
			samples := 0
			for _, metric := range metrics {
				if metric.name != metricCallTotal && metric.name != metricCallDuration {
					continue
				}
				samples++
				if got := metric.tags["tenant"]; got != test.want.TenantID {
					t.Errorf("metric %q tenant=%q, want %q", metric.name, got, test.want.TenantID)
				}
			}
			if samples != 2 {
				t.Fatalf("tenant metric samples=%d, want count and duration", samples)
			}
		})
	}
}
