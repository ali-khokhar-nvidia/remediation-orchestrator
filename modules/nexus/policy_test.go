// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"go.temporal.io/sdk/activity"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestTenantAllowlistRejectsUnavailableServicesBeforeExternalWork(t *testing.T) {
	for _, cfg := range []ModuleConfig{{}, {Services: []nexuslifecycle.Service{{Endpoint: testEndpoint, Name: "another"}}}} {
		env := newEnv(t)
		m := *testModule
		registerLookup(env, func(_ context.Context, in nexusdiscovery.LookupRequest) (*lookupResult, error) {
			return &lookupResult{Allowed: cfg.Allows(nexuslifecycle.Service{Endpoint: in.Endpoint, Name: in.Service})}, nil
		})
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			ctx = tenantcontext.WithTenantUUID(ctx, testTenantUUID)
			_, err := m.call(ctx, validArgs())
			if err == nil || !strings.Contains(err.Error(), "not enabled for this tenant") {
				return fmt.Errorf("allowlist error=%v", err)
			}
			return nil
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAllowlistDecisionUsesEveryActivityResult(t *testing.T) {
	env := newEnv(t)
	calls := 0
	env.RegisterActivityWithOptions(func(context.Context, nexusdiscovery.LookupRequest) (*lookupResult, error) {
		calls++
		return &lookupResult{Allowed: calls%2 == 1}, nil
	}, activity.RegisterOptions{Name: "nexus/lookup"})
	m := *testModule

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		svc := nexuslifecycle.Service{Endpoint: testEndpoint, Name: testService}
		for i := range 6 {
			got, err := m.lookupService(ctx, svc)
			if err != nil || got.Allowed != (i%2 == 0) {
				return fmt.Errorf("call %d allowed=%t error=%v; want the current activity result", i, got.Allowed, err)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if calls != 6 {
		t.Fatalf("lookup calls=%d, want one per call", calls)
	}
}
