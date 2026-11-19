// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv"
)

// TestScreentestDynamicDispatch_RoutesBareWorkflowName is the DCA-8835
// acceptance test: a screentest workflow dispatched by its BARE registered name
// routes through the dynamic workflow dispatcher to the screentest module and
// runs to completion.
//
// screentest registers bare (unprefixed) workflow names, but the dynamic
// dispatcher resolves the owning module by splitting the type name on "/".
// Without the LegacyWorkflowNames screentest's config declares, the bare name
// has no slash and the dispatcher rejects it with a non-retryable
// DynamicWorkflowRouting error before reaching the module. This test proves the
// dispatcher reads those names from the registry and makes the bare name route.
//
// CleanUpNodeLocksWorkflow is the simplest screentest workflow — no input, a
// single tenant-agnostic node-lock cleanup activity — so the test isolates
// dispatch routing rather than orchestration behavior.
func TestScreentestDynamicDispatch_RoutesBareWorkflowName(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	assertBareScreentestWorkflowCompletes(t, env)
}

func TestNativeEnvironmentRoutesBareScreentestWorkflow(t *testing.T) {
	postgres, err := dbtest.PostgresConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	inner, err := testenv.New(context.Background(), slogt.New(t), testenv.Config{
		TestName: t.Name(), PostgreSQL: postgres, TempDir: t.TempDir(), UseDynamicModuleLoading: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := inner.Close(); err != nil {
			t.Error(err)
		}
	})
	// Only adapt the existing tenant fixture; construction above bypasses the Go wrapper.
	env := &TestEnvironment{T: t}
	env.bind(inner)
	assertBareScreentestWorkflowCompletes(t, env)
}

func assertBareScreentestWorkflowCompletes(t *testing.T, env *TestEnvironment) {
	t.Helper()
	tenantID := "tenant-a"
	tenant := registerScreentestTenant(t, env, tenantID, screentestTenantTOML)

	// Dispatch the bare name with the tenant memo so the dispatcher resolves
	// the tenant's config and constructs the screentest module, exactly as the
	// production worker does.
	opts := client.StartWorkflowOptions{
		ID:        "dca8835-clean-up-node-locks",
		TaskQueue: core.ScriptWorkflowName,
		Memo: map[string]any{
			tenantcontext.WorkflowMemoKeyTenantUUID: tenant.String(),
			tenantcontext.WorkflowMemoKeyTenantID:   tenantID,
		},
	}
	run, err := env.TemporalService.GetClient().ExecuteWorkflow(
		env.ctx, opts, screentest.CleanUpNodeLocksWorkflowName,
	)
	if err != nil {
		t.Fatalf("dispatch bare %q: %v", screentest.CleanUpNodeLocksWorkflowName, err)
	}

	// A routing failure surfaces here as a non-retryable DynamicWorkflowRouting
	// error; clean completion proves the bare name routed to screentest and the
	// workflow (plus its prefixed cleanup activity) executed under the dynamic
	// loader.
	if err := run.Get(env.ctx, nil); err != nil {
		t.Fatalf("bare-name screentest workflow did not route/complete under the dynamic dispatcher: %v", err)
	}
}
