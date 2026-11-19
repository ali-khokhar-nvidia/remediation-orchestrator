// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	"github.com/google/uuid"
)

// screentestPipelineIsoScript creates a pipeline run via the screentest
// get_or_create_pipeline_run builtin. Both tenants run this identical script
// under the same logical scope; correct tenant scoping must produce two
// distinct, tenant-anchored screentest_pipeline_runs rows rather than one
// shared row handed back to both tenants.
const screentestPipelineIsoScript = `
def create_pipeline_run():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    run_id = screentest.get_or_create_pipeline_run("pipeline_script.star", "pipeline_entrypoint")
    return {"pipeline_run_id": run_id}

register_workflow(create_pipeline_run)
`

// TestScreentestMT_PipelineRunIsolation is the DCA-8672 phase-3 isolation test:
// it drives the screentest pipeline write path under two tenants through the
// real dispatch -> dynamic activity -> store chain and asserts the resulting
// screentest_pipeline_runs rows do not leak across tenants.
//
// This goes beyond the pipeline store's unit-level cross-tenant test
// (pipeline/store_test.go) by exercising the full tenant-propagation path: a
// tenant-scoped script workflow calls the get_or_create_pipeline_run builtin,
// whose activity resolves the tenant's script_workflow_run and anchors the
// pipeline run to that tenant. The store sources tenant_uuid from
// script_workflow_runs with a tenant-match guard (pipeline/store.go), so a
// cross-tenant reference would insert zero rows -- this test proves that guard
// holds end-to-end under the dynamic loader.
//
// Scope note: screentest_pipeline_* are the only screentest tables carrying
// tenant_uuid today. Isolation on the legacy run/health/tags/locks tables is
// blocked on their schema migrations (DCA-8310/8311/8312) and lands with the
// query-scoping tickets (DCA-8313/8314/8315). End-to-end orchestration dispatch
// under each tenant is blocked on the dynamic dispatch-name migration
// (DCA-8835); both are explicit follow-ups, not covered here.
func TestScreentestMT_PipelineRunIsolation(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	tenantA := registerScreentestTenant(t, env, "tenant-a", screentestTenantTOML)
	tenantB := registerScreentestTenant(t, env, "tenant-b", screentestTenantTOML)

	const scriptName = "screentest_pipeline_iso.star"
	if err := env.AddScriptWithTenant(scriptName, screentestPipelineIsoScript, tenantA.String()); err != nil {
		t.Fatalf("add script for tenant A: %v", err)
	}
	if err := env.AddScriptWithTenant(scriptName, screentestPipelineIsoScript, tenantB.String()); err != nil {
		t.Fatalf("add script for tenant B: %v", err)
	}

	runPipelineForTenant(t, env, scriptName, tenantA)
	runPipelineForTenant(t, env, scriptName, tenantB)

	// Each tenant sees exactly its own pipeline run and never the other's.
	assertTenantPipelineRunCount(t, env, tenantA, 1)
	assertTenantPipelineRunCount(t, env, tenantB, 1)

	// The shared scope did not collapse into a single cross-tenant row: the
	// table holds exactly two rows, one anchored to each tenant.
	assertTotalPipelineRunCount(t, env, 2)
}

// runPipelineForTenant dispatches the pipeline-run script workflow under the
// given tenant and waits for it to complete successfully.
func runPipelineForTenant(t *testing.T, env *TestEnvironment, scriptName string, tenant uuid.UUID) {
	t.Helper()
	run := env.RunWorkflow(scriptName, "create_pipeline_run", nil, WithTenantUUID(tenant.String()))
	if run == nil {
		t.Fatalf("pipeline-run workflow for tenant %s was rejected", tenant)
	}
	if err := run.Get(env.ctx, nil); err != nil {
		t.Fatalf("pipeline-run workflow for tenant %s failed: %v", tenant, err)
	}
}

// assertTenantPipelineRunCount asserts that exactly want rows in
// screentest_pipeline_runs are anchored to the given tenant.
func assertTenantPipelineRunCount(t *testing.T, env *TestEnvironment, tenant uuid.UUID, want int) {
	t.Helper()
	var got int
	if err := env.Pool.QueryRow(env.ctx,
		`SELECT count(*) FROM screentest_pipeline_runs WHERE tenant_uuid = $1`, tenant,
	).Scan(&got); err != nil {
		t.Fatalf("count pipeline runs for tenant %s: %v", tenant, err)
	}
	if got != want {
		t.Errorf("tenant %s pipeline run count = %d, want %d", tenant, got, want)
	}
}

// assertTotalPipelineRunCount asserts the total number of rows in
// screentest_pipeline_runs across all tenants.
func assertTotalPipelineRunCount(t *testing.T, env *TestEnvironment, want int) {
	t.Helper()
	var got int
	if err := env.Pool.QueryRow(env.ctx,
		`SELECT count(*) FROM screentest_pipeline_runs`,
	).Scan(&got); err != nil {
		t.Fatalf("count all pipeline runs: %v", err)
	}
	if got != want {
		t.Errorf("total pipeline run count = %d, want %d", got, want)
	}
}
