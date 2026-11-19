// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/llmsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/agent"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestAgentHydration_ReconstructsOnlySelectedTenant(t *testing.T) {
	t.Parallel()

	llmSim, err := llmsim.NewLLMSimulator([]string{
		"Tenant A complete.\n\n```starlark\nchoose(\"DONE\", \"tenant A completed\")\n```",
		"Tenant B complete.\n\n```starlark\nchoose(\"DONE\", \"tenant B completed\")\n```",
	})
	if err != nil {
		t.Fatalf("create LLM simulator: %v", err)
	}
	if _, err := llmSim.Start(t); err != nil {
		t.Fatalf("start LLM simulator: %v", err)
	}
	defer llmSim.Stop()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("llm", llmSim.GetModuleConfig()),
		WithModuleConfig("agent", `
max_iterations = 3
require_approval = false`),
	)

	const (
		scriptName = "test_agent_tenant_hydration.star"
		script     = `
def test_agent():
    result = agent.execute(
        "Choose DONE.",
        {"DONE": "Agent completed successfully"},
        [],
        {},
        label="tenant-hydration",
    )
    testing.assert("DONE", result.choice)

register_workflow(test_agent)
`
	)
	type tenantAgentRun struct {
		tenantID   string
		tenantUUID string
		workflowID string
		runID      string
	}
	runs := []tenantAgentRun{
		{tenantID: "agent-hydration-a"},
		{tenantID: "agent-hydration-b"},
	}
	for i := range runs {
		runs[i].tenantUUID = env.CreateTestTenant(runs[i].tenantID).String()
		if err := env.AddScriptWithTenant(scriptName, script, runs[i].tenantUUID); err != nil {
			t.Fatalf("add Agent script for tenant %s: %v", runs[i].tenantUUID, err)
		}
		workflowRun := env.RunWorkflow(scriptName, "test_agent", nil, WithTenantUUID(runs[i].tenantUUID))
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("run Agent workflow for tenant %s: %v", runs[i].tenantUUID, err)
		}
		if err := env.Pool.QueryRow(t.Context(), `
SELECT workflow_id, run_id
FROM agent_runs
WHERE tenant_uuid = @tenant_uuid
  AND parent_workflow_id = @parent_workflow_id
  AND parent_run_id = @parent_run_id`, pgx.NamedArgs{
			"tenant_uuid":        runs[i].tenantUUID,
			"parent_workflow_id": workflowRun.GetID(),
			"parent_run_id":      workflowRun.GetRunID(),
		}).Scan(
			&runs[i].workflowID,
			&runs[i].runID,
		); err != nil {
			t.Fatalf("query Agent run for tenant %s: %v", runs[i].tenantUUID, err)
		}
		RequireKeywordSearchAttributes(t, describeWorkflowRun(t, env, runs[i].workflowID, runs[i].runID), map[string]string{
			core.SearchAttributeTenantUUID: runs[i].tenantUUID,
		})
		if _, err := env.Pool.Exec(t.Context(), `
DELETE FROM agent_runs
WHERE tenant_uuid = @tenant_uuid AND workflow_id = @workflow_id AND run_id = @run_id`, pgx.NamedArgs{
			"tenant_uuid": runs[i].tenantUUID,
			"workflow_id": runs[i].workflowID,
			"run_id":      runs[i].runID,
		}); err != nil {
			t.Fatalf("delete Agent run for tenant %s: %v", runs[i].tenantUUID, err)
		}
	}

	runHydration := func(tenantID, tenantUUID string) agent.HydrateAgentsResult {
		t.Helper()
		ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
		ctx = tenantcontext.WithTenantIDInContext(ctx, tenantID)
		workflowRun, err := env.TenantWorkflowExecutor.Execute(
			ctx,
			env.TemporalService.GetClient(),
			workflowexec.TenantStartRequest{
				ID: workflowexec.AutoID(),
				Options: client.StartWorkflowOptions{
					TaskQueue:          env.TemporalWorker.TaskQueue(),
					WorkflowRunTimeout: time.Minute,
				},
			},
			agent.ModuleName+"/"+agent.HydrateAgentsWorkflowName,
			agent.HydrateAgentsArgs{},
		)
		if err != nil {
			t.Fatalf("start Agent hydration: %v", err)
		}
		var result agent.HydrateAgentsResult
		if err := workflowRun.Get(ctx, &result); err != nil {
			t.Fatalf("run Agent hydration: %v", err)
		}
		return result
	}

	defaultResult := runHydration(tenant.DefaultTenantID, tenant.DefaultTenantUUID.String())
	if defaultResult != (agent.HydrateAgentsResult{SkippedCount: 2}) {
		t.Fatalf("default hydration result = %+v, want two skipped workflows", defaultResult)
	}

	tenantAResult := runHydration(runs[0].tenantID, runs[0].tenantUUID)
	if tenantAResult != (agent.HydrateAgentsResult{ProcessedCount: 1}) {
		t.Fatalf("tenant A hydration result = %+v, want one processed workflow", tenantAResult)
	}

	for i, run := range runs {
		var count int
		if err := env.Pool.QueryRow(t.Context(), `
SELECT COUNT(*)
FROM agent_runs
WHERE tenant_uuid = @tenant_uuid AND workflow_id = @workflow_id AND run_id = @run_id`, pgx.NamedArgs{
			"tenant_uuid": run.tenantUUID,
			"workflow_id": run.workflowID,
			"run_id":      run.runID,
		}).Scan(&count); err != nil {
			t.Fatalf("count hydrated Agent run for tenant %s: %v", run.tenantUUID, err)
		}
		wantCount := 0
		if i == 0 {
			wantCount = 1
		}
		if count != wantCount {
			t.Fatalf("hydrated Agent rows for tenant %s = %d, want %d", run.tenantUUID, count, wantCount)
		}
	}
}
