// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/llmsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/insights"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestDynamicModule_Metrics(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("metrics", ""),
	)

	tu := env.CreateTestTenant("metrics-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_metrics.star", `
metrics.define_int_gauge('test_gauge', 'a gauge for testing')

def test_metrics():
    count = metrics.set_int_gauge('test_gauge', 42)
    testing.assert(42, count)

register_workflow(test_metrics)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_metrics.star", "test_metrics", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_FeatureFlags(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("featureflags", ""),
	)

	tu := env.CreateTestTenant("featureflags-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_featureflags.star", `
def test_featureflags():
    enabled = featureflags.is_enabled("nonexistent_flag")
    testing.assert(False, enabled)

register_workflow(test_featureflags)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_featureflags.star", "test_featureflags", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_LLM(t *testing.T) {
	t.Parallel()

	llmSim, err := llmsim.NewLLMSimulator([]string{"dynamic llm response"})
	if err != nil {
		t.Fatalf("failed to create LLM simulator: %v", err)
	}
	_, err = llmSim.Start(t)
	if err != nil {
		t.Fatalf("failed to start LLM simulator: %v", err)
	}
	defer llmSim.Stop()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("llm", llmSim.GetModuleConfig()),
	)

	tu := env.CreateTestTenant("llm-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_llm.star", `
def test_llm():
    resp = llm.chat("hello")
    testing.assert("dynamic llm response", resp)

register_workflow(test_llm)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_llm.star", "test_llm", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if got := llmSim.GetCallCount(); got != 1 {
		t.Fatalf("LLM call count = %d, want 1", got)
	}
}

func TestDynamicModule_Agent(t *testing.T) {
	t.Parallel()

	llmSim, err := llmsim.NewLLMSimulator([]string{"Ready.\n\n```starlark\nchoose(\"DONE\", \"dynamic agent completed\")\n```"})
	if err != nil {
		t.Fatalf("failed to create LLM simulator: %v", err)
	}
	_, err = llmSim.Start(t)
	if err != nil {
		t.Fatalf("failed to start LLM simulator: %v", err)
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

	viewNames := []string{
		"agent_choice_stats_hourly",
		"agent_run_duration_stats_hourly",
		"agent_run_duration_stats_overall",
		"agent_tool_path_stats",
	}
	scheduleIDs := make([]string, 0, len(viewNames))
	for _, viewName := range viewNames {
		scheduleIDs = append(scheduleIDs, "refresh-materialized-view-"+viewName)
	}

	type legacyRefreshMaterializedViewArgs struct {
		ViewName string `json:"view_name"`
	}
	legacyViewName := viewNames[0]
	legacyScheduleID := scheduleIDs[0]
	if createErr := workflowexec.Global().CreateOrUpdateSchedule(
		t.Context(),
		env.TemporalService.GetClient(),
		workflowexec.GlobalScheduleRequest{
			ID:       legacyScheduleID,
			ActionID: legacyScheduleID + "-run",
			Options: client.ScheduleOptions{
				Spec: client.ScheduleSpec{
					Intervals: []client.ScheduleIntervalSpec{{Every: time.Hour}},
				},
				Action: &client.ScheduleWorkflowAction{
					Workflow:  "refresh-materialized-view",
					TaskQueue: env.TemporalWorker.TaskQueue(),
					Args: []any{legacyRefreshMaterializedViewArgs{
						ViewName: legacyViewName,
					}},
				},
			},
		},
	); createErr != nil {
		t.Fatalf("create legacy materialized-view schedule: %v", createErr)
	}
	if pauseErr := temporalutil.PauseSchedule(
		t.Context(),
		env.TemporalService.GetClient(),
		legacyScheduleID,
	); pauseErr != nil {
		t.Fatalf("pause legacy materialized-view schedule: %v", pauseErr)
	}
	legacyBefore, err := env.TemporalService.GetClient().ScheduleClient().
		GetHandle(t.Context(), legacyScheduleID).
		Describe(t.Context())
	if err != nil {
		t.Fatalf("describe legacy materialized-view schedule: %v", err)
	}
	if legacyBefore.Schedule.State == nil || !legacyBefore.Schedule.State.Paused {
		t.Fatal("legacy materialized-view schedule did not start paused")
	}

	syncSchedules := func() *moduleloader.SyncModuleSchedulesResults {
		t.Helper()
		var result moduleloader.SyncModuleSchedulesResults
		run := env.RunGlobalNativeWorkflow("moduleloader/sync_module_schedules", nil)
		if syncErr := run.Get(t.Context(), &result); syncErr != nil {
			t.Fatalf("module schedule sync failed: %v", syncErr)
		}
		if len(result.Errors) != 0 {
			t.Fatalf("module schedule sync errors = %v, want none", result.Errors)
		}
		if result.NumMaterializedViewSchedules != len(viewNames) {
			t.Fatalf(
				"materialized-view schedule count = %d, want %d",
				result.NumMaterializedViewSchedules,
				len(viewNames),
			)
		}
		return &result
	}

	type refreshMaterializedViewArgs struct {
		ViewName       string `json:"view_name"`
		HasUniqueIndex *bool  `json:"has_unique_index,omitempty"`
	}
	assertSchedules := func() {
		t.Helper()

		iter, listErr := env.TemporalService.GetClient().ScheduleClient().List(
			t.Context(),
			client.ScheduleListOptions{},
		)
		if listErr != nil {
			t.Fatalf("list schedules: %v", listErr)
		}
		var gotIDs []string
		for iter.HasNext() {
			entry, nextErr := iter.Next()
			if nextErr != nil {
				t.Fatalf("read schedule list entry: %v", nextErr)
			}
			if strings.HasPrefix(entry.ID, "refresh-materialized-view-") {
				gotIDs = append(gotIDs, entry.ID)
			}
		}
		sort.Strings(gotIDs)
		if !slices.Equal(gotIDs, scheduleIDs) {
			t.Fatalf("materialized-view schedule IDs = %v, want %v", gotIDs, scheduleIDs)
		}

		for i, scheduleID := range scheduleIDs {
			description, describeErr := env.TemporalService.GetClient().ScheduleClient().
				GetHandle(t.Context(), scheduleID).
				Describe(t.Context())
			if describeErr != nil {
				t.Fatalf("describe materialized-view schedule %q: %v", scheduleID, describeErr)
			}
			if description.Schedule.Spec == nil ||
				len(description.Schedule.Spec.Intervals) != 1 ||
				description.Schedule.Spec.Intervals[0].Every != 10*time.Minute ||
				description.Schedule.Spec.Jitter != time.Minute {
				t.Fatalf("schedule %q spec = %#v, want 10m interval and 1m jitter", scheduleID, description.Schedule.Spec)
			}
			action, ok := description.Schedule.Action.(*client.ScheduleWorkflowAction)
			if !ok {
				t.Fatalf("schedule %q action = %T, want workflow action", scheduleID, description.Schedule.Action)
			}
			if action.ID != scheduleID+"-run" {
				t.Fatalf("schedule %q action ID = %q, want %q", scheduleID, action.ID, scheduleID+"-run")
			}
			if action.Workflow != "refresh-materialized-view" {
				t.Fatalf("schedule %q workflow = %v, want refresh-materialized-view", scheduleID, action.Workflow)
			}
			if action.TaskQueue != env.TemporalWorker.TaskQueue() {
				t.Fatalf("schedule %q task queue = %q, want %q", scheduleID, action.TaskQueue, env.TemporalWorker.TaskQueue())
			}
			if len(action.Args) != 1 {
				t.Fatalf("schedule %q args = %d, want 1", scheduleID, len(action.Args))
			}
			payload, ok := action.Args[0].(*commonpb.Payload)
			if !ok {
				t.Fatalf("schedule %q arg = %T, want *commonpb.Payload", scheduleID, action.Args[0])
			}
			var args refreshMaterializedViewArgs
			if decodeErr := converter.GetDefaultDataConverter().FromPayload(payload, &args); decodeErr != nil {
				t.Fatalf("decode schedule %q args: %v", scheduleID, decodeErr)
			}
			if args.ViewName != viewNames[i] {
				t.Fatalf("schedule %q view = %q, want %q", scheduleID, args.ViewName, viewNames[i])
			}
			if args.HasUniqueIndex == nil || !*args.HasUniqueIndex {
				t.Fatalf("schedule %q unique-index policy = %v, want explicit true", scheduleID, args.HasUniqueIndex)
			}
			if description.TypedSearchAttributes.Size() != 0 ||
				action.TypedSearchAttributes.Size() != 0 ||
				len(action.Memo) != 0 {
				t.Fatalf("global schedule %q contains tenant metadata", scheduleID)
			}
		}
	}

	syncSchedules()
	assertSchedules()
	legacyAfter, err := env.TemporalService.GetClient().ScheduleClient().
		GetHandle(t.Context(), legacyScheduleID).
		Describe(t.Context())
	if err != nil {
		t.Fatalf("describe adopted materialized-view schedule: %v", err)
	}
	if !legacyAfter.Info.CreatedAt.Equal(legacyBefore.Info.CreatedAt) {
		t.Fatalf(
			"legacy schedule creation time changed from %s to %s",
			legacyBefore.Info.CreatedAt,
			legacyAfter.Info.CreatedAt,
		)
	}
	if legacyAfter.Schedule.State == nil || !legacyAfter.Schedule.State.Paused {
		t.Fatal("legacy schedule pause state was not preserved")
	}

	tu := env.CreateTestTenant("agent-test").String()
	env.CreateTestTenant("agent-test-b")
	syncSchedules()
	assertSchedules()

	for _, scheduleID := range scheduleIDs {
		run := temporaltest.TriggerScheduledWorkflowRun(
			t,
			t.Context(),
			env.TemporalService.GetClient(),
			scheduleID,
		)
		if refreshErr := run.Get(t.Context(), nil); refreshErr != nil {
			t.Fatalf("materialized-view schedule %q failed: %v", scheduleID, refreshErr)
		}
	}

	if err := env.AddScriptWithTenant("test_dynamic_agent.star", `
def test_agent():
    result = agent.execute(
        "Choose DONE.",
        {"DONE": "Agent completed successfully"},
        [],
        {},
    )
    testing.assert("DONE", result.choice)
    testing.assert("dynamic agent completed", result.description)

register_workflow(test_agent)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_agent.star", "test_agent", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if got := llmSim.GetCallCount(); got != 1 {
		t.Fatalf("LLM call count = %d, want 1", got)
	}

	var agentWorkflowID, agentRunID, agentTenantUUID string
	if err := env.Pool.QueryRow(t.Context(), `
SELECT workflow_id, run_id, tenant_uuid
FROM agent_runs
WHERE parent_workflow_id = @parent_workflow_id AND parent_run_id = @parent_run_id`, pgx.NamedArgs{
		"parent_workflow_id": run.GetID(),
		"parent_run_id":      run.GetRunID(),
	}).Scan(
		&agentWorkflowID,
		&agentRunID,
		&agentTenantUUID,
	); err != nil {
		t.Fatalf("query dynamic Agent run: %v", err)
	}
	if agentTenantUUID != tu {
		t.Fatalf("dynamic Agent tenant UUID = %q, want %q", agentTenantUUID, tu)
	}

	RequireKeywordSearchAttributes(t, describeWorkflowRun(t, env, agentWorkflowID, agentRunID), map[string]string{
		core.SearchAttributeTenantUUID: tu,
	})
}

func TestDynamicModule_LLMTenantConfigIsolation(t *testing.T) {
	t.Parallel()

	startLLMSim := func(response string) *llmsim.LLMSimulator {
		t.Helper()
		llmSim, err := llmsim.NewLLMSimulator([]string{response})
		if err != nil {
			t.Fatalf("failed to create LLM simulator: %v", err)
		}
		if _, err := llmSim.Start(t); err != nil {
			t.Fatalf("failed to start LLM simulator: %v", err)
		}
		return llmSim
	}

	tenantASim := startLLMSim("tenant-a-response")
	defer tenantASim.Stop()
	tenantBSim := startLLMSim("tenant-b-response")
	defer tenantBSim.Stop()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	makeTenant := func(tenantID, llmConfig string) string {
		t.Helper()
		tenantUUID := uuid.New()
		configTOML := fmt.Sprintf(`csp = "test"
datacenter = %q

[modules.testing]

[modules.llm]
%s
`, tenantID, llmConfig)
		if err := env.TenantStore.UpsertDefaultTenant(env.Context(), tenantUUID, tenantID, configTOML); err != nil {
			t.Fatalf("failed to register tenant %s: %v", tenantID, err)
		}
		return tenantUUID.String()
	}

	tenantAUUID := makeTenant("llm-tenant-a", tenantASim.GetModuleConfig())
	tenantBUUID := makeTenant("llm-tenant-b", tenantBSim.GetModuleConfig())

	const scriptName = "test_dynamic_llm_tenant_config_isolation.star"
	const script = `
def test_llm_tenant_config(expected_response):
    """Assert tenant-specific LLM response.

    Args:
        expected_response: string, expected LLM response for this tenant
    """
    resp = llm.chat("hello")
    testing.assert(expected_response, resp)

register_workflow(test_llm_tenant_config)
`
	for _, tenantUUID := range []string{tenantAUUID, tenantBUUID} {
		if err := env.AddScriptWithTenant(scriptName, script, tenantUUID); err != nil {
			t.Fatalf("failed to add script for tenant %s: %v", tenantUUID, err)
		}
	}

	runA := env.RunWorkflow(
		scriptName,
		"test_llm_tenant_config",
		map[string]any{"expected_response": "tenant-a-response"},
		WithTenantUUID(tenantAUUID),
	)
	if err := runA.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant A workflow failed: %v", err)
	}

	runB := env.RunWorkflow(
		scriptName,
		"test_llm_tenant_config",
		map[string]any{"expected_response": "tenant-b-response"},
		WithTenantUUID(tenantBUUID),
	)
	if err := runB.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant B workflow failed: %v", err)
	}

	if got := tenantASim.GetCallCount(); got != 1 {
		t.Fatalf("tenant A LLM call count = %d, want 1", got)
	}
	if got := tenantBSim.GetCallCount(); got != 1 {
		t.Fatalf("tenant B LLM call count = %d, want 1", got)
	}
}

func TestDynamicModule_History(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("history", ""),
	)

	tu := env.CreateTestTenant("history-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_history.star", `
def test_history():
    is_broken = history.is_broken("test-cluster", "test-host")
    testing.assert(False, is_broken)

register_workflow(test_history)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_history.star", "test_history", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_Insights(t *testing.T) {
	t.Parallel()

	const tenantID = "insights-test"
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("history", ""),
		WithModuleConfig("metrics", ""),
		WithModuleConfig("insights", `
interval_secs = 60
allowed_slurm_reason_tags = ["SAFE_TO_AUTOMATE", "HARDWARE_TRIAGE"]
`),
	)

	tenantUUID := env.CreateTestTenant(tenantID)

	const scriptName = "test_dynamic_insights.star"
	if err := env.AddScriptWithTenant(scriptName, `
def test_insights():
    tags = insights.get_allowed_tags()
    testing.assert(["SAFE_TO_AUTOMATE", "HARDWARE_TRIAGE"], tags)

register_workflow(test_insights)
`, tenantUUID.String()); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow(scriptName, "test_insights", nil, WithTenantUUID(tenantUUID.String()))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("schedule sync errors = %v, want none", syncRes.Errors)
	}

	scheduleID := core.TenantScopedScheduleID(tenantUUID.String(), tenantID, insights.BreakFixEffectivenessScheduleID)
	scheduled := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err := scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("scheduled insights workflow failed: %v", err)
	}
}

func TestDynamicModule_NodeRegistry(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("metrics", ""),
		WithModuleConfig("noderegistry", ""),
	)

	tu := env.CreateTestTenant("noderegistry-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_noderegistry.star", `
def test_noderegistry():
    nodes = noderegistry.list_nodes()
    count = 0
    for node in nodes:
        count = count + 1
    testing.assert(0, count)

register_workflow(test_noderegistry)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_noderegistry.star", "test_noderegistry", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_SSH(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("metrics", ""),
		WithModuleConfig("noderegistry", ""),
		WithModuleConfig("featureflags", ""),
		WithModuleConfig("ssh", `
user = "testuser"
allow_insecure_host_key = true
`),
	)

	tu := env.CreateTestTenant("ssh-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_ssh.star", `
_ssh_ref = ssh

def test_ssh_loaded():
    testing.assert(True, True)

register_workflow(test_ssh_loaded)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_ssh.star", "test_ssh_loaded", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_Command(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("metrics", ""),
		WithModuleConfig("noderegistry", ""),
		WithModuleConfig("featureflags", ""),
		WithModuleConfig("ssh", `
user = "testuser"
allow_insecure_host_key = true
`),
		WithModuleConfig("command", `
default_timeout = "30s"
execution_method = "ssh"
`),
	)

	tu := env.CreateTestTenant("command-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_command.star", `
_command_ref = command

def test_command_loaded():
    testing.assert(True, True)

register_workflow(test_command_loaded)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_command.star", "test_command_loaded", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_Kubernetes(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("kubernetes", `
kube_config_path = "/dev/null"
sync_nodes_interval = "1h"
`),
	)

	tu := env.CreateTestTenant("kubernetes-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_kubernetes.star", `
_kubernetes_ref = kubernetes

def test_kubernetes_loaded():
    testing.assert(True, True)

register_workflow(test_kubernetes_loaded)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_kubernetes.star", "test_kubernetes_loaded", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_ScriptNodeRegistryPopulator(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("metrics", ""),
		WithModuleConfig("noderegistry", ""),
		WithModuleConfig("scriptnoderegistrypopulator", ""),
		WithModuleConfig("syncnoderegistry", `
sync_interval = "5m"
populator = "script"
`),
	)

	const tenantID = "scriptnoderegistrypopulator-test"
	tu := env.CreateTestTenant(tenantID).String()

	if err := env.AddScriptWithTenant("test_dynamic_scriptnoderegistrypopulator.star", `
def populate_dynamic_scriptnoderegistry_test():
    """Run the workflow.

    Returns:
        list: workflow result.
    """
    return [{
        "datacenter_node_id": "dynamic-script-node-1",
        "cluster_id": "dynamic-script-cluster",
        "hostname": "dynamic-script-node-1.example.com",
        "updated_at": "2026-05-21T00:00:00Z",
    }]

populate_wf = register_workflow(populate_dynamic_scriptnoderegistry_test)
scriptnoderegistrypopulator.set_noderegistry_populator(
    "populate_dynamic_scriptnoderegistry_test",
    populate_wf,
    data_source = "Static",
)

def verify_dynamic_script_node_synced():
    nodes = list(noderegistry.list_nodes(datacenter_node_id="dynamic-script-node-1"))
    testing.assert(len(nodes), 1)
    testing.assert(nodes[0].cluster_id, "dynamic-script-cluster")
    testing.assert(nodes[0].hostname, "dynamic-script-node-1.example.com")

register_workflow(verify_dynamic_script_node_synced)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tu)
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenantID)
	syncRun, err := env.TenantWorkflowExecutor.Execute(
		ctx,
		env.TemporalService.GetClient(),
		workflowexec.TenantStartRequest{
			ID: workflowexec.LogicalID("test-dynamic-script-populator-sync-" + tu),
			Options: client.StartWorkflowOptions{
				TaskQueue:          core.ScriptWorkflowName,
				WorkflowRunTimeout: 30 * time.Second,
				RetryPolicy: &temporal.RetryPolicy{
					MaximumAttempts: 1,
				},
			},
		},
		"syncnoderegistry/"+noderegistry.PopulateNodeRegistryWorkflowType,
	)
	if err != nil {
		t.Fatalf("failed to start sync workflow: %v", err)
	}
	if err := syncRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("sync workflow failed: %v", err)
	}

	verifyRun := env.RunWorkflow(
		"test_dynamic_scriptnoderegistrypopulator.star",
		"verify_dynamic_script_node_synced",
		nil,
		WithTenantUUID(tu),
	)
	if err := verifyRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("verify workflow failed: %v", err)
	}
}

func TestDynamicModule_Teleport(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("metrics", ""),
		WithModuleConfig("teleport", `
identity_path = "/dev/null"
proxy_address = "test.teleport.example:443"
`),
	)

	tu := env.CreateTestTenant("teleport-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_teleport.star", `
_teleport_ref = teleport

def test_teleport_loaded():
    testing.assert(True, True)

register_workflow(test_teleport_loaded)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_teleport.star", "test_teleport_loaded", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_Slurm(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("metrics", ""),
		WithModuleConfig("noderegistry", ""),
		WithModuleConfig("featureflags", ""),
		WithModuleConfig("ssh", `
user = "testuser"
allow_insecure_host_key = true
`),
		WithModuleConfig("command", `
default_timeout = "30s"
execution_method = "ssh"
`),
		WithModuleConfig("history", ""),
		WithModuleConfig("slurm", `
sync_interval = "1h"
sync_enabled = false
cluster_id = "test-cluster"
breakfix_batch_size = 10
scontrol_node_tag = "scontrol"
disable_rate_limiter = true
skip_real_sync = true
[breakfix_policies]
breakfix_reservation = "breakfix"
allowed_ingest_reservations = ["res_1", "res_2"]
`),
	)

	tu := env.CreateTestTenant("slurm-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_slurm.star", `
def test_slurm_get_cluster_id():
    testing.assert(slurm.get_cluster_id(), "test-cluster")
    policies = slurm.get_breakfix_policies()
    testing.assert(policies.breakfix_reservation, "breakfix")
    testing.assert(policies.allowed_ingest_reservations, ["res_1", "res_2"])

register_workflow(test_slurm_get_cluster_id)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_slurm.star", "test_slurm_get_cluster_id", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_SignalStore(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("metrics", ""),
		WithModuleConfig("signalstore", `
disable_cleanup = true
`),
	)

	tu := env.CreateTestTenant("signalstore-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_signalstore.star", `
_signalstore_ref = signalstore

def test_signalstore_loaded():
    testing.assert(True, True)

register_workflow(test_signalstore_loaded)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_signalstore.star", "test_signalstore_loaded", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestDynamicModule_OCIObjectStorage(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ociobjectstorage", `
user_ocid = "user"
tenancy_ocid = "tenancy"
region = "us-ashburn-1"
fingerprint = "fingerprint"
namespace = "namespace"
`),
	)

	tu := env.CreateTestTenant("ociobjectstorage-test").String()

	if err := env.AddScriptWithTenant("test_dynamic_ociobjectstorage.star", `
_ociobjectstorage_ref = ociobjectstorage

def test_ociobjectstorage_loaded():
    testing.assert(True, True)

register_workflow(test_ociobjectstorage_loaded)
`, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("test_dynamic_ociobjectstorage.star", "test_ociobjectstorage_loaded", nil, WithTenantUUID(tu))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}
