// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// pollUntilMT ticks check every 150ms until it returns true or 30s elapses, then
// fails with timeoutMsg. The integration package splits each test file into its
// own bazel target (# gazelle:go_test file), so this mirrors the unexported
// pollUntil that other screentest test files keep privately rather than sharing.
func pollUntilMT(t *testing.T, timeoutMsg string, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(timeoutMsg)
		case <-ticker.C:
		}
	}
}

// minimalScreentestValidator is a pass-all validator with no side effects: every
// node group it sees converges immediately and it writes nothing to the pipeline
// tables. That isolates orchestration startup and tenant routing (Layer A) from
// the pipeline-write path Layer B exercises. The entrypoint the orchestrator
// dispatches is the function name prefixed with "screen_test_", so
// validate_group is reached as "screen_test_validate_group".
//
// The Args docstring is load-bearing, not decoration: validator arg types are
// parsed from the docstring (scriptrt.NewArgTypes), and the phase runner only
// passes the arguments listed in the entrypoint's ArgTypes. Omit it and
// node_group is never declared, so the validator is invoked with no arguments.
const minimalScreentestValidator = `
def validate_group(node_group):
    """Pass-all validator.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: the validation result.
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }

validator = register_workflow(validate_group)
screentest.validator(validator)
`

// TestScreentestMT_OrchestrationStartsPerTenant dispatches the real
// ScreenTestOrchestrationWorkflow through the same tenant execution boundary
// as the production UI handler under two tenants on one dynamic-loader
// deployment. It asserts each run (a) has the boundary's physical ID and
// ownership metadata, (b) reaches the RUNNING checkpoint, which only happens
// after per-tenant module construction, script resolution, and the node fetch
// all succeed, and (c) selects exactly its own seeded node set.
//
// The tenants seed distinct node counts (2 vs 3) under random (non-default)
// tenant UUIDs, and each run selects its nodes explicitly, resolved through the
// tenant-scoped node registry: had the memo tenant not reached that registry
// query, the run would resolve to the default tenant, find none of its
// requested hostnames, and fail the fetch. Distinct nonzero counts prove
// tenant propagation; they cannot prove the tenant predicate filters anything,
// because with disjoint explicit selections a predicate-less query would
// return the same hostnames. The cross-tenant subtest at the end supplies the
// negative half: a run under one tenant requesting the other tenant's
// hostnames must fail the fetch.
func TestScreentestMT_OrchestrationStartsPerTenant(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	const scriptName = "mt_orch_validator.star"

	tenants := []struct {
		id      string
		uuid    uuid.UUID
		nodeIDs []string
	}{
		{id: "tenant-a", nodeIDs: []string{"a-node01", "a-node02"}},
		{id: "tenant-b", nodeIDs: []string{"b-node01", "b-node02", "b-node03"}},
	}
	for i := range tenants {
		tenants[i].uuid = registerScreentestTenant(t, env, tenants[i].id, screentestTenantTOML)
		if err := env.AddScriptWithTenant(scriptName, minimalScreentestValidator, tenants[i].uuid.String()); err != nil {
			t.Fatalf("upload validator for %s: %v", tenants[i].id, err)
		}
		SeedRegistryNodesForTenant(t, env, tenants[i].uuid, tenants[i].nodeIDs...)
	}

	wfClient := env.TemporalService.GetClient()

	for _, tn := range tenants {
		t.Run(tn.id, func(t *testing.T) {
			run := startTenantScreentestOrchestration(t, env, wfClient, tn.id, tn.uuid, "mt-orch-"+tn.id, screentest.ScreenTestOptions{
				NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: tn.nodeIDs},
				MaxParallelTests: 1,
				SieveConfig:      &screentest.SieveConfig{SieveEnabled: true, MinimumGroupSize: 1},
				EntrypointName:   "screen_test_validate_group",
				ScriptName:       scriptName,
				Tags:             []string{"dca-8672-mt"},
			})
			// Stop the run from outliving the test if a later assertion fails.
			// Background context: env.ctx may already be canceled at cleanup.
			t.Cleanup(func() { _ = wfClient.CancelWorkflow(context.Background(), run.GetID(), run.GetRunID()) })

			// (a) Reaching RUNNING proves the bare orchestrator name routed to the
			// tenant's dynamically-loaded screentest module and got past script
			// resolution and the tenant-scoped node fetch. A pass-all validator on
			// a handful of nodes can converge sub-second, so accept COMPLETED as
			// "started cleanly and then some"; a terminal failure status is a real
			// regression and fails fast.
			pollUntilMT(t, "orchestration never started cleanly for "+tn.id, func() bool {
				// Read as the tenant: GetScreenTestRun is tenant-scoped (DCA-8313),
				// so a tenant-less context would resolve to the default tenant and
				// never see this tenant's run. Production callers carry the tenant
				// via middleware/propagator; this direct DB read must supply it.
				tenantCtx := tenantcontext.WithTenantUUIDInContext(env.ctx, tn.uuid.String())
				r, err := screentest.GetScreenTestRun(tenantCtx, env.Pool, run.GetRunID())
				if err != nil {
					return false
				}
				switch r.Status {
				case screentest.ScreenTestRunStatusRunning, screentest.ScreenTestRunStatusCompleted:
					return true
				case screentest.ScreenTestRunStatusFailed,
					screentest.ScreenTestRunStatusCanceled,
					screentest.ScreenTestRunStatusTerminated,
					screentest.ScreenTestRunStatusTimedOut:
					t.Fatalf("orchestration for %s ended in %s, expected a clean start", tn.id, r.Status)
				}
				return false
			})

			// (b) The orchestrator's candidate universe is exactly this tenant's
			// seeded nodes. GetNodeCount returns len(candidate nodes) fixed at
			// tracker creation, so the count is stable once the post-RUNNING query
			// handler is live; poll past the brief window where the pre-start
			// handler still answers with zero.
			var state screentest.TrackerStateQuery
			pollUntilMT(t, "tracker_state node count never settled for "+tn.id, func() bool {
				resp, err := wfClient.QueryWorkflow(env.ctx, run.GetID(), "", "tracker_state")
				if err != nil {
					return false
				}
				if err := resp.Get(&state); err != nil {
					t.Fatalf("decode tracker_state for %s: %v", tn.id, err)
				}
				return state.NodeCounts.Total > 0
			})
			if state.NodeCounts.Total != len(tn.nodeIDs) {
				t.Fatalf("%s orchestrator saw %d candidate nodes, want %d (tenant-scoped node fetch dropped nodes)",
					tn.id, state.NodeCounts.Total, len(tn.nodeIDs))
			}
		})
	}

	// The negative half of the isolation proof: tenant-a requesting tenant-b's
	// hostnames must fail candidate fetching with the missing-node error,
	// because the registry query's tenant_uuid predicate hides tenant-b's
	// rows. Were that predicate dropped, the nodes would resolve and the run
	// would start — the positive subtests above cannot catch that.
	t.Run("cross-tenant-selection-fails", func(t *testing.T) {
		run := startTenantScreentestOrchestration(t, env, wfClient, tenants[0].id, tenants[0].uuid, "mt-orch-cross-tenant", screentest.ScreenTestOptions{
			NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: tenants[1].nodeIDs},
			MaxParallelTests: 1,
			SieveConfig:      &screentest.SieveConfig{SieveEnabled: true, MinimumGroupSize: 1},
			EntrypointName:   "screen_test_validate_group",
			ScriptName:       scriptName,
			Tags:             []string{"dca-8672-mt"},
		})
		t.Cleanup(func() { _ = wfClient.CancelWorkflow(context.Background(), run.GetID(), run.GetRunID()) })

		// The missing-hostname fetch failure is non-retryable, so the workflow
		// terminates promptly with the fetch error rather than retrying out
		// the timeout.
		wfErr := run.Get(env.ctx, nil)
		if wfErr == nil {
			t.Fatal("orchestration under tenant-a resolved tenant-b's nodes; candidate fetch is not tenant-scoped")
		}
		if !strings.Contains(wfErr.Error(), "not found in node registry") {
			t.Fatalf("expected missing-node fetch failure, got: %v", wfErr)
		}
	})
}

func startTenantScreentestOrchestration(
	t *testing.T,
	env *TestEnvironment,
	workflowClient client.Client,
	tenantID string,
	tenantUUID uuid.UUID,
	logicalWorkflowID string,
	options screentest.ScreenTestOptions,
) client.WorkflowRun {
	t.Helper()

	startContext := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantUUID.String())
	startContext = tenantcontext.WithTenantIDInContext(startContext, tenantID)
	run, err := env.TenantWorkflowExecutor.Execute(
		startContext,
		workflowClient,
		workflowexec.TenantStartRequest{
			ID: workflowexec.LogicalID(logicalWorkflowID),
			Options: client.StartWorkflowOptions{
				TaskQueue: core.ScriptWorkflowName,
			},
		},
		screentest.ScreenTestOrchestrationWorkflowName,
		options,
	)
	if err != nil {
		t.Fatalf("dispatch orchestrator for %s: %v", tenantID, err)
	}

	wantWorkflowID := tenantID + ":" + tenantUUID.String() + ":" + logicalWorkflowID
	if run.GetID() != wantWorkflowID {
		t.Fatalf("orchestrator workflow ID = %q, want %q", run.GetID(), wantWorkflowID)
	}
	execution := DescribeWorkflowExecution(t, env, run)
	requireWorkflowTenantMemo(t, execution, tenantID, tenantUUID.String())
	RequireKeywordSearchAttributes(t, execution, map[string]string{
		workflowexec.SearchAttributeTenantUUID: tenantUUID.String(),
	})
	return run
}

func requireWorkflowTenantMemo(
	t *testing.T,
	execution *workflowservice.DescribeWorkflowExecutionResponse,
	wantTenantID string,
	wantTenantUUID string,
) {
	t.Helper()

	memoFields := execution.GetWorkflowExecutionInfo().GetMemo().GetFields()
	for _, expected := range []struct {
		key  string
		want string
	}{
		{key: tenantcontext.WorkflowMemoKeyTenantUUID, want: wantTenantUUID},
		{key: tenantcontext.WorkflowMemoKeyTenantID, want: wantTenantID},
	} {
		payload, ok := memoFields[expected.key]
		if !ok {
			t.Fatalf("expected workflow memo %q to be present", expected.key)
		}
		var got string
		if err := converter.GetDefaultDataConverter().FromPayload(payload, &got); err != nil {
			t.Fatalf("decode workflow memo %q: %v", expected.key, err)
		}
		if got != expected.want {
			t.Fatalf("workflow memo %q = %q, want %q", expected.key, got, expected.want)
		}
	}
}

// pipelineWritingValidator drives one PHASE_STARTED transition per node through
// the touchless-pipeline builtins: it creates (or reuses) a pipeline run anchored
// to its own script_workflow_run, then records a transition for every node in the
// group. The pipeline run's tenant_uuid is sourced from that script_workflow_run
// and the transition's hostname -> datacenter_node_id resolution goes through
// tenant-scoped Node Registry rows, so running this under two tenants is what
// produces tenant-partitioned pipeline rows for Layer B to assert on.
//
// The Args docstring declares node_group's type; without it the phase runner
// passes no node_group and the validator fails on entry.
const pipelineWritingValidator = `
def validate_group(node_group):
    """Pass-all validator that records a pipeline transition per node.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: the validation result.
    """
    pipeline_run_id = screentest.get_or_create_pipeline_run(
        "mt_pipeline_validator.star",
        "screen_test_validate_group",
    )
    for hostname in node_group.nodes:
        screentest.apply_node_transition(
            screentest.pipeline_node_transition_args(
                pipeline_run_id,
                hostname,
                "PHASE_STARTED",
                "SNST",
                test_workflow_name = "mt_pipeline_validator",
            ),
            screentest.pipeline_node_state_args(
                hostname,
                "SNST",
                "IN_PROGRESS",
                "SNST",
                current_test_workflow_name = "mt_pipeline_validator",
            ),
        )
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }

validator = register_workflow(validate_group)
screentest.validator(validator)
`

// TestScreentestMT_PipelineRunsIsolatedPerTenant runs a full orchestration to
// COMPLETED under each of two tenants with a validator that calls
// get_or_create_pipeline_run + apply_node_transition, then asserts every
// screentest_pipeline_runs and screentest_pipeline_node_transitions row is owned
// by the tenant that produced it and references only that tenant's nodes.
//
// Each tenant's nodes resolve to a disjoint datacenter_node_id namespace
// (dcn-a-* vs dcn-b-*) via per-tenant Node Registry rows, so a transition
// tagged with tenant A yet referencing a dcn-b node -- or any row under a third
// tenant_uuid -- is an unambiguous isolation break.
func TestScreentestMT_PipelineRunsIsolatedPerTenant(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	const scriptName = "mt_pipeline_validator.star"

	tenants := []struct {
		id      string
		uuid    uuid.UUID
		nodeIDs []string
	}{
		{id: "tenant-a", nodeIDs: []string{"a-node01", "a-node02"}},
		{id: "tenant-b", nodeIDs: []string{"b-node01", "b-node02", "b-node03"}},
	}
	// dcnFor maps a seeded slurm node_id to its datacenter_node_id; the "dcn-a-"
	// / "dcn-b-" prefixes keep each tenant's nodes in a disjoint, checkable
	// namespace.
	dcnFor := func(nodeID string) string { return "dcn-" + nodeID }
	seedTenantRegistryNode := func(tenantUUID uuid.UUID, hostname string) {
		t.Helper()
		if _, err := env.Pool.Exec(env.ctx, `
			INSERT INTO datacenter_nodes (
				tenant_uuid, datacenter_node_id, cluster_id, hostname, version,
				sync_status, last_synced_at, synced_by
			)
			VALUES (
				@tenant_uuid, @datacenter_node_id, 'test-cluster', @hostname, 0,
				'current', NOW(), 'integration-test-seed'
			)
		`, pgx.NamedArgs{
			"tenant_uuid":        tenantUUID,
			"datacenter_node_id": dcnFor(hostname),
			"hostname":           hostname,
		}); err != nil {
			t.Fatalf("seed node registry row for %s/%s: %v", tenantUUID, hostname, err)
		}
	}

	for i := range tenants {
		tenants[i].uuid = registerScreentestTenant(t, env, tenants[i].id, screentestTenantTOML)
		if err := env.AddScriptWithTenant(scriptName, pipelineWritingValidator, tenants[i].uuid.String()); err != nil {
			t.Fatalf("upload validator for %s: %v", tenants[i].id, err)
		}
		for _, nodeID := range tenants[i].nodeIDs {
			seedTenantRegistryNode(tenants[i].uuid, nodeID)
		}
	}

	wfClient := env.TemporalService.GetClient()

	for _, tn := range tenants {
		run := startTenantScreentestOrchestration(t, env, wfClient, tn.id, tn.uuid, "mt-pipeline-"+tn.id, screentest.ScreenTestOptions{
			NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: tn.nodeIDs},
			MaxParallelTests: 1,
			SieveConfig:      &screentest.SieveConfig{SieveEnabled: true, MinimumGroupSize: 1},
			EntrypointName:   "screen_test_validate_group",
			ScriptName:       scriptName,
			Tags:             []string{"dca-8672-mt-pipeline"},
		})
		// The completion checkpoint runs only after every phase -- and thus every
		// validator child and its apply_node_transition activity -- has finished, so
		// COMPLETED guarantees all pipeline writes are committed before we read them.
		pollUntilMT(t, "orchestration never reached COMPLETED for "+tn.id, func() bool {
			// Tenant-scoped read (DCA-8313): supply the tenant explicitly since
			// env.ctx carries none and would otherwise resolve to the default tenant.
			tenantCtx := tenantcontext.WithTenantUUIDInContext(env.ctx, tn.uuid.String())
			r, err := screentest.GetScreenTestRun(tenantCtx, env.Pool, run.GetRunID())
			if err != nil {
				return false
			}
			switch r.Status {
			case screentest.ScreenTestRunStatusCompleted:
				return true
			case screentest.ScreenTestRunStatusFailed,
				screentest.ScreenTestRunStatusCanceled,
				screentest.ScreenTestRunStatusTerminated,
				screentest.ScreenTestRunStatusTimedOut:
				t.Fatalf("orchestration for %s ended in %s, expected COMPLETED", tn.id, r.Status)
			}
			return false
		})
	}

	// No pipeline row may belong to a tenant other than the two under test: a
	// stray row would mean a write escaped tenant scoping entirely (e.g. fell
	// back to the default tenant).
	tenantA, tenantB := tenants[0].uuid, tenants[1].uuid
	assertNoForeignTenantRows := func(table string) {
		var foreign int
		if err := env.Pool.QueryRow(env.ctx,
			"SELECT COUNT(*) FROM "+table+" WHERE tenant_uuid <> @a AND tenant_uuid <> @b",
			pgx.NamedArgs{"a": tenantA, "b": tenantB}).Scan(&foreign); err != nil {
			t.Fatalf("count foreign-tenant rows in %s: %v", table, err)
		}
		if foreign != 0 {
			t.Fatalf("%s has %d row(s) owned by neither tenant under test", table, foreign)
		}
	}
	assertNoForeignTenantRows("screentest_pipeline_runs")
	assertNoForeignTenantRows("screentest_pipeline_node_transitions")

	// distinctTransitionDCNs returns the datacenter_node_ids a tenant's transitions
	// touched, sorted for stable comparison.
	distinctTransitionDCNs := func(tenantUUID uuid.UUID) []string {
		rows, err := env.Pool.Query(env.ctx, `
			SELECT DISTINCT datacenter_node_id
			FROM screentest_pipeline_node_transitions
			WHERE tenant_uuid = @t`, pgx.NamedArgs{"t": tenantUUID})
		if err != nil {
			t.Fatalf("query distinct transition dcns for %s: %v", tenantUUID, err)
		}
		defer rows.Close()
		var dcns []string
		for rows.Next() {
			var dcn string
			if err := rows.Scan(&dcn); err != nil {
				t.Fatalf("scan dcn: %v", err)
			}
			dcns = append(dcns, dcn)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate dcns: %v", err)
		}
		slices.Sort(dcns)
		return dcns
	}

	for _, tn := range tenants {
		// At least one pipeline run is anchored to this tenant: get_or_create ran
		// under its orchestration and the row inherited the tenant from the
		// validator's script_workflow_run.
		var runCount int
		if err := env.Pool.QueryRow(env.ctx,
			"SELECT COUNT(*) FROM screentest_pipeline_runs WHERE tenant_uuid = @t",
			pgx.NamedArgs{"t": tn.uuid}).Scan(&runCount); err != nil {
			t.Fatalf("count pipeline runs for %s: %v", tn.id, err)
		}
		if runCount < 1 {
			t.Fatalf("%s: expected at least one pipeline run, got %d", tn.id, runCount)
		}

		// This tenant's transitions reference exactly its own nodes -- never the
		// sibling's -- proving the orchestration-driven writes stayed tenant-scoped
		// end to end (pipeline run anchor + Node Registry hostname resolution + row tagging).
		want := make([]string, len(tn.nodeIDs))
		for i, nodeID := range tn.nodeIDs {
			want[i] = dcnFor(nodeID)
		}
		slices.Sort(want)
		got := distinctTransitionDCNs(tn.uuid)
		if !slices.Equal(got, want) {
			t.Fatalf("%s transitions touched dcns %v, want %v (tenant-scoped pipeline writes leaked or dropped nodes)",
				tn.id, got, want)
		}
	}
}
