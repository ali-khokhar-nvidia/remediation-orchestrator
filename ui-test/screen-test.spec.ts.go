// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package uitest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline/pipelinetest"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// Minimal test script for UI testing - just enough to seed a workflow ID for screenshot tests.
const minimalTestScript = `
def simple_test(node_group):
    """
    Simple test that always passes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "known_bad_nodes": {},
        "log_path": "/tmp/test.log",
        "repro_cmd": "",
        "failed_test": "",
        "failure_reason": ""
    }

simple_wf = register_workflow(simple_test)
screentest.validator(simple_wf)
`

const scriptWithMultipleEntrypoints = `
def test1(node_group):
    """
    Simple test that always passes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "known_bad_nodes": {},
        "log_path": "/tmp/test.log",
        "repro_cmd": "",
        "failed_test": "",
        "failure_reason": ""
    }

wf1 = register_workflow(test1)
screentest.validator(wf1)

def test2(node_group):
    """
    Simple test that always passes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "known_bad_nodes": {},
        "log_path": "/tmp/test.log",
        "repro_cmd": "",
        "failed_test": "",
        "failure_reason": ""
	}

wf2 = register_workflow(test2)
screentest.validator(wf2)
`

// launchArgsTestScript registers a validator whose launch_args_config exercises
// every widget shape of the grouped launch-args form: grouped booleans, a
// multi-select (choices + multi), a single-select (choices), a select whose
// empty default renders the "(unset)" option, an order hint, and an ungrouped
// arg that lands in the trailing "Other" section, plus the multiline +
// placeholder pair (a short-default multiline arg proves the flag, not the
// long-default heuristic, selects the textarea).
const launchArgsTestScript = `
def launch_args_demo(node_group, launch_args):
    """
    Validator used only to render the grouped launch-args form in UI tests.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.
        launch_args: dict[string:any], the launch arguments for this run.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "known_bad_nodes": {},
        "log_path": "/tmp/test.log",
        "repro_cmd": "",
        "failed_test": "",
        "failure_reason": ""
    }

la_wf = register_workflow(launch_args_demo)
# order hints deliberately fight declaration order so the UI test proves the
# feature: gate_posture (order 5) pulls "Tuning" ahead of "SNST tests"/"FAST",
# and nvssvt_tests (order 10) renders before enable_eud (order 20) within SNST.
screentest.validator(la_wf, launch_args_config = [
    {"name": "enable_eud", "type": "boolean", "default": True, "group": "SNST tests", "order": 20, "description": "SNST EUD toggle"},
    {"name": "nvssvt_tests", "type": "string", "default": "dgemm,fma", "group": "SNST tests", "order": 10, "choices": ["dgemm", "fma", "nccl"], "multi": True, "description": "NVSSVT sub-checks (multi-select CSV)"},
    {"name": "fast_link_mode", "type": "string", "default": "in-rack", "group": "FAST", "choices": ["in-rack", "across-racks"], "description": "fast-link coverage mode"},
    {"name": "gate_posture", "type": "string", "default": "", "group": "Tuning", "order": 5, "choices": ["observe", "enforce"], "description": "gate posture (default empty -> (unset))"},
    {"name": "free_text", "type": "string", "default": "x", "placeholder": "inherited from the cluster stamp", "description": "ungrouped plain input"},
    {"name": "contract_doc", "type": "string", "default": "", "group": "Tuning", "multiline": True, "placeholder": "# paste the contract document (TOML)", "description": "multiline forces a textarea even with an empty default"},
])
`

// flatArgsTestScript registers a validator whose launch_args_config declares no
// groups; the form must fall back to a single flat grid (no <details> sections).
const flatArgsTestScript = `
def flat_launch_args(node_group, launch_args):
    """
    Validator with ungrouped launch args, used to assert the flat-grid fallback.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.
        launch_args: dict[string:any], the launch arguments for this run.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "known_bad_nodes": {},
        "log_path": "/tmp/test.log",
        "repro_cmd": "",
        "failed_test": "",
        "failure_reason": ""
    }

fla_wf = register_workflow(flat_launch_args)
screentest.validator(fla_wf, launch_args_config = [
    {"name": "iterations", "type": "number", "default": 3, "description": "iteration count"},
    {"name": "verbose", "type": "boolean", "default": False, "description": "verbose logging"},
])
`

// registerThresholdOverridePipelines registers the pipelines the overrides UI
// test files overrides against, since the store takes overrides only for a
// pipeline a tick has registered, with the phases the test files them on
func registerThresholdOverridePipelines(ctx context.Context, env *integration.TestEnvironment) error {
	domainPhases := func(phases ...pipeline.PhaseType) []pipeline.SpecPhase {
		out := make([]pipeline.SpecPhase, 0, len(phases))
		for _, phase := range phases {
			out = append(out, pipeline.SpecPhase{Name: phase, ScopeLevel: pipeline.ScopeLevelDomain})
		}
		return out
	}
	if err := pipelinetest.RegisterPipeline(ctx, env.Pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag,
		domainPhases(pipeline.PhaseMNST, pipeline.PhaseMRST, pipeline.PhaseWLST)); err != nil {
		return err
	}
	return pipelinetest.RegisterPipeline(ctx, env.Pool, pipeline.TouchlessPipelineSpecScope(), pipeline.E2ETouchlessSpecPipelineTag,
		domainPhases(pipeline.PhaseMRST))
}

func init() {
	RegisterBeforeEnvStartedSetup("screen-test-domain-threshold-overrides.spec.ts", func() []integration.TestOption {
		return []integration.TestOption{
			integration.WithTestUserRole("admin"),
			integration.WithAdditionalConfig("slurm", `
topology_enabled = true

[rack_naming_pattern]
node_id_pattern = "(nvl72\\d+)-T(\\d+)"
rack_name_match_group = 1
node_index_match_group = 2
nodes_per_rack = 18
`),
		}
	})

	RegisterAfterEnvStartedSetup("screen-test-domain-threshold-overrides.spec.ts", func(env *integration.TestEnvironment) {
		ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenant.DefaultTenantUUID.String())
		if _, err := slurm.PrepopulateDB(ctx, env.Pool, 2, 1, 1, true, true, false); err != nil {
			env.T.Fatalf("seed Slurm topology for the default tenant: %v", err)
		}
		if err := registerThresholdOverridePipelines(ctx, env); err != nil {
			env.T.Fatalf("register pipelines for the default tenant: %v", err)
		}
		PassDataToPlaywrightTest(env.T, "screen-test-domain-threshold-overrides.spec.ts", map[string]string{
			"DOMAIN": "nvl72001",
		})

		// The Go server outlives Playwright retries, so each attempt gets its own tenant with no overrides.
		var tenantSequence atomic.Int64
		env.MaestroMux.HandleFunc("POST /test/screen-test/domain-threshold-overrides/tenant", func(w http.ResponseWriter, r *http.Request) {
			tenantUUID := uuid.New()
			tenantID := fmt.Sprintf("threshold-override-tenant-b-%d", tenantSequence.Add(1))
			if err := env.TenantStore.UpsertDefaultTenant(r.Context(), tenantUUID, tenantID, env.TenantConfigTOML()); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			// The request context carries the default tenant, which would win over this UUID.
			ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantUUID.String())
			if _, err := slurm.PrepopulateDB(ctx, env.Pool, 2, 1, 1, true, true, false); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if err := registerThresholdOverridePipelines(ctx, env); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]string{"TENANT_B_UUID": tenantUUID.String()}); err != nil {
				env.Logger().Error("write threshold override tenant", "error", err)
			}
		})

		env.MaestroMux.HandleFunc("POST /test/screen-test/domain-threshold-overrides/{overrideID}/consume", func(w http.ResponseWriter, r *http.Request) {
			overrideID, err := strconv.ParseInt(r.PathValue("overrideID"), 10, 64)
			if err != nil || overrideID <= 0 {
				http.Error(w, "override ID must be positive", http.StatusBadRequest)
				return
			}
			result, err := pipeline.MarkPipelineDomainThresholdOverridesUsed(r.Context(), env.Pool, pipeline.MarkPipelineDomainThresholdOverridesUsedArgs{
				Scope:       pipeline.TouchlessPipelineScope(),
				OverrideIDs: []int64{overrideID},
				UsedAt:      time.Now().UTC(),
			})
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if len(result.Overrides) != 1 {
				http.Error(w, "active threshold override not found", http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	})

	RegisterBeforeEnvStartedSetup("screen-test.spec.ts", func() []integration.TestOption {
		return []integration.TestOption{
			integration.WithModuleConfig("screentest", `max_parallel_tests = 2
validation_timeout = "180s"
category_selection_enabled = true`),
			integration.WithModuleConfig("slurm", `
topology_enabled = true
sync_interval = "5m"
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
managed_cluster_ids = ["test-cluster-1"]

[rack_naming_pattern]
node_id_pattern = "(node-.)-(\\d+)"
rack_name_match_group = 1
node_index_match_group = 2
nodes_per_rack = 2
`),
			integration.WithModuleConfig("history", ``),
			integration.WithModuleConfig("noderegistry", ``),
			integration.WithScript("ui_test.star", minimalTestScript),
			integration.WithScript("launch_args.star", launchArgsTestScript),
			integration.WithScript("flat_args.star", flatArgsTestScript),
		}
	})

	RegisterAfterEnvStartedSetup("screen-test.spec.ts", func(env *integration.TestEnvironment) {
		ctx := context.Background()
		now := time.Now()
		var err error

		// Seed slurm_nodes for two clusters
		testNodes := []struct {
			clusterID string
			nodeID    string
		}{
			{"test-cluster-1", "node-A-001"},
			{"test-cluster-1", "node-A-002"},
			{"test-cluster-1", "node-B-003"},
			{"test-cluster-1", "node-B-004"},
			{"test-cluster-1", "node-C-005"},
			{"test-cluster-1", "node-C-006"},
			{"test-cluster-1", "node-C-007"},
			{"test-cluster-1", "node-C-008"},
		}

		// Note: We deliberately insert nodes via Exec here (instead of using PrepopulateDB)
		// because we need explicit control over which nodes exist for conflict testing

		for _, node := range testNodes {
			_, err = env.Pool.Exec(ctx, `
				INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason)
				VALUES ($1, $2, '{"IDLE"}', '')
				ON CONFLICT (tenant_uuid, cluster_id, node_id) DO NOTHING
			`, node.clusterID, node.nodeID)
			if err != nil {
				env.T.Fatalf("Failed to insert slurm_node %s: %v", node.nodeID, err)
			}
		}

		// Seed topology blocks
		// Note: No easy standalone production function exists for topology insertion,
		// since it happens during slurm sync.
		topologyBlocks := []struct {
			clusterID string
			index     int
			name      string
			pattern   string
			size      int
		}{
			// indices intentionally inverted vs. names so the topology table's
			// sort-by-DisplayName fix is exercised: sort by Index would give B, A
			{"test-cluster-1", 1, "block-a", "node-A-[001-002]", 2},
			{"test-cluster-1", 0, "block-b", "node-B-[003-004]", 2},
		}

		for _, block := range topologyBlocks {
			_, err = env.Pool.Exec(ctx, `
				INSERT INTO slurm_topology_blocks (cluster_id, index, name, pattern, size)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT DO NOTHING
			`, block.clusterID, block.index, block.name, block.pattern, block.size)
			if err != nil {
				env.T.Fatalf("Failed to insert topology block %s: %v", block.name, err)
			}
		}

		// Create a screentest run using production Insert function
		run := &screentest.ScreenTestRun{
			WorkflowID:       "ui-test-workflow",
			RunID:            "ui-test-run",
			ScriptName:       "test-script.star",
			EntrypointName:   "validate",
			NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: []string{"test-node"}},
			MaxParallelTests: 1,
			CreatedAt:        now,
			UpdatedAt:        now,
		}
		err = screentest.Insert(ctx, env.Pool, run)
		if err != nil {
			env.T.Fatalf("Failed to insert screentest_run: %v", err)
		}

		// Seed noderegistry with the same nodes so node-detail lookups and category selection work.
		// Assign categories so the Category Selection Playwright test sees one of each
		// role (fact / login / head-node) plus gpu-compute for the rest.
		nrStore := noderegistry.NewNodeRegistryStore(env.Pool, nil)
		var datacenterNodes []*noderegistry.DatacenterNode
		for i, node := range testNodes {
			var cats []string
			switch i {
			case 0:
				cats = []string{"fact"}
			case 1:
				cats = []string{"login"}
			case 2:
				cats = []string{"head-node"}
			default:
				cats = []string{"gpu-compute"}
			}
			datacenterNodes = append(datacenterNodes, &noderegistry.DatacenterNode{
				DatacenterNodeID: node.nodeID,
				ClusterID:        node.clusterID,
				Hostname:         node.nodeID,
				Categories:       cats,
			})
		}
		_, err = nrStore.SetNodeIdentifiers(ctx, noderegistry.SetNodeIdentifiersArgs{
			Nodes:      datacenterNodes,
			SyncSource: "ui-test-seed",
		})
		if err != nil {
			env.T.Fatalf("Failed to insert noderegistry nodes: %v", err)
		}

		// Seed screentest_history events using production Insert function
		historyEvents := []struct {
			hostname  string
			eventType history.EventType
		}{
			{"node-A-001", history.EventTypePassed},
			{"node-A-002", history.EventTypeFailed},
			{"node-B-003", history.EventTypeRunning},
			// node-B-004 has no history - will show as unknown
		}

		for _, event := range historyEvents {
			hostname := event.hostname
			phaseNumber := 0
			groupID := "test-group"
			record := &history.ScreenTestHistory{
				OccurredAt:      now,
				OrchestrationID: 1,
				PhaseNumber:     &phaseNumber,
				GroupID:         &groupID,
				Hostname:        &hostname,
				TestKind:        "screen-test",
				EventType:       event.eventType,
				WorkflowID:      "ui-test-workflow",
				RunID:           "ui-test-run",
				Tags:            map[string]string{},
			}
			err = history.Insert(ctx, env.Pool, record)
			if err != nil {
				env.T.Fatalf("Failed to insert history event for %s: %v", event.hostname, err)
			}
		}

		// Add active reservations for testing the reservation dropdown
		// Use production codepath (setSlurmDB) to ensure test data matches production behavior
		reservationRows := []slurm.ReservationRowContent{
			{
				ClusterID: "test-cluster-1",
				Name:      "ui-test-reservation",
				StartTime: now.Add(-1 * time.Hour),
				EndTime:   now.Add(1 * time.Hour),
				Flags:     []string{},
			},
		}

		rowContents := slurm.SlurmDBRowsContent{
			ReservationRows: reservationRows,
		}

		// Insert into slurm_reservations
		for _, reservation := range reservationRows {
			_, err = env.Pool.Exec(ctx, `
				INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, flags)
				VALUES ($1, $2, $3, $4, $5)
			`, reservation.ClusterID, reservation.Name, reservation.StartTime, reservation.EndTime, reservation.Flags)
			if err != nil {
				env.T.Fatalf("Failed to insert slurm_reservations: %v", err)
			}
		}

		// Insert into slurm_nodes_reservations to link nodes to reservations
		nodeReservationLinks := []struct{ clusterID, nodeID, reservationName string }{
			{"test-cluster-1", "node-A-001", "ui-test-reservation"},
			{"test-cluster-1", "node-A-002", "ui-test-reservation"},
		}
		for _, link := range nodeReservationLinks {
			_, err = env.Pool.Exec(ctx, `
				INSERT INTO slurm_nodes_reservations (cluster_id, node_id, reservation_name)
				VALUES ($1, $2, $3)
				ON CONFLICT (tenant_uuid, cluster_id, node_id, reservation_name) DO NOTHING
			`, link.clusterID, link.nodeID, link.reservationName)
			if err != nil {
				env.T.Fatalf("Failed to insert slurm_nodes_reservations: %v", err)
			}
		}

		// insert some script IDs (UUIDs) into the scripts table
		customTime := time.Date(2026, 2, 27, 12, 0, 0, 0, time.UTC)
		scriptID1 := uuid.MustParse("11111111-1111-1111-1111-111111111111")
		scriptID2 := uuid.MustParse("22222222-2222-2222-2222-222222222222")
		scriptRows := []struct {
			id        uuid.UUID
			name      string
			createdBy string
			createdAt time.Time
			tags      []string
			contents  string
		}{
			{id: scriptID1, name: "ui_test.star", createdBy: "valid-user-1", createdAt: customTime, tags: []string{"tag1"}, contents: minimalTestScript},
			{id: scriptID2, name: "ui_test.star", createdBy: "valid-user-2", createdAt: customTime, tags: []string{"tag2", "tag3", "tag4"}, contents: scriptWithMultipleEntrypoints},
		}
		for _, row := range scriptRows {
			_, err = env.Pool.Exec(ctx, `
				INSERT INTO scripts (id, name, contents, created_at, created_by, tags)
				VALUES ($1, $2, $3, $4, $5, $6)
				ON CONFLICT (id) DO NOTHING
			`, row.id, row.name, row.contents, row.createdAt, row.createdBy, row.tags)
			if err != nil {
				env.T.Fatalf("Failed to insert script: %v", err)
			}
		}

		// Insert screentest entrypoints via store (production codepath) so UI can load scripts/entrypoints
		for _, ep := range []struct {
			scriptID   uuid.UUID
			scriptName string
		}{
			{scriptID1, "ui_test.star"},
			{scriptID2, "ui_test.star"},
		} {
			err = env.Store.AddOrUpdateEntrypoint(ctx, scriptrt.NewTestEntrypoint("screen_test", screentest.ScreenTestEntrypoint, ep.scriptID, ep.scriptName))
			if err != nil {
				env.T.Fatalf("Failed to add entrypoint: %v", err)
			}
		}

		err = slurm.SetSlurmDB(ctx, env.Pool, rowContents)
		if err != nil {
			env.T.Fatalf("Failed to set slurm DB with reservation using production codepath: %v", err)
		}

		// Run a real Screen Test workflow so status/phase/report/clone screenshot tests have a valid workflow ID.
		// If this fails (e.g. script indexer not yet run, "validation workflow not found"), we skip seeding
		// so the env still initializes; screenshot tests that need SCREEN_TEST_WORKFLOW_ID may then skip or fail.
		options := screentest.ScreenTestOptions{
			NodeSelection: &screentest.NodeSelectionConfig{
				SlurmReservation: "ui-test-reservation", // use SLURM Reservation to check the dropdown options in clone form
			},
			MaxParallelTests: 1,
			EntrypointName:   "screen_test_simple_test",
			ScriptName:       "ui_test.star",
		}
		testData := map[string]string{}

		workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
		if err := workflowRun.Get(ctx, nil); err != nil {
			env.T.Logf("Skipping screentest workflow seeding (screenshot tests needing SCREEN_TEST_WORKFLOW_ID may skip): %v", err)
		} else {
			workflowID := workflowRun.GetID()
			testData["SCREEN_TEST_WORKFLOW_ID"] = workflowID
			testData["SCREEN_TEST_PHASE_NUM"] = "1"
			// Seed one report summary so the report page shows the filter bar (HasResultsData + AvailableTestTypes).
			// The validator workflow may not write screentest_run_summaries; without at least one summary
			// the filter form is not rendered and Playwright tests that expect it fail.
			artifactName := "result.json"
			artifactID, err := seedReportSummaryForWorkflow(ctx, env, workflowID, artifactName)
			if err != nil {
				env.T.Fatalf("Could not seed report summary for workflow %s: %v", workflowID, err)
			}
			if artifactID > 0 {
				testData["SCREEN_TEST_ARTIFACT_ID"] = strconv.FormatInt(artifactID, 10)
				testData["SCREEN_TEST_ARTIFACT_NAME"] = artifactName
			}
		}

		// Seed a second workflow with multiple phases so the clone-multi-phase test has a valid workflow ID.
		multiPhaseOptions := screentest.ScreenTestOptions{
			NodeSelection: &screentest.NodeSelectionConfig{
				SlurmReservation: "ui-test-reservation",
			},
			MaxParallelTests: 1,
			EntrypointName:   "screen_test_simple_test",
			ScriptName:       "ui_test.star",
			FixedPhaseConfigs: []screentest.FixedPhaseConfig{
				{PhaseName: "Phase One", PhaseType: "single"},
				{PhaseName: "Phase Two", PhaseType: "individual"},
			},
		}
		multiPhaseRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, multiPhaseOptions)
		if err := multiPhaseRun.Get(ctx, nil); err != nil {
			env.T.Logf("Skipping multi-phase workflow seeding: %v", err)
		} else {
			testData["SCREEN_TEST_MULTI_PHASE_WORKFLOW_ID"] = multiPhaseRun.GetID()
		}

		PassDataToPlaywrightTest(env.T, "screen-test.spec.ts", testData)
		env.T.Logf("Seeded screentest UI test data: %d nodes, %d topology blocks, %d history events, %d reservation",
			len(testNodes), len(topologyBlocks), len(historyEvents), len(reservationRows))
	})
}

// seedReportSummaryForWorkflow inserts one screentest_run_summaries row for a child run of the
// given orchestration workflow so the report page renders the filter bar (AvailableTestTypes non-empty).
// It also seeds one v2 run-level artifact attached to that summary so the report's clickable artifact
// UI is exercised by Playwright. Returns the artifact's primary key (0 if no summary was seeded).
func seedReportSummaryForWorkflow(ctx context.Context, env *integration.TestEnvironment, workflowID, artifactName string) (int64, error) {
	// Find one child run_id for this orchestration (same logic as GetSummariesForWorkflow child_runs CTE).
	const childRunQuery = `
		SELECT h_child.run_id
		FROM screentest_history h_child
		JOIN screentest_history h_parent ON h_child.orchestration_id = h_parent.orchestration_id AND h_parent.entity_type = 'orchestration'
		JOIN screentest_runs r ON h_parent.run_id = r.run_id
		WHERE r.workflow_id = $1 AND h_child.entity_type = 'group'
		LIMIT 1`
	var childRunID string
	err := env.Pool.QueryRow(ctx, childRunQuery, workflowID).Scan(&childRunID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil // no child run for this workflow, nothing to seed
		}
		return 0, err
	}
	now := time.Now()
	const insertQuery = `
		INSERT INTO screentest_run_summaries (
			tenant_uuid, run_id, test_timestamp, schema_version, test_type, result_path,
			overall_passed, overridden, total_tests, passed_tests, failed_tests, skipped_tests
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (tenant_uuid, run_id) DO UPDATE SET
			test_timestamp = EXCLUDED.test_timestamp,
			schema_version = EXCLUDED.schema_version,
			test_type = EXCLUDED.test_type,
			result_path = EXCLUDED.result_path,
			overall_passed = EXCLUDED.overall_passed,
			overridden = EXCLUDED.overridden,
			total_tests = EXCLUDED.total_tests,
			passed_tests = EXCLUDED.passed_tests,
			failed_tests = EXCLUDED.failed_tests,
			skipped_tests = EXCLUDED.skipped_tests,
			updated_at = NOW()
		RETURNING id`
	var summaryID int64
	err = env.Pool.QueryRow(ctx, insertQuery,
		tenant.DefaultTenantUUID,
		childRunID,
		now,
		"1.0",
		"SNST",
		"",
		true,
		false,
		1, 1, 0, 0,
	).Scan(&summaryID)
	if err != nil {
		return 0, err
	}

	var artifactID int64
	err = env.Pool.QueryRow(ctx, `
		INSERT INTO screentest_run_artifacts (tenant_uuid, summary_id, artifact_id, name, location, type)
		VALUES (@tenant_uuid, @summary_id, @artifact_id, @name, @location, @type)
		RETURNING id`,
		pgx.NamedArgs{
			"tenant_uuid": tenant.DefaultTenantUUID,
			"summary_id":  summaryID,
			"artifact_id": "ui-test-result-json",
			"name":        artifactName,
			"location":    "s3://maestro/ui-test-artifact-" + artifactName,
			"type":        "json",
		}).Scan(&artifactID)
	if err != nil {
		return 0, err
	}
	return artifactID, nil
}
