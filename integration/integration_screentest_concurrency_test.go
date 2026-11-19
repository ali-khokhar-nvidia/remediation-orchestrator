// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// Helper functions

func countExtantLocks(t *testing.T, env *TestEnvironment) int {
	t.Helper()

	var count int
	err := env.Pool.QueryRow(
		t.Context(),
		"SELECT COUNT(*) FROM screentest_node_locks",
	).Scan(&count)
	if err != nil {
		t.Fatalf("Failed to count extant locks: %v", err)
	}
	return count
}

func queryExtantLocks(t *testing.T, env *TestEnvironment) []string {
	t.Helper()

	var locks []string
	rows, err := env.Pool.Query(t.Context(),
		"SELECT hostname FROM screentest_node_locks",
	)
	if err != nil {
		t.Fatalf("Failed to query extant locks: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var hostname string
		err = rows.Scan(&hostname)
		if err != nil {
			t.Fatalf("Failed to scan lock: %v", err)
		}
		locks = append(locks, hostname)
	}
	return locks
}

// TestScreenTest_ConcurrentWorkflowsNodeLocking verifies that two screentest workflows
// running concurrently will not operate on the same nodes at the same time due to the
// node locking mechanism.
func TestScreenTest_ConcurrentWorkflowsNodeLocking(t *testing.T) {
	t.Parallel()

	// Create a simple validation workflow that passes all nodes
	script := `
def validate_nodes(node_group):
    """
    Simple validation that always passes after a short delay.
    
    Args:
        node_group: screentest.NodeGroup, containing nodes to validate.
    
    Returns:
        dict: ValidatorResult format with success status
    """
    print("Validating group: %s with %d nodes: %s" % (node_group.id, len(node_group.nodes), node_group.nodes))
    
    # Add a small delay to simulate work and ensure workflows overlap
    sleep("2s")
    
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/validation_pass.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
		"nodes": node_group.nodes,
    }

validator_wf = register_workflow(validate_nodes)
screentest.validator(validator_wf)
`

	env := NewTestEnvironment(t,
		WithScript("concurrent_test.star", script),
		WithModuleConfig("screentest", `max_parallel_tests = 2
validation_timeout = "10s"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
managed_cluster_ids = ["test-cluster"]`),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`),
		WithModuleConfig("testing", ``),
	)

	// Create mock nodes - two sets with some overlap
	SeedRegistryNodes(t, env, "node01", "node02", "node03", "node04", "node05", "node06", "node07", "node08")

	// Create two sets of nodes with overlap
	// Workflow 1 requests: node01, node02, node03, node04, node05
	// Workflow 2 requests: node04, node05, node06, node07, node08
	// Expected overlap: node04, node05

	workflow1Nodes := []string{"node01", "node02", "node03", "node04", "node05"}
	workflow2Nodes := []string{"node04", "node05", "node06", "node07", "node08"}

	// Track which nodes each workflow actually locks
	var (
		wf1LockedNodes []string
		wf2LockedNodes []string
		mu             sync.Mutex
	)

	// Track workflow execution status
	type workflowResult struct {
		workflowID          string
		err                 error
		nodes               []string
		unreleasedLockCount int
	}

	resultsChan := make(chan workflowResult, 2)

	// Start workflow 1
	go func() {
		options := screentest.ScreenTestOptions{
			MaxParallelTests: 1,
			SieveConfig: &screentest.SieveConfig{
				SieveEnabled:     false,
				MinimumGroupSize: 1,
			},
			EntrypointName: "screen_test_validate_nodes",
			ScriptName:     "concurrent_test.star",
			NodeSelection: &screentest.NodeSelectionConfig{
				ExplicitNodes: workflow1Nodes,
			},
			FixedPhaseConfigs: []screentest.FixedPhaseConfig{
				{
					PhaseName:     "validation",
					PhaseType:     "single",
					PhaseSettings: map[string]any{},
				},
			},
			NodeLockMode: screentest.NodeLockAllOrNothing,
			Tags:         []string{"test"},
		}

		workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
		wf1Err := workflowRun.Get(context.Background(), nil)

		// Query which nodes were actually processed by looking at the phase groups
		state := queryTrackerState(t, env, workflowRun.GetID())
		nodesProcessed := getProcessedNodesFromState(state)

		unreleasedLockCount, countErr := countLocks(t, env.Pool, nodesProcessed)
		if countErr != nil {
			t.Errorf("Failed to count locks: %v", countErr)
		}

		mu.Lock()
		wf1LockedNodes = nodesProcessed
		mu.Unlock()

		resultsChan <- workflowResult{
			workflowID:          workflowRun.GetID(),
			err:                 wf1Err,
			nodes:               nodesProcessed,
			unreleasedLockCount: unreleasedLockCount,
		}
	}()

	lockReadyTimer := time.NewTimer(5 * time.Second)
	defer lockReadyTimer.Stop()
	lockReadyTicker := time.NewTicker(50 * time.Millisecond)
	defer lockReadyTicker.Stop()

	for countExtantLocks(t, env) <= 0 {
		select {
		case <-lockReadyTicker.C:
		case <-lockReadyTimer.C:
			t.Fatal("workflow 1 did not acquire locks in time")
		}
	}

	// Start workflow 2
	go func() {
		options := screentest.ScreenTestOptions{
			MaxParallelTests: 1,
			SieveConfig: &screentest.SieveConfig{
				SieveEnabled:     false,
				MinimumGroupSize: 1,
			},
			EntrypointName: "screen_test_validate_nodes",
			ScriptName:     "concurrent_test.star",
			NodeSelection: &screentest.NodeSelectionConfig{
				ExplicitNodes: workflow2Nodes,
			},
			FixedPhaseConfigs: []screentest.FixedPhaseConfig{
				{
					PhaseName:     "validation",
					PhaseType:     "single",
					PhaseSettings: map[string]any{},
				},
			},
			NodeLockMode: screentest.NodeLockBestEffort,
			Tags:         []string{"test"},
		}

		workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
		wf2Err := workflowRun.Get(context.Background(), nil)

		// Query which nodes were locked during execution
		// Note: by the time we query, workflow 1 might have released its locks
		// So we check the workflow state to see which nodes it actually processed
		state := queryTrackerState(t, env, workflowRun.GetID())
		nodesProcessed := getProcessedNodesFromState(state)

		unreleasedLockCount, countErr := countLocks(t, env.Pool, nodesProcessed)
		if countErr != nil {
			t.Errorf("Failed to count locks: %v", countErr)
		}

		mu.Lock()
		wf2LockedNodes = nodesProcessed
		mu.Unlock()

		resultsChan <- workflowResult{
			workflowID:          workflowRun.GetID(),
			err:                 wf2Err,
			nodes:               nodesProcessed,
			unreleasedLockCount: unreleasedLockCount,
		}
	}()

	// Wait for both workflows to complete
	results := make([]workflowResult, 0, 2)
	for i := 0; i < 2; i++ {
		select {
		case result := <-resultsChan:
			results = append(results, result)
			if result.err != nil {
				t.Logf("Workflow %s completed with error: %v (locked nodes: %v)",
					result.workflowID, result.err, result.nodes)
			} else {
				t.Logf("Workflow %s completed successfully (processed nodes: %v)",
					result.workflowID, result.nodes)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("Timeout waiting for workflows to complete")
		}
	}

	// Verify both workflows completed (though one or both might have partial results)
	successCount := 0
	for _, result := range results {
		if result.err == nil {
			successCount++
		}

		// Verify that the unreleased lock count is 0
		if result.unreleasedLockCount > 0 {
			t.Errorf("Workflow %s has %d unreleased locks", result.workflowID, result.unreleasedLockCount)
		}
	}

	// At least one workflow should complete successfully
	if successCount == 0 {
		t.Fatal("Both workflows failed - at least one should succeed")
	}

	t.Logf("Workflow 1 processed nodes: %v", wf1LockedNodes)
	t.Logf("Workflow 2 processed nodes: %v", wf2LockedNodes)

	// Key verification: Check for node overlap
	// The workflows should NOT have operated on the same nodes simultaneously
	// This is verified by checking that they acquired disjoint sets of locks
	nodeSet1 := make(map[string]bool)
	for _, node := range wf1LockedNodes {
		nodeSet1[node] = true
	}

	var overlappingNodes []string
	for _, node := range wf2LockedNodes {
		if nodeSet1[node] {
			overlappingNodes = append(overlappingNodes, node)
		}
	}
	if len(overlappingNodes) > 0 {
		t.Errorf("There should be no overlapping nodes, but found: %v", overlappingNodes)
	}

	// Since workflow 1 started first and had a 500ms head start, it should have
	// locked all of workflow1Nodes before workflow 2 started.
	// Workflow 2 should then only be able to lock the non-overlapping nodes.

	// Verify workflow 1 got the nodes it requested (since it started first)
	if len(wf1LockedNodes) != len(workflow1Nodes) {
		// If workflow 1 didn't process all nodes, check if it at least processed some
		if len(wf1LockedNodes) == 0 {
			t.Error("Workflow 1 did not process any nodes")
		} else {
			t.Logf("Workflow 1 processed %d/%d requested nodes", len(wf1LockedNodes), len(workflow1Nodes))
		}
	}

	// Workflow 2 should only process nodes that don't overlap with workflow 1
	// The expected non-overlapping nodes are: node06, node07, node08
	expectedWf2Nodes := []string{"node06", "node07", "node08"}
	if len(wf2LockedNodes) > 0 {
		// Check that workflow 2 only got non-overlapping nodes
		for _, node := range wf2LockedNodes {
			found := false
			for _, expectedNode := range expectedWf2Nodes {
				if node == expectedNode {
					found = true
					break
				}
			}
			if !found {
				// This node was not expected - it must have been acquired after workflow 1 released it
				t.Logf("Workflow 2 processed node %s which may have been released by workflow 1", node)
			}
		}
	}

	// Most importantly: verify no locks remain after both workflows complete
	if lockCount := countExtantLocks(t, env); lockCount > 0 {
		t.Errorf("Expected all locks to be released after workflows complete, but %d locks remain: %v",
			lockCount, queryExtantLocks(t, env))
	}

	t.Log("✓ Concurrent workflows correctly handled node locking - no simultaneous access to same nodes")
	t.Log("✓ All locks were properly released after workflow completion")
}

// TestScreenTest_ConcurrentWorkflows_SequentialLockAcquisition tests that after
// workflow 1 completes and releases locks, workflow 2 can then acquire those nodes.
func TestScreenTest_ConcurrentWorkflows_SequentialLockAcquisition(t *testing.T) {
	t.Parallel()

	testClusterID := "test-cluster"

	// Create a validation workflow that completes quickly
	script := `
def validate_fast(node_group):
    """Quick validation that always passes.
    
    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.
    
    Returns:
        dict: ValidatorResult format with success status
    """
    print("Validating group: %s with nodes: %s" % (node_group.id, node_group.nodes))
    
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/validation_pass.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }

validator_wf = register_workflow(validate_fast)
screentest.validator(validator_wf)
`

	env := NewTestEnvironment(t,
		WithScript("sequential_lock_test.star", script),
		WithModuleConfig("screentest", `max_parallel_tests = 1
validation_timeout = "10s"`),
		WithModuleConfig("slurm", fmt.Sprintf(`
sync_interval = "5m"
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
managed_cluster_ids = ["%s"]`, testClusterID)),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`),
		WithModuleConfig("testing", ``),
	)

	// Create mock nodes
	SeedRegistryNodes(t, env, "node01", "node02", "node03")

	nodes := []string{"node01", "node02", "node03"}

	// Run first workflow and wait for completion
	options1 := screentest.ScreenTestOptions{
		MaxParallelTests: 1,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     false,
			MinimumGroupSize: 1,
		},
		EntrypointName: "screen_test_validate_fast",
		ScriptName:     "sequential_lock_test.star",
		NodeSelection: &screentest.NodeSelectionConfig{
			ExplicitNodes: nodes,
		},
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     "validation",
				PhaseType:     "single",
				PhaseSettings: map[string]any{},
			},
		},
		NodeLockMode: screentest.NodeLockBestEffort,
		Tags:         []string{"test"},
	}

	t.Log("Starting first workflow...")
	wf1 := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options1)
	err := wf1.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("First workflow failed: %v", err)
	}
	t.Log("First workflow completed successfully")
	state1 := queryTrackerState(t, env, wf1.GetID())
	nodesProcessed := getProcessedNodesFromState(state1)
	if !slices.Equal(nodesProcessed, nodes) {
		t.Errorf("First workflow should have processed %v nodes, got %v",
			nodes, nodesProcessed)
	}

	// Verify locks are released
	if lockCount := countExtantLocks(t, env); lockCount != 0 {
		t.Errorf("Expected 0 locks after first workflow, got %d", lockCount)
	}

	// Run second workflow on the same nodes
	options2 := screentest.ScreenTestOptions{
		MaxParallelTests: 1,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     false,
			MinimumGroupSize: 1,
		},
		EntrypointName: "screen_test_validate_fast",
		ScriptName:     "sequential_lock_test.star",
		NodeSelection: &screentest.NodeSelectionConfig{
			ExplicitNodes: nodes,
		},
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     "validation",
				PhaseType:     "single",
				PhaseSettings: map[string]any{},
			},
		},
		NodeLockMode: screentest.NodeLockBestEffort,
		Tags:         []string{"test"},
	}

	t.Log("Starting second workflow...")
	wf2 := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options2)
	err = wf2.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Second workflow failed: %v", err)
	}
	t.Log("Second workflow completed successfully")

	// Verify second workflow processed all nodes
	state2 := queryTrackerState(t, env, wf2.GetID())
	nodesProcessed = getProcessedNodesFromState(state2)
	if len(nodesProcessed) != len(nodes) {
		t.Errorf("Second workflow should have processed %d nodes, got %d",
			len(nodes), len(nodesProcessed))
	}

	// Verify all locks are released
	if lockCount := countExtantLocks(t, env); lockCount != 0 {
		t.Errorf("Expected 0 locks after second workflow, got %d", lockCount)
	}

	t.Log("✓ Sequential workflows successfully acquired and released locks on the same nodes")
}

// TestScreenTest_NoNodeLocking verifies that node_lock_mode=none skips the
// locking mechanism entirely. A conflicting lock for the target node is
// pre-seeded under a different workflow/run before the run starts. Under NONE
// the orchestrator never touches the lock table, so the run proceeds and
// processes the node despite the conflict, and the foreign lock is left
// untouched. (A normal all_or_nothing run would instead fail acquiring the
// already-locked node, leaving it unprocessed — which is what makes the
// non-empty-processed assertion discriminate NONE from normal locking.)
// Exclusivity is delegated to Slurm, not the lock table.
func TestScreenTest_NoNodeLocking(t *testing.T) {
	t.Parallel()

	// Simple validation workflow that always passes.
	script := `
def validate_nodes(node_group):
    """
    Simple validation that always passes.

    Args:
        node_group: screentest.NodeGroup, containing nodes to validate.

    Returns:
        dict: ValidatorResult format with success status
    """
    print("Validating group: %s with %d nodes: %s" % (node_group.id, len(node_group.nodes), node_group.nodes))

    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/validation_pass.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
        "nodes": node_group.nodes,
    }

validator_wf = register_workflow(validate_nodes)
screentest.validator(validator_wf)
`

	env := NewTestEnvironment(t,
		WithScript("nolock_test.star", script),
		WithModuleConfig("screentest", `max_parallel_tests = 2
validation_timeout = "10s"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
managed_cluster_ids = ["test-cluster-nolock"]`),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`),
		WithModuleConfig("testing", ``),
	)

	// Create a single mock node.
	SeedRegistryNodes(t, env, "node01")

	sharedNodes := []string{"node01"}

	// Pre-seed a conflicting lock for the target node held by a different
	// (fake) workflow/run. This is what makes the test discriminate NONE:
	// a normal all_or_nothing run would fail acquiring node01 (the INSERT in
	// AcquireNodeLocksDB has no ON CONFLICT clause, so it hits the
	// (tenant_uuid, hostname) primary key), leaving the node unprocessed.
	_, err := env.Pool.Exec(t.Context(), `INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests) VALUES ($1, 'wf-other-run', 'other-run', 'test', 'main', '{}'::jsonb, 1) ON CONFLICT (tenant_uuid, run_id) DO NOTHING`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("failed to insert parent run for conflicting lock: %v", err)
	}
	_, err = env.Pool.Exec(t.Context(), `
		INSERT INTO screentest_node_locks (tenant_uuid, hostname, workflow_id, run_id)
		VALUES ($1, 'node01', 'other-wf', 'other-run')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("failed to pre-seed conflicting lock: %v", err)
	}

	options := screentest.ScreenTestOptions{
		MaxParallelTests: 1,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     false,
			MinimumGroupSize: 1,
		},
		EntrypointName: "screen_test_validate_nodes",
		ScriptName:     "nolock_test.star",
		NodeSelection: &screentest.NodeSelectionConfig{
			ExplicitNodes: sharedNodes,
		},
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     "validation",
				PhaseType:     "single",
				PhaseSettings: map[string]any{},
			},
		},
		NodeLockMode: screentest.NodeLockNone,
		Tags:         []string{"test"},
	}
	run := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	processed := getProcessedNodesFromState(queryTrackerState(t, env, run.GetID()))
	if len(processed) == 0 {
		t.Fatalf("expected NONE-mode run to process the node despite the conflicting lock, got %d", len(processed))
	}

	// Count is 1, not 0: the pre-seeded foreign lock is left untouched. NONE
	// neither acquires a new lock for node01 nor releases the foreign one.
	if n := countExtantLocks(t, env); n != 1 {
		t.Fatalf("expected only the pre-seeded foreign lock to remain in NONE mode, found %d", n)
	}
}

// queryTrackerState is a helper to query the tracker state from a workflow
func queryTrackerState(t *testing.T, env *TestEnvironment, workflowID string) screentest.TrackerStateQuery {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := env.TemporalService.GetClient().QueryWorkflow(ctx, workflowID, "", "tracker_state")
	if err != nil {
		t.Fatalf("Failed to query tracker state for workflow %s: %v", workflowID, err)
	}

	var state screentest.TrackerStateQuery
	if err := resp.Get(&state); err != nil {
		t.Fatalf("Failed to decode tracker state: %v", err)
	}

	return state
}

// getProcessedNodesFromState extracts all unique nodes that were processed
// across all phases in the tracker state
func getProcessedNodesFromState(state screentest.TrackerStateQuery) []string {
	nodeSet := make(map[string]bool)
	var nodesProcessed []string

	for _, phase := range state.Phases {
		for _, group := range phase.Groups {
			for _, node := range group.Nodes {
				if !nodeSet[node] {
					nodeSet[node] = true
					nodesProcessed = append(nodesProcessed, node)
				}
			}
		}
	}

	return nodesProcessed
}

func countLocks(t *testing.T, pool *pgxpool.Pool, nodes []string) (int, error) {
	t.Helper()

	var count int
	err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM screentest_node_locks WHERE hostname = ANY($1)", nodes).Scan(&count)
	if err != nil {
		return 0, err
	}
	return count, nil
}

// TestScreenTest_StrictNodeLocking verifies that when NodeLockMode is NodeLockAllOrNothing (strict mode),
// a workflow will retry lock acquisition until all requested nodes become available, rather than
// proceeding with a partial set of nodes. It confirms that workflow 2 waits for workflow 1 to
// release locks before successfully acquiring all requested nodes.
func TestScreenTest_StrictNodeLocking(t *testing.T) {
	t.Parallel()

	// Create a simple validation workflow with a delay
	script := `
def validate_nodes(node_group):
    """
    Simple validation that always passes after a short delay.
    
    Args:
        node_group: screentest.NodeGroup, containing nodes to validate.
    
    Returns:
        dict: ValidatorResult format with success status
    """
    print("Validating group: %s with %d nodes: %s" % (node_group.id, len(node_group.nodes), node_group.nodes))
    
    # Add a delay to ensure workflows overlap and workflow 2 must retry
    sleep("800ms")
    
    return {
        "result": True,
    }

validator_wf = register_workflow(validate_nodes)
screentest.validator(validator_wf)
`

	env := NewTestEnvironment(t,
		WithScript("strict_locking_test.star", script),
		WithModuleConfig("screentest", `max_parallel_tests = 2
validation_timeout = "5s"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
managed_cluster_ids = ["test-cluster-strict"]`),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`),
		WithModuleConfig("testing", ``),
	)

	// Create mock nodes
	SeedRegistryNodes(t, env, "node01", "node02", "node03", "node04", "node05")

	// Create two workflows requesting overlapping nodes:
	// Workflow 1 requests: node01, node02, node03
	// Workflow 2 requests: node03, node04, node05
	// Expected: workflow 2 should retry until workflow 1 releases locks, then succeed
	type workflowIdentity string
	const (
		Workflow1 workflowIdentity = "workflow1"
		Workflow2 workflowIdentity = "workflow2"
	)
	workflow1Nodes := []string{"node01", "node02", "node03"}
	workflow2Nodes := []string{"node03", "node04", "node05"}

	type workflowResult struct {
		identity   workflowIdentity
		workflowID string
		err        error
		nodes      []string
		startTime  time.Time
		endTime    time.Time
	}

	resultsChan := make(chan workflowResult, 2)

	// Start workflow 1 with strict locking
	go func() {
		startTime := time.Now()
		options := screentest.ScreenTestOptions{
			MaxParallelTests: 1,
			SieveConfig: &screentest.SieveConfig{
				SieveEnabled:     false,
				MinimumGroupSize: 1,
			},
			EntrypointName: "screen_test_validate_nodes",
			ScriptName:     "strict_locking_test.star",
			NodeSelection: &screentest.NodeSelectionConfig{
				ExplicitNodes: workflow1Nodes,
			},
			FixedPhaseConfigs: []screentest.FixedPhaseConfig{
				{
					PhaseName:     "validation",
					PhaseType:     "single",
					PhaseSettings: map[string]any{},
				},
			},
			NodeLockMode: screentest.NodeLockAllOrNothing,
			Tags:         []string{"test"},
		}

		workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
		wf1Err := workflowRun.Get(context.Background(), nil)
		endTime := time.Now()

		var nodesProcessed []string
		if wf1Err == nil {
			state := queryTrackerState(t, env, workflowRun.GetID())
			nodesProcessed = getProcessedNodesFromState(state)
		}

		resultsChan <- workflowResult{
			identity:   Workflow1,
			workflowID: workflowRun.GetID(),
			err:        wf1Err,
			nodes:      nodesProcessed,
			startTime:  startTime,
			endTime:    endTime,
		}
	}()

	// Wait for workflow 1 to acquire locks before starting workflow 2
	wf1LocksAcquired := make(chan bool, 1)
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		timeout := time.NewTimer(60 * time.Second)
		defer timeout.Stop()

		for {
			lockCount := countExtantLocks(t, env)
			if lockCount > 0 {
				t.Logf("✓ Workflow 1 has acquired %d locks", lockCount)
				wf1LocksAcquired <- true
				return
			}

			select {
			case <-ticker.C:
			case <-timeout.C:
				t.Error("Timeout waiting for workflow 1 to acquire locks")
				wf1LocksAcquired <- false
				return
			}
		}
	}()

	// Wait for confirmation that workflow 1 has locks
	select {
	case acquired := <-wf1LocksAcquired:
		if !acquired {
			t.Fatal("Failed to detect workflow 1 lock acquisition")
		}
	case <-time.After(60 * time.Second):
		t.Fatal("Timeout waiting for workflow 1 to acquire locks")
	}

	// Start workflow 2 with strict locking - it should retry until workflow 1 releases locks
	var wf2ID string
	wf2IDChan := make(chan string, 1)
	go func() {
		startTime := time.Now()
		options := screentest.ScreenTestOptions{
			MaxParallelTests: 1,
			SieveConfig: &screentest.SieveConfig{
				SieveEnabled:     false,
				MinimumGroupSize: 1,
			},
			EntrypointName: "screen_test_validate_nodes",
			ScriptName:     "strict_locking_test.star",
			NodeSelection: &screentest.NodeSelectionConfig{
				ExplicitNodes: workflow2Nodes,
			},
			FixedPhaseConfigs: []screentest.FixedPhaseConfig{
				{
					PhaseName:     "validation",
					PhaseType:     "single",
					PhaseSettings: map[string]any{},
				},
			},
			NodeLockMode: screentest.NodeLockAllOrNothing,
			Tags:         []string{"test"},
		}

		workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
		wf2IDChan <- workflowRun.GetID()

		wf2Err := workflowRun.Get(context.Background(), nil)
		endTime := time.Now()

		var nodesProcessed []string
		if wf2Err == nil {
			state := queryTrackerState(t, env, workflowRun.GetID())
			nodesProcessed = getProcessedNodesFromState(state)
		}

		resultsChan <- workflowResult{
			identity:   Workflow2,
			workflowID: workflowRun.GetID(),
			err:        wf2Err,
			nodes:      nodesProcessed,
			startTime:  startTime,
			endTime:    endTime,
		}
	}()

	// Wait for workflow 2 to be started and get its ID
	select {
	case wf2ID = <-wf2IDChan:
		t.Logf("Workflow 2 started with ID: %s", wf2ID)
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for workflow 2 to start")
	}

	// Poll workflow 2's state to verify it's waiting for node locks
	// This should happen while workflow 1 is still holding locks
	awaitingLocksVerified := false
	awaitingLocksTicker := time.NewTicker(30 * time.Millisecond)
	defer awaitingLocksTicker.Stop()
	awaitingLocksTimeout := time.NewTimer(3 * time.Second)
	defer awaitingLocksTimeout.Stop()

awaitingLocksCheck:
	for {
		select {
		case <-awaitingLocksTimeout.C:
			break awaitingLocksCheck
		case <-awaitingLocksTicker.C:
		}

		state := queryTrackerState(t, env, wf2ID)
		if state.AwaitingNodeLocks {
			t.Logf("✓ Workflow 2 is awaiting node locks")
			awaitingLocksVerified = true
			break awaitingLocksCheck
		}
		if len(state.Phases) > 0 {
			t.Logf("Workflow 2 has already started processing phases, queried too late")
			break awaitingLocksCheck
		}
	}

	if !awaitingLocksVerified {
		t.Error("Failed to verify workflow 2 was awaiting node locks")
	} else {
		t.Log("✓ Successfully verified workflow 2 AwaitingNodeLocks flag was true while waiting")
	}

	// Wait for both workflows to complete
	results := make([]workflowResult, 0, 2)
	for i := 0; i < 2; i++ {
		select {
		case result := <-resultsChan:
			results = append(results, result)
			duration := result.endTime.Sub(result.startTime)
			if result.err != nil {
				t.Logf("Workflow %s completed with error after %v: %v (processed nodes: %v)",
					result.workflowID, duration, result.err, result.nodes)
			} else {
				t.Logf("Workflow %s completed successfully after %v (processed nodes: %v)",
					result.workflowID, duration, result.nodes)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("Timeout waiting for workflows to complete")
		}
	}

	// Verify the expected behavior with strict locking:
	// - Workflow 1 should succeed and process all its requested nodes
	// - Workflow 2 should retry and eventually succeed after workflow 1 releases locks
	var wf1Result, wf2Result workflowResult
	if results[0].identity == Workflow1 {
		wf1Result = results[0]
		wf2Result = results[1]
	} else {
		t.Error("Workflow 2 unexpectedly completed before workflow 1")
		wf1Result = results[1]
		wf2Result = results[0]
	}

	// Workflow 1 should have succeeded with all requested nodes
	if wf1Result.err != nil {
		t.Errorf("Workflow 1 should have succeeded, got error: %v", wf1Result.err)
	}
	if !slices.Equal(wf1Result.nodes, workflow1Nodes) {
		t.Errorf("Workflow 1 should have processed nodes %v, got %v", workflow1Nodes, wf1Result.nodes)
	}

	// Workflow 2 should have succeeded after retrying
	if wf2Result.err != nil {
		t.Errorf("Workflow 2 should have succeeded after retrying, got error: %v", wf2Result.err)
	}
	if !slices.Equal(wf2Result.nodes, workflow2Nodes) {
		t.Errorf("Workflow 2 should have processed all requested nodes %v, got %v", workflow2Nodes, wf2Result.nodes)
	}

	// Both workflows should have processe exactly the nodes they requested
	if slices.Equal(wf1Result.nodes, workflow1Nodes) && slices.Equal(wf2Result.nodes, workflow2Nodes) {
		t.Log("✓ Both workflows successfully completed with all requested nodes")
	}

	// Verify workflow 2 started before workflow 1 finished (proving it had to wait)
	if wf2Result.startTime.After(wf1Result.endTime) {
		t.Error("Workflow 2 started after workflow 1 finished - it didn't actually retry")
	} else {
		t.Logf("✓ Workflow 2 started while workflow 1 was still running (overlap confirmed)")
	}

	// Verify all locks are released after workflows complete
	if lockCount := countExtantLocks(t, env); lockCount > 0 {
		t.Errorf("Expected all locks to be released after workflows complete, but %d locks remain: %v", lockCount, queryExtantLocks(t, env))
	} else {
		t.Log("✓ All locks were properly released after workflow completion")
		t.Log("✓ Strict node locking correctly caused workflow 2 to retry until all nodes were available")
	}
}
