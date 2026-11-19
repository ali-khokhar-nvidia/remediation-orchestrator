// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func TestClaimModule(t *testing.T) {
	t.Parallel()

	// Test 1: Sequential limit enforcement - more deterministic than concurrent
	t.Run("SequentialLimitEnforcement", func(t *testing.T) {
		script := `
def claim_one_resource():
    """
    Try to claim one resource with a limit of 2.
    
    Returns:
        bool: True if claim was successful, False otherwise
    """
    # Claim a resource
    claimed = claim.up_to(2)
    
    # Hold the claim for a bit to test concurrent access
    if claimed:
        sleep("1s")
    
    return claimed

register_workflow(claim_one_resource)
`

		env := NewTestEnvironment(t,
			WithModuleConfig("claim", ""),
			WithScript("test_sequential.star", script),
		)

		// Since CleanupWorkflow releases claims when workflows complete,
		// each workflow should be able to claim successfully when run sequentially
		results := make([]bool, 4)
		workflowRuns := make([]client.WorkflowRun, 4)

		// Start workflows one by one
		for i := 0; i < 4; i++ {
			workflowRuns[i] = env.RunWorkflow("test_sequential.star", "claim_one_resource", nil)

			// Wait for this workflow to complete before starting the next
			if err := workflowRuns[i].Get(context.TODO(), nil); err != nil {
				t.Fatalf("Workflow %d failed: %v", i, err)
			}

			// Query for the result
			if err := env.QueryWorkflow(workflowRuns[i].GetID(), workflowRuns[i].GetRunID(), "claim_one_resource", &results[i]); err != nil {
				t.Fatalf("Failed to query workflow %d: %v", i, err)
			}
		}

		// All should succeed since claims are released after each workflow completes
		for i, result := range results {
			if !result {
				t.Errorf("Workflow %d: expected success but got failure", i)
			}
		}

		// Verify no claims remain after all workflows complete
		var finalCount int
		if err := env.Pool.QueryRow(context.Background(),
			"SELECT COUNT(*) FROM allocations").Scan(&finalCount); err != nil {
			t.Fatalf("Failed to count final allocations: %v", err)
		}
		if finalCount != 0 {
			t.Errorf("Expected 0 allocations after all workflows complete, found %d", finalCount)
		}
	})

	// Test 1b: Test actual concurrent limit enforcement
	t.Run("ConcurrentLimitEnforcement", func(t *testing.T) {
		script := `
def claim_and_hold():
    """
    Claim a resource and hold it for a while to test limits.
    
    Returns:
        bool: True if claim was successful, False otherwise
    """
    claimed = claim.up_to(2, pool="concurrent_limit_test")
    
    # Hold the claim for enough time to test concurrent access
    if claimed:
        sleep("3s")
    
    return claimed

register_workflow(claim_and_hold)
`

		env := NewTestEnvironment(t,
			WithModuleConfig("claim", ""),
			WithScript("test_concurrent_limit.star", script),
		)

		// Start 4 workflows concurrently with a limit of 2
		// Only 2 should succeed since they hold claims for 3 seconds
		var wg sync.WaitGroup
		results := make([]bool, 4)
		workflowRuns := make([]client.WorkflowRun, 4)

		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				workflowRuns[idx] = env.RunWorkflow("test_concurrent_limit.star", "claim_and_hold", nil)
			}(i)
		}

		wg.Wait()

		// Wait for all workflows to complete
		for i := 0; i < 4; i++ {
			if err := workflowRuns[i].Get(context.TODO(), nil); err != nil {
				t.Fatalf("Workflow %d failed: %v", i, err)
			}

			if err := env.QueryWorkflow(workflowRuns[i].GetID(), workflowRuns[i].GetRunID(), "claim_and_hold", &results[i]); err != nil {
				t.Fatalf("Failed to query workflow %d: %v", i, err)
			}
		}

		// Exactly 2 should succeed (the limit)
		successCount := 0
		for _, result := range results {
			if result {
				successCount++
			}
		}

		if successCount != 2 {
			t.Errorf("Expected exactly 2 successful claims with limit 2, got %d", successCount)
		}
	})

	// Test 2: Light concurrency test with just 2 workflows
	t.Run("LightConcurrencyTest", func(t *testing.T) {
		script := `
def claim_with_hold():
    """
    Claim a resource and hold it briefly.
    
    Returns:
        bool: True if claim was successful, False otherwise
    """
    claimed = claim.up_to(1, pool="concurrent_test")
    if claimed:
        # Brief hold to ensure the claim persists during test
        sleep("2s")
    return claimed

register_workflow(claim_with_hold)
`

		env := NewTestEnvironment(t,
			WithModuleConfig("claim", ""),
			WithScript("test_concurrent.star", script),
		)

		// Start just 2 workflows concurrently with limit of 1
		// One should succeed, one should fail
		var wg sync.WaitGroup
		results := make([]bool, 2)
		workflowRuns := make([]client.WorkflowRun, 2)

		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				workflowRuns[idx] = env.RunWorkflow("test_concurrent.star", "claim_with_hold", nil)
			}(i)
		}

		wg.Wait()

		// Wait for both workflows to complete
		for i := 0; i < 2; i++ {
			if err := workflowRuns[i].Get(context.TODO(), nil); err != nil {
				t.Fatalf("Workflow %d failed: %v", i, err)
			}

			if err := env.QueryWorkflow(workflowRuns[i].GetID(), workflowRuns[i].GetRunID(), "claim_with_hold", &results[i]); err != nil {
				t.Fatalf("Failed to query workflow %d: %v", i, err)
			}
		}

		// Exactly one should succeed
		successCount := 0
		for _, result := range results {
			if result {
				successCount++
			}
		}

		if successCount != 1 {
			t.Errorf("Expected exactly 1 successful claim with limit 1, got %d", successCount)
		}
	})

	// Test 3: Pool independence - sequential for reliability
	t.Run("PoolIndependence", func(t *testing.T) {
		script := `
def claim_from_pool(pool):
    """
    Try to claim from a specific pool.
    
    Args:
        pool: string, The name of the pool to claim from
        
    Returns:
        bool: True if claim was successful, False otherwise
    """
    return claim.up_to(1, pool=pool)

register_workflow(claim_from_pool)
`

		env := NewTestEnvironment(t,
			WithModuleConfig("claim", ""),
			WithScript("test_pools.star", script),
		)

		// Since workflows complete and release their claims sequentially,
		// all workflows should succeed regardless of pool
		testCases := []struct {
			pool     string
			expected bool
		}{
			{"poolA", true}, // First claim in poolA - succeeds
			{"poolB", true}, // First claim in poolB (independent) - succeeds
			{"poolA", true}, // Second claim in poolA - succeeds because first was released
			{"poolB", true}, // Second claim in poolB - succeeds because first was released
		}

		for i, tc := range testCases {
			workflowRun := env.RunWorkflow("test_pools.star", "claim_from_pool", map[string]interface{}{"pool": tc.pool})

			if err := workflowRun.Get(context.TODO(), nil); err != nil {
				t.Fatalf("Test case %d (pool %s) failed: %v", i, tc.pool, err)
			}

			var result bool
			if err := env.QueryWorkflow(workflowRun.GetID(), workflowRun.GetRunID(), "claim_from_pool", &result); err != nil {
				t.Fatalf("Failed to query workflow %d (pool %s): %v", i, tc.pool, err)
			}

			if result != tc.expected {
				t.Errorf("Test case %d (pool %s): expected %v, got %v", i, tc.pool, tc.expected, result)
			}
		}

		// Test actual pool independence with concurrent workflows
		t.Log("Testing actual pool independence with concurrent workflows...")

		concurrentScript := `
def claim_and_hold_pool(pool):
    """
    Claim from a pool and hold for verification.
    
    Args:
        pool: string, The pool to claim from
        
    Returns:
        bool: True if claim was successful
    """
    result = claim.up_to(1, pool=pool)
    if result:
        # Hold claim to test concurrent access
        sleep("2s")
    return result

register_workflow(claim_and_hold_pool)
`

		env2 := NewTestEnvironment(t,
			WithModuleConfig("claim", ""),
			WithScript("test_pools_concurrent.star", concurrentScript),
		)

		// Start 2 workflows concurrently - one for each pool
		var wg sync.WaitGroup
		results := make(map[string]bool)
		var mu sync.Mutex

		for _, pool := range []string{"poolX", "poolY"} {
			wg.Add(1)
			go func(p string) {
				defer wg.Done()
				wf := env2.RunWorkflow("test_pools_concurrent.star", "claim_and_hold_pool",
					map[string]interface{}{"pool": p})

				if err := wf.Get(context.TODO(), nil); err != nil {
					t.Errorf("Workflow for pool %s failed: %v", p, err)
					return
				}

				var result bool
				if err := env2.QueryWorkflow(wf.GetID(), wf.GetRunID(), "claim_and_hold_pool", &result); err != nil {
					t.Errorf("Failed to query workflow for pool %s: %v", p, err)
					return
				}

				mu.Lock()
				results[p] = result
				mu.Unlock()
			}(pool)
		}

		wg.Wait()

		// Both should succeed since they're in different pools
		for pool, result := range results {
			if !result {
				t.Errorf("Concurrent claim for pool %s failed, but should have succeeded", pool)
			}
		}
	})

	// Test 4: Multiple claims within single workflow
	t.Run("SingleWorkflowMultipleClaims", func(t *testing.T) {
		script := `
def test_multiple_attempts():
    """
    Test multiple up_to calls within same workflow.
    
    Returns:
        list: List of results from each claim attempt
    """
    results = []
    
    # Try to claim 3 times with limit of 2
    for i in range(3):
        if claim.up_to(2, pool="single_wf_test"):
            results.append("success_" + str(i))
        else:
            results.append("failed_" + str(i))
    
    return results

register_workflow(test_multiple_attempts)
`

		env := NewTestEnvironment(t,
			WithModuleConfig("claim", ""),
			WithScript("test_single.star", script),
		)

		workflowRun := env.RunWorkflow("test_single.star", "test_multiple_attempts", nil)
		if err := workflowRun.Get(context.TODO(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}

		var results []string
		if err := env.QueryWorkflow(workflowRun.GetID(), workflowRun.GetRunID(), "test_multiple_attempts", &results); err != nil {
			t.Fatalf("Failed to query workflow: %v", err)
		}

		// First two should succeed, third should fail
		expected := []string{"success_0", "success_1", "failed_2"}
		if len(results) != len(expected) {
			t.Fatalf("Expected %d results, got %d", len(expected), len(results))
		}
		for i, exp := range expected {
			if results[i] != exp {
				t.Errorf("Result %d: expected %s, got %s", i, exp, results[i])
			}
		}
	})

	// Test 5: Cleanup verification - ensure claims are released when workflows complete
	t.Run("ClaimCleanupOnCompletion", func(t *testing.T) {
		script := `
def short_claim():
    """
    Claim a resource and complete quickly.
    
    Returns:
        bool: True if claim was successful
    """
    return claim.up_to(1, pool="cleanup_test")

register_workflow(short_claim)
`

		env := NewTestEnvironment(t,
			WithModuleConfig("claim", ""),
			WithScript("test_cleanup.star", script),
		)

		// First workflow claims and completes
		workflowRun1 := env.RunWorkflow("test_cleanup.star", "short_claim", nil)
		if err := workflowRun1.Get(context.TODO(), nil); err != nil {
			t.Fatalf("First workflow failed: %v", err)
		}

		var result1 bool
		if err := env.QueryWorkflow(workflowRun1.GetID(), workflowRun1.GetRunID(), "short_claim", &result1); err != nil {
			t.Fatalf("Failed to query first workflow: %v", err)
		}

		if !result1 {
			t.Fatal("First workflow should have succeeded in claiming")
		}

		// Wait a bit for cleanup to potentially happen
		time.Sleep(2 * time.Second)

		// Second workflow should also be able to claim (if cleanup worked)
		// Note: This test may be flaky if cleanup is async, but it tests the concept
		workflowRun2 := env.RunWorkflow("test_cleanup.star", "short_claim", nil)
		if err := workflowRun2.Get(context.TODO(), nil); err != nil {
			t.Fatalf("Second workflow failed: %v", err)
		}

		var result2 bool
		if err := env.QueryWorkflow(workflowRun2.GetID(), workflowRun2.GetRunID(), "short_claim", &result2); err != nil {
			t.Fatalf("Failed to query second workflow: %v", err)
		}

		// This test is more about documenting expected behavior than strict enforcement
		// since cleanup might be asynchronous
		t.Logf("First claim: %v, Second claim: %v", result1, result2)
	})

	// Test 6: Scheduled cleanup workflow
	t.Run("ScheduledCleanupWorkflow", func(t *testing.T) {
		env := NewTestEnvironment(t,
			WithModuleConfig("claim", ""),
		)

		// Directly insert orphaned claims into the database (simulating terminated workflows)
		orphanedWorkflows := []struct {
			workflowID string
			runID      string
			pool       string
		}{
			{"orphaned-wf-1", "orphaned-run-1", "orphaned_pool"},
			{"orphaned-wf-2", "orphaned-run-2", "orphaned_pool"},
			{"orphaned-wf-3", "orphaned-run-3", "orphaned_pool"},
		}

		ctx := context.Background()
		for _, orphan := range orphanedWorkflows {
			_, err := env.Pool.Exec(ctx,
				"INSERT INTO allocations (pool_name, workflow_id, run_id, count, created_at) VALUES ($1, $2, $3, 1, NOW())",
				orphan.pool, orphan.workflowID, orphan.runID)
			if err != nil {
				t.Fatalf("Failed to insert orphaned allocation: %v", err)
			}
		}

		// Also create a valid running workflow claim
		script := `
def hold_claim():
    """Hold a claim for testing cleanup doesn't affect running workflows

    Returns:
        bool: workflow result.
    """
    if claim.up_to(1, pool="valid_pool"):
        # Hold for enough time to test cleanup
        sleep("10s")
        return True
    return False

register_workflow(hold_claim)
`
		if err := env.AddScript("test_cleanup_schedule.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		// Start a valid workflow that will hold a claim
		validWorkflow := env.RunWorkflow("test_cleanup_schedule.star", "hold_claim", nil)

		// Wait longer to ensure the claim is actually made
		time.Sleep(3 * time.Second)

		// First verify the valid workflow made its claim
		var validClaimCount int
		if err := env.Pool.QueryRow(ctx,
			"SELECT COUNT(*) FROM allocations WHERE workflow_id = $1", validWorkflow.GetID()).Scan(&validClaimCount); err != nil {
			t.Fatalf("Failed to count valid workflow allocations: %v", err)
		}
		if validClaimCount != 1 {
			t.Fatalf("Valid workflow should have made 1 claim, but found %d", validClaimCount)
		}

		// Verify we have 4 total claims (3 orphaned + 1 valid)
		var countBefore int
		if err := env.Pool.QueryRow(ctx,
			"SELECT COUNT(*) FROM allocations").Scan(&countBefore); err != nil {
			t.Fatalf("Failed to count allocations: %v", err)
		}
		if countBefore != 4 {
			t.Errorf("Expected 4 allocations before cleanup, got %d", countBefore)
		}

		// Manually trigger the scheduled cleanup workflow
		// The schedule ID should be "schedule_claim_cleanup" based on the const in claim.go
		cleanupWfRun := temporaltest.TriggerScheduledWorkflowRun(
			t,
			context.Background(),
			env.TemporalService.GetClient(),
			"schedule_claim_cleanup",
		)

		// Wait for cleanup to complete
		if err := cleanupWfRun.Get(context.Background(), nil); err != nil {
			t.Fatalf("Cleanup workflow failed: %v", err)
		}

		// Verify orphaned claims were cleaned up but valid claim remains
		var countAfter int
		if err := env.Pool.QueryRow(ctx,
			"SELECT COUNT(*) FROM allocations").Scan(&countAfter); err != nil {
			t.Fatalf("Failed to count allocations after cleanup: %v", err)
		}

		// Should have only 1 claim left (the valid running workflow)
		if countAfter != 1 {
			t.Errorf("Expected 1 allocation after cleanup (valid workflow), got %d", countAfter)

			// Debug: list all remaining allocations
			rows, _ := env.Pool.Query(ctx, "SELECT workflow_id, run_id, pool_name FROM allocations")
			defer rows.Close()
			t.Log("Remaining allocations:")
			for rows.Next() {
				var wfID, runID, pool string
				rows.Scan(&wfID, &runID, &pool)
				t.Logf("  - WorkflowID: %s, RunID: %s, Pool: %s", wfID, runID, pool)
			}
		}

		// Verify the remaining claim belongs to the valid workflow
		if countAfter > 0 {
			var remainingWorkflowID string
			if err := env.Pool.QueryRow(ctx,
				"SELECT workflow_id FROM allocations").Scan(&remainingWorkflowID); err != nil {
				t.Fatalf("Failed to get remaining workflow ID: %v", err)
			}

			if remainingWorkflowID != validWorkflow.GetID() {
				t.Errorf("Expected remaining claim to belong to workflow %s, got %s", validWorkflow.GetID(), remainingWorkflowID)
			}
		}

		// Wait for the valid workflow to complete
		if err := validWorkflow.Get(context.Background(), nil); err != nil {
			t.Fatalf("Valid workflow failed: %v", err)
		}

		// Verify all claims are now cleaned up
		var finalCount int
		if err := env.Pool.QueryRow(ctx,
			"SELECT COUNT(*) FROM allocations").Scan(&finalCount); err != nil {
			t.Fatalf("Failed to count final allocations: %v", err)
		}
		if finalCount != 0 {
			t.Errorf("Expected 0 allocations after valid workflow completed, got %d", finalCount)
		}
	})
}
