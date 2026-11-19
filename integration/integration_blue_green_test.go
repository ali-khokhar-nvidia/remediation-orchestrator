// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/temporal"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// TestBlueGreenDeployment_WorkflowExecution tests the blue-green deployment feature
// for workflow execution with traffic splitting between stable and latest versions
func TestBlueGreenDeployment_WorkflowExecution(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t)

	ctx := env.ctx
	scriptName := "test_blue_green.star"

	// Step 1: Deploy initial version (v1)
	scriptV1 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v1", "data": "stable"}

register_workflow(workflow_main)
`

	err := env.AddScript(scriptName, scriptV1)
	if err != nil {
		t.Fatalf("Failed to add script v1: %v", err)
	}

	// Get the v1 script
	versions, err := env.Store.GetAllScripts(ctx, scriptName)
	if err != nil || len(versions) == 0 {
		t.Fatalf("Failed to get versions: %v", err)
	}
	// GetAllScripts returns scripts ordered by created_at ASC, so last is the latest (v1)
	scriptV1ID := versions[len(versions)-1].ID
	t.Logf("V1 ID: %s (created: %v)", scriptV1ID, versions[len(versions)-1].CreatedAt)

	// v1 is automatically set as latest=100% by env.AddScript (which calls the HTTP API endpoint)

	// Step 2: Deploy new version (v2)
	scriptV2 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v2", "data": "latest"}

register_workflow(workflow_main)
`

	err = env.AddScript(scriptName, scriptV2)
	if err != nil {
		t.Fatalf("Failed to add script v2: %v", err)
	}

	versions, err = env.Store.GetAllScripts(ctx, scriptName)
	if err != nil {
		t.Fatalf("Failed to get versions after v2 deploy: %v", err)
	}

	if len(versions) < 2 {
		t.Fatalf("Expected at least 2 versions, got %d", len(versions))
	}

	// GetAllScripts returns scripts ordered by created_at ASC, so last (newest) is v2
	scriptV2ID := versions[len(versions)-1].ID
	t.Logf("V2 ID: %s (created: %v)", scriptV2ID, versions[len(versions)-1].CreatedAt)

	if scriptV2ID == scriptV1ID {
		t.Fatalf("V2 has the same ID as V1! This means v2 wasn't actually created.")
	}

	// v2 is automatically set as latest=100% by env.AddScript (which calls the HTTP API endpoint)

	// Now set v1 as stable with 80% traffic (v2 latest becomes 20% as complement)
	err = env.UpdateVersionPercentage(scriptV1ID, "stable", 80)
	if err != nil {
		t.Fatalf("Failed to set stable version: %v", err)
	}

	// Verify configuration is set correctly
	stable, latest, err := env.Store.GetStableAndLatestVersions(ctx, scriptName)
	if err != nil {
		t.Fatalf("Failed to get stable and latest: %v", err)
	}
	t.Logf("After setup - Stable: %s (%d%%), Latest: %s (%d%%)",
		stable.Script.ID, stable.Config.TrafficPercentage,
		latest.Script.ID, latest.Config.TrafficPercentage)

	// Verify stable is v1 and latest is v2
	if stable.Script.ID != scriptV1ID {
		t.Fatalf("Stable script ID mismatch! Expected %s, got %s", scriptV1ID, stable.Script.ID)
	}
	if latest.Script.ID != scriptV2ID {
		t.Fatalf("Latest script ID mismatch! Expected %s, got %s", scriptV2ID, latest.Script.ID)
	}

	if stable.Config.TrafficPercentage != 80 {
		t.Errorf("Expected stable traffic 80%%, got %d%%", stable.Config.TrafficPercentage)
	}
	if latest.Config.TrafficPercentage != 20 {
		t.Errorf("Expected latest traffic 20%%, got %d%%", latest.Config.TrafficPercentage)
	}

	// Step 3: Execute 10 workflows at once and verify exact 20% distribution
	v1Count := 0
	v2Count := 0
	numExecutions := 10

	for i := 0; i < numExecutions; i++ {
		workflowID := fmt.Sprintf("test-workflow-%d", i)

		result, execErr := executeAndWaitForResult(t, env, core.WorkflowExecutionRequest{
			TaskQueue:    env.TemporalWorker.TaskQueue(),
			ScriptName:   scriptName,
			WorkflowName: "workflow_main",
			WorkflowID:   workflowID,
			Args:         map[string]any{},
		})
		if execErr != nil {
			t.Logf("Workflow %d failed: %v", i, execErr)
			continue
		}

		resultMap, ok := result.(map[string]any)
		if !ok {
			t.Logf("Unexpected result type for workflow %d: %T", i, result)
			continue
		}

		version, ok := resultMap["version"].(string)
		if !ok {
			t.Logf("No version in result for workflow %d: %+v", i, resultMap)
			continue
		}

		switch version {
		case "v1":
			v1Count++
		case "v2":
			v2Count++
		}
	}

	t.Logf("Traffic distribution: v1=%d (%d%%), v2=%d (%d%%) out of %d executions",
		v1Count, (v1Count*100)/numExecutions,
		v2Count, (v2Count*100)/numExecutions,
		numExecutions)

	// Distribution-based routing should maintain target percentage (±1% for rounding)
	actualV2Pct := (v2Count * 100) / numExecutions
	targetV2Pct := 20

	if actualV2Pct < targetV2Pct-1 || actualV2Pct > targetV2Pct+1 {
		t.Errorf("Distribution mismatch: got %d%% for v2, expected %d%% (±1%%)", actualV2Pct, targetV2Pct)
	}

	// Step 4: Increase traffic to latest (50%)
	err = env.UpdateVersionPercentage(scriptV2ID, "latest", 50)
	if err != nil {
		t.Fatalf("Failed to update traffic percentage: %v", err)
	}

	// Step 5: Set stable (v1) to 100%, which gives all traffic to stable and 0% to latest
	// This demonstrates rollback or confidence in stable version
	err = env.UpdateVersionPercentage(scriptV1ID, "stable", 100)
	if err != nil {
		t.Fatalf("Failed to set stable to 100%%: %v", err)
	}

	// Verify all traffic now goes to v1 (stable at 100%)
	v1Count = 0
	v2Count = 0

	for i := 0; i < numExecutions; i++ {
		workflowID := fmt.Sprintf("test-workflow-stable-%d", i)

		result, err := executeAndWaitForResult(t, env, core.WorkflowExecutionRequest{
			TaskQueue:    env.TemporalWorker.TaskQueue(),
			ScriptName:   scriptName,
			WorkflowName: "workflow_main",
			WorkflowID:   workflowID,
			Args:         map[string]any{},
		})
		if err != nil {
			continue
		}

		resultMap, _ := result.(map[string]any)
		version, _ := resultMap["version"].(string)

		switch version {
		case "v1":
			v1Count++
		case "v2":
			v2Count++
		}
	}

	if v1Count != numExecutions {
		t.Errorf("Expected all traffic to v1 (stable) after setting to 100%%, but got v1=%d, v2=%d", v1Count, v2Count)
	}
}

// TestBlueGreenDeployment_MultipleEntrypoints tests that a script version with multiple workflows
// can execute all of them, and blue-green routing applies to the version (not individual workflows)
func TestBlueGreenDeployment_MultipleEntrypoints(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t)

	ctx := env.ctx
	scriptName := "test_multiple_workflows.star"

	// Deploy v1 with TWO workflows
	scriptV1 := `
def workflow_a():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v1", "workflow": "a"}

def workflow_b():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v1", "workflow": "b"}

register_workflow(workflow_a)
register_workflow(workflow_b)
`

	err := env.AddScript(scriptName, scriptV1)
	if err != nil {
		t.Fatalf("Failed to add script v1: %v", err)
	}

	// Deploy v2 with TWO workflows (same names)
	scriptV2 := `
def workflow_a():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v2", "workflow": "a"}

def workflow_b():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v2", "workflow": "b"}

register_workflow(workflow_a)
register_workflow(workflow_b)
`

	err = env.AddScript(scriptName, scriptV2)
	if err != nil {
		t.Fatalf("Failed to add script v2: %v", err)
	}

	// Get both versions
	versions, err := env.Store.GetAllScripts(ctx, scriptName)
	if err != nil {
		t.Fatalf("Failed to get versions: %v", err)
	}
	if len(versions) < 2 {
		t.Fatalf("Expected 2 versions, got %d", len(versions))
	}

	scriptV1ID := versions[0].ID // First (oldest) is v1

	// Now mark v1 as stable (v2 is already latest from auto-insert)
	// Set v1 as stable with 50%, which gives v2 (latest) 50%
	err = env.UpdateVersionPercentage(scriptV1ID, "stable", 50)
	if err != nil {
		t.Fatalf("Failed to set v1 as stable: %v", err)
	}

	// Execute BOTH workflows from the SAME script 10 times each
	// Verify that routing maintains distribution across all workflows
	v1WorkflowA := 0
	v2WorkflowA := 0
	v1WorkflowB := 0
	v2WorkflowB := 0

	numExecutions := 10

	for i := 0; i < numExecutions; i++ {
		// Execute workflow_a
		resultA, err := executeAndWaitForResult(t, env, core.WorkflowExecutionRequest{
			TaskQueue:    env.TemporalWorker.TaskQueue(),
			ScriptName:   scriptName,
			WorkflowName: "workflow_a",
			WorkflowID:   fmt.Sprintf("test-multi-a-%d", i),
			Args:         map[string]any{},
		})
		if err == nil {
			if resMap, ok := resultA.(map[string]any); ok {
				version := resMap["version"].(string)
				switch version {
				case "v1":
					v1WorkflowA++
				case "v2":
					v2WorkflowA++
				}
			}
		}

		// Execute workflow_b
		resultB, err := executeAndWaitForResult(t, env, core.WorkflowExecutionRequest{
			TaskQueue:    env.TemporalWorker.TaskQueue(),
			ScriptName:   scriptName,
			WorkflowName: "workflow_b",
			WorkflowID:   fmt.Sprintf("test-multi-b-%d", i),
			Args:         map[string]any{},
		})
		if err == nil {
			if resMap, ok := resultB.(map[string]any); ok {
				version := resMap["version"].(string)
				switch version {
				case "v1":
					v1WorkflowB++
				case "v2":
					v2WorkflowB++
				}
			}
		}
	}

	t.Logf("Workflow A distribution: v1=%d, v2=%d", v1WorkflowA, v2WorkflowA)
	t.Logf("Workflow B distribution: v1=%d, v2=%d", v1WorkflowB, v2WorkflowB)

	// Verify both workflows execute successfully
	totalA := v1WorkflowA + v2WorkflowA
	totalB := v1WorkflowB + v2WorkflowB

	if totalA < 10 || totalB < 10 {
		t.Errorf("Not enough successful executions (A=%d, B=%d)", totalA, totalB)
	}

	// With distribution-based routing, the COMBINED distribution across both workflows should be exactly 50%
	totalV1 := v1WorkflowA + v1WorkflowB
	totalV2 := v2WorkflowA + v2WorkflowB
	total := totalV1 + totalV2

	v2Pct := (totalV2 * 100) / total
	t.Logf("Combined distribution: v1=%d (%d%%), v2=%d (%d%%) (target 50%%)",
		totalV1, (totalV1*100)/total,
		totalV2, (totalV2*100)/total)

	// Expect 50% distribution across all workflows (±1% for rounding)
	if v2Pct < 49 || v2Pct > 51 {
		t.Errorf("Combined distribution mismatch: got %d%% for v2, expected 50%% (±1%%)", v2Pct)
	}

	t.Logf("✓ Both workflows maintain exact distribution across executions")
}

// TestBlueGreenDeployment_ScheduledWorkflows tests that blue-green deployment
// works correctly with Temporal scheduled workflows created via Starlark
func TestBlueGreenDeployment_ScheduledWorkflows(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t)

	ctx := env.ctx
	scriptName := "test_scheduled_workflow.star"

	// Deploy v1 with a schedule
	scriptV1 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v1"}

wf = register_workflow(workflow_main)
temporal.schedule("test_schedule", wf, ["0 8 * * *"])
`

	// Add script v1
	err := env.AddScript(scriptName, scriptV1)
	if err != nil {
		t.Fatalf("Failed to add script v1: %v", err)
	}

	versions, err := env.Store.GetAllScripts(ctx, scriptName)
	if err != nil {
		t.Fatalf("Failed to get versions: %v", err)
	}
	scriptV1ID := versions[len(versions)-1].ID

	// Trigger sync to create the Temporal schedule
	wfRun := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), moduleloader.SyncModuleSchedulesScheduleID)
	var syncRes moduleloader.SyncModuleSchedulesResults
	err = wfRun.Get(ctx, &syncRes)
	if err != nil {
		t.Fatalf("Failed to sync schedules: %v", err)
	}

	// 1 entrypoint schedule + 1 featureflags module schedule
	if syncRes.NumSchedules != 2 {
		t.Fatalf("Expected 2 schedules to be created, got %d", syncRes.NumSchedules)
	}

	// Deploy v2 with the same schedule
	scriptV2 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v2"}

wf = register_workflow(workflow_main)
temporal.schedule("test_schedule", wf, ["0 8 * * *"])
`

	err = env.AddScript(scriptName, scriptV2)
	if err != nil {
		t.Fatalf("Failed to add script v2: %v", err)
	}

	// Set v1 as stable with 70% traffic thereby giving 30% traffic to v2
	targetLatestPercentage := 30
	err = env.UpdateVersionPercentage(scriptV1ID, "stable", 100-targetLatestPercentage)
	if err != nil {
		t.Fatalf("Failed to set stable version: %v", err)
	}

	// Trigger sync to update the schedule to use the latest version
	wfRun = temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), moduleloader.SyncModuleSchedulesScheduleID)
	err = wfRun.Get(ctx, &syncRes)
	if err != nil {
		t.Fatalf("Failed to sync schedules after v2: %v", err)
	}

	// Get the schedule ID
	scheduleID := temporal.GetScheduleID(tenant.DefaultTenantID, scriptName, "test_schedule")
	t.Logf("Schedule ID: %s", scheduleID)

	// Manually trigger the schedule 10 times and wait for each to complete
	numTriggers := 10

	for i := 0; i < numTriggers; i++ {
		// Trigger the schedule and wait for the workflow to complete
		scheduledWorkflow := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), scheduleID)
		err = scheduledWorkflow.Get(ctx, nil)
		if err != nil {
			t.Fatalf("Scheduled workflow %d failed: %v", i, err)
		}

		t.Logf("Trigger %d: workflow completed", i)
	}

	// Query the database for the distribution of completed workflows
	stable, latest, err := env.Store.GetStableAndLatestVersions(ctx, scriptName)
	if err != nil {
		t.Fatalf("Failed to get stable and latest versions: %v", err)
	}

	if stable == nil {
		t.Fatalf("Stable version is nil")
	}
	if latest == nil {
		t.Fatalf("Latest version is nil")
	}

	stableCount, latestCount, err := env.Store.GetRecentWorkflowDistribution(ctx, scriptName, stable.Script.ID, latest.Script.ID, 100)
	if err != nil {
		t.Fatalf("Failed to get workflow distribution: %v", err)
	}

	v1Count := stableCount
	v2Count := latestCount
	total := v1Count + v2Count

	if total < numTriggers {
		t.Fatalf("Warning: Only %d workflows completed out of %d triggers", total, numTriggers)
	}

	t.Logf("Scheduled workflow distribution: v1=%d (%d%%), v2=%d (%d%%) (target v2=%d%%)",
		v1Count, (v1Count*100)/total,
		v2Count, (v2Count*100)/total,
		targetLatestPercentage)

	// Verify distribution matches target (±10% tolerance for small sample size)
	actualV2Pct := (v2Count * 100) / total
	tolerance := 15 // 15% tolerance for small sample size
	if actualV2Pct < targetLatestPercentage-tolerance || actualV2Pct > targetLatestPercentage+tolerance {
		t.Errorf("Distribution mismatch: got %d%% for v2, expected %d%% (±%d%%)",
			actualV2Pct, targetLatestPercentage, tolerance)
	}

	t.Logf("✓ Scheduled workflows maintain blue-green distribution")
}

// TestBlueGreenDeployment_ConcurrentUpdates tests that concurrent percentage updates are handled safely
func TestBlueGreenDeployment_ConcurrentUpdates(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t)

	ctx := env.ctx
	scriptName := "test_concurrent_updates.star"

	// Add v1
	scriptV1 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v1"}

register_workflow(workflow_main)
`

	err := env.AddScript(scriptName, scriptV1)
	if err != nil {
		t.Fatalf("Failed to add script v1: %v", err)
	}

	// Add v2
	scriptV2 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v2"}

register_workflow(workflow_main)
`
	err = env.AddScript(scriptName, scriptV2)
	if err != nil {
		t.Fatalf("Failed to add script v2: %v", err)
	}

	versions, err := env.Store.GetAllScripts(ctx, scriptName)
	if err != nil || len(versions) < 2 {
		t.Fatalf("Failed to get versions: %v", err)
	}

	scriptV1ID := versions[0].ID
	scriptV2ID := versions[1].ID

	// Set up initial split: v1=stable 50%, v2=latest 50%
	err = env.UpdateVersionPercentage(scriptV1ID, "stable", 50)
	if err != nil {
		t.Fatalf("Failed to set initial split: %v", err)
	}

	// Launch concurrent updates with timing tracking
	numGoroutines := 10
	type updateAttempt struct {
		scriptID    uuid.UUID
		designation string
		percentage  int
	}

	updates := []updateAttempt{
		{scriptV1ID, "stable", 60},
		{scriptV2ID, "latest", 40},
		{scriptV1ID, "stable", 70},
		{scriptV2ID, "latest", 30},
		{scriptV1ID, "stable", 80},
		{scriptV2ID, "latest", 20},
		{scriptV1ID, "stable", 90},
		{scriptV2ID, "latest", 10},
		{scriptV1ID, "stable", 95},
		{scriptV2ID, "latest", 5},
	}

	type updateResult struct {
		attempt      updateAttempt
		startTime    time.Time
		completeTime time.Time
		err          error
	}

	resultChan := make(chan updateResult, numGoroutines)

	// Launch concurrent updates
	startSignal := make(chan struct{})
	for i := 0; i < numGoroutines; i++ {
		update := updates[i]
		go func() {
			<-startSignal // Wait for signal to start all at once
			startTime := time.Now()
			updateErr := env.Store.UpdateVersionTrafficPercentage(
				ctx,
				update.scriptID,
				store.ScriptVersionDesignation(update.designation),
				update.percentage,
				"test-user",
			)
			completeTime := time.Now()
			resultChan <- updateResult{
				attempt:      update,
				startTime:    startTime,
				completeTime: completeTime,
				err:          updateErr,
			}
		}()
	}

	// Start all goroutines at once
	close(startSignal)

	// Collect all results
	var results []updateResult
	for i := 0; i < numGoroutines; i++ {
		results = append(results, <-resultChan)
	}

	// With advisory locking, ALL updates should succeed (no race conditions)
	var successfulUpdates []updateResult
	var failedUpdates []updateResult
	for _, r := range results {
		if r.err == nil {
			successfulUpdates = append(successfulUpdates, r)
		} else {
			failedUpdates = append(failedUpdates, r)
			t.Errorf("Update FAILED (should not happen with advisory lock): %v -> %d%% at %v: %v",
				r.attempt.designation, r.attempt.percentage, r.completeTime, r.err)
		}
	}

	// Assert: ALL updates must succeed with advisory locking
	if len(failedUpdates) > 0 {
		t.Fatalf("Expected 0 failed updates with advisory locking, got %d failures. Advisory lock is NOT working!", len(failedUpdates))
	}

	if len(successfulUpdates) != numGoroutines {
		t.Fatalf("Expected all %d updates to succeed, got %d", numGoroutines, len(successfulUpdates))
	}

	t.Logf("✓ All %d concurrent updates succeeded (no failures with advisory lock)", numGoroutines)

	// Verify final state is consistent
	stable, latest, err := env.Store.GetStableAndLatestVersions(ctx, scriptName)
	if err != nil {
		t.Fatalf("Failed to get final versions: %v", err)
	}

	// Both versions must exist
	if stable == nil {
		t.Fatalf("Stable version is nil after concurrent updates")
	}
	if latest == nil {
		t.Fatalf("Latest version is nil after concurrent updates")
	}

	// Percentages must add up to exactly 100
	totalPercentage := stable.Config.TrafficPercentage + latest.Config.TrafficPercentage
	if totalPercentage != 100 {
		t.Fatalf("Total percentage is %d%%, expected 100%% (stable=%d%%, latest=%d%%)",
			totalPercentage, stable.Config.TrafficPercentage, latest.Config.TrafficPercentage)
	}

	t.Logf("Final state: stable=%d%%, latest=%d%%",
		stable.Config.TrafficPercentage, latest.Config.TrafficPercentage)
	t.Logf("✓ Advisory lock prevents race conditions - all updates succeeded and percentages add to 100%%")
}

// TestBlueGreenDeployment_UsesLatestWithoutStable tests that latest is used when no stable is configured.
func TestBlueGreenDeployment_UsesLatestWithoutStable(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t)

	scriptName := "test_disabled_bg.star"

	// Deploy two versions
	scriptV1 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v1"}

register_workflow(workflow_main)
`

	scriptV2 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v2"}

register_workflow(workflow_main)
`

	err := env.AddScript(scriptName, scriptV1)
	if err != nil {
		t.Fatalf("Failed to add script v1: %v", err)
	}

	err = env.AddScript(scriptName, scriptV2)
	if err != nil {
		t.Fatalf("Failed to add script v2: %v", err)
	}

	for i := 0; i < 10; i++ {
		result, err := executeAndWaitForResult(t, env, core.WorkflowExecutionRequest{
			TaskQueue:    env.TemporalWorker.TaskQueue(),
			ScriptName:   scriptName,
			WorkflowName: "workflow_main",
			WorkflowID:   fmt.Sprintf("test-disabled-bg-%d", i),
			Args:         map[string]any{},
		})
		if err != nil {
			t.Fatalf("Workflow execution failed: %v", err)
		}
		resultMap, ok := result.(map[string]any)
		if !ok {
			t.Fatalf("Unexpected result type")
		}
		if resultMap["version"].(string) != "v2" {
			t.Errorf("Expected v2 (latest) when no stable is configured, got %s", resultMap["version"])
		}
	}

	t.Logf("Verified default behavior: latest version used when no stable is configured")
}

// TestBlueGreenDeployment_LatestCannotBeStableBelow100 verifies that the latest
// version cannot be set as Blue Deployment at less than 100% via either API endpoint.
func TestBlueGreenDeployment_LatestCannotBeStableBelow100(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t)

	ctx := env.ctx
	scriptName := "test_latest_edit_guard.star"

	scriptV1 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v1"}

register_workflow(workflow_main)
`
	scriptV2 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v2"}

register_workflow(workflow_main)
`

	if err := env.AddScript(scriptName, scriptV1); err != nil {
		t.Fatalf("Failed to add v1: %v", err)
	}
	if err := env.AddScript(scriptName, scriptV2); err != nil {
		t.Fatalf("Failed to add v2: %v", err)
	}

	versions, err := env.Store.GetAllScripts(ctx, scriptName)
	if err != nil || len(versions) < 2 {
		t.Fatalf("Failed to get versions: %v", err)
	}
	v1ID := versions[0].ID
	v2ID := versions[len(versions)-1].ID // latest

	// set-stable: latest at 100% should succeed
	err = env.SetStableDesignation(v2ID, 100)
	if err != nil {
		t.Fatalf("SetStableDesignation(latest, 100%%) should succeed: %v", err)
	}

	// set-stable: latest at 50% should be rejected
	err = env.SetStableDesignation(v2ID, 50)
	if err == nil {
		t.Fatal("SetStableDesignation(latest, 50%%) should have been rejected")
	}
	if !strings.Contains(err.Error(), "400") {
		t.Fatalf("Expected 400 status, got: %v", err)
	}

	// update-percentage: latest as stable at 50% should be rejected
	err = env.UpdateVersionPercentage(v2ID, "stable", 50)
	if err == nil {
		t.Fatal("UpdateVersionPercentage(latest, stable, 50%%) should have been rejected")
	}
	if !strings.Contains(err.Error(), "400") {
		t.Fatalf("Expected 400 status, got: %v", err)
	}

	// update-percentage: non-latest as stable at 50% should succeed
	err = env.UpdateVersionPercentage(v1ID, "stable", 50)
	if err != nil {
		t.Fatalf("UpdateVersionPercentage(non-latest, stable, 50%%) should succeed: %v", err)
	}

	// Verify final state
	stable, latest, err := env.Store.GetStableAndLatestVersions(ctx, scriptName)
	if err != nil {
		t.Fatalf("Failed to get versions: %v", err)
	}
	if stable.Script.ID != v1ID {
		t.Errorf("Expected v1 as stable, got %s", stable.Script.ID)
	}
	if stable.Config.TrafficPercentage != 50 {
		t.Errorf("Expected stable at 50%%, got %d%%", stable.Config.TrafficPercentage)
	}
	if latest.Config.TrafficPercentage != 50 {
		t.Errorf("Expected latest at 50%%, got %d%%", latest.Config.TrafficPercentage)
	}
}

// Helper function to execute a workflow and wait for its result
func executeAndWaitForResult(t *testing.T, env *TestEnvironment, req core.WorkflowExecutionRequest) (any, error) {
	t.Helper()

	wfRun, err := env.Maestro.ExecuteWorkflow(env.ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute workflow: %w", err)
	}

	// Wait for workflow to complete
	err = wfRun.Get(env.ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("workflow execution failed: %w", err)
	}

	// Query for the result using the workflow query
	queryResult, err := env.TemporalService.GetClient().QueryWorkflow(
		env.ctx,
		wfRun.GetID(),
		wfRun.GetRunID(),
		fmt.Sprintf("%s:%s", req.WorkflowName, scriptrt.WorkFlowQueryName),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to query workflow result: %w", err)
	}

	var result any
	err = queryResult.Get(&result)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal query result: %w", err)
	}

	return result, nil
}
