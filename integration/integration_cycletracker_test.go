// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	"go.temporal.io/api/enums/v1"
)

// TestCycleTrackerIntegration tests cycletracker functionality with on_failure handlers
func TestCycleTrackerIntegration(t *testing.T) {
	t.Parallel()

	t.Run("BasicRetry", func(t *testing.T) {
		env := NewTestEnvironment(t,
			WithMockDB(),
			WithModuleConfig("cycletracker", ""),
			WithScript("basic_retry.star", `
def main_workflow():
    print("Main workflow executing")
    fail("Main workflow failed")

def retry_handler(error=None, errors=None):
    cycletracker.increment()
    count = cycletracker.get()
    if count >= 3:
        return {"retry_count": count, "success": True}
    fail("Retry " + str(count) + " failed")

register_workflow(main_workflow, on_failure=retry_handler)
            `),
		)

		workflowRun := env.RunWorkflow("basic_retry.star", "main_workflow", nil)
		err := workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Expected success: %v", err)
		}

		var result map[string]any
		err = env.QueryWorkflow(workflowRun.GetID(), workflowRun.GetRunID(), "retry_handler", &result)
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}

		if result["retry_count"] != float64(3) || result["success"] != true {
			t.Errorf("Validation failed: %v", result)
		}
	})

	t.Run("FailIf", func(t *testing.T) {
		env := NewTestEnvironment(t,
			WithMockDB(),
			WithModuleConfig("cycletracker", ""),
			WithScript("fail_if.star", `
def main_workflow():
    fail("Always fails")

def limit_handler(error=None, errors=None):
    cycletracker.increment()
    cycletracker.fail_if(3)  # Fail after 4 attempts
    fail("Attempt failed")

register_workflow(main_workflow, on_failure=limit_handler)
            `),
		)

		workflowRun := env.RunWorkflow("fail_if.star", "main_workflow", nil)
		err := workflowRun.Get(t.Context(), nil)
		if err == nil {
			t.Fatalf("Expected failure but succeeded")
		}

		exec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(t.Context(), workflowRun.GetID(), workflowRun.GetRunID())
		if err != nil {
			t.Fatalf("Failed to describe execution: %v", err)
		}
		if exec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_FAILED {
			t.Errorf("Expected FAILED status, got %s", exec.WorkflowExecutionInfo.Status)
		}
	})

	t.Run("Reset", func(t *testing.T) {
		env := NewTestEnvironment(t,
			WithMockDB(),
			WithModuleConfig("cycletracker", ""),
			WithScript("reset.star", `
def main_workflow():
    fail("Fails to test reset")

def reset_handler(error=None, errors=None):
    cycletracker.increment()
    count = cycletracker.get()
    if count == 2:
        cycletracker.reset()
        cycletracker.increment()
        return {
            "reset_successful": True,
            "count_after_reset": cycletracker.get(),
            "attempts_before": 2
        }
    fail("Attempt " + str(count))

register_workflow(main_workflow, on_failure=reset_handler)
            `),
		)

		workflowRun := env.RunWorkflow("reset.star", "main_workflow", nil)
		err := workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Expected success: %v", err)
		}

		var result map[string]any
		err = env.QueryWorkflow(workflowRun.GetID(), workflowRun.GetRunID(), "reset_handler", &result)
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}

		if result["reset_successful"] != true || result["count_after_reset"] != float64(1) {
			t.Errorf("Reset validation failed: %v", result)
		}
	})

	t.Run("ComplexRetry", func(t *testing.T) {
		env := NewTestEnvironment(t,
			WithMockDB(),
			WithModuleConfig("cycletracker", ""),
			WithScript("complex.star", `
def main_workflow():
    fail("Complex test failure")

def complex_handler(error=None, errors=None):
    cycletracker.increment()
    count = cycletracker.get()
    
    # Complex retry logic: succeed on attempt 3
    if count >= 3:
        return {"retry_count": count, "success": True, "test_type": "complex"}
    
    # Use fail_if to prevent infinite loops (max 5 attempts)
    cycletracker.fail_if(4)
    fail("Complex attempt " + str(count) + " failed")

register_workflow(main_workflow, on_failure=complex_handler)
            `),
		)

		workflowRun := env.RunWorkflow("complex.star", "main_workflow", nil)
		err := workflowRun.Get(t.Context(), nil)
		if err != nil {
			t.Fatalf("Expected success: %v", err)
		}

		var result map[string]any
		err = env.QueryWorkflow(workflowRun.GetID(), workflowRun.GetRunID(), "complex_handler", &result)
		if err != nil {
			t.Fatalf("Query failed: %v", err)
		}

		if result["retry_count"] != float64(3) || result["success"] != true {
			t.Errorf("Complex validation failed: %v", result)
		}
	})
}
