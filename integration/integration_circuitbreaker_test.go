// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/workflowservice/v1"
)

func TestCircuitBreaker(t *testing.T) {
	t.Parallel()

	testCases := map[string]func(t *testing.T, env *TestEnvironment, scriptName string){
		"TripAndReset":   testCircuitBreaker_TripAndReset,
		"AutoReset":      testCircuitBreaker_AutoReset,
		"NoAutoReset":    testCircuitBreaker_NoAutoReset,
		"ErrorHandling":  testCircuitBreaker_ErrorHandling,
		"AlreadyRunning": testCircuitBreaker_AlreadyRunning,
		"Callback":       testCircuitBreaker_Callback,
	}

	scenarios := map[string][]TestOption{
		"pgxstore":  {},
		"mockstore": {WithMockDB()},
	}

	for scenarioName, scenarioOptions := range scenarios {

		scenarioName, scenarioOptions := scenarioName, scenarioOptions
		t.Run(scenarioName, func(t *testing.T) {
			t.Parallel()
			for testName, testFunc := range testCases {
				testName, testFunc := testName, testFunc
				t.Run(testName, func(t *testing.T) {
					t.Parallel()
					scriptName := fmt.Sprintf("%s_%s.star", strings.ToLower(testName), strings.ToLower(scenarioName))
					env := NewTestEnvironment(t, scenarioOptions...)
					testFunc(t, env, scriptName)
				})
			}
		})
	}
}

func testCircuitBreaker_TripAndReset(t *testing.T, env *TestEnvironment, scriptName string) {
	workflowName := "breakable_workflow"
	err := env.AddScript(scriptName, `
def breakable_workflow():
    print("Workflow is running")

register_workflow(breakable_workflow)
`)
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Configure circuit breaker through web UI
	configURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/config", env.ServerURL, scriptName, workflowName)
	configData := "threshold=3&interval=10s&auto_reset=true&reason=thisisatest"
	resp, err := http.Post(configURL, "application/x-www-form-urlencoded", strings.NewReader(configData))
	if err != nil {
		t.Fatalf("failed to configure circuit breaker: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d (OK) after circuit breaker config, but got %d", http.StatusOK, resp.StatusCode)
	}

	// 1. Run workflow 3 times to meet the threshold. These should succeed.
	for i := 0; i < 3; i++ {
		run := env.RunWorkflow(scriptName, workflowName, nil)
		if run == nil {
			t.Fatalf("expected workflow %d to start successfully", i+1)
		}
		if err = run.Get(t.Context(), nil); err != nil {
			t.Fatalf("workflow %d failed: %v", i+1, err)
		}
	}

	// 2. The 4th run should be rejected because the breaker is now tripped.
	run := env.RunWorkflow(scriptName, workflowName, nil)
	if run != nil {
		t.Fatal("workflow should have been rejected, but it started")
	}

	// 3. Manually reset the breaker
	resetURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/reset", env.ServerURL, scriptName, workflowName)
	var resetResp *http.Response
	resetResp, err = http.Post(resetURL, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("failed to reset circuit breaker: %v", err)
	}
	defer resetResp.Body.Close()
	if resetResp.StatusCode != http.StatusOK {
		t.Errorf("expected status %d (OK) after reset, but got %d", http.StatusOK, resetResp.StatusCode)
	}

	// 4. The next run should now succeed.
	runAfterReset := env.RunWorkflow(scriptName, workflowName, nil)
	if runAfterReset == nil {
		t.Fatal("workflow should have started after manual reset, but was rejected")
	}
	if err = runAfterReset.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow after reset failed: %v", err)
	}
}

func testCircuitBreaker_AutoReset(t *testing.T, env *TestEnvironment, scriptName string) {
	workflowName := "auto_reset_workflow"
	var err error

	err = env.AddScript(scriptName, `
def auto_reset_workflow():
    print("Workflow is running")

register_workflow(auto_reset_workflow)
`)
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Use a large interval so events never age out of the sliding window
	// during sequential workflow execution.
	configURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/config", env.ServerURL, scriptName, workflowName)
	configData := "threshold=2&interval=1h&auto_reset=true&reason=thisisatest"
	resp, err := http.Post(configURL, "application/x-www-form-urlencoded", strings.NewReader(configData))
	if err != nil {
		t.Fatalf("failed to configure circuit breaker: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d (OK) after circuit breaker config, but got %d", http.StatusOK, resp.StatusCode)
	}

	// 1. Trip the breaker.
	for i := 0; i < 2; i++ {
		run := env.RunWorkflow(scriptName, workflowName, nil)
		if run == nil {
			t.Fatalf("workflow %d failed to start", i+1)
		}
		if err = run.Get(t.Context(), nil); err != nil {
			t.Fatalf("run.Get failed: %v", err)
		}
	}

	// 2. Verify it's tripped.
	run := env.RunWorkflow(scriptName, workflowName, nil)
	if run != nil {
		t.Fatal("workflow should have been rejected, but it started")
	}

	// 3. Shrink the interval to 1ns so the auto-reset condition
	// (now - trippedAt > interval) is immediately satisfied, instead of sleeping.
	tinyInterval := time.Nanosecond
	threshold := 2
	err = env.Store.UpdateCircuitBreakerConfig(t.Context(), scriptName, workflowName, &threshold, &tinyInterval, true)
	if err != nil {
		t.Fatalf("failed to update circuit breaker config: %v", err)
	}

	// 4. The breaker should now auto-reset and allow the workflow.
	runAfterTimeout := env.RunWorkflow(scriptName, workflowName, nil)
	if runAfterTimeout == nil {
		t.Fatal("workflow should have started after auto-reset, but was rejected")
	}
	if err = runAfterTimeout.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow after auto-reset failed: %v", err)
	}
}

func testCircuitBreaker_NoAutoReset(t *testing.T, env *TestEnvironment, scriptName string) {
	workflowName := "no_auto_reset_workflow"
	var err error

	err = env.AddScript(scriptName, `
def no_auto_reset_workflow():
    print("Workflow is running")

register_workflow(no_auto_reset_workflow)
`)
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Use a large interval so events never age out of the sliding window
	// during sequential workflow execution.
	configURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/config", env.ServerURL, scriptName, workflowName)
	configData := "threshold=2&interval=1h&auto_reset=false&reason=thisisatest"
	resp, err := http.Post(configURL, "application/x-www-form-urlencoded", strings.NewReader(configData))
	if err != nil {
		t.Fatalf("failed to configure circuit breaker: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d (OK) after circuit breaker config, but got %d", http.StatusOK, resp.StatusCode)
	}

	// 1. Trip the breaker.
	for i := 0; i < 2; i++ {
		run := env.RunWorkflow(scriptName, workflowName, nil)
		if run == nil {
			t.Fatalf("workflow %d failed to start", i+1)
		}
		if err = run.Get(t.Context(), nil); err != nil {
			t.Fatalf("run.Get failed: %v", err)
		}
	}

	// 2. Verify it's tripped.
	run := env.RunWorkflow(scriptName, workflowName, nil)
	if run != nil {
		t.Fatal("workflow should have been rejected, but it started")
	}

	// 3. Shrink the interval to 1ns so the auto-reset condition
	// (now - trippedAt > interval) is immediately satisfied.
	// With auto_reset=false the breaker should remain tripped regardless.
	tinyInterval := time.Nanosecond
	threshold := 2
	err = env.Store.UpdateCircuitBreakerConfig(t.Context(), scriptName, workflowName, &threshold, &tinyInterval, false)
	if err != nil {
		t.Fatalf("failed to update circuit breaker config: %v", err)
	}

	// 4. The breaker should still be tripped (no auto-reset).
	runAfterTimeout := env.RunWorkflow(scriptName, workflowName, nil)
	if runAfterTimeout != nil {
		t.Fatal("workflow should still be rejected after timeout with auto_reset=false, but it started")
	}

	// 5. Manually reset the breaker
	resetURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/reset", env.ServerURL, scriptName, workflowName)
	var resetResp *http.Response
	resetResp, err = http.Post(resetURL, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("failed to reset circuit breaker: %v", err)
	}
	defer resetResp.Body.Close()
	if resetResp.StatusCode != http.StatusOK {
		t.Errorf("expected status %d (OK) after reset, but got %d", http.StatusOK, resetResp.StatusCode)
	}

	// 6. The next run should now succeed.
	runAfterReset := env.RunWorkflow(scriptName, workflowName, nil)
	if runAfterReset == nil {
		t.Fatal("workflow should have started after manual reset, but was rejected")
	}
	if err = runAfterReset.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow after reset failed: %v", err)
	}
}

func testCircuitBreaker_ErrorHandling(t *testing.T, env *TestEnvironment, scriptName string) {
	workflowName := "breakable_workflow"

	err := env.AddScript(scriptName, `
def breakable_workflow():
    print("Workflow is running")

register_workflow(breakable_workflow)
`)
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Configure circuit breaker through web UI
	configURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/config", env.ServerURL, scriptName, workflowName)
	configData := "threshold=3&interval=10s&auto_reset=true&reason=thisisatest"
	resp, err := http.Post(configURL, "application/x-www-form-urlencoded", strings.NewReader(configData))
	if err != nil {
		t.Fatalf("failed to configure circuit breaker: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d (OK) after circuit breaker config, but got %d", http.StatusOK, resp.StatusCode)
	}

	// Execute the workflow and check for the correct error response
	postURL := fmt.Sprintf("%s/api/v1/script/%s/%s", env.ServerURL, scriptName, workflowName)
	for i := 0; i < 3; i++ {
		run := env.RunWorkflow(scriptName, workflowName, nil)
		if run == nil {
			t.Fatalf("run %d should have succeeded but was rejected", i+1)
		}
		if err = run.Get(t.Context(), nil); err != nil {
			t.Fatalf("run %d failed: %v", i+1, err)
		}
	}

	// Now check the raw HTTP response for the 4th call
	var resp2 *http.Response
	resp2, err = http.Post(postURL, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("failed to post request: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected StatusTooManyRequests, got %d", resp2.StatusCode)
	}
}

func testCircuitBreaker_AlreadyRunning(t *testing.T, env *TestEnvironment, scriptName string) {
	workflowName := "long_running_workflow"

	err := env.AddScript(scriptName, `
def long_running_workflow(workflow_id):
    """
    Process the arguments and return a result
    
    Args:
        workflow_id: string, The ID of the workflow to run
    
    """

    print("Workflow is running")


    # Sleep for enough time to ensure the workflow is still running
    # when we try to start it again
    sleep("5s")
    print("Workflow completed")

def get_workflow_id(workflow_id):
    """
    Process the arguments and return a result
    
    Args:
        workflow_id: string, The ID of the workflow to run
    """

    # ID function that returns the provided workflow_id
    return workflow_id

register_workflow(
    long_running_workflow,
    workflow_id=get_workflow_id,
)
`)
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Configure circuit breaker through web UI
	configURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/config", env.ServerURL, scriptName, workflowName)
	configData := "threshold=3&interval=10s&auto_reset=true&reason=thisisatest"
	resp, err := http.Post(configURL, "application/x-www-form-urlencoded", strings.NewReader(configData))
	if err != nil {
		t.Fatalf("failed to configure circuit breaker: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d (OK) after circuit breaker config, but got %d", http.StatusOK, resp.StatusCode)
	}

	// 1. Start a long-running workflow with a specific ID
	workflowID := "test-workflow-already-running"
	run := env.RunWorkflow(scriptName, workflowName, map[string]any{
		"workflow_id": workflowID,
	})
	if run == nil {
		t.Fatal("expected workflow to start successfully")
	}

	// 2. Try to start the same workflow multiple times while it's still running
	// These attempts should fail because the workflow is already running,
	// but they should NOT increment the circuit breaker
	for i := 0; i < 5; i++ {
		// Small delay to ensure the first workflow has started
		if i == 0 {
			time.Sleep(100 * time.Millisecond)
		}

		env.RunWorkflow(scriptName, workflowName, map[string]any{
			"workflow_id": workflowID,
		})
	}

	// check that the circuit breaker was not incremented
	cb, err := env.Store.GetCircuitBreakerInfo(t.Context(), scriptName, workflowName)
	if err != nil {
		t.Fatalf("failed to get circuit breaker: %v", err)
	}
	if cb.Count != 1 {
		t.Fatalf("circuit breaker should only be one, but was %d", cb.Count)
	}

	// 3. Wait for the original workflow to complete
	err = run.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("original workflow failed: %v", err)
	}

	// 4. Now start new workflows with different IDs to verify circuit breaker hasn't tripped
	// We should be able to start at least 2 more workflows (meeting the threshold) without issues
	for i := 0; i < 2; i++ {
		newRun := env.RunWorkflow(scriptName, workflowName, map[string]any{
			"workflow_id": fmt.Sprintf("test-workflow-%d", i),
		})
		if newRun == nil {
			t.Fatalf("workflow %d should have started but was rejected (circuit breaker may have tripped incorrectly)", i+1)
		}
		// We don't wait for completion to speed up the test
	}

	// 5. The 4th workflow should trip the breaker (since threshold is 3)
	fourthRun := env.RunWorkflow(scriptName, workflowName, map[string]any{
		"workflow_id": "test-workflow-should-trip",
	})
	if fourthRun != nil {
		t.Fatal("fourth workflow should have been rejected by circuit breaker, but it started")
	}
}

func testCircuitBreaker_Callback(t *testing.T, env *TestEnvironment, scriptName string) {
	workflowName := "breakable_workflow"

	script := fmt.Sprintf(`
def breakable_workflow():
    print("Workflow is running")

def callback_workflow(script_name, workflow_name, action, user):
    """
    Callback triggered when circuit breaker state changes
    
    Args:
        script_name: string, The script name
        workflow_name: string, The workflow name  
        action: string, The action performed (tripped, auto_reset, manually_reset)
        user: string, The user who triggered the action (empty for auto actions)

    Returns:
        string: The action the callback received.
    """
    print("Circuit breaker callback: %%s/%%s %%s by %%s" %% (script_name, workflow_name, action, user))
    return action

main_wf = register_workflow(breakable_workflow)
callback_wf = register_workflow(callback_workflow)
temporal.on_circuit_breaker_toggled("cb_callback", callback_wf, target_script="%s", target_workflow="breakable_workflow")
`, scriptName)

	err := env.AddScript(scriptName, script)
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Configure circuit breaker through web UI
	configURL := fmt.Sprintf("%s/workflows/%s/%s/breaker/config", env.ServerURL, scriptName, workflowName)
	configData := "threshold=2&interval=10s&auto_reset=true&reason=test callback integration"
	resp, err := http.Post(configURL, "application/x-www-form-urlencoded", strings.NewReader(configData))
	if err != nil {
		t.Fatalf("failed to configure circuit breaker: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d (OK) after circuit breaker config, but got %d", http.StatusOK, resp.StatusCode)
	}

	// Trip the breaker by running it twice
	for i := 0; i < 2; i++ {
		run := env.RunWorkflow(scriptName, workflowName, nil)
		if run == nil {
			t.Fatalf("workflow %d failed to start", i+1)
		}
		if err = run.Get(t.Context(), nil); err != nil {
			t.Fatalf("run.Get failed: %v", err)
		}
	}

	// Try one more time - this should be rejected and trigger the "tripped" callback
	run := env.RunWorkflow(scriptName, workflowName, nil)
	if run != nil {
		t.Fatal("workflow should have been rejected by circuit breaker, but it started")
	}

	// A rejected start on the already tripped breaker must not launch another callback.
	if env.RunWorkflow(scriptName, workflowName, nil) != nil {
		t.Fatal("workflow should have been rejected by the tripped breaker, but it started")
	}

	waitForCircuitBreakerCallback(t, env, scriptName, "tripped")

	// Shrink the interval to 0s so the tripped breaker resets itself on the next start.
	// The auto_reset callback must fire whatever the interval is.
	zeroInterval := time.Duration(0)
	threshold := 2
	err = env.Store.UpdateCircuitBreakerConfig(t.Context(), scriptName, workflowName, &threshold, &zeroInterval, true)
	if err != nil {
		t.Fatalf("failed to update circuit breaker config: %v", err)
	}

	runAfterAutoReset := env.RunWorkflow(scriptName, workflowName, nil)
	if runAfterAutoReset == nil {
		t.Fatal("workflow should have started after auto-reset, but was rejected")
	}
	if err = runAfterAutoReset.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow after auto-reset failed: %v", err)
	}

	actions := waitForCircuitBreakerCallback(t, env, scriptName, "auto_reset")
	slices.Sort(actions)
	if !slices.Equal(actions, []string{"auto_reset", "tripped"}) {
		t.Fatalf("expected one tripped and one auto_reset callback, got %q", actions)
	}
}

// waitForCircuitBreakerCallback waits until one of the script's callback workflows has returned wantAction,
// then returns the actions of all of them.
func waitForCircuitBreakerCallback(t *testing.T, env *TestEnvironment, scriptName, wantAction string) []string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()

	temporalClient := env.TemporalService.GetClient()
	query := fmt.Sprintf("WorkflowType = 'script-workflow' AND WorkflowId STARTS_WITH 'on_circuit_breaker_toggled_%s_cb_callback'", scriptName)
	var gotActions []string
	var lastListErr error
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("no circuit breaker callback workflow returned action %q, got %q, last list error: %v", wantAction, gotActions, lastListErr)
		case <-ticker.C:
			listResp, err := temporalClient.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: query})
			lastListErr = err
			if err != nil {
				continue
			}
			gotActions = gotActions[:0]
			for _, execution := range listResp.GetExecutions() {
				workflowID, runID := execution.GetExecution().GetWorkflowId(), execution.GetExecution().GetRunId()
				if err = temporalClient.GetWorkflow(ctx, workflowID, runID).Get(ctx, nil); err != nil {
					t.Fatalf("circuit breaker callback workflow %s failed: %v", workflowID, err)
				}
				var action string
				if err = env.QueryWorkflow(workflowID, runID, "callback_workflow", &action); err != nil {
					t.Fatalf("failed to read the action of circuit breaker callback workflow %s: %v", workflowID, err)
				}
				gotActions = append(gotActions, action)
			}
			if slices.Contains(gotActions, wantAction) {
				return gotActions
			}
		}
	}
}
