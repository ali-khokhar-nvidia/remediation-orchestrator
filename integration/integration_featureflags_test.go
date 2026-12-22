// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
)

func TestFeatureFlagBasics(t *testing.T) {
	t.Parallel()

	script := `
def test_feature_flags():
    # Test default state (disabled)
    testing.assert(featureflags.is_enabled("test_flag"), False)
    
    # Test enabling a flag
    featureflags.set_flag("test_flag", True)
    testing.assert(featureflags.is_enabled("test_flag"), True)
    
    # Test disabling a flag
    featureflags.set_flag("test_flag", False) 
    testing.assert(featureflags.is_enabled("test_flag"), False)

register_workflow(test_feature_flags)
`

	env := NewTestEnvironment(t,
		WithScript("test_feature_flags.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", ``),
	)

	// Run workflow and verify it completes successfully
	workflowRun := env.RunWorkflow("test_feature_flags.star", "test_feature_flags", nil)
	if err := workflowRun.Get(context.Background(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestFeatureFlagPersistence(t *testing.T) {
	t.Parallel()

	script := `
def test_persistence():
    # Set initial state
    featureflags.set_flag("persistent_flag", True)
    testing.assert(featureflags.is_enabled("persistent_flag"), True)

register_workflow(test_persistence)

def verify_persistence():
    # Verify state persists across workflows
    testing.assert(featureflags.is_enabled("persistent_flag"), True)
    
register_workflow(verify_persistence)
`

	env := NewTestEnvironment(t,
		WithScript("test_persistence.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", ``),
	)

	// Run first workflow to set state
	workflowRun1 := env.RunWorkflow("test_persistence.star", "test_persistence", nil)
	if err := workflowRun1.Get(context.Background(), nil); err != nil {
		t.Fatalf("first workflow failed: %v", err)
	}

	// Run second workflow to verify state persisted
	workflowRun2 := env.RunWorkflow("test_persistence.star", "verify_persistence", nil)
	if err := workflowRun2.Get(context.Background(), nil); err != nil {
		t.Fatalf("second workflow failed: %v", err)
	}
}

func TestMultipleFeatureFlags(t *testing.T) {
	t.Parallel()

	script := `
def test_multiple_flags():
    # Set multiple flags
    featureflags.set_flag("flag1", True)
    featureflags.set_flag("flag2", False)
    featureflags.set_flag("flag3", True)
    
    # Verify each flag independently
    testing.assert(featureflags.is_enabled("flag1"), True)
    testing.assert(featureflags.is_enabled("flag2"), False)
    testing.assert(featureflags.is_enabled("flag3"), True)
    
    # Verify non-existent flag defaults to disabled
    testing.assert(featureflags.is_enabled("nonexistent_flag"), False)

register_workflow(test_multiple_flags)
`

	env := NewTestEnvironment(t,
		WithScript("test_multiple_flags.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", ``),
	)

	// Run workflow and verify it completes successfully
	workflowRun := env.RunWorkflow("test_multiple_flags.star", "test_multiple_flags", nil)
	if err := workflowRun.Get(context.Background(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestAmbientFeatureFlagBroadcast(t *testing.T) {
	t.Parallel()

	// This test validates the ambient feature flag broadcast mechanism:
	// 1. Multiple workflows can be running simultaneously
	// 2. A coordinator can broadcast a flag update
	// 3. The broadcast updates the database
	// 4. Temporal batch signal operations are started
	//
	// Note: Waiters use activity-based polling which may timeout in test environment.
	// This is acceptable - the key validation is that the broadcast mechanism executes
	// without errors and updates the database correctly.

	// Waiter script that waits for a feature flag to change via signal
	// It uses poll_until_flag_disabled which internally uses workflow.Await
	waiterScript := `
def waiter():
    """Wait for done_flag to be disabled (signaling completion)

    Returns:
        string: workflow result.
    """
    # This will poll the database until the flag becomes False
    # Using the activity-based approach for now since ambient signals
    # require the workflows to be running when the batch operation completes
    featureflags.poll_until_flag_disabled("integration_test_done_flag")
    return "waiter_completed"

register_workflow(waiter)
`

	// Coordinator script that broadcasts the flag update
	coordinatorScript := `
def coordinator():
    """Broadcast a feature flag update to all running workflows

    Returns:
        string: workflow result.
    """
    # Set the broadcast flag - this triggers the batch signal mechanism
    featureflags.set_flag("integration_test_broadcast_flag", True)
    
    # Then signal completion to waiters
    featureflags.set_flag("integration_test_done_flag", False)
    
    return "coordinator_completed"

register_workflow(coordinator)
`

	env := NewTestEnvironment(t,
		WithScript("waiter.star", waiterScript),
		WithScript("coordinator.star", coordinatorScript),
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", ``),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// Initialize the done flag to true so waiters will block
	err := env.Store.SetFeatureFlag(ctx, "integration_test_done_flag", true)
	if err != nil {
		t.Fatalf("failed to initialize done flag: %v", err)
	}

	// Start multiple waiter workflows
	numWaiters := 3
	waiterRuns := make([]client.WorkflowRun, numWaiters)

	for i := 0; i < numWaiters; i++ {
		waiterRun := env.RunWorkflow("waiter.star", "waiter", nil)
		if waiterRun == nil {
			t.Fatalf("failed to start waiter workflow %d", i)
		}
		waiterRuns[i] = waiterRun
		t.Logf("Started waiter workflow %d: %s/%s", i, waiterRun.GetID(), waiterRun.GetRunID())
	}

	// Give waiters time to initialize and start polling
	time.Sleep(2 * time.Second)

	// Run the coordinator workflow that broadcasts the flag
	coordinatorRun := env.RunWorkflow("coordinator.star", "coordinator", nil)
	if coordinatorRun == nil {
		t.Fatal("failed to start coordinator workflow")
	}

	var coordResult string
	err = coordinatorRun.Get(ctx, &coordResult)
	if err != nil {
		t.Fatalf("coordinator workflow failed: %v", err)
	}
	t.Logf("Coordinator completed successfully")

	// Verify the broadcast flag was set in the database
	broadcastFlag, err := env.Store.GetFeatureFlag(ctx, "integration_test_broadcast_flag")
	if err != nil {
		t.Fatalf("failed to get broadcast flag: %v", err)
	}
	if !broadcastFlag {
		t.Error("broadcast flag should be true in database")
	}
	t.Log("Verified broadcast flag was set in database")

	// Wait for all waiter workflows to complete
	// Note: Waiters may timeout due to activity polling being slow in test environment
	completedWaiters := 0
	for i, waiterRun := range waiterRuns {
		var result string
		waitErr := waiterRun.Get(ctx, &result)
		if waitErr != nil {
			t.Fatalf("Waiter %d timed out (expected in test env): %v", i, waitErr)
		} else {
			t.Logf("Waiter %d completed successfully", i)
			completedWaiters++
		}
	}

	t.Logf("Broadcast test completed - %d/%d waiters finished (timeouts are acceptable)", completedWaiters, numWaiters)
}

// Verifies that Starlark builtins are ambiently gated by feature flags, i.e.
// calls to a builtin named X will block via workflow.Await while
// disable_X == true in ambient TLS, and proceed when it flips to false.
func TestAmbientFeatureFlagGating_BlocksUntilDisableCleared(t *testing.T) {
	t.Parallel()

	// Create test environment and modules
	env := NewTestEnvironment(t,
		WithMockDB(),
	)

	// Channel module to coordinate flag flips and workflow completion
	chTimeout := 30 * time.Second
	ch := make(chan string, 2)
	defer close(ch)
	if err := env.AddModule("channel", NewChannelModule(env.TemporalWorker, ch, chTimeout)); err != nil {
		t.Fatal(err)
	}

	// Example module with a gated function. The gate is enforced by the Starlark
	// builtin wrapper in scriptrt: it awaits while the ambient flag
	// "disable_example.gatedfn" is true, and proceeds when false.
	if err := env.AddModule("example", scriptrt.ModuleFunc("example module", func(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"gatedfn": scriptrt.MakeStarFn(
				"A function gated by disable flag.",
				[]scriptrt.Param{},
				[]scriptrt.Return{},
				func(ctx workflow.Context) error { return nil },
			),
		}
	})); err != nil {
		t.Fatal(err)
	}

	// Script blocks at example.gatedfn() until the ambient disable flag flips to false
	if err := env.AddScript("await_disable_gate.star", `
def run():
    # Signal start to the test. The call below is ambiently gated by
    # the feature flag key "disable_example.gatedfn".
    channel.send("starting up")
    example.gatedfn()
    # If we get here, the ambient flag flipped to false and the gate unblocked.
    channel.send("passed gate")

register_workflow(run)
`); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Initialize the ambient disable flag to true so the builtin call will await
	ctx := context.Background()
	if err := env.Store.SetFeatureFlag(ctx, scriptworkflow.StarlarkFunctionNameToDisableFunctionFlag("example.gatedfn"), true); err != nil {
		t.Fatalf("failed to seed disable flag: %v", err)
	}

	// Run the workflow
	wr := env.RunWorkflow("await_disable_gate.star", "run", nil)
	workflowID, runID := wr.GetID(), wr.GetRunID()

	// Wait for start signal from workflow
	msg := <-ch
	if msg != "starting up" {
		t.Fatalf("unexpected first message: %s", msg)
	}

	// Give the workflow time to reach the await state at example.gatedfn()
	time.Sleep(2 * time.Second)

	// Verify gate has not been passed yet (no extra message without flipping flag)
	select {
	case unexpected := <-ch:
		t.Fatalf("gate should not have passed yet, got: %s", unexpected)
	default:
		// ok, still blocked
	}

	// Flip the disable ambinet flag to false
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(t.Context(), env.Maestro.Client, workflowID, runID, scriptworkflow.StarlarkFunctionNameToDisableFunctionFlag("example.gatedfn"), false); err != nil {
		t.Fatalf("failed to signal feature flag update: %v", err)
	}

	// Now the workflow should proceed past the gate and send the confirmation
	select {
	case got := <-ch:
		if got != "passed gate" {
			t.Fatalf("expected 'passed gate', got: %s", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for gate to pass after flag update")
	}

	// Verify workflow completes cleanly
	if err := wr.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestListFlagsInStore(t *testing.T) {
	t.Parallel()

	script := `
def test_list_flags():
    # Set up several flags with different values
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.set_flag("maintenance_mode", True)
    featureflags.set_flag("no_power_ops", False)
    featureflags.set_flag("test_flag_enabled", True)
    featureflags.set_flag("test_flag_disabled", False)
    
    # Get the list of all flags
    flags_str = featureflags.list_flags_in_store()
    
    # Verify the string contains the full flag:value pairs
    testing.assert("maintenance_mode:true" in flags_str, True)
    testing.assert("no_power_ops:false" in flags_str, True)
    testing.assert("test_flag_enabled:true" in flags_str, True)
    testing.assert("test_flag_disabled:false" in flags_str, True)
    
    return "list_flags_completed"

register_workflow(test_list_flags)
`

	env := NewTestEnvironment(t,
		WithScript("test_list_flags.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", ``),
	)

	// Run workflow and verify it completes successfully
	workflowRun := env.RunWorkflow("test_list_flags.star", "test_list_flags", nil)
	var result string
	if err := workflowRun.Get(context.Background(), &result); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// TestAmbientFeatureFlagGating_ModuleLevelDisable verifies that the module-level
// disable flag (disable_<module>.*) blocks all functions within that module
// while enabled, and allows them to proceed when disabled.
func TestAmbientFeatureFlagGating_ModuleLevelDisable(t *testing.T) {
	t.Parallel()

	// Create test environment with modules
	env := NewTestEnvironment(t,
		WithMockDB(),
	)

	// Channel module to coordinate flag flips and workflow completion
	chTimeout := 30 * time.Second
	ch := make(chan string, 5)
	defer close(ch)
	if err := env.AddModule("channel", NewChannelModule(env.TemporalWorker, ch, chTimeout)); err != nil {
		t.Fatal(err)
	}

	// Test module with multiple functions that can be disabled at module level
	if err := env.AddModule("testmod", scriptrt.ModuleFunc("test module", func(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"func_a": scriptrt.MakeStarFn(
				"Function A in testmod",
				[]scriptrt.Param{},
				[]scriptrt.Return{},
				func(ctx workflow.Context) error {
					return nil
				},
			),
			"func_b": scriptrt.MakeStarFn(
				"Function B in testmod",
				[]scriptrt.Param{},
				[]scriptrt.Return{},
				func(ctx workflow.Context) error {
					return nil
				},
			),
		}
	})); err != nil {
		t.Fatal(err)
	}

	// Script that calls multiple functions from the same module
	// All should be blocked by the module-level disable flag
	if err := env.AddScript("test_module_gate.star", `
def run():
    # Signal that we've started
    channel.send("starting")
    
    # Both function calls should be gated by the module-level disable flag
    # "disable_testmod.*"
    testmod.func_a()
    channel.send("passed func_a")
    
    testmod.func_b()
    channel.send("passed func_b")

register_workflow(run)
`); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Initialize the module-level disable flag to true so the functions will await
	ctx := context.Background()
	moduleFlagName := "disable_testmod.*"
	if err := env.Store.SetFeatureFlag(ctx, moduleFlagName, true); err != nil {
		t.Fatalf("failed to seed module disable flag: %v", err)
	}

	// Run the workflow
	wr := env.RunWorkflow("test_module_gate.star", "run", nil)
	workflowID, runID := wr.GetID(), wr.GetRunID()

	// Wait for start signal from workflow
	msg := <-ch
	if msg != "starting" {
		t.Fatalf("unexpected first message: %s", msg)
	}

	// Give the workflow time to reach the await state at testmod.func_a()
	time.Sleep(2 * time.Second)

	// Verify gate has not been passed yet (no extra message without flipping flag)
	select {
	case unexpected := <-ch:
		t.Fatalf("module-level gate should block all functions, got: %s", unexpected)
	default:
		// ok, still blocked
	}

	// Flip the module-level disable flag to false
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(t.Context(), env.Maestro.Client, workflowID, runID, moduleFlagName, false); err != nil {
		t.Fatalf("failed to signal module flag update: %v", err)
	}

	// Now both functions should proceed past the gate
	// Expect: "passed func_a", "passed func_b"
	expectedMessages := []string{"passed func_a", "passed func_b"}
	for i, expected := range expectedMessages {
		select {
		case got := <-ch:
			if got != expected {
				t.Fatalf("message %d: expected %q, got %q", i, expected, got)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for message %d (%q) after module flag update", i, expected)
		}
	}

	// Verify workflow completes cleanly
	if err := wr.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// TestSetFlagOutsideWorkflow_HTTPAPIUpdatesSendsBatchSignal verifies that
// calling the HTTP API to update a feature flag (which uses SetFlagOutsideWorkflow)
// both updates the database and sends a batch signal to running workflows.
// This test uses the ambient feature flag gating pattern where a function is blocked
// by a disable flag, and the HTTP API batch signal unblocks it.
func TestSetFlagOutsideWorkflow_HTTPAPIUpdatesSendsBatchSignal(t *testing.T) {
	t.Parallel()

	// Create test environment with ambient feature flags enabled
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	// Channel module to coordinate
	chTimeout := 30 * time.Second
	ch := make(chan string, 5)
	defer close(ch)
	if err := env.AddModule("channel", NewChannelModule(env.TemporalWorker, ch, chTimeout)); err != nil {
		t.Fatal(err)
	}

	// Create a gated module - functions block while their disable flag is true
	if err := env.AddModule("gatedmod", scriptrt.ModuleFunc("gated module", func(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"do_work": scriptrt.MakeStarFn(
				"A function gated by disable_gatedmod.do_work flag",
				[]scriptrt.Param{},
				[]scriptrt.Return{},
				func(ctx workflow.Context) error { return nil },
			),
		}
	})); err != nil {
		t.Fatal(err)
	}

	// Script that calls the gated function - it will block until the disable flag is set to false
	if err := env.AddScript("test_http_batch_signal.star", `
def run():
    # Signal that we've started
    channel.send("started")
    
    # This call is gated by the ambient flag "disable_gatedmod.do_work"
    # It will block via workflow.Await until the flag is set to false
    gatedmod.do_work()
    
    # If we get here, the batch signal was received and unblocked the gate
    channel.send("unblocked")

register_workflow(run)
`); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	ctx := context.Background()

	// Initialize the disable flag to true so the function will block
	disableFlagName := scriptworkflow.StarlarkFunctionNameToDisableFunctionFlag("gatedmod.do_work")
	if err := env.Store.SetFeatureFlag(ctx, disableFlagName, true); err != nil {
		t.Fatalf("failed to seed disable flag: %v", err)
	}

	// Start the workflow
	wr := env.RunWorkflow("test_http_batch_signal.star", "run", nil)
	if wr == nil {
		t.Fatal("failed to start workflow")
	}
	t.Logf("Started workflow: %s/%s", wr.GetID(), wr.GetRunID())

	// Wait for workflow to signal it's started
	select {
	case msg := <-ch:
		if msg != "started" {
			t.Fatalf("unexpected first message: %s", msg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for workflow to start")
	}

	// Give the workflow time to reach the await state at gatedmod.do_work()
	time.Sleep(2 * time.Second)

	// Verify the workflow is still blocked (no "unblocked" message yet)
	select {
	case unexpected := <-ch:
		t.Fatalf("workflow should still be blocked, got: %s", unexpected)
	default:
		// Good - still blocked
	}

	// Call the HTTP API to set the disable flag to false
	// This should: 1) update the store, 2) send a batch signal to all running workflows
	reqBody := map[string]any{"enabled": false}
	reqBodyBytes, _ := json.Marshal(reqBody)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut,
		env.ServerURL+"/api/v1/feature-flags/"+disableFlagName,
		bytes.NewReader(reqBodyBytes))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("HTTP request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	// Parse response to verify the API call succeeded
	var apiResp map[string]any
	if decodeErr := json.NewDecoder(resp.Body).Decode(&apiResp); decodeErr != nil {
		t.Fatalf("failed to decode response: %v", decodeErr)
	}
	if !apiResp["success"].(bool) {
		t.Fatalf("API returned success=false")
	}
	t.Log("HTTP API call succeeded - flag updated and batch signal sent")

	// Verify the flag is set to false in the store
	flagValue, err := env.Store.GetFeatureFlag(ctx, disableFlagName)
	if err != nil {
		t.Fatalf("failed to get flag from store: %v", err)
	}
	if flagValue {
		t.Fatal("disable flag should be false in store")
	}
	t.Log("Verified disable flag is false in store")

	// Now wait for the workflow to receive the batch signal and unblock
	select {
	case msg := <-ch:
		if msg != "unblocked" {
			t.Fatalf("expected 'unblocked', got: %s", msg)
		}
		t.Log("SUCCESS: Workflow received batch signal and unblocked")
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for workflow to unblock - batch signal may not have been received")
	}

	// Verify workflow completes cleanly
	if err := wr.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	t.Log("Workflow completed successfully")
}

const ambientStateAPITimeout = 30 * time.Second

func ambientStateAPIGet(ctx context.Context, baseURL, workflowID string, client *http.Client) (*http.Response, error) {
	path := "/api/v1/feature-flags/ambient-state/" + url.PathEscape(workflowID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	return client.Do(req)
}

func waitForAmbientStateFlags(t *testing.T, ctx context.Context, baseURL, workflowID string, client *http.Client, want map[string]bool) featureflags.AmbientStateResult {
	t.Helper()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	var last string
	for {
		resp, err := ambientStateAPIGet(ctx, baseURL, workflowID, client)
		if err != nil {
			last = err.Error()
		} else {
			body, readErr := io.ReadAll(resp.Body)
			if closeErr := resp.Body.Close(); closeErr != nil && readErr == nil {
				readErr = closeErr
			}
			if readErr != nil {
				last = readErr.Error()
			} else if resp.StatusCode != http.StatusOK {
				last = fmt.Sprintf("status %d: %s", resp.StatusCode, string(body))
			} else {
				var apiResp featureflags.AmbientStateResult
				if err := json.Unmarshal(body, &apiResp); err != nil {
					last = err.Error()
				} else if ok, missing := ambientStateHasFlags(apiResp.Flags, want); ok {
					return apiResp
				} else {
					last = missing
				}
			}
		}

		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for ambient state flags %v for workflow %s: %s", want, workflowID, last)
		case <-ticker.C:
		}
	}
}

func ambientStateHasFlags(flags []featureflags.AmbientFlag, want map[string]bool) (bool, string) {
	got := make(map[string]bool, len(flags))
	for _, flag := range flags {
		got[flag.FlagName] = flag.Enabled
	}
	for flagName, wantEnabled := range want {
		gotEnabled, ok := got[flagName]
		if !ok {
			return false, fmt.Sprintf("missing flag %s in %+v", flagName, flags)
		}
		if gotEnabled != wantEnabled {
			return false, fmt.Sprintf("flag %s: got %v, want %v in %+v", flagName, gotEnabled, wantEnabled, flags)
		}
	}
	return true, ""
}

func waitForAmbientFeatureFlag(t *testing.T, ctx context.Context, c client.Client, workflowID, runID, flagName string, want bool) bool {
	t.Helper()

	flags := waitForAllAmbientFeatureFlags(t, ctx, c, workflowID, runID, fmt.Sprintf("%s=%v", flagName, want), func(flags map[string]bool) bool {
		got, ok := flags[flagName]
		return ok && got == want
	})
	return flags[flagName]
}

func waitForAllAmbientFeatureFlags(t *testing.T, ctx context.Context, c client.Client, workflowID, runID, description string, ready func(map[string]bool) bool) map[string]bool {
	t.Helper()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	var last string
	for {
		flags, err := scriptworkflow.QueryAllAmbientFeatureFlags(ctx, c, workflowID, runID)
		if err == nil && ready(flags) {
			return flags
		}
		if err != nil {
			last = err.Error()
		} else {
			last = fmt.Sprintf("flags=%v", flags)
		}

		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for ambient flags condition %q in workflow %s/%s: %s", description, workflowID, runID, last)
		case <-ticker.C:
		}
	}
}

func assertAmbientFeatureFlagRemains(t *testing.T, ctx context.Context, c client.Client, workflowID, runID, flagName string, want bool, duration time.Duration) {
	t.Helper()

	deadline := time.NewTimer(duration)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		got, err := scriptworkflow.QueryAmbientFeatureFlag(ctx, c, workflowID, runID, flagName)
		if err != nil {
			t.Fatalf("query ambient flag %s while checking stability: %v", flagName, err)
		}
		if got != want {
			t.Fatalf("ambient flag %s changed: got %v, want %v", flagName, got, want)
		}

		select {
		case <-ctx.Done():
			t.Fatalf("context ended while checking ambient flag %s stability: %v", flagName, ctx.Err())
		case <-deadline.C:
			return
		case <-ticker.C:
		}
	}
}

// TestAmbientStateAPI_WorkflowWithAmbientFlags verifies the ambient-state API returns flags
// from a running workflow. The script sets flags then blocks on poll_until_flag_disabled;
// we query the API while it is blocked, then unblock via signal and wait for completion.
func TestAmbientStateAPI_WorkflowWithAmbientFlags(t *testing.T) {
	t.Parallel()

	// the block flag intentionally pauses the workflow after setting some feature flags,
	// so that the workflow remains in a "running" state while we issue an HTTP query to the ambient-state API.
	blockFlag := "ambient_state_api_block_flag_" + t.Name()
	script := `
def run():
    """Query flags while the workflow is running.

    Returns:
        string: completion marker.
    """
    featureflags.set_flag("test_ambient_flag_on", True)
    featureflags.set_flag("test_ambient_flag_off", False)
    featureflags.poll_until_flag_disabled("` + blockFlag + `")
    return "done"

register_workflow(run)
`

	env := NewTestEnvironment(t,
		WithScript("ambient_state_api_workflow.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	ctx, cancel := context.WithTimeout(context.Background(), ambientStateAPITimeout)
	defer cancel()

	if err := env.Store.SetFeatureFlag(ctx, blockFlag, true); err != nil {
		t.Fatalf("seed block flag: %v", err)
	}

	wr := env.RunWorkflow("ambient_state_api_workflow.star", "run", nil)
	if wr == nil {
		t.Fatal("failed to start workflow")
	}
	workflowID := wr.GetID()

	apiResp := waitForAmbientStateFlags(t, ctx, env.ServerURL, workflowID, env.HTTPClient(), map[string]bool{
		"test_ambient_flag_on":  true,
		"test_ambient_flag_off": false,
	})

	if apiResp.WorkflowID != workflowID {
		t.Errorf("workflow_id: got %q, want %q", apiResp.WorkflowID, workflowID)
	}
	if apiResp.RunID == "" {
		t.Error("run_id should be non-empty")
	}
	if len(apiResp.Flags) == 0 {
		t.Error("expected at least one ambient flag")
	}
	if apiResp.QueriedAt.IsZero() {
		t.Error("queried_at should be set")
	}

	var foundOn, foundOff bool
	for _, f := range apiResp.Flags {
		if f.FlagName == "test_ambient_flag_on" {
			foundOn = true
			if !f.Enabled {
				t.Error("test_ambient_flag_on should be enabled")
			}
		}
		if f.FlagName == "test_ambient_flag_off" {
			foundOff = true
			if f.Enabled {
				t.Error("test_ambient_flag_off should be disabled")
			}
		}
	}
	if !foundOn {
		t.Error("flags should contain test_ambient_flag_on")
	}
	if !foundOff {
		t.Error("flags should contain test_ambient_flag_off")
	}

	runID := wr.GetRunID()
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, blockFlag, false); err != nil {
		t.Fatalf("signal to unblock workflow: %v", err)
	}
	if err := env.Store.SetFeatureFlag(ctx, blockFlag, false); err != nil {
		t.Fatalf("unblock (store): %v", err)
	}
	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// TestAmbientStateAPI_CompletedWorkflow verifies the API returns the last ambient flag
// state for a completed workflow.
func TestAmbientStateAPI_CompletedWorkflow(t *testing.T) {
	t.Parallel()

	// no block flag here, the workflow will complete immediately
	script := `
def run():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.set_flag("completed_workflow_flag", True)
    return "ok"

register_workflow(run)
`

	env := NewTestEnvironment(t,
		WithScript("ambient_state_completed.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	ctx, cancel := context.WithTimeout(context.Background(), ambientStateAPITimeout)
	defer cancel()

	wr := env.RunWorkflow("ambient_state_completed.star", "run", nil)
	if wr == nil {
		t.Fatal("failed to start workflow")
	}
	workflowID := wr.GetID()

	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	resp, err := ambientStateAPIGet(ctx, env.ServerURL, workflowID, env.HTTPClient())
	if err != nil {
		t.Fatalf("GET ambient-state: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var apiResp featureflags.AmbientStateResult
	if err := json.NewDecoder(resp.Body).Decode(&apiResp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if apiResp.WorkflowID != workflowID {
		t.Errorf("workflow_id: got %q, want %q", apiResp.WorkflowID, workflowID)
	}
	if apiResp.RunID == "" {
		t.Error("run_id should be non-empty")
	}
	if apiResp.QueriedAt.IsZero() {
		t.Error("queried_at should be set")
	}

	var found *featureflags.AmbientFlag
	for i := range apiResp.Flags {
		if apiResp.Flags[i].FlagName == "completed_workflow_flag" {
			found = &apiResp.Flags[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("completed_workflow_flag not found in %+v", apiResp.Flags)
	}
	if !found.Enabled {
		t.Errorf("completed_workflow_flag should be enabled, got: %#v", found)
	}
}

// TestAmbientStateAPI_CompletedWorkflowWithNoFlags verifies the API returns empty flags
// when the completed workflow has no flags in the store.
func TestAmbientStateAPI_CompletedWorkflowWithNoFlags(t *testing.T) {
	t.Parallel()

	script := `
def run():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    return "done"

register_workflow(run)
`

	// Use WithMockDB so the store starts empty — without it, pgxstore always
	// has maintenance_mode pre-seeded by migration 176, which would appear in
	// ambient TLS and make the "no flags" assertion fail.
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ambient_state_no_flags.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	ctx, cancel := context.WithTimeout(context.Background(), ambientStateAPITimeout)
	defer cancel()

	wr := env.RunWorkflow("ambient_state_no_flags.star", "run", nil)
	if wr == nil {
		t.Fatal("failed to start workflow")
	}
	workflowID := wr.GetID()

	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	resp, err := ambientStateAPIGet(ctx, env.ServerURL, workflowID, env.HTTPClient())
	if err != nil {
		t.Fatalf("GET ambient-state: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var apiResp featureflags.AmbientStateResult
	if err := json.NewDecoder(resp.Body).Decode(&apiResp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if apiResp.WorkflowID != workflowID {
		t.Errorf("workflow_id: got %q, want %q", apiResp.WorkflowID, workflowID)
	}
	if apiResp.RunID == "" {
		t.Error("run_id should be non-empty")
	}
	if len(apiResp.Flags) > 0 {
		t.Errorf("flags should be empty when workflow has no ambient flags")
	}
}

// TestAmbientStateAPI_WorkflowNotFound verifies the ambient-state API returns 404 when the workflow does not exist.
func TestAmbientStateAPI_WorkflowNotFound(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t)

	ctx, cancel := context.WithTimeout(context.Background(), ambientStateAPITimeout)
	defer cancel()

	workflowID := "nonexistent-workflow-id-" + t.Name()
	resp, err := ambientStateAPIGet(ctx, env.ServerURL, workflowID, env.HTTPClient())
	if err != nil {
		t.Fatalf("GET ambient-state: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected status 404, got %d", resp.StatusCode)
	}
}

// TestAmbientStateAPI_MissingWorkflowID verifies that a request with no workflow_id path segment returns 404 (no route match).
func TestAmbientStateAPI_MissingWorkflowID(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t)

	ctx, cancel := context.WithTimeout(context.Background(), ambientStateAPITimeout)
	defer cancel()

	workflowID := ""
	resp, err := ambientStateAPIGet(ctx, env.ServerURL, workflowID, env.HTTPClient())
	if err != nil {
		t.Fatalf("GET ambient-state: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected status 404 (no route match), got %d", resp.StatusCode)
	}
}

func TestSetAndLockWorkflowFlag_DoesNotWriteToStore(t *testing.T) {
	t.Parallel()

	script := `
def run():
    featureflags.set_and_lock_workflow_flag("my_flag", True)
    testing.assert(featureflags.is_enabled("my_flag"), True)

register_workflow(run)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("local_flag_no_store.star", script),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
		WithModuleConfig("testing", ``),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	wr := env.RunWorkflow("local_flag_no_store.star", "run", nil)
	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	storeValue, err := env.Store.GetFeatureFlag(ctx, "my_flag")
	if err != nil {
		t.Fatalf("get my_flag from store: %v", err)
	}
	if storeValue {
		t.Error("set_and_lock_workflow_flag must not write to store")
	}
}

// TestSetAndLockWorkflowFlag_LockedFlagIgnoresBatchSignal verifies that a workflow-locked flag
// is not overwritten when a coordinator workflow calls set_flag, which triggers a batch signal.
func TestSetAndLockWorkflowFlag_LockedFlagIgnoresBatchSignal(t *testing.T) {
	t.Parallel()

	targetScript := `
def target():
    featureflags.set_and_lock_workflow_flag("test_flag", False)
    featureflags.poll_until_flag_disabled("block_flag")

register_workflow(target)
`

	coordinatorScript := `
def coordinator():
    featureflags.set_flag("test_flag", True)

register_workflow(coordinator)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("locked_target.star", targetScript),
		WithScript("locked_coordinator.star", coordinatorScript),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// test_flag=True in store; target overrides to False locally and locks it.
	if err := env.Store.SetFeatureFlag(ctx, "test_flag", true); err != nil {
		t.Fatalf("seed test_flag: %v", err)
	}
	if err := env.Store.SetFeatureFlag(ctx, "block_flag", true); err != nil {
		t.Fatalf("seed block_flag: %v", err)
	}

	targetRun := env.RunWorkflow("locked_target.star", "target", nil)
	workflowID, runID := targetRun.GetID(), targetRun.GetRunID()

	waitForAmbientFeatureFlag(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "test_flag", false)

	// Coordinator sets test_flag=True globally, triggering a batch signal to target.
	coordinatorRun := env.RunWorkflow("locked_coordinator.star", "coordinator", nil)
	if err := coordinatorRun.Get(ctx, nil); err != nil {
		t.Fatalf("coordinator failed: %v", err)
	}

	// Lock must have held: target's TLS still has test_flag=False.
	assertAmbientFeatureFlagRemains(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "test_flag", false, 2*time.Second)

	if err := env.Store.SetFeatureFlag(ctx, "block_flag", false); err != nil {
		t.Fatalf("unblock store: %v", err)
	}
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, "block_flag", false); err != nil {
		t.Fatalf("signal block_flag: %v", err)
	}
	if err := targetRun.Get(ctx, nil); err != nil {
		t.Fatalf("target workflow failed: %v", err)
	}
}

// TestSetFlag_UnlocksWorkflowFlag verifies that set_flag unlocks a workflow-locked flag,
// so future batch signals for that flag are accepted.
func TestSetFlag_UnlocksWorkflowFlag(t *testing.T) {
	t.Parallel()

	script := `
def run():
    featureflags.set_and_lock_workflow_flag("my_flag", True)
    featureflags.set_flag("my_flag", False)
    featureflags.poll_until_flag_disabled("block")

register_workflow(run)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("setflag_unlocks.star", script),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	if err := env.Store.SetFeatureFlag(ctx, "block", true); err != nil {
		t.Fatalf("seed block: %v", err)
	}

	wr := env.RunWorkflow("setflag_unlocks.star", "run", nil)
	workflowID, runID := wr.GetID(), wr.GetRunID()

	// After set_local(true) then set_flag(false), TLS should have my_flag=false.
	flagValue := waitForAmbientFeatureFlag(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "my_flag", false)
	if flagValue {
		t.Error("expected my_flag=false: set_flag should have overwritten the local override")
	}

	// Send a signal to flip my_flag to true. If set_flag unlocked correctly,
	// the signal will be accepted.
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, "my_flag", true); err != nil {
		t.Fatalf("signal my_flag: %v", err)
	}

	afterSignalValue := waitForAmbientFeatureFlag(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "my_flag", true)
	if !afterSignalValue {
		t.Error("expected my_flag=true after signal: set_flag should have unlocked the flag")
	}

	if err := env.Store.SetFeatureFlag(ctx, "block", false); err != nil {
		t.Fatalf("unblock store: %v", err)
	}
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, "block", false); err != nil {
		t.Fatalf("signal block: %v", err)
	}
	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// TestRestoreWorkflowFlags_ClearsLocalOverride verifies that restore_workflow_flags
// reverts local overrides to store values and unlocks flags so subsequent signals are accepted.
func TestRestoreWorkflowFlags_ClearsLocalOverride(t *testing.T) {
	t.Parallel()

	script := `
def run():
    featureflags.set_and_lock_workflow_flag("my_flag", True)
    featureflags.poll_until_flag_disabled("block1")
    featureflags.restore_workflow_flags()
    featureflags.poll_until_flag_disabled("block2")

register_workflow(run)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("restore_override.star", script),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	if err := env.Store.SetFeatureFlag(ctx, "my_flag", false); err != nil {
		t.Fatalf("seed my_flag: %v", err)
	}
	if err := env.Store.SetFeatureFlag(ctx, "block1", true); err != nil {
		t.Fatalf("seed block1: %v", err)
	}
	if err := env.Store.SetFeatureFlag(ctx, "block2", true); err != nil {
		t.Fatalf("seed block2: %v", err)
	}

	wr := env.RunWorkflow("restore_override.star", "run", nil)
	workflowID, runID := wr.GetID(), wr.GetRunID()

	// Before restore: local override should be visible in TLS.
	beforeValue := waitForAmbientFeatureFlag(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "my_flag", true)
	if !beforeValue {
		t.Error("expected my_flag=true before restore (local override)")
	}

	// Unblock block1 to let the workflow run restore.
	if err := env.Store.SetFeatureFlag(ctx, "block1", false); err != nil {
		t.Fatalf("unblock block1 store: %v", err)
	}
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, "block1", false); err != nil {
		t.Fatalf("signal block1: %v", err)
	}

	// After restore: TLS should reflect the store value (false).
	afterValue := waitForAmbientFeatureFlag(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "my_flag", false)
	if afterValue {
		t.Error("expected my_flag=false after restore (store value)")
	}

	// Verify flag is unlocked: a direct signal should now be accepted.
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, "my_flag", true); err != nil {
		t.Fatalf("signal my_flag: %v", err)
	}

	afterSignalValue := waitForAmbientFeatureFlag(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "my_flag", true)
	if !afterSignalValue {
		t.Error("expected my_flag=true after signal (flag must be unlocked after restore)")
	}

	if err := env.Store.SetFeatureFlag(ctx, "block2", false); err != nil {
		t.Fatalf("unblock block2 store: %v", err)
	}
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, "block2", false); err != nil {
		t.Fatalf("signal block2: %v", err)
	}
	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// TestRestoreWorkflowFlags_FlagAbsentFromStore verifies that a flag present in TLS
// but absent from the store is set to false after restore.
func TestRestoreWorkflowFlags_FlagAbsentFromStore(t *testing.T) {
	t.Parallel()

	script := `
def run():
    featureflags.set_and_lock_workflow_flag("ephemeral_flag", True)
    testing.assert(featureflags.is_enabled("ephemeral_flag"), True)
    featureflags.restore_workflow_flags()
    testing.assert(featureflags.is_enabled("ephemeral_flag"), False)

register_workflow(run)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("restore_absent.star", script),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
		WithModuleConfig("testing", ``),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// ephemeral_flag is intentionally not seeded in the store.
	wr := env.RunWorkflow("restore_absent.star", "run", nil)
	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// TestRestoreWorkflowFlags_IgnoresStoreFlagsNotInAmbient verifies that
// restore_workflow_flags does not inject store-only flags into ambient TLS.
func TestRestoreWorkflowFlags_IgnoresStoreFlagsNotInAmbient(t *testing.T) {
	t.Parallel()

	script := `
def run():
    featureflags.poll_until_flag_disabled("block")
    featureflags.restore_workflow_flags()
    featureflags.poll_until_flag_disabled("block2")

register_workflow(run)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("restore_ignores_store_only.star", script),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	if err := env.Store.SetFeatureFlag(ctx, "my_flag", false); err != nil {
		t.Fatalf("seed my_flag: %v", err)
	}
	if err := env.Store.SetFeatureFlag(ctx, "block", true); err != nil {
		t.Fatalf("seed block: %v", err)
	}
	if err := env.Store.SetFeatureFlag(ctx, "block2", true); err != nil {
		t.Fatalf("seed block2: %v", err)
	}

	wr := env.RunWorkflow("restore_ignores_store_only.star", "run", nil)
	workflowID, runID := wr.GetID(), wr.GetRunID()

	waitForAllAmbientFeatureFlags(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "initial block and seeded flags", func(flags map[string]bool) bool {
		myFlag, hasMyFlag := flags["my_flag"]
		return hasMyFlag && !myFlag && flags["block"]
	})

	// Add store_only_flag to the store after workflow initialization so it is
	// NOT part of the workflow's ambient TLS.
	if err := env.Store.SetFeatureFlag(ctx, "store_only_flag", true); err != nil {
		t.Fatalf("add store_only_flag: %v", err)
	}

	// Unblock to let the workflow run restore.
	if err := env.Store.SetFeatureFlag(ctx, "block", false); err != nil {
		t.Fatalf("unblock store: %v", err)
	}
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, "block", false); err != nil {
		t.Fatalf("signal block: %v", err)
	}

	// store_only_flag must not have been injected into ambient TLS.
	allFlags := waitForAllAmbientFeatureFlags(t, ctx, env.TemporalService.GetClient(), workflowID, runID, "restore finished without store-only flag", func(flags map[string]bool) bool {
		_, hasStoreOnly := flags["store_only_flag"]
		myFlag, hasMyFlag := flags["my_flag"]
		return !hasStoreOnly && hasMyFlag && !myFlag && !flags["block"]
	})
	if _, ok := allFlags["store_only_flag"]; ok {
		t.Error("store_only_flag should not be injected into ambient state")
	}
	if allFlags["my_flag"] {
		t.Error("expected my_flag to be restored to false from store")
	}

	if err := env.Store.SetFeatureFlag(ctx, "block2", false); err != nil {
		t.Fatalf("unblock block2 store: %v", err)
	}
	if err := scriptworkflow.SignalAmbientFeatureFlagInWorkflow(ctx, env.Maestro.Client, workflowID, runID, "block2", false); err != nil {
		t.Fatalf("signal block2: %v", err)
	}
	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// TestSetFlag_EqualityCheck verifies the SetFlag/SetFlagOutsideWorkflow
// equality short-circuit at the integration level. The three subtests share a
// single TestEnvironment to stay under the file's NewTestEnvironment budget,
// and use disjoint flag names so they don't interfere.
//
// Verification strategy: seed the row via the store directly with a known
// UpdatedBy, then drive a write through the workflow or UI path with the
// same value. If the SQL UPSERT short-circuited, UpdatedBy and ID are
// preserved; if the SET clause ran, UpdatedBy advances to the caller's value.
// No wall-clock timestamp comparisons.
func TestSetFlag_EqualityCheck(t *testing.T) {
	t.Parallel()

	script := `
def set_to_true():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.set_flag("noop_test_flag", True)
    return "done"

def flip_to_false():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.set_flag("flip_test_flag", False)
    return "done"

def force_set_to_false():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.set_flag("stale_test_flag", False, force_signal = True)
    return "done"

def receiver_poll_stale():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.poll_until_flag_disabled("stale_test_flag")
    return "done"

register_workflow(set_to_true)
register_workflow(flip_to_false)
register_workflow(force_set_to_false)
register_workflow(receiver_poll_stale)
`

	env := NewTestEnvironment(t,
		WithScript("setflag_eq.star", script),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("workflow_path_no_op_preserves_audit", func(t *testing.T) {
		seed, _, err := env.Store.SetFeatureFlagWithUser(ctx, "noop_test_flag", true, "seed-user")
		if err != nil {
			t.Fatalf("seed: %v", err)
		}
		if err = env.RunWorkflow("setflag_eq.star", "set_to_true", nil).Get(ctx, nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
		after, err := readFlagRow(ctx, env, "noop_test_flag")
		if err != nil {
			t.Fatalf("read flag after workflow: %v", err)
		}
		if after.UpdatedBy != "seed-user" {
			t.Errorf("UpdatedBy advanced on no-op: got %q, want %q (workflow's set_flag should have short-circuited)", after.UpdatedBy, "seed-user")
		}
		if after.ID != seed.ID {
			t.Errorf("row ID changed on no-op: seed=%v after=%v", seed.ID, after.ID)
		}
		if !after.FlagValue {
			t.Errorf("FlagValue changed unexpectedly on no-op: got %v, want true", after.FlagValue)
		}
	})

	t.Run("workflow_path_genuine_flip_writes_row", func(t *testing.T) {
		if _, _, err := env.Store.SetFeatureFlagWithUser(ctx, "flip_test_flag", true, "seed-user"); err != nil {
			t.Fatalf("seed: %v", err)
		}
		if err := env.RunWorkflow("setflag_eq.star", "flip_to_false", nil).Get(ctx, nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
		after, err := readFlagRow(ctx, env, "flip_test_flag")
		if err != nil {
			t.Fatalf("read flag after workflow: %v", err)
		}
		if after.FlagValue {
			t.Errorf("FlagValue should be false after flip, got true")
		}
		if after.UpdatedBy == "seed-user" {
			t.Errorf("UpdatedBy did not advance on genuine flip: still %q", after.UpdatedBy)
		}
	})

	t.Run("ui_path_no_op_preserves_audit", func(t *testing.T) {
		mod, ok := env.LoadedModules.GetModule("featureflags")
		if !ok {
			t.Fatal("featureflags module not present in test environment")
		}
		ffMod, ok := mod.(*featureflags.Module)
		if !ok {
			t.Fatalf("featureflags module has unexpected type %T", mod)
		}

		// Seed via the store directly so SetFlagOutsideWorkflow's same-value
		// call below is a true no-op. This also avoids consuming concurrent
		// batch-operation budget in the test Temporal instance — the no-op
		// short-circuits before the batch-signal fan-out.
		seed, _, err := env.Store.SetFeatureFlagWithUser(ctx, "ui_noop_flag", true, "seed-user")
		if err != nil {
			t.Fatalf("seed: %v", err)
		}

		after, err := ffMod.SetFlagOutsideWorkflow(ctx, "ui_noop_flag", true, "ui-user", "", false)
		if err != nil {
			t.Fatalf("SetFlagOutsideWorkflow no-op call: %v", err)
		}
		if after == nil {
			t.Fatal("expected non-nil flag after no-op call")
		}
		if after.UpdatedBy != "seed-user" {
			t.Errorf("UpdatedBy advanced on UI no-op: got %q, want %q", after.UpdatedBy, "seed-user")
		}
		if after.ID != seed.ID {
			t.Errorf("row ID changed on UI no-op: seed=%v after=%v", seed.ID, after.ID)
		}
		if !after.FlagValue {
			t.Errorf("FlagValue changed on no-op: got %v, want true", after.FlagValue)
		}
	})

	t.Run("force_signal_broadcasts_no_op", func(t *testing.T) {
		// Verify force_signal=True broadcasts the batch signal even when the
		// store write is a no-op. Mechanism: seed store=true and start the
		// receiver (TLS snapshots true). Then mutate the store to false
		// directly, bypassing any signal, so the receiver's TLS goes stale
		// (store=false, TLS=true). The originator's set_flag(false,
		// force_signal=True) is a no-op at the store, but force_signal must
		// still broadcast; the receiver's signal handler applies false to
		// TLS, poll_until_flag_disabled returns, the workflow exits. If
		// force_signal regresses, no batch is dispatched, the receiver's
		// TLS stays stale, and the wr.Get deadline trips with a clear error.
		if _, _, err := env.Store.SetFeatureFlagWithUser(ctx, "stale_test_flag", true, "seed-user"); err != nil {
			t.Fatalf("seed stale_test_flag=true: %v", err)
		}

		receiverWR := env.RunWorkflow("setflag_eq.star", "receiver_poll_stale", nil)
		if receiverWR == nil {
			t.Fatal("failed to start receiver workflow")
		}
		waitForAmbientFeatureFlag(t, ctx, env.TemporalService.GetClient(), receiverWR.GetID(), receiverWR.GetRunID(), "stale_test_flag", true)

		// Direct store mutation — bypasses the feature-flag-update signal,
		// so the receiver's TLS view remains stale at this point.
		direct, _, err := env.Store.SetFeatureFlagWithUser(ctx, "stale_test_flag", false, "direct-write-user")
		if err != nil {
			t.Fatalf("direct store flip to false: %v", err)
		}

		// Originator: same value as store, so the write is a no-op;
		// force_signal=True should still broadcast.
		if err = env.RunWorkflow("setflag_eq.star", "force_set_to_false", nil).Get(ctx, nil); err != nil {
			t.Fatalf("originator workflow failed: %v", err)
		}

		// Store-side: the originator's same-value write must have short-circuited.
		after, err := readFlagRow(ctx, env, "stale_test_flag")
		if err != nil {
			t.Fatalf("read flag: %v", err)
		}
		if after.UpdatedBy != "direct-write-user" {
			t.Errorf("UpdatedBy advanced: got %q, want %q (originator's same-value write should be a no-op even with force_signal)", after.UpdatedBy, "direct-write-user")
		}
		if after.ID != direct.ID {
			t.Errorf("row ID changed: direct=%v after=%v", direct.ID, after.ID)
		}
		if after.FlagValue {
			t.Errorf("FlagValue should still be false, got true")
		}

		// Receiver-side: the broadcast must reach the receiver and update
		// its stale TLS to false; poll_until_flag_disabled then returns and
		// the workflow exits. If force_signal regressed, the receiver hangs.
		receiverCtx, cancelReceiver := context.WithTimeout(ctx, 15*time.Second)
		defer cancelReceiver()
		if err = receiverWR.Get(receiverCtx, nil); err != nil {
			t.Errorf("receiver did not observe the force-signaled TLS update within deadline — force_signal=True may have regressed: %v", err)
		}
	})
}

// readFlagRow returns the full feature-flag row including audit columns.
func readFlagRow(ctx context.Context, env *TestEnvironment, flagName string) (*store.FeatureFlag, error) {
	res, err := env.Store.GetAllFeatureFlagsWithDetails(ctx, &store.FeatureFlagsWithDetailsArgs{})
	if err != nil {
		return nil, err
	}
	for _, f := range res.Flags {
		if f.FlagName == flagName {
			return f, nil
		}
	}
	return nil, fmt.Errorf("flag %q not found", flagName)
}
