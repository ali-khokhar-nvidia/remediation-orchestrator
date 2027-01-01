// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	enums "go.temporal.io/api/enums/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	st_history "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/tracker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// pollUntil polls check every 150ms until it returns true or the 30s timeout elapses.
func pollUntil(t *testing.T, timeoutMsg string, check func() bool) {
	t.Helper()
	pollCtx, pollCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer pollCancel()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-pollCtx.Done():
			t.Fatal(timeoutMsg)
		case <-ticker.C:
			if check() {
				return
			}
		}
	}
}

// setupScreenTestEnv creates a test environment with all required modules for screentest/slurm
func setupScreenTestEnv(t *testing.T, scriptName string, scriptContent string, screentestConfig string) *TestEnvironment {
	return setupScreenTestEnvExtended(t, map[string]string{scriptName: scriptContent}, screentestConfig)
}

func setupScreenTestEnvExtended(t *testing.T, scripts map[string]string, screentestConfig string) *TestEnvironment {
	scriptOpts := make([]TestOption, 0)
	for scriptName, scriptContent := range scripts {
		scriptOpts = append(scriptOpts, WithScript(scriptName, scriptContent))
	}

	scriptOpts = append(scriptOpts, WithModuleConfig("screentest", screentestConfig))
	scriptOpts = append(scriptOpts, WithModuleConfig("slurm", `
sync_interval = "5m"
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
managed_cluster_ids = ["test-cluster"]`))
	scriptOpts = append(scriptOpts, WithModuleConfig("history", ``))
	scriptOpts = append(scriptOpts, WithModuleConfig("noderegistry", ``))
	scriptOpts = append(scriptOpts, WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`))
	scriptOpts = append(scriptOpts, WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`))
	scriptOpts = append(scriptOpts, WithModuleConfig("testing", ``))

	return NewTestEnvironment(t,
		scriptOpts...,
	)
}

// fetchScreenTestRun loads the screentest_runs row for the given runID.
func fetchScreenTestRun(t *testing.T, env *TestEnvironment, runID string) *screentest.ScreenTestRun {
	t.Helper()
	run, err := screentest.GetScreenTestRun(t.Context(), env.Pool, runID)
	if err != nil {
		t.Fatalf("GetScreenTestRun(%s): %v", runID, err)
	}
	return run
}

func TestScreenTest_MRST_BasicRegistrationAndExecution(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """

    print("Validating group: %s with %d nodes" % (node_group.id, len(node_group.nodes)))
    # Sleep a bit to simulate work
    sleep("100ms")
    # Always pass for basic test
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": ["non fatal error 1", "non fatal error 2"],
    }
validator = register_workflow(validate_group)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "basic_mrst.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"node01", "node02", "node03", "node04", "node05", "node06", "node07", "node08"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 2,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     true,
			MinimumGroupSize: 2, // Use groups of 2 nodes for better testing
		},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "basic_mrst.star",
		Tags:           []string{"test"},
	}

	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for screen test workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("Basic MRST workflow failed: %v", err)
	}

	// Query final state
	finalState := queryTrackerState(t, env, workflowRun.GetID())

	for _, phase := range finalState.Phases {
		t.Logf("Phase %d", phase.Number)
		for _, group := range phase.Groups {
			t.Logf("\tGroup %s: %+v", group.ID, group)
		}
	}

	// Verify converged groups
	if len(finalState.Converged) == 0 {
		t.Fatalf("Expected converged groups at completion, got %+v", finalState)
	}

	// All nodes should have passed
	for node, result := range finalState.NodeResults {
		if result.PermanentFailureReason != "" {
			t.Errorf("Node %s permanently failed: %s", node, result.PermanentFailureReason)
		}
	}

	// Verify node count fields
	if finalState.NodeCounts.Total != 8 {
		t.Errorf("Expected NodeCounts.Total=8, got %d", finalState.NodeCounts.Total)
	}
	if finalState.NodeCounts.Passed != 8 {
		t.Errorf("Expected NodeCounts.Passed=8, got %d", finalState.NodeCounts.Passed)
	}
	if finalState.NodeCounts.Failed != 0 {
		t.Errorf("Expected NodeCounts.Failed=0, got %d", finalState.NodeCounts.Failed)
	}
	total := finalState.NodeCounts.Passed + finalState.NodeCounts.Failed
	if total != finalState.NodeCounts.Total {
		t.Errorf("NodeCounts.Passed(%d) + NodeCounts.Failed(%d) = %d, want %d", finalState.NodeCounts.Passed, finalState.NodeCounts.Failed, total, finalState.NodeCounts.Total)
	}
	unknown := finalState.NodeCounts.Total - finalState.NodeCounts.Passed - finalState.NodeCounts.Failed
	if unknown != 0 {
		t.Errorf("Expected unknown node count=0, got %d", unknown)
	}
}

func TestScreenTest_MRST_MultipleScriptsWithSameEntrypointName(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    # Sleep a bit to simulate work
    sleep("100ms")
    # Always pass for basic test
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": ["non fatal error 1", "non fatal error 2"],
    }
validator = register_workflow(validate_group)
screentest.validator(validator)
`

	script2 := `

def validate_group(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    # Sleep a bit to simulate work
    sleep("100ms")
    # Always pass for basic test
    return {
        "result": False,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": ["non fatal error 1", "non fatal error 2"],
    }
validator = register_workflow(validate_group)
screentest.validator(validator)
`

	env := setupScreenTestEnvExtended(t, map[string]string{"dup_mrst.star": script, "dup_mrst2.star": script2}, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"node01", "node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 2,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     false,
			MinimumGroupSize: 2, // Use groups of 2 nodes for better testing
		},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "dup_mrst2.star",
		Tags:           []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("Basic MRST workflow failed: %v", err)
	}

	// Query final state
	finalState := queryTrackerState(t, env, workflowRun.GetID())

	// there should be no converged groups
	if len(finalState.Converged) != 0 {
		t.Fatalf("Expected no converged groups at completion, got %+v", finalState)
	}
}

func TestScreenTest_MRST_EmptyNodeGroups(t *testing.T) {
	t.Parallel()

	script := `
def never_called(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """

    fail("Should not be called when no nodes")
validator = register_workflow(never_called)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "empty_nodes.star", script, `max_parallel_tests = 1`)
	// An empty selection no longer falls back to a Slurm fetch-all; the fetch
	// rejects it outright, so the workflow must fail before any validator runs.
	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{},
		MaxParallelTests: 1,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     true,
			MinimumGroupSize: 1,
		},
		EntrypointName: "screen_test_never_called",
		ScriptName:     "empty_nodes.star",
		Tags:           []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	err := workflowRun.Get(env.Context(), nil)
	if err == nil {
		t.Fatal("Expected workflow to fail with an empty node selection, got nil")
	}
	if want := "no node selection specified"; !strings.Contains(err.Error(), want) {
		t.Errorf("Expected error to contain %q, got: %v", want, err)
	}
}

func TestScreenTest_MRST_ConcurrencyLimit(t *testing.T) {
	t.Parallel()

	script := `
def slow_validator(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """

    sleep("200ms")
    print("Validated group %s" % node_group.id)
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(slow_validator)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "concurrency.star", script, `max_parallel_tests = 2`)
	nodes := []string{"node01", "node02", "node03", "node04", "node05", "node06", "node07", "node08"}
	SeedRegistryNodes(t, env, nodes...)
	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 2,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     true,
			MinimumGroupSize: 2, // Groups of 2 for better testing
		},
		EntrypointName: "screen_test_slow_validator",
		ScriptName:     "concurrency.star",
		Tags:           []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("MRST concurrency workflow failed: %v", err)
	}

	// Verify completion
	finalState := queryTrackerState(t, env, workflowRun.GetID())
	if len(finalState.Converged) == 0 {
		t.Fatal("Expected converged groups at completion")
	}
}

func TestScreenTest_MRST_CustomRackGroupingAndFiltering(t *testing.T) {
	t.Parallel()

	script := `
def validate_rack(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """

    print("Rack group: %s, nodes: %s" % (node_group.id, node_group.nodes))
    sleep("50ms")  # Simulate some work
    # Always pass for this test
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate_rack)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "rack_grouping.star", script, `hostname_pattern = "node([0-9]+)-rack([0-9]+)"
rack_group_index = 2`)
	nodes := []string{
		"node01-rack10", "node02-rack10", "node03-rack10", "node04-rack10",
		"node01-rack20", "node02-rack20", "node03-rack20", "node04-rack20",
	}
	SeedRegistryNodes(t, env, nodes...)
	options := screentest.ScreenTestOptions{
		NodeSelection: &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     true,
			MinimumGroupSize: 2, // Groups of 2 nodes for rack testing
		},
		MaxParallelTests: 2,
		EntrypointName:   "screen_test_validate_rack",
		ScriptName:       "rack_grouping.star",
		Tags:             []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("MRST rack grouping workflow failed: %v", err)
	}

	// Verify successful completion
	finalState := queryTrackerState(t, env, workflowRun.GetID())
	if len(finalState.Converged) == 0 {
		t.Fatal("Expected converged groups for rack-based grouping")
	}
}

func TestScreenTest_MRST_PassFailHandlers(t *testing.T) {
	t.Parallel()

	script := `
def validator(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """

    print("Validating group: %s with nodes: %s" % (node_group.id, node_group.nodes))
    sleep("100ms")  # Simulate validation work
    # Fail groups that contain both node02 and node03 together
    # This simulates a compatibility issue between specific nodes
    if "node02" in node_group.nodes and "node03" in node_group.nodes:
        return {
            "result": False,
            "failure_reason": "Incompatible nodes node02 and node03 in same group",
            "failed_test": "",
            "repro_cmd": "",
            "log_path": "/tmp/test.log",
            "known_bad_nodes": {},
            "non_fatal_errors": [],
        }
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }

def on_pass(node_group):
    """Run the workflow.

    Args:
        node_group: screentest.NodeGroup, node group.
    """
    print("Pass handler: %s" % node_group.nodes)

def on_fail(node_group):
    """Run the workflow.

    Args:
        node_group: screentest.NodeGroup, node group.
    """
    print("Fail handler: %s" % node_group.nodes)

validator_wf = register_workflow(validator)
pass_wf = register_workflow(on_pass)
fail_wf = register_workflow(on_fail)
screentest.validator(validator_wf, on_node_pass=pass_wf, on_node_fail=fail_wf)
`

	env := setupScreenTestEnv(t, "passfail.star", script, `max_parallel_tests = 2`)
	nodes := []string{"node01", "node02", "node03", "node04", "node05", "node06", "node07", "node08"}
	SeedRegistryNodes(t, env, nodes...)
	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 2,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     true,
			MinimumGroupSize: 2, // Start with groups of 2
		},
		EntrypointName: "screen_test_validator",
		ScriptName:     "passfail.star",
		Tags:           []string{"test"},
		// Explicit random grouping (group size 2)
		// The test was written for the old default (random groups of 2).
		// So we need to add FixedPhaseConfigs as we switched to single group phase as default
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName: "random_pairs",
				PhaseType: "fpt_random",
				PhaseSettings: map[string]any{
					"group_size":   2,
					"allow_uneven": false,
				},
			},
		},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	err := workflowRun.Get(env.Context(), nil)
	// The workflow should eventually succeed by finding compatible groups
	if err != nil {
		t.Fatalf("MRST pass/fail workflow failed: %v", err)
	}

	// Query final state
	finalState := queryTrackerState(t, env, workflowRun.GetID())

	// Verify we found converged groups that avoid the incompatible pairing
	if len(finalState.Converged) == 0 {
		t.Fatal("Expected converged groups avoiding incompatible nodes")
	}

	// Verify that converged groups don't contain both node02 and node03
	for _, group := range finalState.Converged {
		hasNode02 := false
		hasNode03 := false
		for _, node := range group.Nodes {
			if node == "node02" {
				hasNode02 = true
			}
			if node == "node03" {
				hasNode03 = true
			}
		}
		if hasNode02 && hasNode03 {
			t.Errorf("Converged group contains incompatible nodes: %v", group.Nodes)
		}
	}
}

func TestScreenTest_MRST_InvalidRegistrationFromWorkflow(t *testing.T) {
	t.Parallel()

	script := `
def validator(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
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
validator_wf = register_workflow(validator)
def try_register():
    screentest.validator(validator_wf)
register_workflow(try_register)
`

	env := setupScreenTestEnv(t, "invalid_reg.star", script, ``)
	workflowRun := env.RunWorkflow("invalid_reg.star", "try_register", nil)
	err := workflowRun.Get(env.Context(), nil)
	if err == nil || err.Error() == "" {
		t.Fatal("Expected error for MRST registration from within workflow, got nil")
	}
	if want := "cannot register ScreenTest workflow from within a temporal workflow"; !strings.Contains(err.Error(), want) {
		t.Errorf("Expected error to contain %q, got: %v", want, err)
	}
}

func TestScreenTest_MRST_LaunchArgsConfigFunctionality(t *testing.T) {
	t.Parallel()

	script := `
def simple_launch_args_validator(node_group, launch_args=None):
    """
    Simple validator for testing launch_args_config registration.

    This test focuses on verifying that launch_args_config can be registered
    and that workflows with launch_args_config can be executed successfully.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.
        launch_args: dict[string:any], the launch_args passed to the validator
    Returns:
        dict: containing the result of the validation
    """
    print("Validating group: %s with %d nodes" % (node_group.id, len(node_group.nodes)))

    # Sleep a bit to simulate work
    sleep("50ms")

    testing.assert(launch_args["test_timeout"], float(30))
    testing.assert(launch_args["enable_debug"], True)
    testing.assert(launch_args["description"], "Test with launch_args")

    # Simple test that always passes - the key test is that launch_args_config registration works
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": ["Launch args config registration and execution successful"],
    }

validator = register_workflow(simple_launch_args_validator)

# Define launch args config with different types
launch_args_config = [
    {"name": "test_timeout", "type": "number", "description": "Timeout for test execution in seconds", "default": 10},
    {"name": "enable_debug", "type": "boolean", "description": "Enable debug logging", "default": False},
    {"name": "description", "type": "string", "description": "Description of the test run", "default": "default description"}
]

screentest.validator(validator, launch_args_config=launch_args_config)
`

	env := setupScreenTestEnv(t, "launch_args_test.star", script, `max_parallel_tests = 1
validation_timeout = "10s"`)

	nodes := []string{"node01", "node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 1,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     false,
			MinimumGroupSize: 2, // Use groups of 2 nodes
		},
		EntrypointName: "screen_test_simple_launch_args_validator",
		ScriptName:     "launch_args_test.star",
		LaunchArgs: map[string]any{
			"test_timeout": 30,
			"enable_debug": true,
			"description":  "Test with launch_args",
		},
		Tags: []string{"test"},
	}

	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion and get the result
	var orchestratorResult interface{}
	err := workflowRun.Get(env.Context(), &orchestratorResult)
	if err != nil {
		t.Fatalf("MRST launch_args workflow failed: %v", err)
	}

	// Query the tracker state to get phase workflow IDs so we can query their individual results
	finalState := queryTrackerState(t, env, workflowRun.GetID())

	// Verify we have at least one phase with workflow execution
	if len(finalState.PhaseWorkflows) == 0 {
		t.Fatalf("Expected at least one phase workflow, got none")
	}

	// Query each phase workflow to verify launch_args were passed to validators
	foundlaunchArgsValidation := false
	for phaseNum, phaseWorkflowID := range finalState.PhaseWorkflows {
		t.Logf("Querying phase %s workflow: %s", phaseNum, phaseWorkflowID)

		// Query the phase workflow for its results
		phaseQuery, err := env.TemporalService.GetClient().QueryWorkflow(context.Background(), phaseWorkflowID, "", "phase_result")
		if err != nil {
			t.Logf("Failed to query phase result for phase %s: %v", phaseNum, err)
			continue
		}

		var phaseResult screentest.PhaseResultQuery
		err = phaseQuery.Get(&phaseResult)
		if err != nil {
			t.Logf("Failed to decode phase result for phase %s: %v", phaseNum, err)
			continue
		}

		// Check each group's validator result
		for groupID, result := range phaseResult.Results {
			t.Logf("Group %s result - Error: %s", groupID, result.Error)
			if result.ValidatorResult != nil {
				t.Logf("Group %s validator result: %+v", groupID, result.ValidatorResult)

				// Check if the validator returned our expected launch_args config success message
				for _, nonFatalError := range result.ValidatorResult.NonFatalErrors {
					if strings.Contains(nonFatalError, "Launch args config registration and execution successful") {
						foundlaunchArgsValidation = true
						t.Logf("SUCCESS: Found launch_args config validation in group %s: %s", groupID, nonFatalError)
					}
				}

				// Also check for any launch_args validation failures
				if result.ValidatorResult.FailureReason != "" && strings.Contains(result.ValidatorResult.FailureReason, "launch_args") {
					t.Errorf("Launch args validation failed in group %s: %s", groupID, result.ValidatorResult.FailureReason)
				}
			} else if result.Error != "" && strings.Contains(result.Error, "launch_args") {
				t.Errorf("Group %s had launch args related error: %s", groupID, result.Error)
			}
		}
	}

	if !foundlaunchArgsValidation {
		t.Errorf("Expected to find 'Launch args config registration and execution successful' in validator results, indicating launch_args_config functionality is working")
	}

	// Verify converged groups - should have one group that passed
	if len(finalState.Converged) == 0 {
		t.Fatalf("Expected converged groups at completion, but got none. This suggests that launch_args_config registration or workflow execution failed.")
	}

	// The fact that the workflow completed successfully with launch_args config defined
	// demonstrates that the launch_args config functionality is working properly.
	t.Logf("SUCCESS: ScreenTest workflow with launch_args_config registration and execution completed successfully")
	t.Logf("This test validates that launch_args_config can be properly registered and workflows can be executed with this configuration")
}

func TestScreenTest_MRST_SieveDisabledOnlyLastPhase(t *testing.T) {
	t.Parallel()

	// Starlark script with 3 separate validator workflows for each phase
	script := `
def snst_phase(node_group):
    """
    Phase 1: Individual node validation where node01 fails permanently.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    print("Phase 1 - Validating group: %s with %d nodes: %s" % (node_group.id, len(node_group.nodes), node_group.nodes))

    # In phase 1: node01 fails permanently
    if len(node_group.nodes) == 1 and node_group.nodes[0] == "node01":
        return {
            "result": False,
            "failure_reason": "Hardware failure detected on node01",
            "failed_test": "memory_test",
            "repro_cmd": "memcheck --node node01",
            "log_path": "/tmp/node01_failure.log",
            "known_bad_nodes": {node_group.nodes[0]: "permanent hardware failure"},
            "non_fatal_errors": [],
        }

    # All other nodes pass in phase 1
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/phase1_pass.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }

def mnst_phase(node_group):
    """
    Phase 2: Single large group validation - all remaining nodes pass.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    print("Phase 2 - Validating group: %s with %d nodes: %s" % (node_group.id, len(node_group.nodes), node_group.nodes))

    # Phase 2: All nodes pass (should be 17 nodes after node01 was excluded)
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/phase2_pass.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }

def post_mnst_phase(node_group):
    """
    Phase 3: Individual node validation where node03 fails permanently.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    print("Phase 3 - Validating group: %s with %d nodes: %s" % (node_group.id, len(node_group.nodes), node_group.nodes))

    # In phase 3: node03 fails permanently
    if len(node_group.nodes) == 1 and node_group.nodes[0] == "node03":
        return {
            "result": False,
            "failure_reason": "Network interface failure on node03",
            "failed_test": "network_test",
            "repro_cmd": "netcheck --node node03",
            "log_path": "/tmp/node03_failure.log",
            "known_bad_nodes": {"node03": "permanent network failure"},
            "non_fatal_errors": [],
        }

    # All other nodes pass in phase 3
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/phase3_pass.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }

def screentest_sequence(node_group, phase_name):
    """
    Screen test sequence that dispatches to different phases based on phase_name.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to test
        phase_name: string, the name of the phase to execute

    Returns:
        dict: ValidatorResult format with result, failure_reason, failed_test, repro_cmd, log_path, known_bad_nodes, non_fatal_errors
    """
    if phase_name == "SNST":
        return snst_phase(node_group)
    elif phase_name == "MNST":
        return mnst_phase(node_group)
    elif phase_name == "Post MNST":
        return post_mnst_phase(node_group)
    else:
        print("Unknown phase name: " + phase_name)
        return {
            "result": False,
            "failure_reason": "Unknown phase name: " + phase_name,
            "failed_test": "unknown_phase",
            "repro_cmd": "",
            "log_path": "",
            "known_bad_nodes": {},
            "non_fatal_errors": [],
        }

screentest_wf = register_workflow(screentest_sequence)
screentest.validator(screentest_wf)
`

	env := setupScreenTestEnv(t, "sieve_disabled.star", script, ``)

	nodes := make([]string, 5)
	for i := 0; i < 5; i++ {
		nodes[i] = fmt.Sprintf("node%02d", i+1)
	}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 5,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     false, // Sieve mode is OFF - this is the key test condition
			MinimumGroupSize: 1,
		},
		EntrypointName: "screen_test_screentest_sequence", // Default entrypoint, phases should override
		ScriptName:     "sieve_disabled.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     "SNST",
				PhaseType:     "individual",
				PhaseSettings: map[string]any{},
			},
			{
				PhaseName:     "MNST",
				PhaseType:     "single",
				PhaseSettings: map[string]any{},
			},
			{
				PhaseName:     "Post MNST",
				PhaseType:     "individual",
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}

	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("Sieve disabled workflow failed: %v", err)
	}

	// Query final state
	finalState := queryTrackerState(t, env, workflowRun.GetID())

	// Key Test: With sieve disabled, tracker.GetResultGroups() should only return results from the last phase (phase 3)
	// Expected: Phase 3 has 4 individual groups (node02, node03, node04, node05), with node03 failing permanently
	// So GetResultGroups() should return 3 individual groups (node02, node04, node05)

	if len(finalState.Converged) != 3 {
		t.Errorf("Expected tracker.GetResultGroups() to return 3 groups from last phase only, got %d", len(finalState.Converged))

		// Debug output
		t.Logf("Actual converged groups from GetResultGroups():")
		for _, group := range finalState.Converged {
			t.Logf("  - Group: %v", group.Nodes)
		}
	}

	convergedNodes := make(map[string]bool)
	for _, group := range finalState.Converged {
		if len(group.Nodes) != 1 {
			t.Errorf("Expected individual groups from phase 3, but found group with %d nodes: %v", len(group.Nodes), group.Nodes)
		}
		for _, node := range group.Nodes {
			convergedNodes[node] = true
		}
	}

	// Verify all nodes that should have passed are in the converged groups
	for _, node := range []string{"node02", "node04", "node05"} {
		if !convergedNodes[node] {
			t.Errorf("Expected node %s to be in converged groups, but it is not", node)
		}
	}
}

// Verifies node status emission is deterministic regardless of map insertion order in validator known_bad_nodes.
func TestScreenTest_MRST_DeterminismStatuses(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group=None):
    """Run the workflow.

    Args:
        node_group: screentest.NodeGroup, node group.

    Returns:
        dict: workflow result.
    """
    known_bad = {
        "node02": "XID-13",
        "node04": "Insufficient number of nodes per rack",
    }
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": known_bad,
        "non_fatal_errors": [],
    }
validator = register_workflow(validate_group)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "determinism.star", script, `max_parallel_tests = 4`)

	nodes := []string{"node01", "node02", "node03", "node04"}
	SeedRegistryNodes(t, env, nodes...)

	opts := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 4,
		EntrypointName:   "screen_test_validate_group",
		ScriptName:       "determinism.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	runOnce := func() map[string]string {
		wf := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, opts)

		if err := wf.Get(env.Context(), nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}

		// fetching the orchestration id for this screen test run
		row, err := env.Pool.Query(context.Background(), `
		SELECT orchestration_id
		FROM screentest_history
		WHERE workflow_id = $1 AND entity_type = 'orchestration' AND event_type != 'RUNNING'
		`, wf.GetID())
		if err != nil {
			t.Fatalf("failed querying screentest_history: %v", err)
		}

		var orchestrationID int64
		for row.Next() {
			if err := row.Scan(&orchestrationID); err != nil {
				t.Fatalf("failed scanning orchestration_id: %v", err)
			}
		}
		row.Close()

		// Accumulate node host -> event type from history
		got := map[string]string{}

		// fetching node history events for this screen test run
		rows, qerr := env.Pool.Query(context.Background(), `
			SELECT hostname, event_type
			FROM screentest_history
			WHERE orchestration_id = $1 AND hostname IS NOT NULL
			ORDER BY occurred_at ASC
		`, orchestrationID)
		if qerr != nil {
			t.Fatalf("failed querying screentest_history: %v", qerr)
		}
		// Close immediately after processing to avoid connection pool exhaustion
		for rows.Next() {
			var host, eventType string
			if scanErr := rows.Scan(&host, &eventType); scanErr != nil {
				rows.Close()
				t.Fatalf("scan error: %v", scanErr)
			}
			got[host] = eventType
		}
		rows.Close()

		return got
	}

	run1 := runOnce()
	run2 := runOnce()

	// Expected: success + known_bad_nodes → bad nodes FAILED, others PASSED
	want := map[string]string{
		"node01": "PASSED",
		"node02": "FAILED",
		"node03": "PASSED",
		"node04": "FAILED",
	}

	for host, expected := range want {
		if run1[host] != expected {
			t.Errorf("run1 %s => %s, want %s", host, run1[host], expected)
		}
		if run2[host] != expected {
			t.Errorf("run2 %s => %s, want %s", host, run2[host], expected)
		}
	}

	if len(run1) != len(run2) {
		t.Fatalf("status length mismatch: run1=%d run2=%d", len(run1), len(run2))
	}
	for host, v1 := range run1 {
		if v2 := run2[host]; v1 != v2 {
			t.Errorf("mismatch for %s: run1=%s run2=%s", host, v1, v2)
		}
	}
}

func TestScreenTest_FailureInScriptWorkflow(t *testing.T) {
	t.Parallel()

	script := `
def step_one(node_group):
    fail("fake failure")

def step_two(node_group):
	return {"result": True, "failure_reason": "", "failed_test": "", "repro_cmd": "", "log_path": "", "known_bad_nodes": {"failnode02": "bad node fake failure"}, "non_fatal_errors": []}

def sequence(node_group, phase_name):
    """
    Screen test sequence that dispatches to different phases based on phase_name.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to test
        phase_name: string, the name of the phase to execute

    Returns:
        dict: ValidatorResult format with result, failure_reason, failed_test, repro_cmd, log_path, known_bad_nodes, non_fatal_errors
    """
    if phase_name == "step_one":
        return step_one(node_group)
    elif phase_name == "step_two":
        return step_two(node_group)
    else:
        print("Unknown phase name: " + phase_name)
        return {
            "result": False,
            "failure_reason": "Unknown phase name: " + phase_name,
            "failed_test": "unknown_phase",
            "repro_cmd": "",
            "log_path": "",
            "known_bad_nodes": {},
            "non_fatal_errors": [],
        }

sequence_wf = register_workflow(sequence)
screentest.validator(sequence_wf)
`

	env := setupScreenTestEnv(t, "failure_in_script_workflow.star", script, ``)

	nodes := []string{"failnode01", "failnode02", "failnode03", "failnode04"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 2,
		EntrypointName:   "screen_test_sequence",
		ScriptName:       "failure_in_script_workflow.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     "step_one",
				PhaseType:     "single",
				PhaseSettings: map[string]any{},
			},
			{
				PhaseName:     "step_two",
				PhaseType:     "single",
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err == nil {
		t.Fatalf("Expected workflow to fail, got nil")
	}
	t.Logf("Workflow failed: %v", err)

	finalState := queryTrackerState(t, env, workflowRun.GetID())

	if len(finalState.Phases) != 1 {
		t.Fatalf("expected 1 phase, got %d", len(finalState.Phases))
	}
	for _, group := range finalState.Phases[0].Groups {
		if group.Status != tracker.GroupStatusFailed {
			t.Errorf("group %q: status = %v, want Failed", group.ID, group.Status)
		}
	}
}

func TestScreenTest_InvalidResponseFromScriptWorkflow(t *testing.T) {
	t.Parallel()

	script := `
def step_one(node_group):
    return "invalid response"

def step_two(node_group):
	return "invalid response 2"

def sequence(node_group, phase_name):
    """
    Screen test sequence that dispatches to different phases based on phase_name.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to test
        phase_name: string, the name of the phase to execute

    Returns:
        string: some random string
    """
    if phase_name == "step_one":
        return step_one(node_group)
    elif phase_name == "step_two":
        return step_two(node_group)
    else:
        print("Unknown phase name: " + phase_name)
        return {
            "result": False,
            "failure_reason": "Unknown phase name: " + phase_name,
            "failed_test": "unknown_phase",
            "repro_cmd": "",
            "log_path": "",
            "known_bad_nodes": {},
            "non_fatal_errors": [],
        }

sequence_wf = register_workflow(sequence)
screentest.validator(sequence_wf)
`

	env := setupScreenTestEnv(t, "invalid_response_workflow.star", script, ``)

	nodes := []string{"invalidresponsenode01", "invalidresponsenode02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 2,
		EntrypointName:   "screen_test_sequence",
		ScriptName:       "invalid_response_workflow.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     "step_one",
				PhaseType:     "single",
				PhaseSettings: map[string]any{},
			},
			{
				PhaseName:     "step_two",
				PhaseType:     "single",
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err == nil {
		t.Fatalf("Expected workflow to fail, got nil")
	}
	t.Logf("Workflow failed: %v", err)

	finalState := queryTrackerState(t, env, workflowRun.GetID())

	if len(finalState.Phases) != 1 {
		t.Errorf("Expected 1 phase, got %d", len(finalState.Phases))
	}
}

func TestScreenTest_TrackerFailureCountsUpdatedAtEndOfPhase(t *testing.T) {
	t.Parallel()

	// This test verifies that tracker failure counts are updated at the end of phase
	// to process known_bad_nodes from validator results, ensuring they are excluded
	// from the final GetResultGroups() results
	script := `
def workload_screen_test(node_group, launch_args=None):
    """
    Replicates the production workload_screen_test validator that returns True
    but includes known_bad_nodes that should be filtered out.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.
        launch_args: dict[string:any], the launch_args passed to the validator

    Returns:
        dict: containing the result of the validation
    """
    print("workload_screen_test node_group id: %s with %d nodes: %s" % (node_group.id, len(node_group.nodes), node_group.nodes))

    # Simulate work
    sleep("100ms")

    # Always return True but include some nodes in known_bad_nodes
    # Reproduce the regression where a known-bad node remained in the final groups.
    known_bad_nodes = {}

    # Mark one specific node as bad (simulating the production issue)
    for node in node_group.nodes:
        if node == "example-rack002-T09":
            known_bad_nodes[node] = "XID-59"  # Simulate XID error
            break

    return {
        "result": True,  # Overall result is True
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/workload_screen_test.log",
        "known_bad_nodes": known_bad_nodes,  # But some nodes are known bad
        "non_fatal_errors": [],
    }

validator = register_workflow(workload_screen_test)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "known_bad_nodes_test.star", script, `max_parallel_tests = 10
validation_timeout = "10s"`)

	// Keep the sparse first rack and known-bad node in the second rack so this
	// fixture covers the original grouping and failure-count regression.
	nodes := []string{
		"example-rack001-T01", "example-rack001-T02", "example-rack001-T03", "example-rack001-T04", "example-rack001-T05",
		"example-rack001-T06", "example-rack001-T07", "example-rack001-T08", "example-rack001-T09", "example-rack001-T10",
		"example-rack001-T11", "example-rack001-T12", "example-rack001-T14", "example-rack001-T15", "example-rack001-T16",
		"example-rack002-T01", "example-rack002-T02", "example-rack002-T03", "example-rack002-T04", "example-rack002-T05",
		"example-rack002-T06", "example-rack002-T07", "example-rack002-T08", "example-rack002-T09", "example-rack002-T10",
		"example-rack002-T11", "example-rack002-T12", "example-rack002-T13", "example-rack002-T14",
	}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		MaxParallelTests: 10,
		SieveConfig: &screentest.SieveConfig{
			SieveEnabled:     false, // Disable sieve to match production config
			MinimumGroupSize: 1,
		},
		EntrypointName: "screen_test_workload_screen_test",
		ScriptName:     "known_bad_nodes_test.star",
		// A regex alone no longer selects anything (it is only a filter), so the
		// seeded nodes are selected explicitly and the regex/target
		// grouping is kept to exercise the same filter path.
		NodeSelection: &screentest.NodeSelectionConfig{
			ExplicitNodes:   nodes,
			HostnameRegex:   "example-rack(...)-T..", // Match the synthetic rack pattern
			RegexGroupIndex: 1,                       // Extract rack number from group 1
			TargetGroups:    []string{"001", "002"},  // Only use 2 racks to ensure single group
		},
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     "single_group_phase",
				PhaseType:     "single", // This creates one large group with all nodes
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}

	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("Known bad nodes filtering workflow failed: %v", err)
	}

	// Query final state
	finalState := queryTrackerState(t, env, workflowRun.GetID())

	// The key test: example-rack002-T09 should NOT appear in the converged groups
	// because it was marked as known_bad_nodes in the validator result
	convergedNodes := make(map[string]bool)
	for _, group := range finalState.Converged {
		for _, node := range group.Nodes {
			convergedNodes[node] = true
		}
	}

	// Verify that example-rack002-T09 is NOT in the converged groups
	if convergedNodes["example-rack002-T09"] {
		t.Errorf("FAILURE: example-rack002-T09 was marked as known_bad_nodes but still appears in converged groups - tracker failure counts were not updated at end of phase: %v", finalState.Converged)
	} else {
		t.Logf("SUCCESS: example-rack002-T09 was correctly excluded from converged groups - tracker failure counts were properly updated at end of phase")
	}

	// Verify that other nodes from rack 002 are still present
	otherRack002Nodes := []string{"example-rack002-T01", "example-rack002-T02", "example-rack002-T03", "example-rack002-T04", "example-rack002-T05", "example-rack002-T06", "example-rack002-T07", "example-rack002-T08", "example-rack002-T10", "example-rack002-T11", "example-rack002-T12", "example-rack002-T13", "example-rack002-T14"}
	rack002NodesPresent := 0
	for _, node := range otherRack002Nodes {
		if convergedNodes[node] {
			rack002NodesPresent++
		}
	}

	// We should have some rack 002 nodes present (excluding the known bad one)
	if rack002NodesPresent != len(otherRack002Nodes) {
		t.Errorf("Expected %d rack 002 nodes to be present in converged groups, but %d were found", len(otherRack002Nodes), rack002NodesPresent)
	}

	t.Logf("Final converged groups: %+v", finalState.Converged)
	t.Logf("Total converged nodes: %d", len(convergedNodes))
	t.Logf("Rack 002 nodes present: %d out of %d expected", rack002NodesPresent, len(otherRack002Nodes))
}

func TestScreenTest_Success_History(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
	"""
	Validate a group of nodes.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""

	# Always pass for basic test
	return {
		"result": True,
		"failure_reason": "",
		"failed_test": "",
		"repro_cmd": "",
		"log_path": "/tmp/test.log",
		"known_bad_nodes": {},
		"non_fatal_errors": ["non fatal error 1", "non fatal error 2"],
	}

validator = register_workflow(validate_group)
screentest.validator(validator)
	`

	env := setupScreenTestEnv(t, "success_screen_test.star", script, ``)

	ctx := context.Background()

	nodes := []string{"success_node01", "success_node02"}
	SeedRegistryNodes(t, env, nodes...)

	phaseName := "single_group_phase"
	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "success_screen_test.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     phaseName,
				PhaseType:     "single", // This creates one large group with all nodes
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}

	// Query final state
	workflowID := workflowRun.GetID()
	runID := workflowRun.GetRunID()
	finalState := queryTrackerState(t, env, workflowID)

	for _, phase := range finalState.Phases {
		t.Logf("Phase %d", phase.Number)
		for _, group := range phase.Groups {
			t.Logf("\tGroup %s: %+v", group.ID, group)
		}
	}

	// Verify converged groups
	if len(finalState.Converged) == 0 {
		t.Fatalf("Expected converged groups at completion, got %+v", finalState)
	}

	// All nodes should have passed
	for node, result := range finalState.NodeResults {
		if result.PermanentFailureReason != "" {
			t.Errorf("Node %s permanently failed: %s", node, result.PermanentFailureReason)
		}
	}

	// Validating screentest history records

	// orchestration level history records
	orchestrationHistories := fetchOrchestrationHistory(t, env, workflowID)
	if len(orchestrationHistories) != 2 {
		t.Fatalf("Expected 2 orchestration history records, got %d", len(orchestrationHistories))
	}
	assertScreenTestEvent(t, orchestrationHistories[0], st_history.EventTypeRunning, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")
	assertScreenTestEvent(t, orchestrationHistories[1], st_history.EventTypePassed, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")

	orchestrationID := orchestrationHistories[0].OrchestrationID
	if orchestrationID == 0 {
		t.Errorf("Expected orchestration ID to be set, got %d", orchestrationID)
	}

	// phase level history records
	phaseHistories := fetchPhaseHistory(t, env, orchestrationID, "single_group_phase")
	if len(phaseHistories) != 2 {
		t.Fatalf("Expected 2 phase history records, got %d", len(phaseHistories))
	}
	assertScreenTestEvent(t, phaseHistories[0], st_history.EventTypeRunning, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)
	assertScreenTestEvent(t, phaseHistories[1], st_history.EventTypePassed, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)

	// group level history records
	records, err := st_history.GetHistoryByHostnames(ctx, env.Pool, []string{"success_node01", "success_node02", "success_node03", "success_node04", "success_node05", "success_node06", "success_node07", "success_node08"})
	if err != nil {
		t.Fatalf("Failed to query history: %v", err)
	}

	if len(records) != 4 {
		t.Fatalf("Expected 4 records, got %d", len(records))
	}

	hostHistories := make(map[string][]*st_history.ScreenTestHistory, 0)
	for _, record := range records {
		if _, ok := hostHistories[*record.Hostname]; !ok {
			hostHistories[*record.Hostname] = make([]*st_history.ScreenTestHistory, 0)
		}
		hostHistories[*record.Hostname] = append(hostHistories[*record.Hostname], record)
	}

	for hostname, histories := range hostHistories {
		if len(histories) != 2 {
			t.Fatalf("Expected 2 histories for hostname %s, got %d", hostname, len(histories))
		}
		assertScreenTestEvent(t, histories[0], st_history.EventTypePassed, st_history.EntityTypeGroup, "", "", nil, phaseName)
		assertScreenTestEvent(t, histories[1], st_history.EventTypeRunning, st_history.EntityTypeGroup, "", "", nil, phaseName)
	}
}

func TestScreenTest_Failed_With_Bad_Nodes_History(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
	"""
	Validate a group of nodes.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""

	return {
		"result": False,
		"failure_reason": "",
		"failed_test": "",
		"repro_cmd": "",
		"log_path": "/tmp/test.log",
		"known_bad_nodes": {"failed_with_bad_nodes_node01": "bad node fake failure"},
		"non_fatal_errors": [],
	}

validator = register_workflow(validate_group)
screentest.validator(validator)
	`

	env := setupScreenTestEnv(t, "failed_with_bad_nodes_screen_test.star", script, ``)

	ctx := context.Background()

	nodes := []string{"failed_with_bad_nodes_node01", "failed_with_bad_nodes_node02"}
	SeedRegistryNodes(t, env, nodes...)

	phaseName := "single_group_phase"
	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "failed_with_bad_nodes_screen_test.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     phaseName,
				PhaseType:     "single", // This creates one large group with all nodes
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}

	// Query final state
	workflowID := workflowRun.GetID()
	runID := workflowRun.GetRunID()
	finalState := queryTrackerState(t, env, workflowID)

	for _, phase := range finalState.Phases {
		t.Logf("Phase %d", phase.Number)
		for _, group := range phase.Groups {
			t.Logf("\tGroup %s: %+v", group.ID, group)
		}
	}

	// Verify converged groups
	if len(finalState.Converged) != 0 {
		t.Fatalf("Expected no converged groups at completion, got %+v", finalState)
	}

	// Validating screentest history records

	// orchestration level history records
	orchestrationHistories := fetchOrchestrationHistory(t, env, workflowID)
	if len(orchestrationHistories) != 2 {
		t.Fatalf("Expected 2 orchestration history records, got %d", len(orchestrationHistories))
	}
	assertScreenTestEvent(t, orchestrationHistories[0], st_history.EventTypeRunning, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")
	assertScreenTestEvent(t, orchestrationHistories[1], st_history.EventTypePassed, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")

	orchestrationID := orchestrationHistories[0].OrchestrationID
	if orchestrationID == 0 {
		t.Fatalf("Expected orchestration ID to be set, got %d", orchestrationID)
	}

	// phase level history records
	phaseHistories := fetchPhaseHistory(t, env, orchestrationID, "single_group_phase")
	if len(phaseHistories) != 2 {
		t.Fatalf("Expected 2 phase history records, got %d", len(phaseHistories))
	}
	assertScreenTestEvent(t, phaseHistories[0], st_history.EventTypeRunning, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)
	assertScreenTestEvent(t, phaseHistories[1], st_history.EventTypeFailed, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)

	// group level history records
	records, err := st_history.GetHistoryByHostnames(ctx, env.Pool, []string{"failed_with_bad_nodes_node01", "failed_with_bad_nodes_node02"})
	if err != nil {
		t.Fatalf("Failed to query history: %v", err)
	}

	if len(records) != 4 {
		t.Fatalf("Expected 4 records, got %d", len(records))
	}

	hostHistories := make(map[string][]*st_history.ScreenTestHistory, 0)
	for _, record := range records {
		if _, ok := hostHistories[*record.Hostname]; !ok {
			hostHistories[*record.Hostname] = make([]*st_history.ScreenTestHistory, 0)
		}
		hostHistories[*record.Hostname] = append(hostHistories[*record.Hostname], record)
	}

	for hostname, histories := range hostHistories {
		if len(histories) != 2 {
			t.Fatalf("Expected 2 histories for hostname %s, got %d", hostname, len(histories))
		}
		if hostname == "failed_with_bad_nodes_node01" {
			assertScreenTestEvent(t, histories[0], st_history.EventTypeFailed, st_history.EntityTypeGroup, "", "", nil, phaseName)
		} else {
			assertScreenTestEvent(t, histories[0], st_history.EventTypeUnknown, st_history.EntityTypeGroup, "", "", nil, phaseName)
		}
		assertScreenTestEvent(t, histories[1], st_history.EventTypeRunning, st_history.EntityTypeGroup, "", "", nil, phaseName)
	}
}

func TestScreenTest_Failed_With_No_Bad_Nodes_History(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
	"""
	Validate a group of nodes.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""

	return {
		"result": False,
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

	env := setupScreenTestEnv(t, "failed_with_no_bad_nodes_screen_test.star", script, ``)

	ctx := context.Background()

	nodes := []string{"failed_with_no_bad_nodes_node01", "failed_with_no_bad_nodes_node02"}
	SeedRegistryNodes(t, env, nodes...)

	phaseName := "single_group_phase"
	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "failed_with_no_bad_nodes_screen_test.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     phaseName,
				PhaseType:     "single", // This creates one large group with all nodes
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}

	// Query final state
	workflowID := workflowRun.GetID()
	runID := workflowRun.GetRunID()
	finalState := queryTrackerState(t, env, workflowID)

	for _, phase := range finalState.Phases {
		t.Logf("Phase %d", phase.Number)
		for _, group := range phase.Groups {
			t.Logf("\tGroup %s: %+v", group.ID, group)
		}
	}

	// Verify converged groups
	if len(finalState.Converged) != 0 {
		t.Fatalf("Expected no converged groups at completion, got %+v", finalState)
	}

	// Validating screentest history records

	// orchestration level history records
	orchestrationHistories := fetchOrchestrationHistory(t, env, workflowID)
	if len(orchestrationHistories) != 2 {
		t.Fatalf("Expected 2 orchestration history records, got %d", len(orchestrationHistories))
	}
	assertScreenTestEvent(t, orchestrationHistories[0], st_history.EventTypeRunning, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")
	assertScreenTestEvent(t, orchestrationHistories[1], st_history.EventTypePassed, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")

	orchestrationID := orchestrationHistories[0].OrchestrationID
	if orchestrationID == 0 {
		t.Errorf("Expected orchestration ID to be set, got %d", orchestrationID)
	}

	// phase level history records
	phaseHistories := fetchPhaseHistory(t, env, orchestrationID, "single_group_phase")
	if len(phaseHistories) != 2 {
		t.Fatalf("Expected 2 phase history records, got %d", len(phaseHistories))
	}
	assertScreenTestEvent(t, phaseHistories[0], st_history.EventTypeRunning, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)
	assertScreenTestEvent(t, phaseHistories[1], st_history.EventTypeFailed, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)

	// group level history records
	records, err := st_history.GetHistoryByHostnames(ctx, env.Pool, []string{"failed_with_no_bad_nodes_node01", "failed_with_no_bad_nodes_node02"})
	if err != nil {
		t.Fatalf("Failed to query history: %v", err)
	}

	if len(records) != 4 {
		t.Fatalf("Expected 4 records, got %d", len(records))
	}
	hostHistories := make(map[string][]*st_history.ScreenTestHistory, 0)
	for _, record := range records {
		if _, ok := hostHistories[*record.Hostname]; !ok {
			hostHistories[*record.Hostname] = make([]*st_history.ScreenTestHistory, 0)
		}
		hostHistories[*record.Hostname] = append(hostHistories[*record.Hostname], record)
	}
	for hostname, histories := range hostHistories {
		if len(histories) != 2 {
			t.Errorf("Expected 2 histories for hostname %s, got %d", hostname, len(histories))
		}
		assertScreenTestEvent(t, histories[0], st_history.EventTypeUnknown, st_history.EntityTypeGroup, "", "", nil, phaseName)
		assertScreenTestEvent(t, histories[1], st_history.EventTypeRunning, st_history.EntityTypeGroup, "", "", nil, phaseName)
	}
}

func TestScreenTest_Bad_Script_Infra_Failure_History(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
	"""
	Validate a group of nodes.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.
	"""

	pass

validator = register_workflow(validate_group)
screentest.validator(validator)
	`

	env := setupScreenTestEnv(t, "bad_script_infra_failure_screen_test.star", script, ``)

	ctx := context.Background()

	nodes := []string{"bad_script_infra_failure_node01", "bad_script_infra_failure_node02"}
	SeedRegistryNodes(t, env, nodes...)

	phaseName := "single_group_phase"
	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "bad_script_infra_failure_screen_test.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     phaseName,
				PhaseType:     "single", // This creates one large group with all nodes
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	// Wait for workflow completion
	err := workflowRun.Get(env.Context(), nil)
	if err == nil {
		t.Errorf("Expected workflow to fail due to bad script, but it didn't")
	}

	// Query final state
	workflowID := workflowRun.GetID()
	runID := workflowRun.GetRunID()
	finalState := queryTrackerState(t, env, workflowID)

	// Verify converged groups
	if len(finalState.Converged) != 0 {
		t.Fatalf("Expected no converged groups at completion, got %+v", finalState)
	}

	// Validating screentest history records

	// orchestration level history records
	orchestrationHistories := fetchOrchestrationHistory(t, env, workflowID)
	if len(orchestrationHistories) != 2 {
		t.Fatalf("Expected 2 orchestration history records, got %d", len(orchestrationHistories))
	}
	assertScreenTestEvent(t, orchestrationHistories[0], st_history.EventTypeRunning, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")
	assertScreenTestEvent(t, orchestrationHistories[1], st_history.EventTypeFailed, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")

	orchestrationID := orchestrationHistories[0].OrchestrationID
	if orchestrationID == 0 {
		t.Errorf("Expected orchestration ID to be set, got %d", orchestrationID)
	}

	// phase level history records
	phaseHistories := fetchPhaseHistory(t, env, orchestrationID, "single_group_phase")
	if len(phaseHistories) != 2 {
		t.Fatalf("Expected 2 phase history records, got %d", len(phaseHistories))
	}
	assertScreenTestEvent(t, phaseHistories[0], st_history.EventTypeRunning, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)
	assertScreenTestEvent(t, phaseHistories[1], st_history.EventTypeFailed, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)

	// group level history records
	records, err := st_history.GetHistoryByHostnames(ctx, env.Pool, []string{"bad_script_infra_failure_node01", "bad_script_infra_failure_node02"})
	if err != nil {
		t.Fatalf("Failed to query history: %v", err)
	}

	if len(records) != 4 {
		t.Fatalf("Expected 4 records, got %d", len(records))
	}
	hostHistories := make(map[string][]*st_history.ScreenTestHistory, 0)
	for _, record := range records {
		if _, ok := hostHistories[*record.Hostname]; !ok {
			hostHistories[*record.Hostname] = make([]*st_history.ScreenTestHistory, 0)
		}
		hostHistories[*record.Hostname] = append(hostHistories[*record.Hostname], record)
	}
	for hostname, histories := range hostHistories {
		if len(histories) != 2 {
			t.Errorf("Expected 2 histories for hostname %s, got %d", hostname, len(histories))
		}
		assertScreenTestEvent(t, histories[0], st_history.EventTypeUnknown, st_history.EntityTypeGroup, "", "", nil, phaseName)
		assertScreenTestEvent(t, histories[1], st_history.EventTypeRunning, st_history.EntityTypeGroup, "", "", nil, phaseName)
	}
}

func TestScreenTest_Canceled_History(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
  """
  Validate a group of nodes.

  Args:
    node_group: screentest.NodeGroup, The group of nodes to validate.

  Returns:
    dict: containing the result of the validation
  """

  # Sleep a bit to simulate work
  sleep("10m")
  return {
    "result": True,
    "failure_reason": "",
    "failed_test": "",
    "repro_cmd": "",
    "log_path": "/tmp/test.log",
    "known_bad_nodes": {},
    "non_fatal_errors": [],
  }

def st_workflow_id(node_group):
  """
  Generate a workflow ID for the screen test.

  Args:
    node_group: screentest.NodeGroup, The group of nodes to validate.

  Returns:
    string: The workflow ID.
  """
  return "canceled_screen_test"

validator = register_workflow(validate_group, workflow_id = st_workflow_id)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "canceled_screen_test.star", script, ``)

	ctx := t.Context()

	nodes := []string{"canceled_node01", "canceled_node02"}
	SeedRegistryNodes(t, env, nodes...)

	phaseName := "single_group_phase"
	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "canceled_screen_test.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     phaseName,
				PhaseType:     "single", // This creates one large group with all nodes
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	workflowID := workflowRun.GetID()
	runID := workflowRun.GetRunID()

	client := env.TemporalService.GetClient()
	pollUntil(t, "timed out waiting for script workflow to start", func() bool {
		we, describeErr := client.DescribeWorkflowExecution(t.Context(), "canceled_screen_test", "")
		if describeErr != nil {
			t.Logf("Failed to describe workflow: %v", describeErr)
			return false
		}
		return we.WorkflowExecutionInfo != nil && we.WorkflowExecutionInfo.Status == enums.WORKFLOW_EXECUTION_STATUS_RUNNING
	})

	// wait for history records to exist
	hostsToPoll := []string{"canceled_node01", "canceled_node02"}
	pollUntil(t, "timed out waiting for RUNNING history events", func() bool {
		records, getHistoryErr := st_history.GetHistoryByHostnames(ctx, env.Pool, hostsToPoll)
		if getHistoryErr != nil {
			t.Fatalf("Failed to query history: %v", getHistoryErr)
		}
		count := 0
		for _, rec := range records {
			if rec.EventType == st_history.EventTypeRunning {
				count++
			}
		}
		return count >= len(hostsToPoll)
	})

	// cancel the workflow now the script workflow is running
	err := env.TemporalService.GetClient().CancelWorkflow(t.Context(), workflowID, runID)
	if err != nil {
		t.Fatalf("Failed to cancel workflow: %v", err)
	}

	// Wait for workflow completion
	err = workflowRun.Get(env.Context(), nil)
	if err == nil {
		t.Fatalf("Expected workflow to return an error when canceled, but it didn't")
	}

	finalState := queryTrackerState(t, env, workflowID)

	for _, phase := range finalState.Phases {
		t.Logf("Phase %d", phase.Number)
		for _, group := range phase.Groups {
			t.Logf("\tGroup %s: %+v", group.ID, group)
		}
	}

	// Verify converged groups
	if len(finalState.Converged) != 0 {
		t.Fatalf("Expected no converged groups at completion, got %+v", finalState)
	}

	// Validating screentest history records

	// orchestration level history records
	orchestrationHistories := fetchOrchestrationHistory(t, env, workflowID)
	if len(orchestrationHistories) != 2 {
		t.Fatalf("Expected 2 orchestration history records, got %d", len(orchestrationHistories))
	}
	assertScreenTestEvent(t, orchestrationHistories[0], st_history.EventTypeRunning, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")
	assertScreenTestEvent(t, orchestrationHistories[1], st_history.EventTypeCanceled, st_history.EntityTypeOrchestration, workflowID, runID, nil, "")

	orchestrationID := orchestrationHistories[0].OrchestrationID
	if orchestrationID == 0 {
		t.Fatalf("Expected orchestration ID to be set, got %d", orchestrationID)
	}

	// phase level history records
	phaseHistories := fetchPhaseHistory(t, env, orchestrationID, "single_group_phase")
	if len(phaseHistories) != 2 {
		t.Fatalf("Expected 2 phase history records, got %d", len(phaseHistories))
	}
	assertScreenTestEvent(t, phaseHistories[0], st_history.EventTypeRunning, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)
	assertScreenTestEvent(t, phaseHistories[1], st_history.EventTypeCanceled, st_history.EntityTypePhase, "", "", &orchestrationID, phaseName)

	// group level history records
	records, err := st_history.GetHistoryByHostnames(ctx, env.Pool, []string{"canceled_node01", "canceled_node02"})
	if err != nil {
		t.Fatalf("Failed to query history: %v", err)
	}

	if len(records) != 4 {
		t.Fatalf("Expected 4 records, got %d", len(records))
	}

	hostHistories := make(map[string][]*st_history.ScreenTestHistory, 0)
	for _, record := range records {
		if _, ok := hostHistories[*record.Hostname]; !ok {
			hostHistories[*record.Hostname] = make([]*st_history.ScreenTestHistory, 0)
		}
		hostHistories[*record.Hostname] = append(hostHistories[*record.Hostname], record)
	}

	for hostname, histories := range hostHistories {
		if len(histories) != 2 {
			t.Errorf("Expected 2 histories for hostname %s, got %d", hostname, len(histories))
		}
		assertScreenTestEvent(t, histories[0], st_history.EventTypeUnknown, st_history.EntityTypeGroup, "", "", nil, phaseName)
		assertScreenTestEvent(t, histories[1], st_history.EventTypeRunning, st_history.EntityTypeGroup, "", "", nil, phaseName)
	}
}

// queryTrackerState polls the MRST workflow for its tracker state until the query
// succeeds or screentestPollTimeout elapses. All QueryWorkflow errors are retried
func queryTrackerState(t *testing.T, env *TestEnvironment, workflowID string) *screentest.TrackerStateQuery {
	t.Helper()

	var result screentest.TrackerStateQuery
	pollUntil(t, "timed out querying tracker state", func() bool {
		queryResp, err := env.TemporalService.GetClient().QueryWorkflow(context.Background(), workflowID, "", "tracker_state")
		if err != nil {
			t.Logf("queryTrackerState: retrying after error: %v", err)
			return false
		}
		if decodeErr := queryResp.Get(&result); decodeErr != nil {
			t.Fatalf("Failed to decode tracker state: %v", decodeErr)
		}
		return true
	})
	return &result
}

// VersionMarkerCounts holds counts of version markers found in test results
type VersionMarkerCounts struct {
	V1Count int
	V2Count int
}

// countVersionMarkers iterates over phase workflow results and counts occurrences of v1Marker and v2Marker in NonFatalErrors.
func countVersionMarkers(t *testing.T, env *TestEnvironment, finalState *screentest.TrackerStateQuery, v1Marker, v2Marker string) VersionMarkerCounts {
	t.Helper()
	var v1Count, v2Count int

	for phaseNum, phaseWorkflowID := range finalState.PhaseWorkflows {
		phaseQuery, err := env.TemporalService.GetClient().QueryWorkflow(context.Background(), phaseWorkflowID, "", "phase_result")
		if err != nil {
			t.Logf("Failed to query phase %s: %v", phaseNum, err)
			continue
		}

		var phaseResult screentest.PhaseResultQuery
		if err := phaseQuery.Get(&phaseResult); err != nil {
			t.Logf("Failed to decode phase %s: %v", phaseNum, err)
			continue
		}

		for _, result := range phaseResult.Results {
			if result.ValidatorResult == nil {
				continue
			}
			for _, e := range result.ValidatorResult.NonFatalErrors {
				if strings.Contains(e, v1Marker) {
					v1Count++
				} else if strings.Contains(e, v2Marker) {
					v2Count++
				}
			}
		}
	}
	return VersionMarkerCounts{V1Count: v1Count, V2Count: v2Count}
}

// assertOnlyVersionUsed verifies that only the expected version markers were found in test results
func assertOnlyVersionUsed(t *testing.T, counts VersionMarkerCounts, expectedVersion int) {
	t.Helper()
	var expectedCount, otherCount int
	var otherVersion int
	if expectedVersion == 1 {
		expectedCount, otherCount = counts.V1Count, counts.V2Count
		otherVersion = 2
	} else {
		expectedCount, otherCount = counts.V2Count, counts.V1Count
		otherVersion = 1
	}

	if expectedCount == 0 {
		t.Errorf("Expected to find version %d markers, but found none", expectedVersion)
	}
	if otherCount > 0 {
		t.Errorf("FAILURE: Found %d version %d markers - script version pinning failed! Expected all workflows to use version %d.", otherCount, otherVersion, expectedVersion)
	}
	if expectedCount > 0 && otherCount == 0 {
		t.Logf("SUCCESS: All script workflows used version %d (found %d v%d markers, %d v%d markers)", expectedVersion, expectedCount, expectedVersion, otherCount, otherVersion)
	}
}

func fetchOrchestrationHistory(t *testing.T, env *TestEnvironment, workflowID string) []*st_history.ScreenTestHistory {
	t.Helper()

	var events []*st_history.ScreenTestHistory

	if workflowID == "" {
		return events
	}

	sql := `
	select
		orchestration_id, workflow_id, run_id, created_at, occurred_at, entity_type, event_type
	from
		screentest_history
	where
		workflow_id = $1 and entity_type = $2
	order by
		occurred_at asc
	`
	orchestration_rows, err := env.Pool.Query(context.Background(), sql, workflowID, st_history.EntityTypeOrchestration)
	if err != nil {
		t.Fatalf("Failed to query history: %v", err)
	}
	defer orchestration_rows.Close()
	for orchestration_rows.Next() {
		var record st_history.ScreenTestHistory
		err = orchestration_rows.Scan(&record.OrchestrationID, &record.WorkflowID, &record.RunID, &record.CreatedAt, &record.OccurredAt, &record.EntityType, &record.EventType)
		if err != nil {
			t.Fatalf("Failed to scan history: %v", err)
		}
		events = append(events, &record)
	}

	return events
}

func fetchPhaseHistory(t *testing.T, env *TestEnvironment, orchestrationId int64, phaseName string) []*st_history.ScreenTestHistory {
	t.Helper()

	var events []*st_history.ScreenTestHistory

	if orchestrationId == 0 || phaseName == "" {
		return events
	}

	sql := `
	select
		orchestration_id, workflow_id, run_id, phase_name, created_at, occurred_at, entity_type, event_type
	from
		screentest_history
	where
		orchestration_id = $1 and phase_name = $2 and entity_type = $3
	order by
		occurred_at asc
	`
	phase_rows, err := env.Pool.Query(context.Background(), sql, orchestrationId, phaseName, st_history.EntityTypePhase)
	if err != nil {
		t.Fatalf("Failed to query history: %v", err)
	}
	defer phase_rows.Close()
	for phase_rows.Next() {
		var record st_history.ScreenTestHistory
		err = phase_rows.Scan(&record.OrchestrationID, &record.WorkflowID, &record.RunID, &record.PhaseName, &record.CreatedAt, &record.OccurredAt, &record.EntityType, &record.EventType)
		if err != nil {
			t.Fatalf("Failed to scan history: %v", err)
		}
		events = append(events, &record)
	}

	return events
}

func assertScreenTestEvent(t *testing.T, event *st_history.ScreenTestHistory,
	expectedEventType st_history.EventType, expectedEntityType st_history.EntityType,
	workflowID, runID string, orchestrationID *int64, phaseName string,
) {
	t.Helper()

	if expectedEventType != "" && event.EventType != expectedEventType {
		t.Errorf("Expected event type %s, got %s", expectedEventType, event.EventType)
	}

	if expectedEntityType != "" && event.EntityType != expectedEntityType {
		t.Errorf("Expected entity type %s, got %s", expectedEntityType, event.EntityType)
	}

	if workflowID != "" && event.WorkflowID != workflowID {
		t.Errorf("Expected workflow ID %s, got %s", workflowID, event.WorkflowID)
	}

	if runID != "" && event.RunID != runID {
		t.Errorf("Expected run ID %s, got %s", runID, event.RunID)
	}

	if orchestrationID != nil && event.OrchestrationID != *orchestrationID {
		t.Errorf("Expected orchestration ID %d, got %d", *orchestrationID, event.OrchestrationID)
	}

	if phaseName != "" && *event.PhaseName != phaseName {
		t.Errorf("Expected phase name %s, got %s", phaseName, *event.PhaseName)
	}
}

// TestGetTags tests the GET /screen-test/tags endpoint
// This endpoint is used to get a list of tags for auto-completion.
// It supports prefix-based searching.
func TestGetScreenTestTags(t *testing.T) {
	type testCase struct {
		name           string
		tagSet         []string
		prefix         string
		requestLimit   int
		expectedResult []string
	}

	tests := []testCase{
		{
			name:           "simple prefix search",
			tagSet:         []string{"foo", "bar", "baz", "fizz"},
			prefix:         "f",
			expectedResult: []string{"fizz", "foo"},
		},
		{
			name:           "case insensitive prefix search",
			tagSet:         []string{"foo", "bar", "baz", "Fizz"},
			prefix:         "F",
			expectedResult: []string{"Fizz", "foo"},
		},
		{
			name:           "no prefix",
			tagSet:         []string{"foo", "bar", "baz", "fizz"},
			prefix:         "",
			expectedResult: []string{"bar", "baz", "fizz", "foo"},
		},
		{
			name:           "request limit",
			tagSet:         []string{"foo", "bar", "baz", "fizz"},
			prefix:         "f",
			requestLimit:   1,
			expectedResult: []string{"fizz"},
		},
		{
			name:           "no tags",
			tagSet:         []string{},
			prefix:         "f",
			expectedResult: []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := setupScreenTestEnvExtended(t, map[string]string{}, "")
			db := env.Pool
			ctx := t.Context()

			// Insert the tags into the database
			if len(tt.tagSet) > 0 {
				insertQry := `INSERT INTO screentest_tags (tenant_uuid, value) SELECT $1, unnest($2::text[]) ON CONFLICT (tenant_uuid, value) DO NOTHING`
				_, err := db.Exec(ctx, insertQry, tenant.DefaultTenantUUID, tt.tagSet)
				if err != nil {
					t.Fatalf("failed to insert tags: %v", err)
				}
				// GetTags only returns tags that appear in at least one run; create a minimal run and link tags to it
				runID := "tags-test-run-" + tt.name
				_, err = db.Exec(ctx, `
					INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
					VALUES ($1, 'tags-test-wf', $2, 'test.star', 'main', '{}'::jsonb, 1)
					ON CONFLICT (tenant_uuid, run_id) DO NOTHING`, tenant.DefaultTenantUUID, runID)
				if err != nil {
					t.Fatalf("failed to insert test run: %v", err)
				}
				for _, tagValue := range tt.tagSet {
					_, err = db.Exec(ctx, `
						INSERT INTO screentest_run_tag (tenant_uuid, run_id, tag_id)
						SELECT tenant_uuid, $1, id FROM screentest_tags WHERE value = $2
						ON CONFLICT (tenant_uuid, run_id, tag_id) DO NOTHING`, runID, tagValue)
					if err != nil {
						t.Fatalf("failed to link tag %q to run: %v", tagValue, err)
					}
				}
			}

			// API uses query param "search", not "prefix"
			url := env.ServerURL + "/screen-test/tags?search=" + tt.prefix
			if tt.requestLimit > 0 {
				url += fmt.Sprintf("&limit=%d", tt.requestLimit)
			}
			resp, err := http.Get(url)
			if err != nil {
				t.Fatalf("failed to get tags: %v", err)
			}
			defer resp.Body.Close()

			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("failed to read response body: %v", err)
			}

			var result struct {
				Tags []string `json:"tags"`
			}
			err = json.Unmarshal(body, &result)
			if err != nil {
				t.Fatalf("failed to unmarshal response body: %v", err)
			}

			expected := tt.expectedResult
			got := result.Tags
			if tt.prefix == "" {
				// No search filter: API order is by recency then value; compare as sets (sort both)
				expected = slices.Clone(expected)
				got = slices.Clone(got)
				slices.Sort(expected)
				slices.Sort(got)
			}
			if !slices.Equal(got, expected) {
				t.Errorf("expected %v, got %v", tt.expectedResult, result.Tags)
			}
		})
	}
}

func TestScreenTest_GetStatus(t *testing.T) {
	t.Parallel()

	testScript := `
def test1(node_group):
	"""
	Performs a screen test on the specified node group.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the test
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

test1_wf = register_workflow(test1)
screentest.validator(test1_wf)
`

	testScript2 := `
def fetch_status(node, script_name, workflow_name, tags, phase_name = ""):
	"""
	Fetch the status of the screen test for the specified node.

	Args:
		node: string, The hostname of the node to fetch the status for.
		script_name: string, The name of the script to fetch the status for.
		workflow_name: string, The name of the workflow to fetch the status for.
		tags: list[string], The tags to filter the screen test status for.

	Kwargs:
		phase_name: string, Optional logical phase_name name to select.

	Returns:
		dict: containing the status of the screen test
	"""
	if phase_name:
		return screentest.get_status(script_name, workflow_name, [node], tags = tags, phase_name = phase_name)
	if tags:
		return screentest.get_status(script_name, workflow_name, [node], tags = tags)

	return screentest.get_status(script_name, workflow_name, [node])

register_workflow(fetch_status)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"test.star":              testScript,
		"fetch_test_status.star": testScript2,
	}, ``)

	ctx := context.Background()

	// get_status() resolves hostname → datacenter_node_id via node registry and matches
	// events strictly by datacenter_node_id, so the node must also exist in datacenter_nodes.
	_, err := env.Pool.Exec(ctx, `
			INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, ip, version, tags, sync_status, last_synced_at)
			VALUES
				('test-cluster-fetch_test_status_node01', 'test-cluster', 'fetch_test_status_node01', '10.0.0.1', 0, '{}', 'current', now())
		`)
	if err != nil {
		t.Fatalf("Failed to insert datacenter_nodes: %v", err)
	}

	// Run the screen test workflow. The datacenter_nodes row above doubles as the
	// registry entry that explicit-node selection resolves through, so no extra
	// registry seeding is needed (and none should be added: get_status matches
	// strictly on the datacenter_node_id inserted above).
	phaseName := "single_group_phase"
	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: []string{"fetch_test_status_node01"}},
		EntrypointName: "screen_test_test1",
		ScriptName:     "test.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{
				PhaseName:     phaseName,
				PhaseType:     "single", // This creates one large group with all nodes
				PhaseSettings: map[string]any{},
			},
		},
		Tags: []string{"test-tag"},
	}
	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	err = workflowRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}
	// Shared entrypoints and source tags must not mix different suites' attempts.
	for _, suite := range []string{"smoke", "full"} {
		suiteOptions := options
		suiteOptions.FixedPhaseConfigs = slices.Clone(options.FixedPhaseConfigs)
		suiteOptions.FixedPhaseConfigs[0].PhaseName = suite
		suiteRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, suiteOptions)
		if err := suiteRun.Get(env.Context(), nil); err != nil {
			t.Fatalf("run suite %s: %v", suite, err)
		}
	}

	for testName, tc := range map[string]struct {
		node         string
		scriptName   string
		workflowName string
		tags         []string
		phaseName    string
		expectResult bool
		expectRuns   int
	}{
		"without_tags": {
			node:         "fetch_test_status_node01",
			scriptName:   "test.star",
			workflowName: "test1",
			tags:         []string{},
			expectResult: true,
			expectRuns:   3,
		},
		"with_tags": {
			node:         "fetch_test_status_node01",
			scriptName:   "test.star",
			workflowName: "test1",
			tags:         []string{"test-tag"},
			expectResult: true,
			expectRuns:   3,
		},
		"with_non_matching_tags": {
			node:         "fetch_test_status_node01",
			scriptName:   "test.star",
			workflowName: "test1",
			tags:         []string{"non-matching-tag"},
			expectResult: false,
		},
		"phase_name_with_any_matching_source": {
			node: "fetch_test_status_node01", scriptName: "test.star", workflowName: "test1",
			tags: []string{"test-tag", "missing-source"}, phaseName: "smoke", expectResult: true, expectRuns: 1,
		},
		"other_phase_name_same_entrypoint": {
			node: "fetch_test_status_node01", scriptName: "test.star", workflowName: "test1",
			tags: []string{"test-tag"}, phaseName: "full", expectResult: true, expectRuns: 1,
		},
		"phase_name_without_source_filter": {
			node: "fetch_test_status_node01", scriptName: "test.star", workflowName: "test1",
			phaseName: "smoke", expectResult: true, expectRuns: 1,
		},
		"phase_name_does_not_replace_source_filter": {
			node: "fetch_test_status_node01", scriptName: "test.star", workflowName: "test1",
			tags: []string{"missing-source"}, phaseName: "smoke",
		},
		"unknown_phase_name": {
			node: "fetch_test_status_node01", scriptName: "test.star", workflowName: "test1",
			tags: []string{"test-tag"}, phaseName: "unknown",
		},
	} {
		t.Run(testName, func(t *testing.T) {
			workflow2Run := env.RunWorkflow("fetch_test_status.star", "fetch_status", map[string]any{
				"node":          tc.node,
				"script_name":   tc.scriptName,
				"workflow_name": tc.workflowName,
				"tags":          tc.tags,
				"phase_name":    tc.phaseName,
			})
			if err := workflow2Run.Get(ctx, nil); err != nil {
				t.Fatalf("failed to get workflow result: %v", err)
			}
			var result map[string]*screentest.ScreenTestStatus
			if err := env.QueryWorkflow(workflow2Run.GetID(), workflow2Run.GetRunID(), "fetch_status", &result); err != nil {
				t.Fatalf("failed to query workflow: %v", err)
			}

			if tc.expectResult {
				if len(result) != 1 || result["fetch_test_status_node01"].EventType != "PASSED" {
					t.Fatalf("expected result to be [\"fetch_test_status_node01\": {\"event_type\": \"PASSED\"}], got %v", result)
				}
				if got := result["fetch_test_status_node01"].NumberOfRuns; got != tc.expectRuns {
					t.Errorf("number of runs = %d, want %d", got, tc.expectRuns)
				}
			} else {
				if len(result) != 0 {
					t.Fatalf("expected result to be empty, got %v", result)
				}
			}
		})
	}
}

func TestScreenTest_CanLaunchFn(t *testing.T) {
	t.Parallel()

	testScript := `
def test1(node_group):
	"""
	Performs a screen test on the specified node group.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the test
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

def test1_can_launch(hostnames):
	"""
	Checks if the test1 screen test can be launched.

	Args:
		hostnames: list[string], The list of hostnames to check if the screen test can be launched for.

	Returns:
		list: The list of hostnames that the screen test can be launched on.
	"""
	return ["node02"]

test1_wf = register_workflow(test1)
screentest.validator(test1_wf, can_launch = test1_can_launch)
`

	pipelineScript := `
def pipeline():
	"""
	A basic screen test pipeline.

	Returns:
		list: The list of hostnames that the screen test can be launched on.
	"""
	test = screentest.get_validator("tests.star", "test1")
	return test.can_launch(["node01", "node02"])

pipeline_wf = register_workflow(pipeline)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"tests.star":    testScript,
		"pipeline.star": pipelineScript,
	}, ``)
	ctx := context.Background()

	wfRun := env.RunWorkflow("pipeline.star", "pipeline", map[string]any{})
	if err := wfRun.Get(ctx, nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var result []interface{}
	if err := env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "pipeline", &result); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	if len(result) != 1 || result[0].(string) != "node02" {
		t.Fatalf("expected result to be [\"node02\"], got %v", result)
	}
}

func TestScreenTest_MissingCanLaunchFn(t *testing.T) {
	t.Parallel()

	testScript := `
def test1(node_group):
	"""
	Performs a screen test on the specified node group.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the test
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

test1_wf = register_workflow(test1)
screentest.validator(test1_wf)
`

	pipelineScript := `
def pipeline():
	"""
	A basic screen test pipeline.

	Returns:
		list: The list of hostnames that the screen test can be launched on.
	"""
	test = screentest.get_validator("tests.star", "test1")
	return test.can_launch(["node01", "node02"])

pipeline_wf = register_workflow(pipeline)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"tests.star":    testScript,
		"pipeline.star": pipelineScript,
	}, ``)
	ctx := context.Background()

	wfRun := env.RunWorkflow("pipeline.star", "pipeline", map[string]any{})
	if err := wfRun.Get(ctx, nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var result []interface{}
	if err := env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "pipeline", &result); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	if len(result) != 2 || result[0].(string) != "node01" || result[1].(string) != "node02" {
		t.Fatalf("expected result to be [\"node01\", \"node02\"], got %v", result)
	}
}

func TestScreenTest_InvalidCanLaunchFn(t *testing.T) {
	t.Parallel()

	testScript := `
def test1(node_group):
	"""
	Performs a screen test on the specified node group.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the test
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

def test1_can_launch(hostnames):
	"""
	Checks if the test1 screen test can be launched.

	Args:
		hostnames: list[string], The list of hostnames to check if the screen test can be launched for.

	Returns:
		dict: containing the result of the test
	"""
	return {"host1": "true"}

test1_wf = register_workflow(test1)
screentest.validator(test1_wf, can_launch = test1_can_launch)
`

	pipelineScript := `
def pipeline():
	"""
	A basic screen test pipeline.

	Returns:
		list: The list of hostnames that the screen test can be launched on.
	"""
	test = screentest.get_validator("tests.star", "test1")
	return test.can_launch(["node01", "node02"])

pipeline_wf = register_workflow(pipeline)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"tests.star":    testScript,
		"pipeline.star": pipelineScript,
	}, ``)
	ctx := context.Background()

	wfRun := env.RunWorkflow("pipeline.star", "pipeline", map[string]any{})
	if err := wfRun.Get(ctx, nil); err == nil {
		t.Fatalf("expected workflow to return an error, got nil")
	}
}

// TestScreenTest_ScriptVersionPinning_ExplicitScriptID verifies that when a ScriptID
// is explicitly provided in ScreenTestOptions, that specific version is used for all
// script workflows. Registers two script versions upfront, pins to the first, and
// validates all validator results used the pinned version.
func TestScreenTest_ScriptVersionPinning_ExplicitScriptID(t *testing.T) {
	t.Parallel()

	scriptV1 := `
def validate_group(node_group):
	"""
	Validate a group of nodes - Version 1.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""

	# This version returns a specific non-fatal error to identify it
	return {
		"result": True,
		"failure_reason": "",
		"failed_test": "",
		"repro_cmd": "",
		"log_path": "/tmp/v1.log",
		"known_bad_nodes": {},
		"non_fatal_errors": ["version-1-marker"],
	}

validator = register_workflow(validate_group)
screentest.validator(validator)
`

	scriptV2 := `
def validate_group(node_group):
	"""
	Validate a group of nodes - Version 2.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""

	# This version returns a specific non-fatal error to identify it
	return {
		"result": True,
		"failure_reason": "",
		"failed_test": "",
		"repro_cmd": "",
		"log_path": "/tmp/v2.log",
		"known_bad_nodes": {},
		"non_fatal_errors": ["version-2-marker"],
	}

validator = register_workflow(validate_group)
screentest.validator(validator)
`

	env := setupScreenTestEnvExtended(t, map[string]string{}, `max_parallel_tests = 1`)

	// Register v1 first, then get its ID before adding v2 (GetScript returns latest, so we must get ID before v2 exists)
	if err := env.AddScript("explicit_pin.star", scriptV1); err != nil {
		t.Fatalf("Failed to add script v1: %v", err)
	}
	scriptV1Obj, err := env.GetScript("explicit_pin.star")
	if err != nil {
		t.Fatalf("Failed to get script v1: %v", err)
	}
	scriptV1ID := scriptV1Obj.ID
	t.Logf("Pinned to script v1 ID: %s", scriptV1ID)

	if err = env.AddScript("explicit_pin.star", scriptV2); err != nil {
		t.Fatalf("Failed to add script v2: %v", err)
	}

	nodes := make([]string, 2)
	for i := 0; i < 2; i++ {
		nodes[i] = fmt.Sprintf("explicit-node%02d", i+1)
	}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 1,
		SieveConfig:      &screentest.SieveConfig{SieveEnabled: false, MinimumGroupSize: 1},
		EntrypointName:   "screen_test_validate_group",
		ScriptName:       "explicit_pin.star",
		ScriptID:         &scriptV1ID,
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{PhaseName: "single_phase", PhaseType: "single", PhaseSettings: map[string]any{}},
		},
	}

	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	if err := workflowRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("Explicit script ID workflow failed: %v", err)
	}

	finalState := queryTrackerState(t, env, workflowRun.GetID())
	counts := countVersionMarkers(t, env, finalState, "version-1-marker", "version-2-marker")
	assertOnlyVersionUsed(t, counts, 1)
}

// TestScreenTest_ScriptVersionPinning_MultiplePhases validates that script pinning
// works correctly across multiple phases. Registers two script versions upfront,
// pins to the first, and verifies all phases use the pinned version.
func TestScreenTest_ScriptVersionPinning_MultiplePhases(t *testing.T) {
	t.Parallel()

	scriptV1 := `
def validate_sequence(node_group):
	"""
	Validate a group of nodes - Version 1.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""

	return {
		"result": True,
		"failure_reason": "",
		"failed_test": "",
		"repro_cmd": "",
		"log_path": "/tmp/phase.log",
		"known_bad_nodes": {},
		"non_fatal_errors": ["phase-v1-marker"],
	}

validator = register_workflow(validate_sequence)
screentest.validator(validator)
`

	scriptV2 := `
def validate_sequence(node_group):
	"""
	Validate a group of nodes - Version 2.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""

	return {
		"result": True,
		"failure_reason": "",
		"failed_test": "",
		"repro_cmd": "",
		"log_path": "/tmp/phase.log",
		"known_bad_nodes": {},
		"non_fatal_errors": ["phase-v2-marker"],
	}

validator = register_workflow(validate_sequence)
screentest.validator(validator)
`

	env := setupScreenTestEnvExtended(t, map[string]string{}, `max_parallel_tests = 2`)

	// Register both script versions upfront (v1 first, then v2)
	if err := env.AddScript("multi_phase_pin.star", scriptV1); err != nil {
		t.Fatalf("Failed to add script v1: %v", err)
	}
	if err := env.AddScript("multi_phase_pin.star", scriptV2); err != nil {
		t.Fatalf("Failed to add script v2: %v", err)
	}

	// Get v1's ID (first version by created_at)
	var scriptV1ID uuid.UUID
	err := env.Pool.QueryRow(context.Background(), `
		SELECT id FROM scripts WHERE name = $1 AND archived_at IS NULL ORDER BY created_at ASC LIMIT 1
	`, "multi_phase_pin.star").Scan(&scriptV1ID)
	if err != nil {
		t.Fatalf("Failed to get script v1 ID: %v", err)
	}
	t.Logf("Pinned to script v1 ID: %s", scriptV1ID)

	nodes := make([]string, 6)
	for i := 0; i < 6; i++ {
		nodes[i] = fmt.Sprintf("multi-node%02d", i+1)
	}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 2,
		SieveConfig:      &screentest.SieveConfig{SieveEnabled: false, MinimumGroupSize: 1},
		EntrypointName:   "screen_test_validate_sequence",
		ScriptName:       "multi_phase_pin.star",
		ScriptID:         &scriptV1ID,
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{PhaseName: "phase_a", PhaseType: "individual", PhaseSettings: map[string]any{}},
			{PhaseName: "phase_b", PhaseType: "single", PhaseSettings: map[string]any{}},
			{PhaseName: "phase_c", PhaseType: "individual", PhaseSettings: map[string]any{}},
		},
	}

	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	if err := workflowRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("Multi-phase pinning workflow failed: %v", err)
	}

	finalState := queryTrackerState(t, env, workflowRun.GetID())
	counts := countVersionMarkers(t, env, finalState, "phase-v1-marker", "phase-v2-marker")
	assertOnlyVersionUsed(t, counts, 1)
	if len(finalState.PhaseWorkflows) != 3 {
		t.Errorf("Expected 3 phases to be tracked, got %d", len(finalState.PhaseWorkflows))
	}
}

// TestScreenTest_ScriptVersionPinning_FetchesLatestScriptVersionByDefault validates the
// default behavior when no ScriptID is provided. The orchestrator should fetch and pin
// to the latest version when it starts, and all phases should use that pinned version
// even if a newer version is registered mid-run.
func TestScreenTest_ScriptVersionPinning_FetchesLatestScriptVersionByDefault(t *testing.T) {
	t.Parallel()

	scriptV1 := `
def validate_default(node_group):
	"""
	Validate a group of nodes - Version 1.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""
	return {
		"result": True,
		"failure_reason": "",
		"failed_test": "",
		"repro_cmd": "",
		"log_path": "/tmp/v1.log",
		"known_bad_nodes": {},
		"non_fatal_errors": ["default-v1"],
	}

validator = register_workflow(validate_default)
screentest.validator(validator)
`

	scriptV2 := `
def validate_default(node_group):
	"""
	Validate a group of nodes - Version 2.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""
	return {
		"result": True,
		"failure_reason": "",
		"failed_test": "",
		"repro_cmd": "",
		"log_path": "/tmp/v2.log",
		"known_bad_nodes": {},
		"non_fatal_errors": ["default-v2"],
	}

validator = register_workflow(validate_default)
screentest.validator(validator)
`

	env := setupScreenTestEnvExtended(t, map[string]string{}, `max_parallel_tests = 1`)

	// Register both script versions upfront (v1 first, then v2)
	if err := env.AddScript("default_script.star", scriptV1); err != nil {
		t.Fatalf("Failed to add script v1: %v", err)
	}
	if err := env.AddScript("default_script.star", scriptV2); err != nil {
		t.Fatalf("Failed to add script v2: %v", err)
	}
	t.Logf("Registered both v1 and v2 upfront - v2 is now the latest version")

	nodes := make([]string, 2)
	for i := 0; i < 2; i++ {
		nodes[i] = fmt.Sprintf("default-node%02d", i+1)
	}
	SeedRegistryNodes(t, env, nodes...)

	// DO NOT provide ScriptID - let orchestrator auto-pin to latest (v2)
	options := screentest.ScreenTestOptions{
		NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		MaxParallelTests: 1,
		SieveConfig:      &screentest.SieveConfig{SieveEnabled: false, MinimumGroupSize: 1},
		EntrypointName:   "screen_test_validate_default",
		ScriptName:       "default_script.star",
		// ScriptID: nil,  // Explicitly NOT set - orchestrator will auto-pin to latest
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{PhaseName: "phase_one", PhaseType: "single", PhaseSettings: map[string]any{}},
			{PhaseName: "phase_two", PhaseType: "single", PhaseSettings: map[string]any{}},
		},
	}

	workflowRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)

	if err := workflowRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("Script version pinning workflow failed: %v", err)
	}

	// Query final state and count markers
	finalState := queryTrackerState(t, env, workflowRun.GetID())
	counts := countVersionMarkers(t, env, finalState, "default-v1", "default-v2")

	// Assert only v2 was used (auto-pinned to latest correctly)
	assertOnlyVersionUsed(t, counts, 2)
}

func TestScreenTest_StartScreenTest(t *testing.T) {
	t.Parallel()

	validatorScript := `
def validate_group(node_group):
	"""
	Validate a group of nodes.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""
	print("Validating group: %s with %d nodes" % (node_group.id, len(node_group.nodes)))
	# Sleep a bit to simulate work
	sleep("100ms")
	# Always pass for basic test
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

	pipelineScript := `
def pipeline(node_id):
	"""
	A pipeline that starts a screen test workflow using screentest.start_screen_test().

	Args:
		node_id: string, The ID of the node to start the screen test on.

	Returns:
		dict: containing the result of the pipeline
	"""
	result = {
		"workflow_id": "",
		"run_id": "",
		"hostname": node_id,
		"initially_locked": False,
		"locked_details": [],
		"is_currently_locked": False,
	}

	lock_status = screentest.get_node_lock_status([node_id])
	node_lock_status = lock_status[node_id]
	result["initially_locked"] = node_lock_status.is_locked

	# Configure node selection
	node_selection = screentest.node_selection_config(
		explicit_nodes = ["node01", "node02", "node03", "node04"],
	)

	# Start the screen test workflow
	workflow_id, run_id = screentest.start_screen_test(
		"validator.star",  # script_name
		"validate_group",  # workflow_name
		node_selection,
		max_parallel_tests = 2,
		sieve_config = screentest.sieve_config(
			sieve_enabled = True,
			minimum_group_size = 2,
		),
		tags = ["integration-test"],  # Tags are required
		run_async = True,
	)

	print("Screen test started successfully!")
	print("Workflow ID: %s" % workflow_id)
	print("Run ID: %s" % run_id)
	result["workflow_id"] = workflow_id
	result["run_id"] = run_id

	# query the lock status until the screen test has taken and released the lock
	for i in range(300):
		lock_status = screentest.get_node_lock_status([node_id])
		node_lock_status = lock_status[node_id]
		if node_lock_status.is_locked:
			if not result["locked_details"] or result["locked_details"][-1]["run_id"] != node_lock_status.run_id:
				result["locked_details"].append({
					"workflow_id": node_lock_status.workflow_id,
					"run_id": node_lock_status.run_id,
				})
		
		result["is_currently_locked"] = node_lock_status.is_locked

		if result["locked_details"] and not node_lock_status.is_locked:
			# let's assume the screen test workflow is done and the lock is released
			break
		
		# sleep for 30ms to allow the screen test workflow to run
		sleep("30ms")

	return result

pipeline_wf = register_workflow(pipeline)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"validator.star": validatorScript,
		"pipeline.star":  pipelineScript,
	}, `max_parallel_tests = 2
validation_timeout = "10s"`)

	ctx := context.Background()

	SeedRegistryNodes(t, env, "node01", "node02", "node03", "node04")

	// Run the pipeline workflow that calls start_screen_test
	wfRun := env.RunWorkflow("pipeline.star", "pipeline", map[string]any{"node_id": "node01"})
	if err := wfRun.Get(ctx, nil); err != nil {
		t.Fatalf("Pipeline workflow failed: %v", err)
	}

	// Get the workflow_id and run_id from the pipeline result
	var result map[string]interface{}
	if err := env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "pipeline", &result); err != nil {
		t.Fatalf("Failed to query pipeline workflow: %v", err)
	}

	workflowID, ok := result["workflow_id"].(string)
	if !ok {
		t.Fatalf("Expected workflow_id to be string, got %T", result["workflow_id"])
	}

	runID, ok := result["run_id"].(string)
	if !ok {
		t.Fatalf("Expected run_id to be string, got %T", result["run_id"])
	}

	if workflowID == "" {
		t.Fatalf("Expected workflow_id to be non-empty")
	}

	if runID == "" {
		t.Fatalf("Expected run_id to be non-empty")
	}

	initiallyLocked, ok := result["initially_locked"].(bool)
	if !ok {
		t.Fatalf("Expected initially_locked to be bool, got %T", result["initially_locked"])
	}

	if initiallyLocked != false {
		t.Fatalf("Expected node01 to be initially unlocked, got %v", initiallyLocked)
	}

	isCurrentlyLocked, ok := result["is_currently_locked"].(bool)
	if !ok {
		t.Fatalf("Expected is_currently_locked to be bool, got %T", result["is_currently_locked"])
	}

	if isCurrentlyLocked != false {
		t.Fatalf("Expected node01 to be currently unlocked, got %v", isCurrentlyLocked)
	}

	lockedDetails, ok := result["locked_details"].([]any)
	if !ok {
		t.Fatalf("Expected locked_details to be []any, got %T", result["locked_details"])
	}

	if len(lockedDetails) == 0 {
		t.Fatalf("Expected non-empty locked details, got %d", len(lockedDetails))
	}
	detail, ok := lockedDetails[0].(map[string]any)
	if !ok {
		t.Fatalf("Expected locked_details[0] to be map[string]any, got %T", lockedDetails[0])
	}
	if workflowID != detail["workflow_id"].(string) {
		t.Fatalf("Expected workflow_id to be %s, got %s", workflowID, detail["workflow_id"])
	}
	if runID != detail["run_id"].(string) {
		t.Fatalf("Expected run_id to be %s, got %s", runID, detail["run_id"])
	}

	t.Logf("Screen test workflow started: workflow_id=%s, run_id=%s", workflowID, runID)

	// Wait for the screen test workflow to complete
	// Get the workflow execution from Temporal
	client := env.TemporalService.GetClient()
	screenTestWfRun := client.GetWorkflow(ctx, workflowID, runID)

	err := screenTestWfRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Screen test workflow failed: %v", err)
	}

	// Query final state to verify the workflow completed successfully
	finalState := queryTrackerState(t, env, workflowID)

	// Verify converged groups
	if len(finalState.Converged) == 0 {
		t.Fatalf("Expected converged groups at completion, got %+v", finalState)
	}

	// All nodes should have passed
	for node, nodeResult := range finalState.NodeResults {
		if nodeResult.PermanentFailureReason != "" {
			t.Errorf("Node %s permanently failed: %s", node, nodeResult.PermanentFailureReason)
		}
	}

	t.Logf("Screen test workflow completed successfully with %d converged groups", len(finalState.Converged))
}

func TestScreenTest_StartScreenTest_RejectNoNodeSelection(t *testing.T) {
	t.Parallel()

	validatorScript := `
def validate_group(node_group):
	"""
	Validate a group of nodes.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
		dict: containing the result of the validation
	"""
	print("Validating group: %s with %d nodes" % (node_group.id, len(node_group.nodes)))
	# Sleep a bit to simulate work
	sleep("100ms")
	# Always pass for basic test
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

	testScript := `
def screen_test_workflow():
    """
    Test workflow that starts a screen test workflow using screentest.start_screen_test().
    """
    print("Starting screen test workflow")

    node_selection = screentest.node_selection_config(
        explicit_nodes = ["node01", "node02", "node03"],
		slurm_reservation = "reservation01", # eliminates node02
		hostname_regex = "^node01$", # eliminates node03, but node01 is locked so it should fail
    )

    # Start the screen test workflow
    # If this fails, the workflow will fail and can be handled by on_failure callback
    workflow_id, run_id, error = screentest.start_screen_test(
        "validator.star",
        "validate_group",
        node_selection,
        max_parallel_tests = 10,  # Allow up to 10 parallel test executions
        fixed_phase_configs = [],
        sieve_config = screentest.sieve_config(
            sieve_enabled = False,
        ),
        tags = ["test"],  # Tags are required
    )

    print("Screen test started successfully!")
    print("Workflow ID: %s" % workflow_id)
    print("Run ID: %s" % run_id)

# Register the workflow
screen_test_wf = register_workflow(screen_test_workflow)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"validator.star": validatorScript,
		"test.star":      testScript,
	}, `max_parallel_tests = 10`)

	ctx := context.Background()
	// Insert nodes into slurm_nodes table
	_, err := env.Pool.Exec(ctx, `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at, reason_changed_at)
		VALUES
			('test-cluster1', 'node01', ARRAY['IDLE'], '', false, now(), now()),
			('test-cluster1', 'node02', ARRAY['IDLE'], '', false, now(), now()),
			('test-cluster1', 'node03', ARRAY['IDLE'], '', false, now(), now());
	`)
	if err != nil {
		t.Fatalf("Failed to insert mock nodes: %v", err)
	}
	SeedRegistryNodes(t, env, "node01", "node02", "node03")

	// Insert reservations into slurm_reservations (required by slurm_nodes_reservations_reservation_fkey)
	_, err = env.Pool.Exec(ctx, `
		INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, flags, updated_at)
		VALUES
			('test-cluster1', 'reservation01', now(), now() + interval '1 day', '{}', now()),
			('test-cluster1', 'reservation02', now(), now() + interval '1 day', '{}', now());
	`)
	if err != nil {
		t.Fatalf("Failed to insert mock slurm_reservations: %v", err)
	}

	// Insert reservation into slurm_nodes_reservations table
	_, err = env.Pool.Exec(ctx, `
		INSERT INTO slurm_nodes_reservations (node_id, reservation_name, cluster_id)
		VALUES
			('node01', 'reservation01', 'test-cluster1'),
			('node02', 'reservation02', 'test-cluster1'),
			('node03', 'reservation01', 'test-cluster1');
	`)
	if err != nil {
		t.Fatalf("Failed to insert mock reservations: %v", err)
	}

	_, err = env.Pool.Exec(ctx, `INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests) VALUES ($1, 'wf-run01', 'run01', 'test', 'main', '{}'::jsonb, 1) ON CONFLICT (tenant_uuid, run_id) DO NOTHING`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("Failed to insert parent run for node lock: %v", err)
	}

	// Insert into screentest_node_locks
	_, err = env.Pool.Exec(ctx, `
		INSERT INTO screentest_node_locks (tenant_uuid, hostname, workflow_id, run_id)
		VALUES
			($1, 'node01', 'workflow01', 'run01');
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("Failed to insert mock node locks: %v", err)
	}

	// Run the screen test workflow
	workflowRun := env.RunWorkflow("test.star", "screen_test_workflow", map[string]any{})
	err = workflowRun.Get(ctx, nil)
	if err == nil {
		t.Fatalf("Expected screen test workflow to fail, got nil")
	}

	// Assert that the error message contains the expected text
	errMessage := err.Error()
	if !strings.Contains(errMessage, "some candidate nodes are locked") || !strings.Contains(errMessage, "Locked nodes: [node01]") {
		t.Fatalf("Expected error message to contain 'some candidate nodes are locked' and 'Locked nodes: [node01]', got %v", errMessage)
	}
	t.Logf("Screen test workflow failed: %v", err)
}

// TestScreenTest_StartScreenTest_CategorySelection verifies that category-based node selection
// fetches nodes from the noderegistry and runs the screen test against them.
func TestScreenTest_StartScreenTest_CategorySelection(t *testing.T) {
	t.Parallel()

	validatorScript := `
def validate_group(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    print("Validating group: %s with %d nodes" % (node_group.id, len(node_group.nodes)))
    sleep("50ms")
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

	testScript := `
def screen_test_workflow():
    print("Starting screen test workflow with category selection")

    node_selection = screentest.node_selection_config(
        categories = ["fact"],
    )

    workflow_id, run_id = screentest.start_screen_test(
        "validator.star",
        "validate_group",
        node_selection,
        max_parallel_tests = 10,
        fixed_phase_configs = [],
        sieve_config = screentest.sieve_config(sieve_enabled = False),
        tags = ["test"],
    )

    print("Screen test completed: workflow_id=%s run_id=%s" % (workflow_id, run_id))

screen_test_wf = register_workflow(screen_test_workflow)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"validator.star": validatorScript,
		"test.star":      testScript,
	}, `max_parallel_tests = 10
category_selection_enabled = true`)

	ctx := t.Context()

	// Insert nodes into datacenter_nodes with the target category
	_, err := env.Pool.Exec(ctx, `
		INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, ip, version, tags, categories, sync_status, last_synced_at)
		VALUES
			('node-cat-01', 'test-cluster', 'node-cat-01', '10.0.0.1', 0, '{}', ARRAY['fact'], 'current', now()),
			('node-cat-02', 'test-cluster', 'node-cat-02', '10.0.0.2', 0, '{}', ARRAY['fact'], 'current', now()),
			('node-cat-03', 'test-cluster', 'node-cat-03', '10.0.0.3', 0, '{}', ARRAY['login'], 'current', now());
	`)
	if err != nil {
		t.Fatalf("Failed to insert datacenter_nodes: %v", err)
	}

	workflowRun := env.RunWorkflow("test.star", "screen_test_workflow", map[string]any{})
	if err = workflowRun.Get(ctx, nil); err != nil {
		t.Fatalf("Expected screen test workflow to succeed, got: %v", err)
	}

	// Verify only the two fact-category nodes were tested (not node-cat-03 which has category 'login').
	// The history records use the screentest orchestration workflow ID, not the outer script workflow ID,
	// so we query all node-level history in this isolated test environment.
	rows, err := env.Pool.Query(ctx, `
		SELECT DISTINCT hostname FROM screentest_history
		WHERE hostname IS NOT NULL
		ORDER BY hostname
	`)
	if err != nil {
		t.Fatalf("Failed to query screentest_history: %v", err)
	}
	defer rows.Close()

	testedNodes := make(map[string]bool)
	for rows.Next() {
		var hostname string
		if err := rows.Scan(&hostname); err != nil {
			t.Fatalf("Failed to scan hostname: %v", err)
		}
		testedNodes[hostname] = true
	}

	for _, want := range []string{"node-cat-01", "node-cat-02"} {
		if !testedNodes[want] {
			t.Errorf("expected node %q to be tested, but it was not; got %v", want, testedNodes)
		}
	}
	if testedNodes["node-cat-03"] {
		t.Errorf("node-cat-03 (category 'login') should not have been tested, but it was")
	}
}

// TestScreenTest_SlurmReservationSelection_EndToEnd verifies that a run
// selected via slurm_reservation resolves through Slurm and completes. Node
// registry selection is the default now, so this is the coverage for the
// Slurm path; no registry rows are seeded on purpose.
func TestScreenTest_SlurmReservationSelection_EndToEnd(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """
    Validate a group of nodes, always passing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    sleep("50ms")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "resv_e2e.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	ctx := t.Context()
	_, err := env.Pool.Exec(ctx, `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at, reason_changed_at)
		VALUES
			('test-cluster', 'resv_e2e_node01', ARRAY['IDLE'], '', false, now(), now()),
			('test-cluster', 'resv_e2e_node02', ARRAY['IDLE'], '', false, now(), now()),
			('test-cluster', 'resv_e2e_node03', ARRAY['IDLE'], '', false, now(), now());
	`)
	if err != nil {
		t.Fatalf("insert slurm_nodes: %v", err)
	}
	_, err = env.Pool.Exec(ctx, `
		INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, flags, updated_at)
		VALUES ('test-cluster', 'resv_e2e', now(), now() + interval '1 day', '{}', now());
	`)
	if err != nil {
		t.Fatalf("insert slurm_reservations: %v", err)
	}
	// node03 is deliberately outside the reservation
	_, err = env.Pool.Exec(ctx, `
		INSERT INTO slurm_nodes_reservations (node_id, reservation_name, cluster_id)
		VALUES
			('resv_e2e_node01', 'resv_e2e', 'test-cluster'),
			('resv_e2e_node02', 'resv_e2e', 'test-cluster');
	`)
	if err != nil {
		t.Fatalf("insert slurm_nodes_reservations: %v", err)
	}

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{SlurmReservation: "resv_e2e"},
		EntrypointName: "screen_test_validate",
		ScriptName:     "resv_e2e.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	run := fetchScreenTestRun(t, env, wfRun.GetRunID())
	if run.Status != screentest.ScreenTestRunStatusCompleted {
		t.Errorf("status: got %v, want %v", run.Status, screentest.ScreenTestRunStatusCompleted)
	}
	if run.NodeCount == nil || *run.NodeCount != 2 {
		t.Errorf("node_count: got %v, want 2 (only the reserved nodes)", run.NodeCount)
	}
	if run.PassedNodeCount == nil || *run.PassedNodeCount != 2 {
		t.Errorf("passed_node_count: got %v, want 2", run.PassedNodeCount)
	}
}

// TestScreenTest_NodeStatesSelection_EndToEnd verifies that a run selected via
// node_states resolves through Slurm's state filter and completes, testing
// only the nodes in a matching state.
func TestScreenTest_NodeStatesSelection_EndToEnd(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """
    Validate a group of nodes, always passing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    sleep("50ms")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "states_e2e.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	// node03 is deliberately not IDLE
	_, err := env.Pool.Exec(t.Context(), `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at, reason_changed_at)
		VALUES
			('test-cluster', 'states_e2e_node01', ARRAY['IDLE'], '', false, now(), now()),
			('test-cluster', 'states_e2e_node02', ARRAY['IDLE'], '', false, now(), now()),
			('test-cluster', 'states_e2e_node03', ARRAY['DOWN'], 'broken', false, now(), now());
	`)
	if err != nil {
		t.Fatalf("insert slurm_nodes: %v", err)
	}

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{NodeStates: []string{"IDLE"}},
		EntrypointName: "screen_test_validate",
		ScriptName:     "states_e2e.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	run := fetchScreenTestRun(t, env, wfRun.GetRunID())
	if run.Status != screentest.ScreenTestRunStatusCompleted {
		t.Errorf("status: got %v, want %v", run.Status, screentest.ScreenTestRunStatusCompleted)
	}
	if run.NodeCount == nil || *run.NodeCount != 2 {
		t.Errorf("node_count: got %v, want 2 (only the IDLE nodes)", run.NodeCount)
	}
	if run.PassedNodeCount == nil || *run.PassedNodeCount != 2 {
		t.Errorf("passed_node_count: got %v, want 2", run.PassedNodeCount)
	}

	// explicit_nodes combined with node_states routes through Slurm as an
	// intersection: node03 matches the explicit list but is DOWN, so only
	// node01 is selected. Slurm intersection semantics silently drop
	// filtered-out nodes rather than failing like the registry route does.
	intersectionOptions := options
	intersectionOptions.NodeSelection = &screentest.NodeSelectionConfig{
		ExplicitNodes: []string{"states_e2e_node01", "states_e2e_node03"},
		NodeStates:    []string{"IDLE"},
	}
	intersectionRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, intersectionOptions)
	if err := intersectionRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("explicit+states workflow failed: %v", err)
	}
	run = fetchScreenTestRun(t, env, intersectionRun.GetRunID())
	if run.Status != screentest.ScreenTestRunStatusCompleted {
		t.Errorf("explicit+states status: got %v, want %v", run.Status, screentest.ScreenTestRunStatusCompleted)
	}
	if run.NodeCount == nil || *run.NodeCount != 1 {
		t.Errorf("explicit+states node_count: got %v, want 1 (node03 filtered out by state)", run.NodeCount)
	}
}

// TestScreenTest_StartScreenTest_Async_ChildContinues verifies that when a
// skip-indexed pipeline workflow launches a screentest via run_async=True and
// then completes, the child screentest workflow keeps running to completion.
func TestScreenTest_StartScreenTest_Async_ChildContinues(t *testing.T) {
	t.Parallel()

	validatorScript := `
def validate_group():
	"""Run the workflow.

	Returns:
	    dict: workflow result.
	"""
	sleep("5s")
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

	pipelineScript := `
def pipeline():
	"""Run the workflow.

	Returns:
	    list: workflow result.
	"""
	node_selection = screentest.node_selection_config(explicit_nodes = ["node01", "node02"])
	workflow_id, run_id = screentest.start_screen_test(
		"validator.star",
		"validate_group",
		node_selection,
		max_parallel_tests = 2,
		tags = ["cancel-propagation-test"],
		run_async = True,
	)
	return [workflow_id, run_id]

pipeline_wf = register_workflow(pipeline)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"validator.star": validatorScript,
		"pipeline.star":  pipelineScript,
	}, `max_parallel_tests = 2
validation_timeout = "10s"`)

	ctx := t.Context()

	SeedRegistryNodes(t, env, "node01", "node02")

	pipelineRun, err := env.Maestro.ExecuteWorkflow(ctx, core.WorkflowExecutionRequest{
		TaskQueue:    env.TemporalWorker.TaskQueue(),
		ScriptName:   "pipeline.star",
		WorkflowName: "pipeline",
		WorkflowID:   fmt.Sprintf("async-screentest-skip-indexing-%d", time.Now().UnixNano()),
		Args:         map[string]any{},
		Options:      []core.ExecuteWorkflowOption{core.WithSkipIndexing(true)},
	})
	if err != nil {
		t.Fatalf("start skip-indexed pipeline workflow: %v", err)
	}
	if err := pipelineRun.Get(ctx, nil); err != nil {
		t.Fatalf("pipeline workflow failed: %v", err)
	}

	var result []any
	if err := env.QueryWorkflow(pipelineRun.GetID(), pipelineRun.GetRunID(), "pipeline", &result); err != nil {
		t.Fatalf("query pipeline workflow: %v", err)
	}
	if len(result) != 2 {
		t.Fatalf("expected [workflow_id, run_id] from pipeline, got %v", result)
	}
	screenTestWorkflowID, ok := result[0].(string)
	if !ok || screenTestWorkflowID == "" {
		t.Fatalf("expected non-empty workflow_id string, got %v", result[0])
	}
	screenTestRunID, ok := result[1].(string)
	if !ok || screenTestRunID == "" {
		t.Fatalf("expected non-empty run_id string, got %v", result[1])
	}

	client := env.TemporalService.GetClient()
	pollUntil(t, "timed out waiting for screentest workflow to finish after parent completed", func() bool {
		we, descErr := client.DescribeWorkflowExecution(t.Context(), screenTestWorkflowID, screenTestRunID)
		if descErr != nil {
			t.Logf("DescribeWorkflowExecution: %v", descErr)
			return false
		}
		return we.WorkflowExecutionInfo != nil && we.WorkflowExecutionInfo.Status == enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
	})

	iter := client.GetWorkflowHistory(ctx, pipelineRun.GetID(), pipelineRun.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			t.Fatalf("read pipeline workflow history: %v", err)
		}
		if event.GetEventType() == enums.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED {
			t.Fatalf("pipeline emitted child cancel request after async screentest launch: event_id=%d", event.GetEventId())
		}
	}
}

// TestScreenTest_StartScreenTest_ChildFailurePropagatesToParent verifies that when a child
// screentest workflow fails in synchronous mode (run_async=False, the default), the error
// propagates back and fails the parent pipeline workflow.
func TestScreenTest_StartScreenTest_ChildFailurePropagatesToParent(t *testing.T) {
	t.Parallel()

	// fail() aborts the validator workflow with an error; returning result=False would not propagate
	// as an error to the caller — only a workflow crash propagates through childResultFut.Get.
	validatorScript := `
def validate_group(node_group):
	"""
	Validate a group of nodes by always failing.

	Args:
		node_group: screentest.NodeGroup, The group of nodes to validate.
	"""
	fail("deliberate test failure")

validator = register_workflow(validate_group)
screentest.validator(validator)
`

	pipelineScript := `
def pipeline():
	"""Run the workflow.

	Returns:
	    list: workflow result.
	"""
	node_selection = screentest.node_selection_config(explicit_nodes = ["node01", "node02"])
	workflow_id, run_id = screentest.start_screen_test(
		"validator.star",
		"validate_group",
		node_selection,
		max_parallel_tests = 2,
		tags = ["failure-propagation-test"],
	)
	return [workflow_id, run_id]

pipeline_wf = register_workflow(pipeline)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"validator.star": validatorScript,
		"pipeline.star":  pipelineScript,
	}, `max_parallel_tests = 2
validation_timeout = "10s"`)

	ctx := t.Context()

	SeedRegistryNodes(t, env, "node01", "node02")

	pipelineRun := env.RunWorkflow("pipeline.star", "pipeline", map[string]any{})
	err := pipelineRun.Get(ctx, nil)
	if err == nil {
		t.Fatal("expected pipeline workflow to fail when child screentest fails, but it succeeded")
	}
	if !strings.Contains(err.Error(), "deliberate test failure") {
		t.Fatalf("expected error to contain %q, got: %v", "deliberate test failure", err)
	}
	t.Logf("pipeline failed as expected: %v", err)
}

// TestScreenTest_StartScreenTest_ChildCancelledWhenParentTerminated verifies that in synchronous mode
// terminating the parent workflow does not terminate the child, in compliance with PARENT_CLOSE_POLICY_ABANDON
func TestScreenTest_StartScreenTest_Syncronous_ChildCompletesWhenParentTerminated(t *testing.T) {
	t.Parallel()

	validatorScript := `
def validate_group(node_group):
	"""Validate a group of nodes.

	Args:
	        node_group: screentest.NodeGroup, The group of nodes to validate.

	Returns:
	    dict: workflow result.
	"""
	sleep("2s")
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

	pipelineScript := `
def pipeline():
	"""Run the workflow.

	Returns:
	    list: workflow result.
	"""
	node_selection = screentest.node_selection_config(explicit_nodes = ["node01", "node02"])
	workflow_id, run_id = screentest.start_screen_test(
		"terminate-test-validator.star",
		"validate_group",
		node_selection,
		max_parallel_tests = 2,
		tags = ["terminate-test"],
	)
	return [workflow_id, run_id]

pipeline_wf = register_workflow(pipeline)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"terminate-test-validator.star": validatorScript,
		"pipeline.star":                 pipelineScript,
	}, `max_parallel_tests = 2
validation_timeout = "10s"`)

	ctx := t.Context()

	SeedRegistryNodes(t, env, "node01", "node02")

	// Start pipeline in sync mode — it blocks waiting for the child screentest to complete.
	pipelineRun := env.RunWorkflow("pipeline.star", "pipeline", map[string]any{})

	// Poll the DB for the child screentest run record; the orchestration inserts a row on startup.
	// Query by script_name using the unique name assigned above.
	client := env.TemporalService.GetClient()

	// wait for evidence that the child workflow has started
	var screenTestWorkflowID, screenTestRunID string
	pollUntil(t, "timed out waiting for screentest run record to appear in DB", func() bool {
		scanErr := env.Pool.QueryRow(t.Context(), `
			SELECT workflow_id, run_id FROM screentest_runs
			WHERE script_name = $1
			LIMIT 1
		`, "terminate-test-validator.star").Scan(&screenTestWorkflowID, &screenTestRunID)
		if scanErr != nil && scanErr != pgx.ErrNoRows {
			t.Fatalf("DB query error: %v", scanErr)
		}
		return screenTestWorkflowID != ""
	})

	if err := client.TerminateWorkflow(ctx, pipelineRun.GetID(), pipelineRun.GetRunID(), "test termination"); err != nil {
		t.Fatalf("terminate pipeline: %v", err)
	}

	// Poll until the child screentest transitions to CANCELED.
	pollUntil(t, "timed out waiting for screentest workflow to be cancelled after parent was terminated", func() bool {
		we, descErr := client.DescribeWorkflowExecution(t.Context(), screenTestWorkflowID, screenTestRunID)
		if descErr != nil {
			t.Logf("DescribeWorkflowExecution: %v", descErr)
			return false
		}
		return we.WorkflowExecutionInfo != nil && we.WorkflowExecutionInfo.Status == enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
	})
}

// TestScreenTest_Checkpoint_Completed verifies that a single-phase passing workflow
// writes all count fields and timestamps, and converged_list contains at least one group.
func TestScreenTest_Checkpoint_Completed(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """
    Validate a group of nodes, always passing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    sleep("50ms")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "chkpt_completed.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"chkpt_c_node01", "chkpt_c_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     "chkpt_completed.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	run := fetchScreenTestRun(t, env, wfRun.GetRunID())

	if run.Status != screentest.ScreenTestRunStatusCompleted {
		t.Errorf("status: got %v, want %v", run.Status, screentest.ScreenTestRunStatusCompleted)
	}
	if run.StartedAt == nil {
		t.Error("started_at is nil")
	}
	if run.CompletedAt == nil {
		t.Error("completed_at is nil")
	}
	if run.StartedAt != nil && run.CompletedAt != nil && run.CompletedAt.Before(*run.StartedAt) {
		t.Errorf("completed_at (%v) before started_at (%v)", *run.CompletedAt, *run.StartedAt)
	}
	if run.PhaseCount == nil || *run.PhaseCount != 1 {
		t.Errorf("phase_count: got %v, want 1", run.PhaseCount)
	}
	if run.NodeCount == nil || *run.NodeCount != 2 {
		t.Errorf("node_count: got %v, want 2", run.NodeCount)
	}
	if run.PassedNodeCount == nil || *run.PassedNodeCount != 2 {
		t.Errorf("passed_node_count: got %v, want 2", run.PassedNodeCount)
	}
	if run.FailedNodeCount == nil || *run.FailedNodeCount != 0 {
		t.Errorf("failed_node_count: got %v, want 0", run.FailedNodeCount)
	}
	if run.ResultGroupsCount == nil || *run.ResultGroupsCount == 0 {
		t.Errorf("result_groups_count: got %v, want > 0", run.ResultGroupsCount)
	}
	var converged []any
	if err := json.Unmarshal(run.ConvergedList, &converged); err != nil || len(converged) == 0 {
		t.Errorf("converged_list: want non-empty JSON array, got %q (err: %v)", run.ConvergedList, err)
	}
}

// TestScreenTest_Checkpoint_MultiPhase verifies that phase_count is correct after a 3-phase workflow.
func TestScreenTest_Checkpoint_MultiPhase(t *testing.T) {
	t.Parallel()

	script := `
def check(node_group, phase_name):
    """
    Validate a group of nodes in the given phase, always passing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.
        phase_name: string, The current phase name.

    Returns:
        dict: containing the result of the validation
    """
    sleep("50ms")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
wf = register_workflow(check)
screentest.validator(wf)
`

	env := setupScreenTestEnv(t, "chkpt_multiphase.star", script, `max_parallel_tests = 4
validation_timeout = "10s"`)

	nodes := []string{"chkpt_mp_node01", "chkpt_mp_node02", "chkpt_mp_node03", "chkpt_mp_node04"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_check",
		ScriptName:     "chkpt_multiphase.star",
		SieveConfig:    &screentest.SieveConfig{SieveEnabled: false, MinimumGroupSize: 1},
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{PhaseName: "phase1", PhaseType: "individual", PhaseSettings: map[string]any{}},
			{PhaseName: "phase2", PhaseType: "single", PhaseSettings: map[string]any{}},
			{PhaseName: "phase3", PhaseType: "individual", PhaseSettings: map[string]any{}},
		},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	run := fetchScreenTestRun(t, env, wfRun.GetRunID())

	if run.Status != screentest.ScreenTestRunStatusCompleted {
		t.Errorf("status: got %v, want %v", run.Status, screentest.ScreenTestRunStatusCompleted)
	}
	if run.PhaseCount == nil || *run.PhaseCount != 3 {
		t.Errorf("phase_count: got %v, want 3", run.PhaseCount)
	}
	if run.NodeCount == nil || *run.NodeCount != 4 {
		t.Errorf("node_count: got %v, want 4", run.NodeCount)
	}
	if run.PassedNodeCount == nil || *run.PassedNodeCount != 4 {
		t.Errorf("passed_node_count: got %v, want 4", run.PassedNodeCount)
	}
	if run.FailedNodeCount == nil || *run.FailedNodeCount != 0 {
		t.Errorf("failed_node_count: got %v, want 0", run.FailedNodeCount)
	}
	if run.ResultGroupsCount == nil || *run.ResultGroupsCount == 0 {
		t.Errorf("result_groups_count: got %v, want > 0", run.ResultGroupsCount)
	}
	if run.CompletedAt == nil {
		t.Error("completed_at is nil")
	}
	if len(run.ConvergedList) == 0 {
		t.Error("converged_list is empty")
	}
}

// TestScreenTest_Checkpoint_PhaseFailed verifies that when a phase fails (script calls fail()),
// status=FAILED and completed_at, passed_node_count are set (passed_node_count=0 since no groups converged).
func TestScreenTest_Checkpoint_PhaseFailed(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
    """
    Simulate a validator that always raises a script failure.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    fail("simulated script failure")

wf = register_workflow(validate_group)
screentest.validator(wf)
`

	env := setupScreenTestEnv(t, "chkpt_failed.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"chkpt_f_node01", "chkpt_f_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "chkpt_failed.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err == nil {
		t.Fatal("expected workflow to fail, got nil error")
	}

	run := fetchScreenTestRun(t, env, wfRun.GetRunID())

	if run.Status != screentest.ScreenTestRunStatusFailed {
		t.Errorf("status: got %v, want %v", run.Status, screentest.ScreenTestRunStatusFailed)
	}
	if run.StartedAt == nil {
		t.Error("started_at is nil")
	}
	if run.PhaseCount == nil || *run.PhaseCount != 1 {
		t.Errorf("phase_count: got %v, want 1", run.PhaseCount)
	}
	if run.NodeCount == nil || *run.NodeCount != 2 {
		t.Errorf("node_count: got %v, want 2", run.NodeCount)
	}
	if run.CompletedAt == nil {
		t.Error("completed_at is nil")
	}
	if run.PassedNodeCount == nil || *run.PassedNodeCount != 0 {
		t.Errorf("passed_node_count: got %v, want 0", run.PassedNodeCount)
	}
	if run.FailedNodeCount == nil || *run.FailedNodeCount != 0 {
		t.Errorf("failed_node_count: got %v, want 0", run.FailedNodeCount)
	}
	if run.ConvergedList == nil {
		t.Error("converged_list is nil")
	}
}

// TestScreenTest_Checkpoint_Canceled verifies that when the orchestrator is canceled mid-phase,
// status=CANCELED and completed_at, passed_node_count, converged_list are set by the final checkpoint.
func TestScreenTest_Checkpoint_Canceled(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """
    Validate a group of nodes, always passing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    sleep("5s")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "chkpt_canceled.star", script, `max_parallel_tests = 2
validation_timeout = "30m"`)

	nodes := []string{"chkpt_cxl_node01", "chkpt_cxl_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     "chkpt_canceled.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	workflowID := wfRun.GetID()
	runID := wfRun.GetRunID()

	// Wait for the RUNNING checkpoint before canceling — it fires after trk is created,
	// so started_at being set guarantees trk is non-nil and the final CANCELED checkpoint will fire.
	pollUntil(t, "timed out waiting for RUNNING checkpoint", func() bool {
		run, runErr := screentest.GetScreenTestRun(t.Context(), env.Pool, runID)
		return runErr == nil && run.StartedAt != nil
	})

	if cancelErr := env.TemporalService.GetClient().CancelWorkflow(t.Context(), workflowID, runID); cancelErr != nil {
		t.Fatalf("cancel workflow: %v", cancelErr)
	}

	if err := wfRun.Get(env.Context(), nil); err == nil {
		t.Fatal("expected error from canceled workflow, got nil")
	}

	run := fetchScreenTestRun(t, env, runID)

	if run.Status != screentest.ScreenTestRunStatusCanceled {
		t.Errorf("status: got %v, want %v", run.Status, screentest.ScreenTestRunStatusCanceled)
	}
	if run.StartedAt == nil {
		t.Error("started_at is nil")
	}
	if run.PhaseCount == nil {
		t.Error("phase_count is nil")
	}
	if run.NodeCount == nil || *run.NodeCount != 2 {
		t.Errorf("node_count: got %v, want 2", run.NodeCount)
	}
	if run.CompletedAt == nil {
		t.Error("completed_at is nil")
	}
	if run.PassedNodeCount == nil || *run.PassedNodeCount != 0 {
		t.Errorf("passed_node_count: got %v, want 0", run.PassedNodeCount)
	}
	if run.ConvergedList == nil {
		t.Error("converged_list is nil")
	}
}

// TestScreenTest_Checkpoint_TrackerNotInitialized verifies that when no candidate nodes are found,
// the workflow completes successfully and the final checkpoint writes only status and completed_at;
// all tracker-derived fields remain nil because trk is never initialized.
func TestScreenTest_Checkpoint_TrackerNotInitialized(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """
    Validate a group of nodes, always passing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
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
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "chkpt_zero.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	// Insert no nodes — candidateNodes will be empty, so the workflow exits before trk is initialized.
	// An empty NodeSelectionConfig is now rejected outright, so use a state-filtered
	// Slurm selection: it legitimately matches zero nodes without erroring.
	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{NodeStates: []string{"IDLE"}},
		EntrypointName: "screen_test_validate",
		ScriptName:     "chkpt_zero.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	run := fetchScreenTestRun(t, env, wfRun.GetRunID())

	if run.Status != screentest.ScreenTestRunStatusCompleted {
		t.Errorf("status: got %v, want %v", run.Status, screentest.ScreenTestRunStatusCompleted)
	}
	if run.CompletedAt == nil {
		t.Error("completed_at is nil")
	}
	// The RUNNING checkpoint never fires in the zero-candidates path, and trk is nil when
	// recordOrchestrationComplete fires, so all tracker-derived fields must remain nil.
	if run.StartedAt != nil {
		t.Errorf("started_at: got %v, want nil", run.StartedAt)
	}
	if run.PhaseCount != nil {
		t.Errorf("phase_count: got %v, want nil", run.PhaseCount)
	}
	if run.NodeCount != nil {
		t.Errorf("node_count: got %v, want nil", run.NodeCount)
	}
	if run.PassedNodeCount != nil {
		t.Errorf("passed_node_count: got %v, want nil", run.PassedNodeCount)
	}
	if run.FailedNodeCount != nil {
		t.Errorf("failed_node_count: got %v, want nil", run.FailedNodeCount)
	}
	if run.ResultGroupsCount != nil {
		t.Errorf("result_groups_count: got %v, want nil", run.ResultGroupsCount)
	}
	if run.ConvergedList != nil {
		t.Errorf("converged_list: got %v, want nil", run.ConvergedList)
	}
}

// TestScreenTest_Checkpoint_PhaseRun_Completed verifies that a completed single-phase
// workflow writes a COMPLETED phase run row with all required fields populated.
func TestScreenTest_Checkpoint_PhaseRun_Completed(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """
    Validate a group of nodes, always passing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    sleep("50ms")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "phase_chkpt_completed.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"phase_chkpt_c_node01", "phase_chkpt_c_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     "phase_chkpt_completed.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	err := wfRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	phases, err := screentest.GetPhaseRunsByScreenTestRunID(t.Context(), env.Pool, wfRun.GetRunID())
	if err != nil {
		t.Fatalf("get phase runs: %v", err)
	}
	if len(phases) != 1 {
		t.Fatalf("phase row count: got %d, want 1", len(phases))
	}
	p := phases[0]
	if p.Status != screentest.ScreenTestRunStatusCompleted {
		t.Errorf("status: got %v, want %v", p.Status, screentest.ScreenTestRunStatusCompleted)
	}
	if p.PhaseName != "single" {
		t.Errorf("phase_name: got %q, want single", p.PhaseName)
	}
	if p.PhaseNumber != 1 {
		t.Errorf("phase_number: got %d, want 1", p.PhaseNumber)
	}
	if p.StartedAt == nil {
		t.Error("started_at is nil")
	}
	if p.CompletedAt == nil {
		t.Error("completed_at is nil")
	}
	if p.StartedAt != nil && p.CompletedAt != nil && p.CompletedAt.Before(*p.StartedAt) {
		t.Errorf("completed_at (%v) before started_at (%v)", *p.CompletedAt, *p.StartedAt)
	}
	if len(p.PhaseState) == 0 {
		t.Error("phase_state is empty")
	}
	if len(p.Input) == 0 {
		t.Error("input is empty")
	}
}

// TestScreenTest_Checkpoint_PhaseRun_MultiPhase verifies that all phases in a
// 3-phase workflow are recorded with correct phase numbers, names, and COMPLETED status.
func TestScreenTest_Checkpoint_PhaseRun_MultiPhase(t *testing.T) {
	t.Parallel()

	script := `
def check(node_group, phase_name):
    """
    Validate a group of nodes for the given phase, always passing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.
        phase_name: string, The current phase name.

    Returns:
        dict: containing the result of the validation
    """
    sleep("50ms")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
wf = register_workflow(check)
screentest.validator(wf)
`

	env := setupScreenTestEnv(t, "phase_chkpt_mp.star", script, `max_parallel_tests = 4
validation_timeout = "10s"`)

	nodes := []string{"phase_mp_node01", "phase_mp_node02", "phase_mp_node03", "phase_mp_node04"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_check",
		ScriptName:     "phase_chkpt_mp.star",
		SieveConfig:    &screentest.SieveConfig{SieveEnabled: false, MinimumGroupSize: 1},
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{
			{PhaseName: "phase_a", PhaseType: "individual", PhaseSettings: map[string]any{}},
			{PhaseName: "phase_b", PhaseType: "single", PhaseSettings: map[string]any{}},
			{PhaseName: "phase_c", PhaseType: "individual", PhaseSettings: map[string]any{}},
		},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	err := wfRun.Get(env.Context(), nil)
	if err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	phases, err := screentest.GetPhaseRunsByScreenTestRunID(t.Context(), env.Pool, wfRun.GetRunID())
	if err != nil {
		t.Fatalf("get phase runs: %v", err)
	}
	if len(phases) != 3 {
		t.Fatalf("phase row count: got %d, want 3", len(phases))
	}

	expectedNames := []string{"phase_a", "phase_b", "phase_c"}
	for i, p := range phases {
		if p.PhaseNumber != i+1 {
			t.Errorf("phases[%d].phase_number: got %d, want %d", i, p.PhaseNumber, i+1)
		}
		if p.PhaseName != expectedNames[i] {
			t.Errorf("phases[%d].phase_name: got %q, want %q", i, p.PhaseName, expectedNames[i])
		}
		if p.Status != screentest.ScreenTestRunStatusCompleted {
			t.Errorf("phases[%d].status: got %v, want %v", i, p.Status, screentest.ScreenTestRunStatusCompleted)
		}
		if p.StartedAt == nil {
			t.Errorf("phases[%d].started_at is nil", i)
		}
		if p.CompletedAt == nil {
			t.Errorf("phases[%d].completed_at is nil", i)
		}
	}
}

// TestScreenTest_Checkpoint_PhaseRun_Failed verifies that a phase that fails due to
// a script error records a FAILED row with completed_at and phase_state populated.
func TestScreenTest_Checkpoint_PhaseRun_Failed(t *testing.T) {
	t.Parallel()

	script := `
def validate_group(node_group):
    """
    Validate a group of nodes, always failing.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    fail("simulated script failure")
wf = register_workflow(validate_group)
screentest.validator(wf)
`

	env := setupScreenTestEnv(t, "phase_chkpt_failed.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"phase_fail_node01", "phase_fail_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate_group",
		ScriptName:     "phase_chkpt_failed.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	err := wfRun.Get(env.Context(), nil)
	if err == nil {
		t.Fatal("expected workflow to fail, got nil error")
	}

	phases, err := screentest.GetPhaseRunsByScreenTestRunID(t.Context(), env.Pool, wfRun.GetRunID())
	if err != nil {
		t.Fatalf("get phase runs: %v", err)
	}
	if len(phases) != 1 {
		t.Fatalf("phase row count: got %d, want 1", len(phases))
	}
	p := phases[0]
	if p.Status != screentest.ScreenTestRunStatusFailed {
		t.Errorf("status: got %v, want %v", p.Status, screentest.ScreenTestRunStatusFailed)
	}
	if p.StartedAt == nil {
		t.Error("started_at is nil")
	}
	if p.CompletedAt == nil {
		t.Error("completed_at is nil")
	}
	if len(p.PhaseState) == 0 {
		t.Error("phase_state is empty")
	}
}

// TestScreenTest_Checkpoint_PhaseRun_Canceled verifies that canceling the orchestrator
// mid-phase records a CANCELED row with both started_at and completed_at set.
// Unlike the run-level canceled checkpoint, the phase canceled path uses a disconnected
// context so completed_at is populated.
func TestScreenTest_Checkpoint_PhaseRun_Canceled(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """
    Validate a group of nodes, sleeping long enough to be canceled.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    sleep("5s")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "phase_chkpt_canceled.star", script, `max_parallel_tests = 2
validation_timeout = "30m"`)

	nodes := []string{"phase_cxl_node01", "phase_cxl_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     "phase_chkpt_canceled.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	workflowID := wfRun.GetID()
	runID := wfRun.GetRunID()

	// Wait for a RUNNING phase run row before canceling. Use a generous deadline
	// because parallel integration tests and session worker startup on CI can delay
	// the first checkpoint write.
	pollUntil(t, "timed out waiting for RUNNING checkpoint", func() bool {
		var count int
		scanErr := env.Pool.QueryRow(t.Context(), `
			SELECT count(*) FROM screentest_phase_runs
			WHERE screentest_run_id = $1 AND status = 'RUNNING'
		`, runID).Scan(&count)
		if scanErr != nil && scanErr != pgx.ErrNoRows {
			t.Fatalf("error while scanning run count: %v", scanErr)
		}
		return count > 0
	})

	if cancelErr := env.TemporalService.GetClient().CancelWorkflow(t.Context(), workflowID, runID); cancelErr != nil {
		t.Fatalf("cancel workflow: %v", cancelErr)
	}

	err := wfRun.Get(env.Context(), nil)
	if err == nil {
		t.Fatal("expected error from canceled workflow, got nil")
	}

	phases, err := screentest.GetPhaseRunsByScreenTestRunID(t.Context(), env.Pool, runID)
	if err != nil {
		t.Fatalf("get phase runs: %v", err)
	}
	if len(phases) != 1 {
		t.Fatalf("phase row count: got %d, want 1", len(phases))
	}
	p := phases[0]
	if p.Status != screentest.ScreenTestRunStatusCanceled {
		t.Errorf("status: got %v, want %v", p.Status, screentest.ScreenTestRunStatusCanceled)
	}
	if p.StartedAt == nil {
		t.Error("started_at is nil")
	}
	if p.CompletedAt == nil {
		t.Error("completed_at is nil")
	}
}

// nodeGroupRunInfo holds the fields from screentest_node_group_runs used in checkpoint assertions.
type nodeGroupRunInfo struct {
	status          string
	testStatus      *string
	completedAt     *time.Time
	startedAt       *time.Time
	validatorResult []byte
	runID           string
	groupID         string
}

// fetchNodeGroupRunInfos returns node group run rows for the given orchestration run_id.
func fetchNodeGroupRunInfos(t *testing.T, env *TestEnvironment, orchRunID string) []nodeGroupRunInfo {
	t.Helper()
	rows, err := env.Pool.Query(t.Context(), `
		SELECT ngr.status::text, ngr.test_status::text, ngr.completed_at, ngr.started_at,
		       ngr.validator_result, ngr.run_id, ngr.group_id
		FROM screentest_node_group_runs ngr
		JOIN screentest_phase_runs pr ON ngr.phase_run_id = pr.id
		WHERE pr.screentest_run_id = $1
		ORDER BY ngr.id ASC
	`, orchRunID)
	if err != nil {
		t.Fatalf("fetchNodeGroupRunInfos: %v", err)
	}
	defer rows.Close()
	var result []nodeGroupRunInfo
	for rows.Next() {
		var info nodeGroupRunInfo
		if err := rows.Scan(&info.status, &info.testStatus, &info.completedAt, &info.startedAt,
			&info.validatorResult, &info.runID, &info.groupID); err != nil {
			t.Fatalf("fetchNodeGroupRunInfos scan: %v", err)
		}
		result = append(result, info)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("fetchNodeGroupRunInfos rows: %v", err)
	}
	return result
}

// TestScreenTest_Checkpoint_NodeGroupRun_Completed verifies that a passing validator writes
// a COMPLETED node group run row with test_status=PASSED, completed_at, and validator_result set.
func TestScreenTest_Checkpoint_NodeGroupRun_Completed(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """Validate a node group.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    sleep("50ms")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "ng_chkpt_completed.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"ngchkpt_c_node01", "ngchkpt_c_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     "ng_chkpt_completed.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	runs := fetchNodeGroupRunInfos(t, env, wfRun.GetRunID())
	if len(runs) != 1 {
		t.Fatalf("node group run count: got %d, want 1", len(runs))
	}
	r := runs[0]
	if r.status != string(screentest.ScreenTestRunStatusCompleted) {
		t.Errorf("status: got %v, want %v", r.status, screentest.ScreenTestRunStatusCompleted)
	}
	if r.testStatus == nil || *r.testStatus != string(screentest.HostStatusPassed) {
		t.Errorf("test_status: got %v, want %v", r.testStatus, screentest.HostStatusPassed)
	}
	if r.startedAt == nil {
		t.Error("started_at is nil")
	}
	if r.completedAt == nil {
		t.Error("completed_at is nil")
	}
	if len(r.validatorResult) == 0 {
		t.Error("validator_result is empty")
	}
}

// TestScreenTest_Checkpoint_NodeGroupRun_ValidatorFailure verifies that a failing validator
// writes a COMPLETED node group run row with test_status=FAILED and validator_result set.
func TestScreenTest_Checkpoint_NodeGroupRun_ValidatorFailure(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """Validate a node group.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": False,
        "failure_reason": "hardware fault",
        "failed_test": "memory_check",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {"ngchkpt_vf_node01": "ECC error"},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "ng_chkpt_vf.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"ngchkpt_vf_node01", "ngchkpt_vf_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     "ng_chkpt_vf.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	// Workflow completes without error; validator failure is recorded in the node group run.
	if err := wfRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	runs := fetchNodeGroupRunInfos(t, env, wfRun.GetRunID())
	if len(runs) != 1 {
		t.Fatalf("node group run count: got %d, want 1", len(runs))
	}
	r := runs[0]
	if r.status != string(screentest.ScreenTestRunStatusCompleted) {
		t.Errorf("status: got %v, want %v", r.status, screentest.ScreenTestRunStatusCompleted)
	}
	if r.testStatus == nil || *r.testStatus != string(screentest.HostStatusFailed) {
		t.Errorf("test_status: got %v, want %v", r.testStatus, screentest.HostStatusFailed)
	}
	if r.completedAt == nil {
		t.Error("completed_at is nil")
	}
	if len(r.validatorResult) == 0 {
		t.Error("validator_result is empty")
	}
}

func TestScreenTest_Checkpoint_UnexpectedValidatorHostname(t *testing.T) {
	t.Parallel()

	const scriptName = "unexpected_hostname.star"
	const script = `
def validate(node_group):
    """Report failures for an assigned node and an unexpected hostname.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": False,
        "failure_reason": "hardware fault",
        "failed_test": "memory_check",
        "known_bad_nodes": {"node-a": "ECC error", "node-b": "ECC error"},
        "non_fatal_errors": ["validator warning"],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, scriptName, script, `validation_timeout = "10s"`)

	nodes := []string{"node-a"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     scriptName,
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName: "single",
			PhaseType: "single",
		}},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	runs := fetchNodeGroupRunInfos(t, env, wfRun.GetRunID())
	if len(runs) != 1 {
		t.Fatalf("node group run count: got %d, want 1", len(runs))
	}
	var result screentest.ValidatorResult
	if err := json.Unmarshal(runs[0].validatorResult, &result); err != nil {
		t.Fatal(err)
	}
	if want := []string{"validator warning", `validator reported unexpected hostname "node-b" outside the tested group`}; !slices.Equal(result.NonFatalErrors, want) {
		t.Errorf("saved warnings = %q, want %q", result.NonFatalErrors, want)
	}

	run := fetchScreenTestRun(t, env, wfRun.GetRunID())
	if run.FailedNodeCount == nil {
		t.Fatal("failed_node_count is nil")
	}
	if *run.FailedNodeCount != 1 {
		t.Errorf("failed_node_count = %d, want 1", *run.FailedNodeCount)
	}
	var failures []tracker.ReasonNodeGroup
	if err := json.Unmarshal(run.FailSummaries, &failures); err != nil {
		t.Fatal(err)
	}
	if len(failures) != 1 || !slices.Equal(failures[0].Nodes, nodes) {
		t.Errorf("saved failure summaries = %+v, want only node-a", failures)
	}
}

// TestScreenTest_Checkpoint_NodeGroupRun_InfraFailure verifies that when the script workflow
// itself fails (not a validator result), the node group run is recorded as FAILED/ERRORED.
func TestScreenTest_Checkpoint_NodeGroupRun_InfraFailure(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """Validate a node group.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.
    """
    fail("simulated infrastructure failure")
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "ng_chkpt_infra.star", script, `max_parallel_tests = 2
validation_timeout = "10s"`)

	nodes := []string{"ngchkpt_inf_node01", "ngchkpt_inf_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     "ng_chkpt_infra.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	if err := wfRun.Get(env.Context(), nil); err == nil {
		t.Fatal("expected workflow to fail, got nil")
	}

	runs := fetchNodeGroupRunInfos(t, env, wfRun.GetRunID())
	if len(runs) != 1 {
		t.Fatalf("node group run count: got %d, want 1", len(runs))
	}
	r := runs[0]
	if r.status != string(screentest.ScreenTestRunStatusFailed) {
		t.Errorf("status: got %v, want %v", r.status, screentest.ScreenTestRunStatusFailed)
	}
	if r.testStatus == nil || *r.testStatus != string(screentest.HostStatusErrored) {
		t.Errorf("test_status: got %v, want %v", r.testStatus, screentest.HostStatusErrored)
	}
	if r.completedAt == nil {
		t.Error("completed_at is nil")
	}
}

// TestScreenTest_Checkpoint_NodeGroupRun_Canceled verifies that canceling the orchestrator while
// a script workflow is running records a CANCELED node group run row with test_status=CANCELLED.
func TestScreenTest_Checkpoint_NodeGroupRun_Canceled(t *testing.T) {
	t.Parallel()

	script := `
def validate(node_group):
    """Validate a node group.

    Args:
        node_group: screentest.NodeGroup, The group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    sleep("5s")
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }
validator = register_workflow(validate)
screentest.validator(validator)
`

	env := setupScreenTestEnv(t, "ng_chkpt_canceled.star", script, `max_parallel_tests = 2
validation_timeout = "30m"`)

	nodes := []string{"ngchkpt_cxl_node01", "ngchkpt_cxl_node02"}
	SeedRegistryNodes(t, env, nodes...)

	options := screentest.ScreenTestOptions{
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: nodes},
		EntrypointName: "screen_test_validate",
		ScriptName:     "ng_chkpt_canceled.star",
		FixedPhaseConfigs: []screentest.FixedPhaseConfig{{
			PhaseName:     "single",
			PhaseType:     "single",
			PhaseSettings: map[string]any{},
		}},
		Tags: []string{"test"},
	}

	wfRun := env.RunDefaultTenantNativeWorkflow(screentest.ScreenTestOrchestrationWorkflowName, options)
	workflowID := wfRun.GetID()
	runID := wfRun.GetRunID()

	// Wait until the run_id column is populated — this means startChild completed (child workflow
	// successfully started and the run_id checkpoint fired), so completeFirst is now blocking on
	// the child workflow future. Canceling at that point guarantees the CANCELED update will fire.
	pollUntil(t, "timed out waiting for node group run_id to be set", func() bool {
		var count int
		scanErr := env.Pool.QueryRow(t.Context(), `
			SELECT count(*) FROM screentest_node_group_runs ngr
			JOIN screentest_phase_runs pr ON ngr.phase_run_id = pr.id
			WHERE pr.screentest_run_id = $1 AND ngr.run_id != ''
		`, runID).Scan(&count)
		if scanErr != nil && scanErr != pgx.ErrNoRows {
			t.Fatalf("error while scanning node group run count: %v", scanErr)
		}
		return count > 0
	})

	if cancelErr := env.TemporalService.GetClient().CancelWorkflow(t.Context(), workflowID, runID); cancelErr != nil {
		t.Fatalf("cancel workflow: %v", cancelErr)
	}

	if err := wfRun.Get(env.Context(), nil); err == nil {
		t.Fatal("expected error from canceled workflow, got nil")
	}

	runs := fetchNodeGroupRunInfos(t, env, runID)
	if len(runs) != 1 {
		t.Fatalf("node group run count: got %d, want 1", len(runs))
	}
	r := runs[0]
	if r.status != string(screentest.ScreenTestRunStatusCanceled) {
		t.Errorf("status: got %v, want %v", r.status, screentest.ScreenTestRunStatusCanceled)
	}
	if r.testStatus == nil || *r.testStatus != string(screentest.HostStatusCancelled) {
		t.Errorf("test_status: got %v, want %v", r.testStatus, screentest.HostStatusCancelled)
	}
	if r.startedAt == nil {
		t.Error("started_at is nil")
	}
	if r.completedAt == nil {
		t.Error("completed_at is nil")
	}
}

// TestScreenTest_PipelineResetDomain exercises the Starlark
// pipeline_reset_domain binding end-to-end: a workflow invokes
// screentest.pipeline_reset_domain for a domain, the activity inserts a row
// into screentest_pipeline_resets, and the persisted reset_at falls inside
// the wall-clock window of the workflow run. The window check is the
// regression guard for the workflow.Now() plumbing — if reset_at were
// re-derived from DB now() inside a retried activity, it could land outside
// the captured window.
func TestScreenTest_PipelineResetDomain(t *testing.T) {
	t.Parallel()

	helperScript := `
def do_reset(pipeline_script_name, pipeline_entrypoint_name, hostname):
	"""
	Calls pipeline_reset_domain for the domain containing hostname.

	Args:
		pipeline_script_name: string, The name of the pipeline script.
		pipeline_entrypoint_name: string, The entrypoint name of the pipeline workflow.
		hostname: string, Any hostname in the target domain.
	"""
	result = screentest.pipeline_reset_domain(pipeline_script_name, pipeline_entrypoint_name, hostname)
	if len(result.reset_hostnames) != 3:
		fail("reset_hostnames = %s, want 3 entries" % result.reset_hostnames)
	# The domain reset deletes every projection it covers, so nothing flips.
	for node in result.reset_hostnames_details:
		if node["outcome"] != "cleared":
			fail("reset_hostnames_details = %s, want every outcome cleared" % result.reset_hostnames_details)
	if len(result.skipped) != 0:
		fail("skipped = %s, want none" % result.skipped)
	if result.reset_at == "":
		fail("reset_at is empty")

register_workflow(do_reset)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"reset_helpers.star": helperScript,
	}, ``)

	ctx := context.Background()
	targetHostnames := []string{"topo72001-T01", "topo72001-T02"}
	targetDcnIDs := []string{"test-cluster-topo72001-T01", "test-cluster-topo72001-T02"}
	staleTargetHostname := "topo72001-T03"
	staleTargetDcnID := "test-cluster-topo72001-T03"
	otherHostnames := []string{"topo72002-T01", "topo72002-T02"}
	otherDcnIDs := []string{"test-cluster-topo72002-T01", "test-cluster-topo72002-T02"}

	registryRows := []struct {
		hostname         string
		datacenterNodeID string
		syncStatus       string
	}{
		{targetHostnames[0], targetDcnIDs[0], "current"},
		{targetHostnames[1], targetDcnIDs[1], "current"},
		{staleTargetHostname, staleTargetDcnID, "stale"},
		{otherHostnames[0], otherDcnIDs[0], "current"},
		{otherHostnames[1], otherDcnIDs[1], "current"},
	}
	for i, row := range registryRows {
		ip := fmt.Sprintf("10.0.0.%d", i+1)
		if _, err := env.Pool.Exec(ctx, `
			INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, ip, version, tags, sync_status, last_synced_at)
			VALUES ($1, 'test-cluster', $2, $3, 0, '{}', $4, now())`, row.datacenterNodeID, row.hostname, ip, row.syncStatus); err != nil {
			t.Fatalf("insert datacenter_nodes: %v", err)
		}
	}

	// Two slurm topology blocks: the reset call targets topo72001 only;
	// topo72002 must remain untouched to confirm domain isolation. topo72001-T03
	// is present in topology and stale in node registry, so it must still be reset:
	// the registry sync marks every node stale up front and re-marks them one batch
	// at a time, so filtering on sync status here would reset part of a domain.
	topologyBlocks := []struct {
		index   int
		name    string
		pattern string
		size    int
	}{
		{0, "topo72001", "topo72001-T[01-03]", 3},
		{1, "topo72002", "topo72002-T[01-02]", 2},
	}
	for _, b := range topologyBlocks {
		if _, err := env.Pool.Exec(ctx, `
			INSERT INTO slurm_topology_blocks (cluster_id, index, name, pattern, size)
			VALUES ('test-cluster', $1, $2, $3, $4)`, b.index, b.name, b.pattern, b.size); err != nil {
			t.Fatalf("insert slurm_topology_blocks (%s): %v", b.name, err)
		}
	}

	const representativeHostname = "topo72001-T01"
	const pipelineScriptName = "break_fix.star"
	const pipelineEntrypointName = "break_fix_main"

	// Seed pipeline state for a target node so the reset has state to clear. The binding
	// stores entrypoint_name as-is, so state/marker share the same (script, entrypoint).
	pipelineRunID := seedPipelineRun(t, env, pipelineScriptName, pipelineEntrypointName)
	seededNodeID := targetDcnIDs[0]
	tenantCtx := tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String())
	if _, _, err := pipeline.ApplyNodeTransition(
		tenantCtx,
		env.Pool,
		pipeline.NodeTransitionArgs{
			PipelineRunID:    pipelineRunID,
			DatacenterNodeID: seededNodeID,
			TransitionType:   pipeline.NodeTransitionPhaseFailed,
			Phase:            pipeline.PhaseSNST,
			ReasonCode:       pipeline.ReasonCodeNone,
		},
		pipeline.NodeStateArgs{
			DatacenterNodeID:   seededNodeID,
			CurrentPhase:       pipeline.PhaseSNST,
			CurrentPhaseStatus: pipeline.PhaseStatusFailed,
			NextStep:           pipeline.PhaseSNST,
		},
	); err != nil {
		t.Fatalf("seed node_state: %v", err)
	}

	before := time.Now().UTC()
	resetRun := env.RunWorkflow("reset_helpers.star", "do_reset", map[string]any{
		"pipeline_script_name":     pipelineScriptName,
		"pipeline_entrypoint_name": pipelineEntrypointName,
		"hostname":                 representativeHostname,
	}, WithActor("test-actor@example.com"))
	if err := resetRun.Get(ctx, nil); err != nil {
		t.Fatalf("pipeline_reset_domain workflow: %v", err)
	}
	after := time.Now().UTC()

	// The binding stores pipeline_entrypoint_name as-is — no screen-test prefix
	// transform is applied, since the value identifies the pipeline workflow,
	// not a screen-test entrypoint.
	rows, err := env.Pool.Query(ctx, `
		SELECT datacenter_node_id, reset_at
		FROM screentest_pipeline_resets
		WHERE script_name = $1 AND entrypoint_name = $2
		ORDER BY datacenter_node_id`, pipelineScriptName, pipelineEntrypointName)
	if err != nil {
		t.Fatalf("query reset rows: %v", err)
	}
	defer rows.Close()

	got := make(map[string]time.Time)
	for rows.Next() {
		var dcnID string
		var resetAt time.Time
		if err := rows.Scan(&dcnID, &resetAt); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[dcnID] = resetAt
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}

	wantResetDcnIDs := append(append([]string{}, targetDcnIDs...), staleTargetDcnID)
	if len(got) != len(wantResetDcnIDs) {
		t.Fatalf("want %d reset rows, got %d (%v)", len(wantResetDcnIDs), len(got), got)
	}
	for _, dcnID := range otherDcnIDs {
		if _, ok := got[dcnID]; ok {
			t.Errorf("unexpected reset row for %s — nodes outside the targeted domain must not be reset", dcnID)
		}
	}
	if _, ok := got[staleTargetDcnID]; !ok {
		t.Errorf("missing reset row for stale node-registry entry %s — a sync in flight must not shrink the reset", staleTargetDcnID)
	}
	var firstResetAt time.Time
	for _, dcnID := range wantResetDcnIDs {
		resetAt, ok := got[dcnID]
		if !ok {
			t.Errorf("missing reset row for %s", dcnID)
			continue
		}
		if resetAt.Before(before) || resetAt.After(after) {
			t.Errorf("reset_at for %s = %v, outside workflow window [%v, %v]", dcnID, resetAt, before, after)
		}
		if firstResetAt.IsZero() {
			firstResetAt = resetAt
		} else if !resetAt.Equal(firstResetAt) {
			// All rows from a single pipeline_reset_domain call share the same workflow.Now(),
			// so the bulk insert must use a single timestamp across rows.
			t.Errorf("reset_at differs across nodes in same call: %v vs %v", firstResetAt, resetAt)
		}
	}

	scope := pipeline.PipelineScope{ScriptName: pipelineScriptName, EntrypointName: pipelineEntrypointName}

	// node_state cleared for the seeded target node.
	if _, stateErr := pipeline.GetNodeState(tenantCtx, env.Pool, seededNodeID, scope); !errors.Is(stateErr, pgx.ErrNoRows) {
		t.Fatalf("node_state after reset: err = %v, want pgx.ErrNoRows", stateErr)
	}

	// RESET marker appended, preserving the prior PHASE_FAILED transition.
	transitions, transErr := pipeline.GetNodeTransitions(tenantCtx, env.Pool, seededNodeID, scope)
	if transErr != nil {
		t.Fatalf("GetNodeTransitions: %v", transErr)
	}
	if len(transitions) != 2 || transitions[1].TransitionType != pipeline.NodeTransitionReset {
		t.Fatalf("transitions = %+v, want PHASE_FAILED then RESET", transitions)
	}
	if transitions[1].PipelineRunID != nil {
		t.Fatalf("reset marker pipeline_run_id = %v, want nil", transitions[1].PipelineRunID)
	}

	// Attribution is derived from the workflow rather than passed by the script, so the acting
	// operator lands in the audit trail as-is.
	var gotCreatedBy string
	if err := env.Pool.QueryRow(ctx, `
		SELECT created_by FROM screentest_pipeline_resets
		WHERE script_name = $1 AND entrypoint_name = $2 AND datacenter_node_id = $3`,
		pipelineScriptName, pipelineEntrypointName, seededNodeID).Scan(&gotCreatedBy); err != nil {
		t.Fatalf("query created_by: %v", err)
	}
	if gotCreatedBy != "test-actor@example.com" {
		t.Errorf("created_by = %q, want the acting operator", gotCreatedBy)
	}

	// A run with no operator behind it -- what a scheduled reset looks like -- records the
	// default user rather than an empty created_by the store would reject.
	unattributedRun := env.RunWorkflow("reset_helpers.star", "do_reset", map[string]any{
		"pipeline_script_name":     pipelineScriptName,
		"pipeline_entrypoint_name": pipelineEntrypointName,
		"hostname":                 representativeHostname,
	})
	if err := unattributedRun.Get(ctx, nil); err != nil {
		t.Fatalf("unattributed pipeline_reset_domain workflow: %v", err)
	}
	if err := env.Pool.QueryRow(ctx, `
		SELECT created_by FROM screentest_pipeline_resets
		WHERE script_name = $1 AND entrypoint_name = $2 AND datacenter_node_id = $3
		ORDER BY reset_at DESC LIMIT 1`,
		pipelineScriptName, pipelineEntrypointName, seededNodeID).Scan(&gotCreatedBy); err != nil {
		t.Fatalf("query created_by after unattributed reset: %v", err)
	}
	if gotCreatedBy != store.DefaultUser {
		t.Errorf("created_by = %q, want %q", gotCreatedBy, store.DefaultUser)
	}
}

func TestScreenTest_PipelineResetDomainTest(t *testing.T) {
	t.Parallel()

	helperScript := `
def do_reset_test(pipeline_script_name, pipeline_entrypoint_name, test_script_name, test_workflow_name, phase, hostname):
	"""
	Calls pipeline_reset_domain_test for one test in the domain containing hostname.

	Args:
		pipeline_script_name: string, The name of the pipeline script.
		pipeline_entrypoint_name: string, The entrypoint name of the pipeline workflow.
		test_script_name: string, The screen test script name to reset.
		test_workflow_name: string, The screen test workflow name to reset.
		phase: string, The pipeline phase the test belongs to.
		hostname: string, Any hostname in the target domain.
	"""
	result = screentest.pipeline_reset_domain_test(pipeline_script_name, pipeline_entrypoint_name, test_script_name, test_workflow_name, phase, hostname)
	if len(result.reset_hostnames) != 3:
		fail("reset_hostnames = %s, want 3 entries" % result.reset_hostnames)
	# T01 and T03 are parked FAILED and move; T02 is already re-running and only gets the cutoff.
	outcomes = {node["hostname"]: node["outcome"] for node in result.reset_hostnames_details}
	if outcomes != {"topo72001-T01": "flipped", "topo72001-T02": "already_in_progress", "topo72001-T03": "flipped"}:
		fail("reset_hostnames_details outcomes = %s" % outcomes)
	if len(result.skipped) != 0:
		fail("skipped = %s, want none" % result.skipped)
	if result.reset_at == "":
		fail("reset_at is empty")

register_workflow(do_reset_test)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"reset_test_helpers.star": helperScript,
	}, ``)

	ctx := context.Background()
	targetHostnames := []string{"topo72001-T01", "topo72001-T02"}
	targetDcnIDs := []string{"test-cluster-topo72001-T01", "test-cluster-topo72001-T02"}
	staleTargetHostname := "topo72001-T03"
	staleTargetDcnID := "test-cluster-topo72001-T03"
	otherHostnames := []string{"topo72002-T01", "topo72002-T02"}
	otherDcnIDs := []string{"test-cluster-topo72002-T01", "test-cluster-topo72002-T02"}

	registryRows := []struct {
		hostname         string
		datacenterNodeID string
		syncStatus       string
	}{
		{targetHostnames[0], targetDcnIDs[0], "current"},
		{targetHostnames[1], targetDcnIDs[1], "current"},
		{staleTargetHostname, staleTargetDcnID, "stale"},
		{otherHostnames[0], otherDcnIDs[0], "current"},
		{otherHostnames[1], otherDcnIDs[1], "current"},
	}
	for i, row := range registryRows {
		ip := fmt.Sprintf("10.0.1.%d", i+1)
		if _, err := env.Pool.Exec(ctx, `
			INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, ip, version, tags, sync_status, last_synced_at)
			VALUES ($1, 'test-cluster', $2, $3, 0, '{}', $4, now())`, row.datacenterNodeID, row.hostname, ip, row.syncStatus); err != nil {
			t.Fatalf("insert datacenter_nodes: %v", err)
		}
	}

	topologyBlocks := []struct {
		index   int
		name    string
		pattern string
		size    int
	}{
		{0, "topo72001", "topo72001-T[01-03]", 3},
		{1, "topo72002", "topo72002-T[01-02]", 2},
	}
	for _, b := range topologyBlocks {
		if _, err := env.Pool.Exec(ctx, `
			INSERT INTO slurm_topology_blocks (cluster_id, index, name, pattern, size)
			VALUES ('test-cluster', $1, $2, $3, $4)`, b.index, b.name, b.pattern, b.size); err != nil {
			t.Fatalf("insert slurm_topology_blocks (%s): %v", b.name, err)
		}
	}

	const representativeHostname = "topo72001-T01"
	const pipelineScriptName = "break_fix.star"
	const pipelineEntrypointName = "break_fix_main"

	pipelineRunID := seedPipelineRun(t, env, pipelineScriptName, pipelineEntrypointName)
	tenantCtx := tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String())

	// Park every domain node at MRST so the auto-expanded reset validates. The stale registry
	// entry is included: a sync in flight marks nodes stale without taking them out of the
	// pipeline, so the reset must still cover it. targetDcnIDs[1] is parked IN_PROGRESS rather
	// than FAILED — both count as parked, and a reset that lands mid-rerun must cover it too
	// while reporting that its projection needed no change.
	resetDcnIDs := append(append([]string{}, targetDcnIDs...), staleTargetDcnID)
	alreadyRunningDcnID := targetDcnIDs[1]
	for _, dcnID := range resetDcnIDs {
		phaseStatus := pipeline.PhaseStatusFailed
		transitionType := pipeline.NodeTransitionPhaseFailed
		if dcnID == alreadyRunningDcnID {
			phaseStatus = pipeline.PhaseStatusInProgress
			transitionType = pipeline.NodeTransitionPhaseStarted
		}
		if _, _, err := pipeline.ApplyNodeTransition(
			tenantCtx,
			env.Pool,
			pipeline.NodeTransitionArgs{
				PipelineRunID:    pipelineRunID,
				DatacenterNodeID: dcnID,
				TransitionType:   transitionType,
				Phase:            pipeline.PhaseMRST,
				ReasonCode:       pipeline.ReasonCodeNone,
			},
			pipeline.NodeStateArgs{
				DatacenterNodeID:   dcnID,
				CurrentPhase:       pipeline.PhaseMRST,
				CurrentPhaseStatus: phaseStatus,
				NextStep:           pipeline.PhaseMRST,
			},
		); err != nil {
			t.Fatalf("seed node_state for %s: %v", dcnID, err)
		}
	}

	// The reset refuses a test target with no history, so record the failed MRST run the
	// parked nodes are being reset for, in the shape production writes it: the orchestration's
	// run owns the screentest_runs row and a node-less event, while each node's event is a group
	// row under the validation child run, tied back only by orchestration_id.
	const mrstOrchestrationID = 8000
	if _, err := env.Pool.Exec(ctx, `
		INSERT INTO screentest_runs
			(tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection,
			 max_parallel_tests, requested_by, created_at, updated_at)
		VALUES ($1, 'mrst-wf', 'mrst-run', 'hobbits.star', 'screen_test_multi_rack_screen_test',
			'{}', 1, 'test-actor@example.com', now(), now())`, tenant.DefaultTenantUUID); err != nil {
		t.Fatalf("insert screentest_runs: %v", err)
	}
	if _, err := env.Pool.Exec(ctx, `
		INSERT INTO screentest_history
			(tenant_uuid, occurred_at, orchestration_id, entity_type, test_kind, event_type, workflow_id, run_id)
		VALUES ($1, now(), $2, 'orchestration', 'screen_test_multi_rack_screen_test',
			'FAILED', 'mrst-wf', 'mrst-run')`,
		tenant.DefaultTenantUUID, mrstOrchestrationID); err != nil {
		t.Fatalf("insert orchestration screentest_history: %v", err)
	}
	for _, dcnID := range resetDcnIDs {
		if _, err := env.Pool.Exec(ctx, `
			INSERT INTO screentest_history
				(tenant_uuid, occurred_at, orchestration_id, phase_number, group_id, datacenter_node_id,
				 entity_type, test_kind, event_type, workflow_id, run_id)
			VALUES ($1, now(), $2, 1, 'g1', $3, 'group', 'screen_test_multi_rack_screen_test',
				'FAILED', 'mrst-validation-wf', 'mrst-validation-run')`,
			tenant.DefaultTenantUUID, mrstOrchestrationID, dcnID); err != nil {
			t.Fatalf("insert screentest_history for %s: %v", dcnID, err)
		}
	}

	resetRun := env.RunWorkflow("reset_test_helpers.star", "do_reset_test", map[string]any{
		"pipeline_script_name":     pipelineScriptName,
		"pipeline_entrypoint_name": pipelineEntrypointName,
		"test_script_name":         "hobbits.star",
		"test_workflow_name":       "multi_rack_screen_test",
		"phase":                    "MRST",
		"hostname":                 representativeHostname,
	}, WithActor("test-actor@example.com"))
	if err := resetRun.Get(ctx, nil); err != nil {
		t.Fatalf("pipeline_reset_domain_test workflow: %v", err)
	}

	// Cutoffs written for both resolvable nodes, each carrying the test target. The binding
	// normalizes test_workflow_name via createEntrypointName ("screen_test_" prefix).
	rows, err := env.Pool.Query(ctx, `
		SELECT datacenter_node_id, test_script_name, test_workflow_name
		FROM screentest_pipeline_resets
		WHERE script_name = $1 AND entrypoint_name = $2
		ORDER BY datacenter_node_id`, pipelineScriptName, pipelineEntrypointName)
	if err != nil {
		t.Fatalf("query reset rows: %v", err)
	}
	defer rows.Close()

	gotTargets := make(map[string]string)
	for rows.Next() {
		var dcnID string
		var testScript, testWorkflow *string
		if err := rows.Scan(&dcnID, &testScript, &testWorkflow); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if testScript == nil || *testScript != "hobbits.star" {
			t.Errorf("%s test_script_name = %v, want hobbits.star", dcnID, testScript)
		}
		if testWorkflow == nil {
			t.Fatalf("%s test_workflow_name is NULL, want a value", dcnID)
		}
		gotTargets[dcnID] = *testWorkflow
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}

	if len(gotTargets) != len(resetDcnIDs) {
		t.Fatalf("want %d reset rows, got %d (%v)", len(resetDcnIDs), len(gotTargets), gotTargets)
	}
	for _, dcnID := range resetDcnIDs {
		if got := gotTargets[dcnID]; got != "screen_test_multi_rack_screen_test" {
			t.Errorf("%s test_workflow_name = %q, want screen_test_multi_rack_screen_test", dcnID, got)
		}
	}
	if _, ok := gotTargets[staleTargetDcnID]; !ok {
		t.Errorf("missing reset row for stale node-registry entry %s — a sync in flight must not shrink the reset", staleTargetDcnID)
	}
	for _, dcnID := range otherDcnIDs {
		if _, ok := gotTargets[dcnID]; ok {
			t.Errorf("unexpected reset row for %s — nodes outside the targeted domain must not be reset", dcnID)
		}
	}

	scope := pipeline.PipelineScope{ScriptName: pipelineScriptName, EntrypointName: pipelineEntrypointName}

	// Projection flipped to IN_PROGRESS (not cleared), phase and next_step preserved.
	for _, dcnID := range resetDcnIDs {
		state, stateErr := pipeline.GetNodeState(tenantCtx, env.Pool, dcnID, scope)
		if stateErr != nil {
			t.Fatalf("GetNodeState(%s): %v", dcnID, stateErr)
		}
		if state.CurrentPhaseStatus != pipeline.PhaseStatusInProgress {
			t.Errorf("%s current_phase_status = %q, want IN_PROGRESS", dcnID, state.CurrentPhaseStatus)
		}
		if state.CurrentPhase != pipeline.PhaseMRST || state.NextStep != pipeline.PhaseMRST {
			t.Errorf("%s phase/next_step changed: phase=%q next=%q", dcnID, state.CurrentPhase, state.NextStep)
		}
	}

	// RESET marker appended after the seeded PHASE_FAILED transition.
	transitions, transErr := pipeline.GetNodeTransitions(tenantCtx, env.Pool, targetDcnIDs[0], scope)
	if transErr != nil {
		t.Fatalf("GetNodeTransitions: %v", transErr)
	}
	if len(transitions) != 2 || transitions[1].TransitionType != pipeline.NodeTransitionReset {
		t.Fatalf("want a trailing RESET transition, got %+v", transitions)
	}
}

// seedPipelineRun inserts a script_workflow_runs row and a screentest_pipeline_runs row anchored
// to the test tenant. Returns the pipeline_run_id for use as the apply_node_transition parameter
func seedPipelineRun(t *testing.T, env *TestEnvironment, scriptName, entrypointName string) int64 {
	t.Helper()
	ctx := t.Context()
	var swrID int64
	if err := env.Pool.QueryRow(ctx, `
		INSERT INTO script_workflow_runs (workflow_id, run_id, script_name, script_sha256, started_at, status, indexed_by_version)
		VALUES (@workflow_id, @run_id, @script_name, @script_sha256, NOW(), 'COMPLETED', 1)
		RETURNING id`,
		pgx.NamedArgs{
			"workflow_id":   "wf-apply-transition-" + entrypointName,
			"run_id":        "run-apply-transition-" + entrypointName,
			"script_name":   scriptName,
			"script_sha256": "sha-apply-transition",
		},
	).Scan(&swrID); err != nil {
		t.Fatalf("insert script_workflow_runs: %v", err)
	}
	var pipelineRunID int64
	if err := env.Pool.QueryRow(ctx, `
		INSERT INTO screentest_pipeline_runs (tenant_uuid, script_workflow_run_id, script_name, entrypoint_name)
		SELECT tenant_uuid, id, @script_name, @entrypoint_name
		FROM script_workflow_runs WHERE id = @script_workflow_run_id
		RETURNING id`,
		pgx.NamedArgs{
			"script_name":            scriptName,
			"entrypoint_name":        entrypointName,
			"script_workflow_run_id": swrID,
		},
	).Scan(&pipelineRunID); err != nil {
		t.Fatalf("insert screentest_pipeline_runs: %v", err)
	}
	return pipelineRunID
}

// apply_node_transition end-to-end via the typed constructors: hostname → dcn resolved
// via node registry, then transition + state both land in the database.
func TestScreenTest_ApplyNodeTransition_HappyPath(t *testing.T) {
	t.Parallel()

	helperScript := `
def drive_transition(pipeline_run_id, hostname):
	"""Records one PHASE_STARTED transition for a node.

	Args:
		pipeline_run_id: int, the pre-seeded pipeline run anchor.
		hostname: string, the node's hostname; resolved to datacenter_node_id via node registry.
	"""
	screentest.apply_node_transition(
		screentest.pipeline_node_transition_args(
			pipeline_run_id,
			hostname,
			"PHASE_STARTED",
			"SNST",
			test_workflow_name = "single_node_screen_test",
		),
		screentest.pipeline_node_state_args(
			hostname,
			"SNST",
			"IN_PROGRESS",
			"SNST",
			current_test_workflow_name = "single_node_screen_test",
		),
	)

register_workflow(drive_transition)
`
	env := setupScreenTestEnvExtended(t, map[string]string{
		"apply_node_transition_test.star": helperScript,
	}, ``)

	const hostname = "apply-node-transition-happy-host"
	const datacenterNodeID = "dcn-apply-node-transition-happy"
	seedRegistryNodeIDs(t, t.Context(), env, map[string]string{hostname: datacenterNodeID})
	pipelineRunID := seedPipelineRun(t, env, "apply_node_transition_test.star", "drive_transition")

	run := env.RunWorkflow("apply_node_transition_test.star", "drive_transition", map[string]any{
		"pipeline_run_id": pipelineRunID,
		"hostname":        hostname,
	}, WithActor("test-actor@example.com"))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("drive_transition workflow: %v", err)
	}

	ctx := t.Context()
	transitionFilter := pgx.NamedArgs{
		"pipeline_run_id":    pipelineRunID,
		"datacenter_node_id": datacenterNodeID,
	}
	var transitionCount int
	if err := env.Pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM screentest_pipeline_node_transitions
		WHERE pipeline_run_id = @pipeline_run_id AND datacenter_node_id = @datacenter_node_id`,
		transitionFilter).Scan(&transitionCount); err != nil {
		t.Fatalf("count transitions: %v", err)
	}
	if transitionCount != 1 {
		t.Fatalf("transition count = %d, want 1", transitionCount)
	}

	var transitionType, transitionPhase, transitionHostname, transitionTestWorkflow string
	if err := env.Pool.QueryRow(ctx, `
		SELECT transition_type::text, phase::text, hostname, test_workflow_name
		FROM screentest_pipeline_node_transitions
		WHERE pipeline_run_id = @pipeline_run_id AND datacenter_node_id = @datacenter_node_id`,
		transitionFilter).Scan(&transitionType, &transitionPhase, &transitionHostname, &transitionTestWorkflow); err != nil {
		t.Fatalf("query transition: %v", err)
	}
	if transitionType != "PHASE_STARTED" {
		t.Errorf("transition_type = %s, want PHASE_STARTED", transitionType)
	}
	if transitionPhase != "SNST" {
		t.Errorf("phase = %s, want SNST", transitionPhase)
	}
	if transitionHostname != hostname {
		t.Errorf("hostname = %s, want %s", transitionHostname, hostname)
	}
	if transitionTestWorkflow != "single_node_screen_test" {
		t.Errorf("test_workflow_name = %s, want single_node_screen_test", transitionTestWorkflow)
	}

	var stateCurrentPhase, stateCurrentPhaseStatus, stateNextStep, stateTestWorkflow string
	var lastTransitionID int64
	if err := env.Pool.QueryRow(ctx, `
		SELECT current_phase::text, current_phase_status::text, next_step::text, current_test_workflow_name, last_transition_id
		FROM screentest_pipeline_node_state
		WHERE datacenter_node_id = @datacenter_node_id`,
		pgx.NamedArgs{"datacenter_node_id": datacenterNodeID}).Scan(&stateCurrentPhase, &stateCurrentPhaseStatus, &stateNextStep, &stateTestWorkflow, &lastTransitionID); err != nil {
		t.Fatalf("query node_state: %v", err)
	}
	if stateCurrentPhase != "SNST" {
		t.Errorf("state current_phase = %s, want SNST", stateCurrentPhase)
	}
	if stateCurrentPhaseStatus != "IN_PROGRESS" {
		t.Errorf("state current_phase_status = %s, want IN_PROGRESS", stateCurrentPhaseStatus)
	}
	if stateNextStep != "SNST" {
		t.Errorf("state next_step = %s, want SNST", stateNextStep)
	}
	if stateTestWorkflow != "single_node_screen_test" {
		t.Errorf("state current_test_workflow_name = %s, want single_node_screen_test", stateTestWorkflow)
	}

	var transitionRowID int64
	if err := env.Pool.QueryRow(ctx, `
		SELECT id FROM screentest_pipeline_node_transitions
		WHERE pipeline_run_id = @pipeline_run_id AND datacenter_node_id = @datacenter_node_id`,
		transitionFilter).Scan(&transitionRowID); err != nil {
		t.Fatalf("query transition id: %v", err)
	}
	if lastTransitionID != transitionRowID {
		t.Errorf("state last_transition_id = %d, want %d (matching transition row)", lastTransitionID, transitionRowID)
	}
}

// Identity miss: hostname not in Node Registry. apply_node_transition logs a warning and returns
// success; the pipeline run does not fail just because the dashboard cannot identify the node.
func TestScreenTest_ApplyNodeTransition_MissingIdentitySkips(t *testing.T) {
	t.Parallel()

	helperScript := `
def drive_missing_identity(pipeline_run_id, hostname):
	"""Records a transition for a hostname with no current node registry entry.

	Args:
		pipeline_run_id: int, the pre-seeded pipeline run anchor.
		hostname: string, a hostname intentionally missing from node registry.
	"""
	screentest.apply_node_transition(
		screentest.pipeline_node_transition_args(
			pipeline_run_id,
			hostname,
			"PHASE_STARTED",
			"SNST",
		),
		screentest.pipeline_node_state_args(
			hostname,
			"SNST",
			"IN_PROGRESS",
			"SNST",
		),
	)

register_workflow(drive_missing_identity)
`
	env := setupScreenTestEnvExtended(t, map[string]string{
		"apply_node_transition_missing_identity.star": helperScript,
	}, ``)

	const hostname = "hostname-not-in-node-registry"
	// Intentionally do NOT seed a node registry row for this hostname.
	pipelineRunID := seedPipelineRun(t, env, "apply_node_transition_missing_identity.star", "drive_missing_identity")

	run := env.RunWorkflow("apply_node_transition_missing_identity.star", "drive_missing_identity", map[string]any{
		"pipeline_run_id": pipelineRunID,
		"hostname":        hostname,
	}, WithActor("test-actor@example.com"))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("drive_missing_identity workflow: %v (activity should have warn+skipped, not errored)", err)
	}

	ctx := t.Context()
	var transitionCount int
	if err := env.Pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM screentest_pipeline_node_transitions WHERE pipeline_run_id = @pipeline_run_id`,
		pgx.NamedArgs{"pipeline_run_id": pipelineRunID}).Scan(&transitionCount); err != nil {
		t.Fatalf("count transitions: %v", err)
	}
	if transitionCount != 0 {
		t.Errorf("transition count = %d, want 0 (identity miss must not write a transition row)", transitionCount)
	}

	var stateCount int
	if err := env.Pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM screentest_pipeline_node_state`).Scan(&stateCount); err != nil {
		t.Fatalf("count node_states: %v", err)
	}
	if stateCount != 0 {
		t.Errorf("node_state count = %d, want 0 (identity miss must not write a projection row)", stateCount)
	}
}

// get_or_create_pipeline_run end-to-end: a workflow invokes the binding twice from
// inside its own Temporal context. Verifies the activity:
//   - Resolves the workflow's (workflow_id, run_id) to the script_workflow_runs BIGSERIAL
//     via store.GetWorkflowRun
//   - Creates exactly one screentest_pipeline_runs row anchored to that BIGSERIAL
//   - Is idempotent: the second call returns the same row (no second insert)
func TestScreenTest_GetOrCreatePipelineRun(t *testing.T) {
	t.Parallel()

	helperScript := `
def create_pipeline_run_twice():
	"""
	Calls screentest.get_or_create_pipeline_run twice from the same workflow run.
	The second call should hit the ON CONFLICT path and return the same anchor row.
	"""
	screentest.get_or_create_pipeline_run(pipeline_wf.script, pipeline_wf.name)
	screentest.get_or_create_pipeline_run(pipeline_wf.script, pipeline_wf.name)

pipeline_wf = register_workflow(create_pipeline_run_twice)
`

	env := setupScreenTestEnvExtended(t, map[string]string{
		"pipeline_run_helpers.star": helperScript,
	}, ``)

	ctx := context.Background()

	run := env.RunWorkflow("pipeline_run_helpers.star", "create_pipeline_run_twice", nil,
		WithActor("test-actor@example.com"))
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("create_pipeline_run_twice workflow: %v", err)
	}

	// Exactly one row in screentest_pipeline_runs — idempotency held across the two calls.
	var rowCount int
	if err := env.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM screentest_pipeline_runs`).Scan(&rowCount); err != nil {
		t.Fatalf("count pipeline_runs: %v", err)
	}
	if rowCount != 1 {
		t.Fatalf("screentest_pipeline_runs row count = %d, want 1 (two calls must produce one row)", rowCount)
	}

	// The pipeline_run row is anchored to the workflow's script_workflow_runs BIGSERIAL,
	// not to some unrelated SWR. The activity resolves (workflow_id, run_id) via
	// store.GetWorkflowRun and passes the BIGSERIAL into pipeline.GetOrCreatePipelineRun.
	var anchoredSWRID, expectedSWRID int64
	var scriptName, entrypointName string
	if err := env.Pool.QueryRow(ctx,
		`SELECT script_workflow_run_id, script_name, entrypoint_name FROM screentest_pipeline_runs`).Scan(&anchoredSWRID, &scriptName, &entrypointName); err != nil {
		t.Fatalf("query pipeline run scope: %v", err)
	}
	if err := env.Pool.QueryRow(ctx, `
		SELECT id FROM script_workflow_runs
		WHERE workflow_id = $1 AND run_id = $2`, run.GetID(), run.GetRunID()).Scan(&expectedSWRID); err != nil {
		t.Fatalf("query script_workflow_runs (workflow_id=%s, run_id=%s): %v", run.GetID(), run.GetRunID(), err)
	}
	if anchoredSWRID != expectedSWRID {
		t.Errorf("anchored script_workflow_run_id = %d, want %d (must match the workflow's BIGSERIAL)",
			anchoredSWRID, expectedSWRID)
	}
	if scriptName != "pipeline_run_helpers.star" {
		t.Errorf("script_name = %q, want %q", scriptName, "pipeline_run_helpers.star")
	}
	if entrypointName != "create_pipeline_run_twice" {
		t.Errorf("entrypoint_name = %q, want %q", entrypointName, "create_pipeline_run_twice")
	}
}
