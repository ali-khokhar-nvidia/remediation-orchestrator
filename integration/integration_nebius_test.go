// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/neilotoole/slogt"
	enums "go.temporal.io/api/enums/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/nebiussim"
	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nebius"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func nebiusSimulatorTestOptions(t *testing.T, sim *nebiussim.NebiusSimulator) []TestOption {
	address, err := sim.Start(t)
	if err != nil {
		t.Fatalf("failed to start Nebius simulator: %v", err)
	}
	moduleName, config, err := sim.GetModuleConfigSnippet(address)
	if err != nil {
		t.Fatalf("failed to create Nebius simulator config: %v", err)
	}
	return []TestOption{
		WithModuleConfig(moduleName, config),
		WithModuleLoadOptionsForTest(moduleloader.WithConstructorForTest("nebius", nebius.ConstructForTest(nebius.WithSimulatorTransportForTest(address, sim.ClientTLS())))),
	}
}

func TestBasicNebius(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := nebiussim.NewNebiusSimulator(log)
	options := []TestOption{
		WithModuleConfig("signalstore", "disable_cleanup = true"),
		WithModuleConfig("testing", ``),
		WithScript("nebius_test.star", `
def test_nebius_operations():
	"""Test list_instances operation on Nebius instances"""
	
	# Test list_instances operation
	instance_names = nebius.list_instances()

	# Verify we get the expected instance names from the simulator
	testing.assert(11, len(instance_names))
	testing.assert("cpu-worker-00", instance_names[0].name)
	testing.assert("metadata-helper", instance_names[1].name)
	testing.assert("gpu-worker-01", instance_names[3].name)
	testing.assert("example-cluster", instance_names[3].labels["bcm_cluster"])
	testing.assert("maintenance-event-test", instance_names[3].maintenance_event_id)

register_workflow(test_nebius_operations)`),
	}
	options = append(options, nebiusSimulatorTestOptions(t, sim)...)
	env := NewTestEnvironment(t, options...)

	// Run the workflow
	workflowRun := env.RunWorkflow("nebius_test.star", "test_nebius_operations", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestNebiusMaintenanceEvent(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name              string
		script            string
		expectedWorkflows int
	}{
		{
			name: "no_filter_function",
			script: `
def set_pause_flag():
	featureflags.set_flag("pause_maintenance_workflow", True)

def unset_pause_flag():
	featureflags.set_flag("pause_maintenance_workflow", False)

register_workflow(set_pause_flag)
register_workflow(unset_pause_flag)

def handle_maintenance_event(instance):
    """Handle a maintenance event

    Args:
        instance: nebius.MnInstance, The instance undergoing maintenance
    """
    print("Starting maintenance event workflow for instance: %s" % instance.id)
    featureflags.poll_until_flag_disabled("pause_maintenance_workflow")
    print("Maintenance workflow completed for instance: %s" % instance.id)

maintenance_wf = register_workflow(handle_maintenance_event)
nebius.on_maintenance_event("maintenance_callback", maintenance_wf)`,
			expectedWorkflows: 1,
		},
		{
			name: "with_filter_excluding_gpu_worker",
			script: `
def set_pause_flag():
	featureflags.set_flag("pause_maintenance_workflow", True)

def unset_pause_flag():
	featureflags.set_flag("pause_maintenance_workflow", False)

register_workflow(set_pause_flag)
register_workflow(unset_pause_flag)

def handle_maintenance_event(instance):
    """Handle a maintenance event

    Args:
        instance: nebius.MnInstance, The instance undergoing maintenance
    """
    print("Starting maintenance event workflow for instance: %s" % instance.id)
    featureflags.poll_until_flag_disabled("pause_maintenance_workflow")
    print("Maintenance workflow completed for instance: %s" % instance.id)

def instance_filter(instance):
    """Filter function to exclude the maintenance test worker

    Args:
        instance: nebius.MnInstance, The instance to filter
    
    Returns:
        bool: True if instance should be processed, False otherwise
    """
    return instance.name != "gpu-worker-01"

maintenance_wf = register_workflow(handle_maintenance_event)
nebius.on_maintenance_event("maintenance_callback", maintenance_wf, instance_filter_fn=instance_filter)`,
			expectedWorkflows: 0,
		},
		{
			name: "with_exclude_instance_fn_excluding_gpu_worker",
			script: `
def set_pause_flag():
	featureflags.set_flag("pause_maintenance_workflow", True)

def unset_pause_flag():
	featureflags.set_flag("pause_maintenance_workflow", False)

register_workflow(set_pause_flag)
register_workflow(unset_pause_flag)

def handle_maintenance_event(instance):
    """Handle a maintenance event

    Args:
        instance: nebius.MnInstance, The instance undergoing maintenance
    """
    print("Starting maintenance event workflow for instance: %s" % instance.id)
    featureflags.poll_until_flag_disabled("pause_maintenance_workflow")
    print("Maintenance workflow completed for instance: %s" % instance.id)

def exclude_instance(instance):
    """Exclude function to exclude the maintenance test worker

    Args:
        instance: nebius.MnInstance, The instance to check
    
    Returns:
        bool: True if instance should be excluded, False otherwise
    """
    return instance.name == "gpu-worker-01"

maintenance_wf = register_workflow(handle_maintenance_event)
nebius.on_maintenance_event("maintenance_callback", maintenance_wf, exclude_instance_fn=exclude_instance)`,
			expectedWorkflows: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			log := slogt.New(t)

			sim := nebiussim.NewNebiusSimulator(log)
			options := []TestOption{
				WithModuleConfig("signalstore", "disable_cleanup = true"),
				WithModuleConfig("featureflags", ""),
				WithModuleConfig("testing", ``),
				WithScript("nebius_test.star", tc.script),
			}
			options = append(options, nebiusSimulatorTestOptions(t, sim)...)
			env := NewTestEnvironment(t, options...)

			// Pause the workflow so we can inspect a maintenance event handler in-progress
			if err := env.RunWorkflow("nebius_test.star", "set_pause_flag", nil).Get(context.Background(), nil); err != nil {
				t.Fatalf("Failed to set pause_maintenance_workflow flag: %v", err)
			}

			// trigger maintenance event poller schedule
			scheduleID := fmt.Sprintf("schedule_%s/%s_poller", "nebius", nebius.EntrypointTypeOnMaintenanceEvent)
			scheduledWorkflow := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
			if err := scheduledWorkflow.Get(t.Context(), nil); err != nil {
				t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleID, err)
			}

			// check that the expected number of workflows was triggered
			workflows, err := env.TemporalService.GetClient().ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
				PageSize: 100,
				Query:    fmt.Sprintf("WorkflowType = '%s' AND ExecutionStatus = %d", core.ScriptWorkflowName, enums.WORKFLOW_EXECUTION_STATUS_RUNNING),
			})
			if err != nil {
				t.Fatalf("failed to list workflows: %v", err)
			}
			for _, workflow := range workflows.Executions {
				t.Logf("Workflow: %s, %s, %s", workflow.Execution.WorkflowId, workflow.Status, workflow.ExecutionTime)
			}
			if len(workflows.Executions) != tc.expectedWorkflows {
				t.Fatalf("expected %d workflows to be running, got %d", tc.expectedWorkflows, len(workflows.Executions))
			}
			if tc.expectedWorkflows > 0 {
				RequireKeywordSearchAttributes(t, describeWorkflowRun(t, env, workflows.Executions[0].Execution.WorkflowId, workflows.Executions[0].Execution.RunId), map[string]string{
					"Hostname": "gpu-worker-01",
				})
			}

			// Unpause the workflow if any were started
			if tc.expectedWorkflows > 0 {
				if err := env.RunWorkflow("nebius_test.star", "unset_pause_flag", nil).Get(context.Background(), nil); err != nil {
					t.Fatalf("Failed to unset pause_maintenance_workflow flag: %v", err)
				}
			}
		})
	}
}
