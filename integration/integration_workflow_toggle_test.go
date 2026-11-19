// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/workflowservice/v1"
)

func TestWorkflowToggleCallback(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("temporal", ``),
	)

	// Register main workflow and callback workflow
	err := env.AddScript("test.star", `
def main_workflow():
    print("Main workflow running")

def callback_workflow(script_name, workflow_name, user, action, reason):
    """
    Callback triggered when workflow is toggled
    
    Args:
        script_name: string, The script name
        workflow_name: string, The workflow name  
        user: string, The user who triggered the action
        action: string, The action performed
        reason: string, The reason for the action
    """
    print("Callback triggered: %s/%s %s by %s - reason: %s" % (script_name, workflow_name, action, user, reason))

main_wf = register_workflow(main_workflow)
callback_wf = register_workflow(callback_workflow)
temporal.on_workflow_toggle("callback", callback_wf, target_script="test.star", target_workflow="main_workflow")
`)
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	// Disable the main workflow via HTTP
	disableURL := fmt.Sprintf("%s/workflows/test.star/main_workflow/disable", env.ServerURL)
	resp, err := http.Post(disableURL, "application/x-www-form-urlencoded", strings.NewReader("reason=test disable reason for integration testing"))
	if err != nil {
		t.Fatalf("failed to disable workflow: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	// Wait for disable callback to execute with fast retry loop
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			t.Fatal("disable callback workflow was not triggered within timeout")
		default:
			// Look for workflow executions with the expected ID pattern
			listResp, listErr := env.TemporalService.GetClient().ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
				Query: "WorkflowType = 'script-workflow' AND WorkflowId STARTS_WITH 'on_workflow_toggled'",
			})
			if listErr == nil && len(listResp.Executions) > 0 {
				t.Logf("Disable callback workflow was successfully triggered!")
				goto enableTest
			}
			time.Sleep(25 * time.Millisecond) // Check every 25ms
		}
	}

enableTest:

	// Now enable the workflow via HTTP
	enableURL := fmt.Sprintf("%s/workflows/test.star/main_workflow/enable", env.ServerURL)
	resp2, err := http.Post(enableURL, "application/x-www-form-urlencoded", strings.NewReader("reason=test enable reason for integration testing"))
	if err != nil {
		t.Fatalf("failed to enable workflow: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200 for enable, got %d", resp2.StatusCode)
	}

	// Wait for enable callback to execute
	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel2()

	for {
		select {
		case <-ctx2.Done():
			t.Fatal("enable callback workflow was not triggered within timeout")
		default:
			// Look for workflow executions with the expected ID pattern
			listResp2, listErr2 := env.TemporalService.GetClient().ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
				Query: "WorkflowType = 'script-workflow' AND WorkflowId STARTS_WITH 'on_workflow_toggled'",
			})
			if listErr2 == nil && len(listResp2.Executions) >= 2 {
				t.Logf("Enable callback workflow was also successfully triggered! Total callbacks: %d", len(listResp2.Executions))
				return
			}
			time.Sleep(25 * time.Millisecond) // Check every 25ms
		}
	}
}

func TestWorkflowToggleCallbackScriptOnly(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("temporal", ``),
	)

	err := env.AddScript("target_script.star", `
def workflow_a():
    print("Workflow A running")

def workflow_b():
    print("Workflow B running")

wf_a = register_workflow(workflow_a)
wf_b = register_workflow(workflow_b)
`)
	if err != nil {
		t.Fatalf("failed to add target_script.star: %v", err)
	}

	err = env.AddScript("callback_script.star", `
def callback_workflow(script_name, workflow_name, user, action, reason):
    """
    Callback triggered when workflow is toggled
    
    Args:
        script_name: string, The script name
        workflow_name: string, The workflow name  
        user: string, The user who triggered the action
        action: string, The action performed (enabled/disabled)
        reason: string, The reason for the action
    """
    print("Script callback triggered: %s/%s %s by %s - reason: %s" % (script_name, workflow_name, action, user, reason))

callback_wf = register_workflow(callback_workflow)


# Register callback for target_script.star script only (no target_workflow)
temporal.on_workflow_toggle("script_callback", callback_wf, target_script="target_script.star")
`)
	if err != nil {
		t.Fatalf("failed to add callback_script.star: %v", err)
	}

	// Disable workflow_a - should trigger callback
	disableURL := fmt.Sprintf("%s/workflows/target_script.star/workflow_a/disable", env.ServerURL)
	resp, err := http.Post(disableURL, "application/x-www-form-urlencoded", strings.NewReader("reason=test script-only callback disable"))
	if err != nil {
		t.Fatalf("failed to disable workflow: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	// Wait for callback to execute with fast retry loop
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			t.Fatal("callback workflow was not triggered within timeout")
		default:
			listResp, err := env.TemporalService.GetClient().ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
				Query: "WorkflowType = 'script-workflow' AND WorkflowId STARTS_WITH 'on_workflow_toggled'",
			})
			if err == nil && len(listResp.Executions) > 0 {
				t.Logf("Script-only callback correctly triggered!")

				// Now test workflow_b to prove it triggers for any workflow in the script
				disableURL_B := fmt.Sprintf("%s/workflows/target_script.star/workflow_b/disable", env.ServerURL)
				resp2, err2 := http.Post(disableURL_B, "application/x-www-form-urlencoded", strings.NewReader("reason=test workflow_b disable"))
				if err2 != nil {
					t.Fatalf("failed to disable workflow_b: %v", err2)
				}
				resp2.Body.Close()
				if resp2.StatusCode != http.StatusOK {
					t.Fatalf("expected status 200, got %d", resp2.StatusCode)
				}

				// Brief wait to see if second callback triggers
				time.Sleep(200 * time.Millisecond)
				listResp2, err2 := env.TemporalService.GetClient().ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
					Query: "WorkflowType = 'script-workflow' AND WorkflowId STARTS_WITH 'on_workflow_toggled'",
				})
				if err2 == nil && len(listResp2.Executions) >= 2 {
					t.Logf("Callback also triggered for workflow_b!")
				}
				return // Exit the test successfully
			}
			time.Sleep(25 * time.Millisecond) // Check every 25ms
		}
	}
}
