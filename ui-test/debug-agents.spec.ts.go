// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package uitest

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration"
	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/llmsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/agent"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// Test labels - must match the TypeScript tests
const (
	TestAgentLabel      = "test-diagnostic-agent"
	TestAgentErrorLabel = "test-error-agent"
)

var llmSimulator *llmsim.LLMSimulator

// agentTestScript is the Starlark script that runs successfully
const agentTestScript = `
def check_node_health():
	'''Check the health status of a node'''
	return {"status": "degraded", "services": [{"name": "kubelet", "status": "running"}, {"name": "docker", "status": "stopped"}]}

def restart_service():
	'''Restart a service on the node'''
	return {"success": True, "message": "Service docker restarted successfully"}

def collect_logs():
	'''Collect diagnostic logs from the node'''
	return {"logs": ["System started", "Docker stopped unexpectedly", "Recovery initiated"]}

def main_fn():
	"""Run diagnostic agent workflow for UI testing.

	Returns:
	    any: workflow result.
	"""
	
	tools = [check_node_health, restart_service, collect_logs]
	
	problem_prompt = """Please diagnose the issue with node test-node-001. 
Check its health status and determine if any services need to be restarted."""
	
	choices = {
		"OK": "Everything is working correctly",
		"ERROR": "Something went wrong",
		"RETRY": "Need to retry the operation"
	}
	
	result = agent.execute(
		problem_prompt, 
		choices, 
		tools, 
		{},
		label="test-diagnostic-agent"
	)
	
	return result

register_workflow(main_fn)
`

// agentErrorScript is the Starlark script that encounters errors
const agentErrorScript = `
def trigger_error():
	'''Intentionally trigger an error for testing error handling'''
	fail("TEST_ERROR: This error was intentionally triggered to verify error handling in the UI")

def safe_operation():
	'''Perform a safe operation'''
	return {"status": "ok"}

def error_workflow():
	"""Run agent workflow that will encounter errors.

	Returns:
	    any: workflow result.
	"""
	
	tools = [trigger_error, safe_operation]
	
	problem_prompt = """Please trigger an error to test error handling."""
	
	choices = {
		"OK": "Test passed",
		"ERROR": "Error was triggered as expected"
	}
	
	result = agent.execute(
		problem_prompt, 
		choices, 
		tools, 
		{},
		label="test-error-agent"
	)
	
	return result

register_workflow(error_workflow)
`

// llmResponses for the successful workflow
var llmResponsesSuccess = []string{
	`I'll start by checking the node health status.

` + "```starlark" + `
check_node_health()
` + "```",

	`The node health check shows that the Docker service is stopped. Let me restart it.

` + "```starlark" + `
restart_service()
` + "```",

	`The Docker service has been successfully restarted. The node should now be healthy.

` + "```starlark" + `
choose("OK", "Successfully diagnosed the issue and resolved it. The Docker service was stopped and has been restarted.")
` + "```",
}

// llmResponsesError for the error workflow - will call the tool that triggers an error
var llmResponsesError = []string{
	`I'll trigger an error to test error handling.

` + "```starlark" + `
trigger_error()
` + "```",

	`The error was triggered as expected. Reporting this as an error condition.

` + "```starlark" + `
choose("ERROR", "Error was triggered as expected for testing purposes.")
` + "```",
}

func init() {
	RegisterBeforeEnvStartedSetup("debug-agents.spec.ts", func() []integration.TestOption {
		// Combine responses: success workflow first, then error workflow
		allResponses := append(llmResponsesSuccess, llmResponsesError...)
		allResponses = append(allResponses,
			"```starlark\napproved_action()\n```",
		)

		var err error
		llmSimulator, err = llmsim.NewLLMSimulator(allResponses)
		if err != nil {
			panic("Failed to create LLM simulator: " + err.Error())
		}

		llmSimulator.SetTokenUsage(100, 20)
		_, err = llmSimulator.Start(&testing.T{})
		if err != nil {
			panic("Failed to start LLM simulator: " + err.Error())
		}

		return []integration.TestOption{
			integration.WithTestUserRole("admin"),
			integration.WithModuleConfig("llm", llmSimulator.GetModuleConfig()),
			integration.WithModuleConfig("agent", `
max_iterations = 10
require_approval = true`),
			integration.WithModuleConfig("signalstore", ``),
			integration.WithScript("agent_ui_test.star", agentTestScript),
			integration.WithScript("agent_error_test.star", agentErrorScript),
		}
	})

	RegisterAfterEnvStartedSetup("debug-agents.spec.ts", func(env *integration.TestEnvironment) {
		ctx := context.Background()

		// Run the successful workflow first
		wfRun := env.RunWorkflow("agent_ui_test.star", "main_fn", nil)
		err := wfRun.Get(ctx, nil)
		if err != nil {
			env.T.Fatalf("Successful agent workflow failed: %v", err)
		}
		env.T.Logf("Successful workflow completed: %s / %s", wfRun.GetID(), wfRun.GetRunID())
		query, err := env.TemporalService.GetClient().QueryWorkflow(ctx, wfRun.GetID(), wfRun.GetRunID(), "main_fn:"+scriptrt.WorkFlowQueryName)
		if err != nil {
			env.T.Fatal(err)
		}
		var result agent.AgentWorkflowResults
		if err = query.Get(&result); err != nil {
			env.T.Fatal(err)
		}
		if result.TokensInput != 300 || result.TokensOutput != 60 || result.Model != "test-model" {
			env.T.Fatalf("unexpected agent result: %+v", result)
		}
		PassDataToPlaywrightTest(env.T, "debug-agents.spec.ts", map[string]string{
			"AGENT_MODEL":         result.Model,
			"AGENT_INPUT_TOKENS":  strconv.FormatInt(result.TokensInput, 10),
			"AGENT_OUTPUT_TOKENS": strconv.FormatInt(result.TokensOutput, 10),
		})

		// Run the error workflow second - this one will have tool errors but still complete
		errorWfRun := env.RunWorkflow("agent_error_test.star", "error_workflow", nil)
		err = errorWfRun.Get(ctx, nil)
		if err != nil {
			env.T.Fatalf("Error agent workflow failed unexpectedly: %v", err)
		}
		env.T.Logf("Error workflow completed: %s / %s", errorWfRun.GetID(), errorWfRun.GetRunID())

		// Each browser attempt needs a new workflow because approval consumes its pending call.
		env.MaestroMux.HandleFunc("POST /test/agent-approval/fixture", func(w http.ResponseWriter, r *http.Request) {
			approvalRun := env.RunDefaultTenantNativeWorkflow(agent.AgentWorkflowName, agent.AgentWorkflowArgs{
				InitialPrompt: "Run the pending test action after approval.",
				Choices:       map[string]string{"OK": "Approved action completed"},
				Label:         "test-approval-agent",
				Tools: []agent.RegisteredTool{{
					Name:             "approved_action",
					Docstring:        "Perform the approved action",
					ToolType:         agent.ToolTypeFunction,
					ApprovalRequired: true,
					Source:           "def approved_action():\n    return choose(\"OK\", \"APPROVED_ACTION_EXECUTED\")\n",
				}},
			})
			temporalClient := env.TemporalService.GetClient()
			if waitErr := temporaltest.WaitForTimerStarted(r.Context(), temporalClient, approvalRun); waitErr != nil {
				http.Error(w, waitErr.Error(), http.StatusInternalServerError)
				return
			}
			value, err := temporalClient.QueryWorkflow(r.Context(), approvalRun.GetID(), approvalRun.GetRunID(), "agent-approval-state")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			var state agent.ApprovalState
			if err = value.Get(&state); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if state.ProtocolVersion != 1 || state.Pending == nil || state.Pending.CallID == "" || state.Pending.Code != "approved_action()" {
				http.Error(w, "Approval workflow has no expected live proposal", http.StatusInternalServerError)
				return
			}

			w.Header().Set("Content-Type", "application/json")
			if err = json.NewEncoder(w).Encode(map[string]string{
				"AGENT_APPROVAL_WORKFLOW_ID": approvalRun.GetID(),
				"AGENT_APPROVAL_RUN_ID":      approvalRun.GetRunID(),
				"AGENT_APPROVAL_TENANT_ID":   tenant.DefaultTenantID,
				"AGENT_APPROVAL_CALL_ID":     state.Pending.CallID,
				"AGENT_APPROVAL_CODE":        state.Pending.Code,
			}); err != nil {
				env.Logger().ErrorContext(r.Context(), "write approval fixture", "error", err)
			}
		})
	})
}
