// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	internalworker "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestAgentCompletionIndexesWorkflowUsage(t *testing.T) {
	for _, tc := range []struct {
		name          string
		codes         []string
		timeout       bool
		early         bool
		choice        string
		input, output int64
		model         string
	}{
		{"success", []string{"1", `choose("DONE", "done")`}, false, false, "DONE", 30, 3, "second-model"},
		{"exhausted", []string{"1", "1"}, false, false, "ERROR", 30, 3, "second-model"},
		{"agent reported error", []string{`choose("ERROR", "failed")`}, false, false, "ERROR", 10, 1, "first-model"},
		{"failed generation preserves last model", []string{"1", ""}, false, false, "ERROR", 10, 1, "first-model"},
		{"no successful generation", []string{""}, false, false, "ERROR", 0, 0, ""},
		{"approval timeout", []string{"act()"}, true, false, "TIMEOUT", 10, 1, "first-model"},
		{"before generation", []string{"1"}, false, true, "ERROR", 0, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			logger := slogt.New(t)
			mod, err := NewModule(ModuleConfig{MaxIterations: len(tc.codes), RequireApproval: tc.timeout, WorkflowTimeout: 5 * time.Second}, nil, scriptrt.NewREPL(scriptrt.NewRuntime(logger)), logger, internalworker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
			if err != nil {
				t.Fatal(err)
			}
			env.OnGetVersion(agentAmbientFeatureFlagsVersionKey, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			iteration := 0
			env.RegisterActivityWithOptions(func(context.Context, generateCodeArgs) (*generateCodeResult, error) {
				i := iteration
				iteration++
				if tc.codes[i] == "" {
					return nil, temporal.NewNonRetryableApplicationError("generation failed", "GenerationFailed", nil)
				}
				return &generateCodeResult{StarlarkCode: tc.codes[i], LLMInputTokens: (i + 1) * 10, LLMOutputTokens: i + 1, LLMModel: []string{"first-model", "second-model"}[i]}, nil
			}, activity.RegisterOptions{Name: "agent/generate_code"})
			env.RegisterActivityWithOptions(func(context.Context, indexRunArgs) (*struct{}, error) { return &struct{}{}, nil }, activity.RegisterOptions{Name: "agent/index_run"})
			env.RegisterActivityWithOptions(func(context.Context, indexMessageArgs) (*struct{}, error) { return &struct{}{}, nil }, activity.RegisterOptions{Name: "agent/index_message"})
			env.RegisterActivityWithOptions(func(context.Context, indexToolCallArgs) (*struct{}, error) { return &struct{}{}, nil }, activity.RegisterOptions{Name: "agent/index_tool_call"})
			env.RegisterActivityWithOptions(func(context.Context, indexStateUpdateArgs) (*struct{}, error) { return &struct{}{}, nil }, activity.RegisterOptions{Name: "agent/index_state_update"})
			var completed map[string]any
			env.RegisterActivityWithOptions(func(_ context.Context, args indexCompleteArgs) (*struct{}, error) {
				data, err := json.Marshal(args)
				if err != nil {
					return nil, err
				}
				err = json.Unmarshal(data, &completed)
				return &struct{}{}, err
			}, activity.RegisterOptions{Name: "agent/index_complete"})
			args := AgentWorkflowArgs{InitialPrompt: "test", Choices: map[string]string{"DONE": "done", "ERROR": "failed"}}
			if tc.timeout {
				args.Tools = []RegisteredTool{{Name: "act", ToolType: ToolTypeFunction, ApprovalRequired: true, Source: "def act():\n    return 1\n"}}
			}
			if tc.early {
				args.Tools = []RegisteredTool{{Name: "invalid", ToolType: ToolTypeFunction, Source: "def invalid("}}
			}
			env.ExecuteWorkflow(mod.AgentWorkflow, args)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var result AgentWorkflowResults
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatal(err)
			}
			if result.Choice != tc.choice || result.TokensInput != tc.input || result.TokensOutput != tc.output || result.Model != tc.model {
				t.Fatalf("result=%+v", result)
			}
			if completed["tokens_input"] != float64(tc.input) || completed["tokens_output"] != float64(tc.output) {
				t.Fatalf("completion usage disagrees with result: %+v", completed)
			}
			if tc.model != "" && completed["model"] != tc.model {
				t.Fatalf("completion model=%v want=%s", completed["model"], tc.model)
			}
			if tc.model == "" && completed["model"] != nil {
				t.Fatalf("invented model: %v", completed["model"])
			}
		})
	}
}
