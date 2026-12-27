// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestAgentResponse(t *testing.T) {
	const validResponse = "```starlark\nchoose(\"QA_DONE\", \"Checks passed\")\n```"
	tests := []struct {
		name       string
		firstReply string
		wantErrors int
	}{
		{name: "ordinary block", firstReply: validResponse},
		{name: "closing fence followed by prose", firstReply: "Checks complete.\n" + validResponse + "All checks passed.\nLater prose.\n```starlark\nchoose(\"ERROR\", \"Do not execute\")\n```"},
		{name: "parse failure", firstReply: "```starlark\nchoose(\n```", wantErrors: 1},
		{name: "missing opener", firstReply: "No code block.", wantErrors: 1},
		{name: "unlabeled block", firstReply: "```\nchoose(\"QA_DONE\", \"Checks passed\")\n```", wantErrors: 1},
		{name: "invalid choice remains rejected", firstReply: "```starlark\nchoose(\"UNKNOWN\", \"Checks passed\")\n```", wantErrors: 1},
		{name: "multiple calls remain rejected", firstReply: "```starlark\nchoose(\"QA_DONE\", \"First\")\nchoose(\"QA_DONE\", \"Second\")\n```", wantErrors: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requests := make(chan []llm.Message, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					Messages []llm.Message `json:"messages"`
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				requests <- request.Messages
				reply := validResponse
				if len(request.Messages) == 2 {
					reply = tt.firstReply
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(map[string]any{
					"model": "test-model",
					"choices": []any{map[string]any{
						"index": 0, "message": map[string]string{"role": "assistant", "content": reply}, "finish_reason": "stop",
					}},
				}); err != nil {
					t.Error(err)
				}
			}))
			t.Cleanup(server.Close)
			llmModule, err := llm.NewModule(llm.ModuleConfig{
				APIKey: "test-key", BaseURL: server.URL + "/v1/", DefaultModel: "test-model",
			}, "test-llm", worker.NewMockWorker())
			if err != nil {
				t.Fatal(err)
			}
			mod := &Module{
				config: ModuleConfig{MaxIterations: 2},
				repl:   scriptrt.NewREPL(scriptrt.NewRuntime(slogt.New(t))),
				llm:    llmModule,
			}
			// Bypass activity retries to reach the workflow's extraction-failure feedback.
			mod.generateCode = temporalutil.NewExecuteActivityFunc(ModuleName, "generate_code", mod.generateCodeActivity,
				temporalutil.DefaultFastTimeout, temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}))
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion("agent-self-indexing", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.OnGetVersion(agentAmbientFeatureFlagsVersionKey, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.RegisterActivityWithOptions(mod.generateCodeActivity, activity.RegisterOptions{Name: ModuleName + "/generate_code"})
			env.ExecuteWorkflow(mod.AgentWorkflow, AgentWorkflowArgs{
				InitialPrompt: "Choose when checks are complete.",
				Choices:       map[string]string{"QA_DONE": "Checks passed", "ERROR": "Checks failed"},
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var result AgentWorkflowResults
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatal(err)
			}
			if result.Choice != "QA_DONE" || result.Description != "Checks passed" || result.TotalErrors != tt.wantErrors || result.IterationsToChoice != tt.wantErrors+1 {
				t.Fatalf("unexpected result: %+v", result)
			}
			if got := len(requests); got != tt.wantErrors+1 {
				t.Fatalf("chat requests = %d, want %d", got, tt.wantErrors+1)
			}
			<-requests
			if tt.wantErrors > 0 {
				messages := <-requests
				feedback := messages[len(messages)-1]
				if feedback.Role != "user" {
					t.Fatalf("feedback role = %q, want user", feedback.Role)
				}
				for _, instruction := range []string{"one", "```starlark", "closing ``` on its own line"} {
					if !strings.Contains(feedback.Content, instruction) {
						t.Errorf("feedback %q does not contain %q", feedback.Content, instruction)
					}
				}
			}
		})
	}
}
