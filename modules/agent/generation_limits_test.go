// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestAgentGenerationProductionRetries(t *testing.T) {
	for _, test := range []struct {
		name                 string
		malformedReplies     int32
		recoverNextIteration bool
		maxIterations        int
		wantChoice           string
		wantErrors           int
		wantIterations       int
		wantExhausted        bool
	}{
		{name: "malformed output recovers within one iteration", malformedReplies: 2, maxIterations: 2, wantChoice: "DONE", wantIterations: 1},
		{name: "iteration feedback recovers after retry exhaustion", malformedReplies: 1000, recoverNextIteration: true, maxIterations: 2, wantChoice: "DONE", wantErrors: 1, wantIterations: 2},
		{name: "permanent malformed output exhausts bounded generation", malformedReplies: 1000, maxIterations: 1, wantChoice: "ERROR", wantErrors: 1, wantIterations: 1, wantExhausted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					Messages []llm.Message `json:"messages"`
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					http.Error(w, "invalid request", http.StatusBadRequest)
					return
				}
				reply := "No code block in this response."
				if calls.Add(1) > test.malformedReplies || (test.recoverNextIteration && len(request.Messages) > 2) {
					if test.recoverNextIteration && !strings.Contains(request.Messages[len(request.Messages)-1].Content, "Code Extraction Failed") {
						t.Error("retry exhaustion did not provide workflow format feedback")
					}
					reply = "```starlark\nchoose(\"DONE\", \"finished\")\n```"
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(map[string]any{
					"model":   "test-model",
					"choices": []any{map[string]any{"index": 0, "message": map[string]string{"role": "assistant", "content": reply}, "finish_reason": "stop"}},
				}); err != nil {
					t.Error(err)
				}
			}))
			t.Cleanup(server.Close)
			model, err := llm.NewModule(llm.ModuleConfig{APIKey: "test-key", BaseURL: server.URL + "/v1/", DefaultModel: "test-model"}, "test-llm", worker.NewMockWorker())
			if err != nil {
				t.Fatal(err)
			}
			mod, err := NewModule(ModuleConfig{MaxIterations: test.maxIterations}, model, scriptrt.NewREPL(scriptrt.NewRuntime(slogt.New(t))), slogt.New(t), worker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), "agent-workflow")
			if err != nil {
				t.Fatal(err)
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion("agent-self-indexing", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.OnGetVersion(agentAmbientFeatureFlagsVersionKey, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.RegisterActivityWithOptions(mod.generateCodeActivity, activity.RegisterOptions{Name: ModuleName + "/generate_code"})
			env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
				if info.ActivityType.Name != "agent/generate_code" {
					return
				}
				if info.StartToCloseTimeout != 5*time.Minute || info.ScheduleToCloseTimeout != 30*time.Minute {
					t.Errorf("generation bounds: attempt=%v total=%v", info.StartToCloseTimeout, info.ScheduleToCloseTimeout)
				}
			})
			start := env.Now()
			env.ExecuteWorkflow(mod.AgentWorkflow, AgentWorkflowArgs{InitialPrompt: "Generate a final choice.", Choices: map[string]string{"DONE": "finished"}})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var got AgentWorkflowResults
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatal(err)
			}
			if got.Choice != test.wantChoice || got.TotalErrors != test.wantErrors || got.IterationsToChoice != test.wantIterations || got.MaxIterationsReached != test.wantExhausted {
				t.Fatalf("result = %+v", got)
			}
			elapsed := env.Now().Sub(start)
			if test.wantExhausted {
				if calls.Load() < 2 || calls.Load() > 10 || elapsed > 30*time.Minute {
					t.Fatalf("generation was not bounded: requests=%d elapsed=%s", calls.Load(), elapsed)
				}
			} else if test.recoverNextIteration {
				if calls.Load() < 3 || calls.Load() > 11 || elapsed > 30*time.Minute {
					t.Fatalf("feedback recovery requests=%d elapsed=%s", calls.Load(), elapsed)
				}
			} else if calls.Load() != 3 || elapsed < 15*time.Second {
				t.Fatalf("expected activity retries before recovery: requests=%d elapsed=%s", calls.Load(), elapsed)
			}
		})
	}
}
