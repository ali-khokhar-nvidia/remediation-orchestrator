// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"embed"
	"encoding/json"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	internalworker "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// These histories were captured from real executions on a disposable local
// Temporal server with synthetic tools/model replies and no-op index activities.
// Legacy fixtures use the production workflow before call-bound approval; bound
// fixtures use the versioned protocol. Pending fixtures stop at the signal wait.
// Keep legacy coverage until pre-migration workflow histories have drained.
//
//go:embed testdata/approval_*.json
var approvalReplayHistories embed.FS

func TestAgentApprovalSerializedReplay(t *testing.T) {
	for _, name := range []string{"approval_legacy_approve.json", "approval_legacy_deny.json", "approval_legacy_pending.json", "approval_bound_approve.json", "approval_bound_deny.json", "approval_bound_pending.json"} {
		t.Run(strings.TrimSuffix(name, ".json"), func(t *testing.T) {
			data, err := approvalReplayHistories.ReadFile("testdata/" + name)
			if err != nil {
				t.Fatal(err)
			}
			history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
			if err != nil {
				t.Fatal(err)
			}

			boundMarker, completed, toolCalls := false, false, 0
			legacyCompletion := false
			for _, event := range history.Events {
				if a := event.GetMarkerRecordedEventAttributes(); a != nil && a.MarkerName == "Version" {
					if d := a.Details["change-id"]; d != nil {
						for _, payload := range d.Payloads {
							if bytes.Contains(payload.Data, []byte("agent-call-approval")) {
								boundMarker = true
							}
						}
					}
				}
				if event.GetWorkflowExecutionCompletedEventAttributes() != nil {
					completed = true
				}
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == ModuleName+"/index_complete" {
					var input indexCompleteArgs
					if decodeErr := json.Unmarshal(a.Input.Payloads[0].Data, &input); decodeErr != nil {
						t.Fatal(decodeErr)
					}
					if input.Model != nil || input.TokensInput != nil || input.TokensOutput != nil {
						t.Fatal("expected old completion payload without usage")
					}
					legacyCompletion = true
				}
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == ModuleName+"/index_tool_call" {
					var input indexToolCallArgs
					if decodeErr := json.Unmarshal(a.Input.Payloads[0].Data, &input); decodeErr != nil {
						t.Fatal(decodeErr)
					}
					if input.ToolName == "sample_tool" {
						toolCalls++
					}
				}
			}
			if boundMarker != strings.Contains(name, "_bound_") {
				t.Fatalf("unexpected approval protocol marker in %s", name)
			}
			if completed == strings.Contains(name, "_pending") {
				t.Fatalf("unexpected completion boundary in %s", name)
			}
			if completed && !legacyCompletion {
				t.Fatal("completed replay fixture lacks old completion activity payload")
			}
			expectedCalls := 0
			if strings.Contains(name, "_approve") {
				expectedCalls = 1
			}
			if toolCalls != expectedCalls {
				t.Fatalf("fixture records %d tool executions, want %d", toolCalls, expectedCalls)
			}
			logger := slogt.New(t)
			mod, err := NewModule(ModuleConfig{}, nil, scriptrt.NewREPL(scriptrt.NewRuntime(logger)), logger, internalworker.NewMockWorker(), nil, nil, nil, "", workflowexec.NewTenantExecutor(workflowexec.ModeSingle), AgentWorkflowName)
			if err != nil {
				t.Fatal(err)
			}
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(mod.AgentWorkflow, workflow.RegisterOptions{Name: AgentWorkflowName})
			if err = replayer.ReplayWorkflowHistory(nil, history); err != nil {
				t.Fatalf("approval history replay diverged: %v", err)
			}
		})
	}
}
