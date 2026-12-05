// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

const (
	runnerBoundaryActivity = "runner-boundary/execute"
	runnerBoundaryWorkflow = "runner-boundary/workflow"
)

// These scenarios record command arguments through fake activities so contributors
// can check orchestration without installing the tools those commands describe.
// From the public checkout, create a fresh output directory and run:
//
//	bazel test //modules/runbooks:runbooks_test \
//	  --test_filter='^TestRunnerBoundaryRecordedHistory$' \
//	  --test_env=RUNNER_BOUNDARY_HISTORY_DIR=/absolute/path/to/new-directory \
//	  --test_env=RUNNER_BOUNDARY_RECORD=1 \
//	  --test_env=RUNBOOKS_WFRUN_RESOURCE_BASE_URL=https://artifact.example.test/resources \
//	  --sandbox_writable_path=/absolute/path/to/new-directory \
//	  --test_strategy=standalone --nocache_test_results
//
// Replay with the same configuration and RUNNER_BOUNDARY_RECORD=0. The URL is
// embedded in command arguments but never contacted by these fake activities.
// Record from the producer revision being tested; regenerating on a changed
// implementation replaces the baseline rather than proving compatibility with it.
// Recording overwrites matching files and serializes payloads without redaction.
// Keep private configuration and histories outside the public repository.
// This adapter also compares activity inputs, which Temporal replay alone does
// not guarantee.
func TestRunnerBoundaryRecordedHistory(t *testing.T) {
	t.Parallel()
	directory := os.Getenv("RUNNER_BOUNDARY_HISTORY_DIR")
	if directory == "" {
		t.Skip("set RUNNER_BOUNDARY_HISTORY_DIR to record or replay history fixtures")
	}
	record := os.Getenv("RUNNER_BOUNDARY_RECORD") == "1"
	scenarios := []string{"provisioned", "acquire-legacy", "acquire-atomic", "infra-retry", "transport-retry"}
	var tc client.Client
	if record {
		server, err := temporaltest.StartServer(t.Context(), slogt.New(t), temporaltest.WithFastScheduling())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(server.Shutdown)
		tc = server.GetClient()
		if err := os.MkdirAll(directory, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, scenario := range scenarios {
		t.Run(scenario, func(t *testing.T) {
			filename := filepath.Join(directory, scenario+".json")
			if record {
				taskQueue := "runner-boundary-" + scenario
				w := worker.New(tc, taskQueue, worker.Options{})
				w.RegisterWorkflowWithOptions(runnerBoundaryReplayWorkflow(scenario, nil), workflow.RegisterOptions{Name: runnerBoundaryWorkflow})
				w.RegisterActivityWithOptions(runnerBoundaryCommandActivity, activity.RegisterOptions{Name: runnerBoundaryActivity})
				if err := w.Start(); err != nil {
					t.Fatal(err)
				}
				defer w.Stop()
				run, runErr := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: taskQueue, TaskQueue: taskQueue}, runnerBoundaryWorkflow)
				if runErr != nil {
					t.Fatal(runErr)
				}
				if err := run.Get(t.Context(), nil); err != nil {
					t.Fatal(err)
				}
				history := &historypb.History{}
				iterator := tc.GetWorkflowHistory(t.Context(), run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				for iterator.HasNext() {
					event, err := iterator.Next()
					if err != nil {
						t.Fatal(err)
					}
					history.Events = append(history.Events, event)
				}
				data, err := protojson.Marshal(history)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filename, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			data, err := os.ReadFile(filename)
			if err != nil {
				t.Fatal(err)
			}
			history := &historypb.History{}
			if err := protojson.Unmarshal(data, history); err != nil {
				t.Fatal(err)
			}
			var expected []command.ExecuteCommandArgs
			for _, event := range history.Events {
				attributes := event.GetActivityTaskScheduledEventAttributes()
				if attributes == nil || attributes.GetActivityType().GetName() != runnerBoundaryActivity {
					continue
				}
				var invocation command.ExecuteCommandArgs
				var label string
				var invocationIndex, executionIndex int
				if err := converter.GetDefaultDataConverter().FromPayloads(attributes.Input, &invocation, &label, &invocationIndex, &executionIndex); err != nil {
					t.Fatal(err)
				}
				expected = append(expected, invocation)
			}
			if len(expected) == 0 {
				t.Fatal("history has no runner commands")
			}
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(runnerBoundaryReplayWorkflow(scenario, expected), workflow.RegisterOptions{Name: runnerBoundaryWorkflow})
			started := history.Events[0].GetWorkflowExecutionStartedEventAttributes()
			if err := replayer.ReplayWorkflowHistoryWithOptions(temporallog.NewStructuredLogger(slogt.New(t)), history, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: started.GetWorkflowId(), RunID: started.GetOriginalExecutionRunId()}}); err != nil {
				t.Fatal(err)
			}
			t.Logf("replayed %s: %d commands, %d events", scenario, len(expected), len(history.Events))
		})
	}
}

type runnerBoundaryReplayExecutor struct {
	*commandtest.MockCommandExecutor
	scenario   string
	expected   []command.ExecuteCommandArgs
	calls      int
	executions int
}

func (e *runnerBoundaryReplayExecutor) ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	if e.expected != nil {
		if e.calls >= len(e.expected) || !reflect.DeepEqual(args, e.expected[e.calls]) {
			return nil, fmt.Errorf("runner command %d differs from baseline: got %#v", e.calls, args)
		}
	}
	e.calls++
	if len(args.Args) > 0 && args.Args[0] == "exec" {
		e.executions++
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	var result command.ExecuteCommandResult
	err := workflow.ExecuteActivity(ctx, runnerBoundaryActivity, args, e.scenario, e.calls, e.executions).Get(ctx, &result)
	return &result, err
}

func runnerBoundaryReplayWorkflow(scenario string, expected []command.ExecuteCommandArgs) func(workflow.Context) error {
	return func(ctx workflow.Context) error {
		executor := &runnerBoundaryReplayExecutor{MockCommandExecutor: commandtest.NewMockCommandExecutor(nil), scenario: scenario, expected: expected}
		module := &Module{wfrunResourceBaseURL: os.Getenv("RUNBOOKS_WFRUN_RESOURCE_BASE_URL"), command: executor, featureFlags: featureflags.NewMockFeatureFlags(map[string]bool{"wfrun_retry_together": scenario == "acquire-atomic"}), prepareTestRunnerImpl: prepareTestRunnerProdRunbook}
		module.createDirectoryImpl = func(ctx workflow.Context, _ *Module, args *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
			_, err := executor.ExecuteCommand(ctx, command.ExecuteCommandArgs{NodeID: string(args.nodeID), Command: "mkdir", Args: []string{args.dirPath}})
			return &CreateDirectoryResult{}, err
		}
		result, err := WfrunExec(ctx, module, &wfrunExecArgs{nodeID: "node-1", config: &ClusterConfig{
			WfrunArtifactName: "operator-runner", WfrunArtifactVersion: "v4.5.36", ArtifactoryUser: "operator-old", NewArtifactoryUser: "operator-new", WfrunRetryInitialDelay: "1ms",
		}, options: WfrunOptions{Image: "registry.example.test/tool:v1", Command: "diagnose", Timeout: time.Minute}})
		if err != nil {
			return err
		}
		if result.resultsReport.Result != "PASS" || result.toolOutput != "raw output\n\n" {
			return fmt.Errorf("runner output changed: %#v", result)
		}
		if expected != nil && executor.calls != len(expected) {
			return fmt.Errorf("runner commands=%d, baseline=%d", executor.calls, len(expected))
		}
		return nil
	}
}

func runnerBoundaryCommandActivity(_ context.Context, args command.ExecuteCommandArgs, scenario string, invocationIndex, executionIndex int) (*command.ExecuteCommandResult, error) {
	if len(args.Args) > 0 && args.Args[0] == "exec" {
		if executionIndex == 1 {
			if scenario == "transport-retry" || scenario == "legacy-transport" {
				return nil, temporal.NewNonRetryableApplicationError("synthetic transport timeout", "transport", nil)
			}
			if scenario == "infra-retry" || scenario == "legacy-exit-one" {
				return &command.ExecuteCommandResult{ExitCode: 1, Stdout: resultOutputPrefix + `{"result":"FAIL","category":"INFRA_TEST","retryable":true,"schema":"v1.5.0"}`}, nil
			}
		}
		return &command.ExecuteCommandResult{Stdout: "raw output\n" + resultOutputPrefix + `{"result":"PASS","retryable":false,"schema":"v1.5.0"}`}, nil
	}
	if args.Command == wfrunVersionScript {
		if invocationIndex == 1 && (strings.HasPrefix(scenario, "acquire-") || scenario == "legacy-acquire") {
			return &command.ExecuteCommandResult{ExitCode: 1}, nil
		}
		return &command.ExecuteCommandResult{Stdout: `{"version":"v4.5.36"}`}, nil
	}
	// a download ends on -o and takes its path and URL as args; any other curl,
	// bare or in a run body piped to jq, asks for the signed URL
	if strings.Contains(args.Command, "curl ") && !strings.HasSuffix(args.Command, " -o") {
		if scenario == "acquire-atomic" {
			if invocationIndex == 2 {
				return &command.ExecuteCommandResult{ExitCode: 1, Stderr: "synthetic unavailable"}, nil
			}
			return &command.ExecuteCommandResult{Stdout: `{"requestStatus":{"statusCode":"SUCCESS"},"urls":["https://artifact.example.test/executable"]}`}, nil
		}
		return &command.ExecuteCommandResult{Stdout: "https://artifact.example.test/executable\n"}, nil
	}
	return &command.ExecuteCommandResult{}, nil
}
