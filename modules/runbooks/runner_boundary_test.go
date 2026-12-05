// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
)

func TestRunnerBoundaryLegacyVersionOutput(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, stdout, stderr string
		valid, unknown       bool
		failure              string
	}{
		{name: "stderr version", stderr: `{"version":"v4.5.36"}`, valid: true},
		{name: "stderr mismatch", stderr: `{"version":"v4.5.35"}`},
		{name: "legacy help", stderr: "DESCRIPTION", valid: true, unknown: true},
		{name: "malformed stderr", stderr: `{"version":`, failure: "Unmarshaling stderr (legacy):"},
		{name: "stdout wins", stdout: `{"version":"v4.5.36"}`, stderr: `{"version":"other"}`, valid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			invocation := command.ExecuteCommandArgs{NodeID: "node-1", Command: wfrunVersionScript, Args: []string{"/operator/bin/test"}}
			executor := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{commandtest.NewMockExecuteCommandArgs(invocation): {Result: &command.ExecuteCommandResult{Stdout: tc.stdout, Stderr: tc.stderr}}})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				valid, err := isValidWfrun(ctx, &Module{command: executor}, "node-1", "/operator/bin/test", "v4.5.36")
				if valid != tc.valid || errors.Is(err, errWfrunVersion) != tc.unknown {
					t.Fatalf("valid=%v err=%v", valid, err)
				}
				if tc.failure != "" {
					if err == nil || !strings.Contains(err.Error(), tc.failure) {
						t.Fatalf("error=%v", err)
					}
				} else if err != nil && !tc.unknown {
					t.Fatal(err)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			executor.AssertExecuteCommandCalledWithArgs(t, invocation)
		})
	}
}

func TestRunnerBoundaryTransportRetry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		version  workflow.Version
		cancel   bool
		attempts int
		elapsed  time.Duration
	}{
		{name: "legacy once", version: workflow.DefaultVersion, attempts: 1},
		{name: "bounded exponential retry", version: 1, attempts: 3, elapsed: 6 * time.Second},
		{name: "cancel during retry", version: 1, cancel: true, attempts: 1, elapsed: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.OnGetVersion("wfrun_set_default_image_timeout", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.OnGetVersion("wfrun_set_image_download_max_duration", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.OnGetVersion("wfrun_infra_error_retry", workflow.DefaultVersion, 1).Return(tc.version)
			invocation := command.ExecuteCommandArgs{NodeID: "node-1", Command: "/operator/bin/test", Args: []string{"exec", "-image=registry.example.test/tool:v1", "-timeout=17s", "-command=diagnose", "-retry-attempts=3", "-retry-backoff=30s"}, Timeout: 17 * time.Second}
			transport := errors.New("synthetic transport timeout")
			executor := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{commandtest.NewMockExecuteCommandArgs(invocation): {Error: transport}})
			module := &Module{command: executor, prepareTestRunnerImpl: func(workflow.Context, *Module, *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
				return &prepareTestRunnerResult{WfrunLocation: invocation.Command}, nil
			}}
			if tc.cancel {
				env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)
			}
			var elapsed time.Duration
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				start := workflow.Now(ctx)
				_, err := WfrunExec(ctx, module, &wfrunExecArgs{nodeID: "node-1", config: &ClusterConfig{WfrunRetryMaxAttempts: 3, WfrunRetryInitialDelay: "2s", WfrunRetryBackoffFactor: 2}, options: WfrunOptions{Image: "registry.example.test/tool:v1", Command: "diagnose", Timeout: 17 * time.Second}})
				elapsed = workflow.Now(ctx).Sub(start)
				if !tc.cancel && err != transport {
					t.Errorf("transport error identity lost: %v", err)
				}
				return err
			})
			err := env.GetWorkflowError()
			if err == nil {
				t.Fatal("missing failure")
			}
			if tc.cancel && !strings.Contains(err.Error(), "failed to sleep before retry") {
				t.Fatal(err)
			}
			if got := executor.GetExecuteCommandCallCount(); got != tc.attempts || elapsed != tc.elapsed {
				t.Fatalf("attempts=%d elapsed=%s", got, elapsed)
			}
		})
	}
}

func TestRunnerBoundaryParseFailureVersion(t *testing.T) {
	t.Parallel()
	for _, version := range []workflow.Version{workflow.DefaultVersion, 1} {
		name := "legacy rejects report"
		if version == 1 {
			name = "current returns report"
		}
		t.Run(name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.OnGetVersion("wfrun_set_default_image_timeout", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.OnGetVersion("wfrun_set_image_download_max_duration", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.OnGetVersion("wfrun_infra_error_retry", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			env.OnGetVersion("wfrun_parse_results_on_exit_code_1", workflow.DefaultVersion, 1).Return(version)
			report := fakeResultsReport("node-1", "workflow-1", "run-1")
			report.Result = "FAIL"
			invocation := command.ExecuteCommandArgs{NodeID: "node-1", Command: "/operator/bin/test", Args: []string{"exec", "-image=registry.example.test/tool:v1", "-command=diagnose", "-retry-attempts=3", "-retry-backoff=30s"}}
			executor := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{commandtest.NewMockExecuteCommandArgs(invocation): {Result: &command.ExecuteCommandResult{ExitCode: 1, Stdout: fakeStdout(t, report)}}})
			module := &Module{command: executor, prepareTestRunnerImpl: func(workflow.Context, *Module, *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
				return &prepareTestRunnerResult{WfrunLocation: invocation.Command}, nil
			}}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, err := WfrunExec(ctx, module, &wfrunExecArgs{nodeID: "node-1", config: &ClusterConfig{WfrunArtifactVersion: "v4.5.36"}, options: WfrunOptions{Image: "registry.example.test/tool:v1", Command: "diagnose"}})
				if version == workflow.DefaultVersion {
					if result != nil || err == nil || err.Error() != "wfrun failed with error TEST_FAILURE (code 1)" {
						t.Fatalf("legacy result=%v error=%v", result, err)
					}
				} else if err != nil || result == nil || result.resultsReport == nil || result.resultsReport.Result != report.Result || result.resultsReport.Message != report.Message {
					t.Fatalf("current result=%v error=%v", result, err)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if calls := executor.GetExecuteCommandCallCount(); calls != 1 {
				t.Fatalf("unexpected command attempts: %d", calls)
			}
		})
	}
}
