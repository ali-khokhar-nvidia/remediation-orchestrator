// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type recordingDCGMExecutor struct {
	responses    []dcgmCommandResponse
	calls        []command.ExecuteCommandArgs
	preflightErr error
	onCall       func(int)
}

func (executor *recordingDCGMExecutor) ExecuteCommand(_ workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	if reflect.DeepEqual(args, dcgmRuntimePreflightCommandArgs("fake-node")) {
		if executor.preflightErr != nil {
			return nil, executor.preflightErr
		}
		return &command.ExecuteCommandResult{}, nil
	}
	executor.calls = append(executor.calls, args)
	index := len(executor.calls) - 1
	if executor.onCall != nil {
		executor.onCall(index + 1)
	}
	if index >= len(executor.responses) {
		return nil, errors.New("unexpected DCGM command call")
	}
	response := executor.responses[index]
	return response.result, response.err
}

func (*recordingDCGMExecutor) WaitForResponse(workflow.Context, command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
	return nil, errors.New("unexpected WaitForResponse call")
}

type dcgmCommandResponse struct {
	result *command.ExecuteCommandResult
	err    error
}

type missingTimeoutDCGMExecutor struct {
	diagnosticCalls int
}

func (executor *missingTimeoutDCGMExecutor) ExecuteCommand(_ workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	if reflect.DeepEqual(args, dcgmRuntimePreflightCommandArgs("fake-node")) {
		return &command.ExecuteCommandResult{ExitCode: 127, Stderr: "timeout: command not found"}, nil
	}
	executor.diagnosticCalls++
	return &command.ExecuteCommandResult{Stdout: `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`}, nil
}

func (*missingTimeoutDCGMExecutor) WaitForResponse(workflow.Context, command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
	return nil, errors.New("unexpected WaitForResponse call")
}

func TestDCGMValidationDirectSSHRejectsMissingHostTimeout(t *testing.T) {
	t.Parallel()

	executor := &missingTimeoutDCGMExecutor{}
	_, _, err := executeDCGMWorkflowTest(t, directDCGMTestModule(executor), &ClusterConfig{}, nil)
	if err == nil || !strings.Contains(err.Error(), "DCGM runtime preflight") {
		t.Fatalf("dcgmValidationImpl() error = %v, want DCGM runtime preflight error", err)
	}
	if executor.diagnosticCalls != 0 {
		t.Fatalf("diagnostic calls = %d, want zero after runtime preflight failure", executor.diagnosticCalls)
	}
}

func TestDCGMValidationDirectSSHSeparatesSemanticResultFromProcessEvidence(t *testing.T) {
	t.Parallel()

	const stdout = `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`
	executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
		result: &command.ExecuteCommandResult{
			ExitCode: 17,
			Stdout:   stdout,
			Stderr:   "synthetic diagnostic warning\n",
		},
	}}}
	module := &Module{
		featureFlags: &dcgmFeatureFlagGetter{
			MockFeatureFlags: featureflags.NewMockFeatureFlags(nil),
			enabled:          true,
		},
		ssh: executor,
		validateHostPresentImpl: func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
			return &validateHostPresentResult{}, nil
		},
		wfrunExecImpl: func(workflow.Context, *Module, *wfrunExecArgs) (*wfrunExecResult, error) {
			return nil, errors.New("wfrun must not run for direct DCGM execution")
		},
	}

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.OnGetVersion("runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 2).Return(workflow.Version(1))
	var got *DcgmValidationResult
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var err error
		got, err = dcgmValidationImpl(ctx, module, &DcgmValidationArgs{
			config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2,
		})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("dcgmValidationImpl() error = %v", err)
	}

	wantArgs := command.ExecuteCommandArgs{
		NodeID:      "fake-node",
		Command:     "timeout",
		Args:        []string{"--signal=TERM", "--kill-after=30s", "10740s", "dcgmi", "diag", "-r", "2", "-p", "'nvbandwidth.is_allowed=false'", "-j", "-v"},
		Environment: map[string]string{},
		Timeout:     179 * time.Minute,
	}
	if len(executor.calls) != 1 || !reflect.DeepEqual(executor.calls[0], wantArgs) {
		t.Fatalf("ExecuteCommand() calls = %#v, want %#v", executor.calls, []command.ExecuteCommandArgs{wantArgs})
	}
	if got == nil || got.Results == nil {
		t.Fatal("dcgmValidationImpl() returned nil result")
	}
	if got.Results.Result != "PASS" || got.Results.Category != "EUD" || got.Results.Message != "Diags done" {
		t.Errorf("semantic result = %#v, want PASS/EUD/Diags done", got.Results)
	}
	if got.Results.ExitCode != 0 || got.Results.Schema != ResultsSchemaVersion {
		t.Errorf("semantic exit/schema = %d/%q, want 0/%q", got.Results.ExitCode, got.Results.Schema, ResultsSchemaVersion)
	}
	if len(got.Results.Attempts) != 1 || got.Results.Attempts[0].Attempt != 0 || got.Results.Attempts[0].Result != "PASS" {
		t.Errorf("attempts = %#v, want one PASS attempt zero", got.Results.Attempts)
	}
	if got.Evidence == nil {
		t.Fatal("direct result evidence is nil")
	}
	if got.Evidence.ProcessExitCode != 17 || got.Evidence.StderrSummary != "synthetic diagnostic warning" {
		t.Errorf("direct result process evidence = %#v, want exit 17 and bounded stderr summary", got.Evidence)
	}
	if got.StartedAt.IsZero() {
		t.Error("direct result StartedAt is zero")
	}
}

func TestDCGMValidationDirectRejectsInvalidInputsBeforeSSH(t *testing.T) {
	t.Parallel()

	for _, runLevel := range []int{0, 5} {
		executor := &recordingDCGMExecutor{}
		got, _, err := executeDCGMWorkflowArgsTest(t, &Module{ssh: executor}, &DcgmValidationArgs{
			config: &ClusterConfig{}, nodeID: "fake-node", runLevel: runLevel,
		}, nil)
		if err == nil || got != nil || len(executor.calls) != 0 || !strings.Contains(err.Error(), "run level must be between 1 and 4") {
			t.Errorf("run level %d result/error/calls = %#v/%v/%d", runLevel, got, err, len(executor.calls))
		}
	}

	got, _, err := executeDCGMWorkflowArgsTest(t, &Module{}, &DcgmValidationArgs{
		config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2,
	}, nil)
	if err == nil || got != nil || !strings.Contains(err.Error(), "SSH module is required") {
		t.Errorf("missing SSH result/error = %#v/%v", got, err)
	}

	executor := &recordingDCGMExecutor{preflightErr: errors.New("synthetic host absent")}
	module := &Module{
		ssh: executor,
	}
	got, _, err = executeDCGMWorkflowArgsTest(t, module, &DcgmValidationArgs{
		config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2,
	}, nil)
	if err == nil || got != nil || len(executor.calls) != 0 || !strings.Contains(err.Error(), "validate host before DCGM validation: DCGM runtime preflight: synthetic host absent") {
		t.Errorf("missing host result/error/calls = %#v/%v/%d", got, err, len(executor.calls))
	}
}

func TestDCGMValidationDirectQuotesRestrictionsAndProjectsEnvironment(t *testing.T) {
	t.Parallel()

	const stdout = `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`
	const restrictions = "run_tests=compute'; echo 'synthetic"
	config := &ClusterConfig{DCGMEUDRestrictions: restrictions, MellanoxVisibleDevices: "all"}
	executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
		result: &command.ExecuteCommandResult{Stdout: stdout},
	}}}
	got, _, err := executeDCGMWorkflowArgsTest(t, directDCGMTestModule(executor), &DcgmValidationArgs{
		config: config, nodeID: "fake-node", runLevel: 4,
	}, nil)
	if err != nil || got == nil {
		t.Fatalf("dcgmValidationImpl() result/error = %#v/%v", got, err)
	}
	wantParameter := command.ShellQuote("nvbandwidth.is_allowed=false;eud.passthrough_args='" + restrictions + "'")
	want := command.ExecuteCommandArgs{
		NodeID: "fake-node", Command: "timeout",
		Args:        []string{"--signal=TERM", "--kill-after=30s", "10740s", "dcgmi", "diag", "-r", "4", "-p", wantParameter, "-j", "-v"},
		Environment: map[string]string{"MELLANOX_VISIBLE_DEVICES": "all"},
		Timeout:     dcgmExecutionGroupTimeout,
	}
	if len(executor.calls) != 1 || !reflect.DeepEqual(executor.calls[0], want) {
		t.Errorf("ExecuteCommand() calls = %#v, want %#v", executor.calls, []command.ExecuteCommandArgs{want})
	}
	wire := reportWire(got.Results)
	if !reflect.DeepEqual(wire["wfrun"], map[string]any{}) || !reflect.DeepEqual(wire["shoreline"], map[string]any{}) || !reflect.DeepEqual(wire["temporal"], map[string]any{}) {
		t.Errorf("direct result contains legacy metadata: %#v", got.Results)
	}
}

func TestDCGMValidationDirectClassifiedRetries(t *testing.T) {
	t.Parallel()

	const pass = `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`
	const terminalFailure = `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]}]}}`
	tests := []struct {
		name          string
		responses     []dcgmCommandResponse
		wantCalls     int
		wantElapsed   time.Duration
		wantResult    string
		wantRetryable bool
	}{
		{
			name: "retryable output reaches pass",
			responses: []dcgmCommandResponse{
				{result: &command.ExecuteCommandResult{}},
				{result: &command.ExecuteCommandResult{Stdout: "{"}},
				{result: &command.ExecuteCommandResult{Stdout: pass}},
			},
			wantCalls: 3, wantElapsed: time.Minute, wantResult: "PASS", wantRetryable: true,
		},
		{
			name: "non-retryable output stops",
			responses: []dcgmCommandResponse{
				{result: &command.ExecuteCommandResult{Stdout: terminalFailure}},
			},
			wantCalls: 1, wantResult: "FAIL", wantRetryable: false,
		},
		{
			name: "fourth retryable output returns ordinary failure",
			responses: []dcgmCommandResponse{
				{result: &command.ExecuteCommandResult{}},
				{result: &command.ExecuteCommandResult{}},
				{result: &command.ExecuteCommandResult{}},
				{result: &command.ExecuteCommandResult{}},
			},
			wantCalls: 4, wantElapsed: 90 * time.Second, wantResult: "FAIL", wantRetryable: true,
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			executor := &recordingDCGMExecutor{responses: test.responses}
			module := directDCGMTestModule(executor)
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()
			env.OnGetVersion("runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 2).Return(workflow.Version(1))
			var got *DcgmValidationResult
			var elapsed time.Duration
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				startedAt := workflow.Now(ctx)
				var err error
				got, err = dcgmValidationImpl(ctx, module, &DcgmValidationArgs{
					config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2,
				})
				elapsed = workflow.Now(ctx).Sub(startedAt)
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("dcgmValidationImpl() error = %v", err)
			}
			if len(executor.calls) != test.wantCalls || elapsed != test.wantElapsed {
				t.Errorf("calls/elapsed = %d/%v, want %d/%v", len(executor.calls), elapsed, test.wantCalls, test.wantElapsed)
			}
			if got.Results.Result != test.wantResult || got.Results.Retryable != test.wantRetryable {
				t.Errorf("result = %#v, want %s retryable=%t", got.Results, test.wantResult, test.wantRetryable)
			}
			if len(got.Results.Attempts) != test.wantCalls {
				t.Errorf("attempts = %#v, want %d", got.Results.Attempts, test.wantCalls)
			}
		})
	}
}

func TestDCGMValidationDirectWarningArrayParserVersion(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name          string
		version       workflow.Version
		wantCalls     int
		wantElapsed   time.Duration
		wantRetryable bool
		wantMessage   string
	}{
		{"recorded parser keeps retry decisions", workflow.DefaultVersion, 4, 90 * time.Second, true, "DCGMI diag output unclassifiable"},
		{"new parser stops after terminal failure", 1, 1, 0, false, "synthetic summary warning"},
	} {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			responses := make([]dcgmCommandResponse, 4)
			for i := range responses {
				responses[i] = dcgmCommandResponse{result: &command.ExecuteCommandResult{Stdout: dcgmWarningArrayOutput, ExitCode: 1}}
			}
			executor := &recordingDCGMExecutor{responses: responses}
			got, elapsed, err := executeDCGMWorkflowTest(t, directDCGMTestModule(executor), &ClusterConfig{}, func(env *testsuite.TestWorkflowEnvironment) {
				env.OnGetVersion("runbooks-dcgm-warning-arrays", workflow.DefaultVersion, 1).Return(test.version)
			})
			if err != nil || got == nil || got.Results == nil {
				t.Fatalf("result/error = %#v/%v", got, err)
			}
			if len(executor.calls) != test.wantCalls || elapsed != test.wantElapsed {
				t.Errorf("calls/elapsed = %d/%v, want %d/%v", len(executor.calls), elapsed, test.wantCalls, test.wantElapsed)
			}
			if got.Results.Result != "FAIL" || got.Results.Retryable != test.wantRetryable || len(got.Results.Attempts) != test.wantCalls || !strings.Contains(got.Results.Message, test.wantMessage) {
				t.Errorf("result = %#v, want terminal classification and attempts for parser version %d", got.Results, test.version)
			}
		})
	}
}

func TestDCGMValidationDirectSnapshotsOuterRetryPolicy(t *testing.T) {
	t.Parallel()

	const pass = `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`
	config := &ClusterConfig{
		WfrunRetryMaxAttempts: 3, WfrunRetryInitialDelay: "7s", WfrunRetryBackoffFactor: 3,
	}
	executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{
		{err: errors.New("first transport failure")},
		{result: nil},
		{result: &command.ExecuteCommandResult{Stdout: pass}},
	}}
	executor.onCall = func(call int) {
		if call == 1 {
			config.WfrunRetryMaxAttempts = 1
			config.WfrunRetryInitialDelay = "1ms"
			config.WfrunRetryBackoffFactor = 1
		}
	}

	got, elapsed, err := executeDCGMWorkflowTest(t, directDCGMTestModule(executor), config, nil)
	if err != nil {
		t.Fatalf("dcgmValidationImpl() error = %v", err)
	}
	if len(executor.calls) != 3 || elapsed != 28*time.Second || got.Results.Result != "PASS" {
		t.Errorf("calls/elapsed/result = %d/%v/%#v, want 3/28s/PASS", len(executor.calls), elapsed, got)
	}
}

func TestDCGMValidationDirectTransportExhaustionPreservesTimeoutType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		err         error
		wantTimeout bool
	}{
		{name: "transport", err: errors.New("synthetic transport failure")},
		{
			name: "timeout",
			err: temporal.NewTimeoutError(
				enumspb.TIMEOUT_TYPE_START_TO_CLOSE, errors.New("synthetic execution timeout"),
			),
			wantTimeout: true,
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{
				{err: test.err}, {err: test.err}, {err: test.err},
			}}
			got, elapsed, err := executeDCGMWorkflowTest(t, directDCGMTestModule(executor), &ClusterConfig{}, nil)
			if err == nil || got != nil {
				t.Fatalf("result/error = %#v/%v, want nil/error", got, err)
			}
			if len(executor.calls) != 3 || elapsed != 45*time.Minute {
				t.Errorf("calls/elapsed = %d/%v, want 3/45m", len(executor.calls), elapsed)
			}
			if !strings.Contains(err.Error(), "DCGM SSH execution failed after 3 groups") {
				t.Errorf("error = %v, want exhaustion context", err)
			}
			if temporal.IsTimeoutError(err) != test.wantTimeout {
				t.Errorf("temporal.IsTimeoutError(%v) = %t, want %t", err, temporal.IsTimeoutError(err), test.wantTimeout)
			}
		})
	}
}

func TestDCGMValidationDirectOuterTimerCancellationStopsImmediately(t *testing.T) {
	t.Parallel()

	executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
		err: errors.New("synthetic transport failure"),
	}}}
	got, elapsed, err := executeDCGMWorkflowTest(
		t, directDCGMTestModule(executor), &ClusterConfig{},
		func(env *testsuite.TestWorkflowEnvironment) {
			env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)
		},
	)
	if err == nil || got != nil {
		t.Fatalf("result/error = %#v/%v, want nil/cancellation", got, err)
	}
	if len(executor.calls) != 1 || elapsed != time.Second {
		t.Errorf("calls/elapsed = %d/%v, want 1/1s", len(executor.calls), elapsed)
	}
	if !strings.Contains(err.Error(), "wait before retrying DCGM SSH group") {
		t.Errorf("error = %v, want canceled outer timer context", err)
	}
}

func TestDCGMValidationDirectCommandAndRetryTimerCancellationStopImmediately(t *testing.T) {
	t.Parallel()

	t.Run("command cancellation", func(t *testing.T) {
		t.Parallel()
		executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{err: temporal.NewCanceledError("synthetic cancellation")}}}
		got, elapsed, err := executeDCGMWorkflowTest(t, directDCGMTestModule(executor), &ClusterConfig{}, nil)
		if err == nil || got != nil || len(executor.calls) != 1 || elapsed != 0 || !strings.Contains(err.Error(), "DCGM SSH execution canceled") {
			t.Errorf("result/error/calls/elapsed = %#v/%v/%d/%v", got, err, len(executor.calls), elapsed)
		}
	})

	t.Run("classified retry timer cancellation", func(t *testing.T) {
		t.Parallel()
		executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{result: &command.ExecuteCommandResult{}}}}
		got, elapsed, err := executeDCGMWorkflowTest(t, directDCGMTestModule(executor), &ClusterConfig{}, func(env *testsuite.TestWorkflowEnvironment) {
			env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)
		})
		if err == nil || got != nil || len(executor.calls) != 1 || elapsed != time.Second || !strings.Contains(err.Error(), "wait before retrying DCGM diagnostic") {
			t.Errorf("result/error/calls/elapsed = %#v/%v/%d/%v", got, err, len(executor.calls), elapsed)
		}
	})
}

func executeDCGMWorkflowTest(
	t *testing.T,
	module *Module,
	config *ClusterConfig,
	setup func(*testsuite.TestWorkflowEnvironment),
) (*DcgmValidationResult, time.Duration, error) {
	return executeDCGMWorkflowArgsTest(t, module, &DcgmValidationArgs{
		config: config, nodeID: "fake-node", runLevel: 2,
	}, setup)
}

func executeDCGMWorkflowArgsTest(
	t *testing.T,
	module *Module,
	args *DcgmValidationArgs,
	setup func(*testsuite.TestWorkflowEnvironment),
) (*DcgmValidationResult, time.Duration, error) {
	t.Helper()
	if module.featureFlags == nil {
		module.featureFlags = &dcgmFeatureFlagGetter{
			MockFeatureFlags: featureflags.NewMockFeatureFlags(nil),
			enabled:          true,
		}
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.OnGetVersion("runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 2).Return(workflow.Version(1))
	if setup != nil {
		setup(env)
	}
	var got *DcgmValidationResult
	var elapsed time.Duration
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		startedAt := workflow.Now(ctx)
		var err error
		got, err = dcgmValidationImpl(ctx, module, args)
		elapsed = workflow.Now(ctx).Sub(startedAt)
		return err
	})
	return got, elapsed, env.GetWorkflowError()
}

func directDCGMTestModule(executor command.CommandExecutor) *Module {
	return &Module{
		featureFlags: &dcgmFeatureFlagGetter{
			MockFeatureFlags: featureflags.NewMockFeatureFlags(nil),
			enabled:          true,
		},
		ssh: executor,
		wfrunExecImpl: func(workflow.Context, *Module, *wfrunExecArgs) (*wfrunExecResult, error) {
			return nil, errors.New("wfrun must not run for direct DCGM execution")
		},
	}
}
