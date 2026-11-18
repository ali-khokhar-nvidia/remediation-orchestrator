// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

const (
	dcgmPublicationPassOutput   = `{"DCGM Diagnostic":{"test_categories":[{"category":"Deployment","tests":[]},{"category":"Hardware","tests":[]}]}}`
	dcgmPublicationRuntimeError = `{"DCGM Diagnostic":{"runtime_error":"Error: Unable to complete diagnostic. Host engine connection invalid/disconnected"}}`
)

type dcgmResultWriterFunc func(context.Context, string, io.ReadCloser) (*scriptrt.File, error)

func (write dcgmResultWriterFunc) CreateFile(ctx context.Context, key string, reader io.ReadCloser) (*scriptrt.File, error) {
	return write(ctx, key, reader)
}

func TestPublishDCGMResultActivity(t *testing.T) {
	t.Parallel()
	for _, storeErr := range []error{nil, errors.New("synthetic storage error")} {
		storeErr := storeErr
		t.Run(fmt.Sprintf("storage_error=%t", storeErr != nil), func(t *testing.T) {
			t.Parallel()
			var key string
			var stored report.Report
			activities := &runbookActivities{objectstore: dcgmResultWriterFunc(func(_ context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
				defer reader.Close()
				key = path
				if err := json.NewDecoder(reader).Decode(&stored); err != nil {
					t.Fatal(err)
				}
				return nil, storeErr
			})}
			start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			result, err := activities.publishDCGMResult(t.Context(), dcgmPublicationArgs{
				TestID: "example-run/123-single_node_validation", Command: "dcgmi diag -r 2 -j -v", EndedAt: start.Add(time.Minute),
				Result: &DcgmValidationResult{StartedAt: start, Results: report.NewReport(report.Report{Result: "FAIL", Category: "EUD", Message: "memory failure"})},
			})
			if !errors.Is(err, storeErr) {
				t.Fatalf("publish error = %v, want %v", err, storeErr)
			}
			if key != "artifacts/runs/example-run/123-single_node_validation/logs-dcgm/results.json" || stored.Result != "FAIL" || stored.Message != "memory failure" {
				t.Fatalf("stored key/report = %s/%+v", key, stored)
			}
			if storeErr == nil && (result == nil || result.Path != key) {
				t.Fatalf("published result = %+v", result)
			}
		})
	}
}

func TestDCGMRequiredPublicationRejectsMissingStoreBeforeDiagnosis(t *testing.T) {
	t.Parallel()
	executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
		result: &command.ExecuteCommandResult{Stdout: `{"DCGM Diagnostic":{"test_categories":[{"category":"Deployment","tests":[]},{"category":"Hardware","tests":[]}]}}`},
	}}}
	_, _, err := executeDCGMWorkflowArgsTest(t, directDCGMTestModule(executor), &DcgmValidationArgs{
		config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2, publishResults: true,
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "objectstore module is required") {
		t.Fatalf("publication error = %v, want missing objectstore error", err)
	}
	if len(executor.calls) != 0 {
		t.Fatalf("diagnostic calls = %d, want zero without required publication dependency", len(executor.calls))
	}
}

func TestDCGMPublicationIsolation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		optIn      bool
		enabled    bool
		version    workflow.Version
		wantLegacy bool
	}{
		{name: "ordinary direct caller", enabled: true, version: 1},
		{name: "pre-publication history", optIn: true, enabled: true, version: workflow.DefaultVersion},
		{name: "flag off", optIn: true, wantLegacy: true, version: 1},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{result: &command.ExecuteCommandResult{Stdout: dcgmPublicationPassOutput}}}}
			module := directDCGMTestModule(executor)
			module.featureFlags = &dcgmFeatureFlagGetter{MockFeatureFlags: featureflags.NewMockFeatureFlags(nil), enabled: tc.enabled}
			legacyCalls := 0
			module.wfrunExecImpl = func(workflow.Context, *Module, *wfrunExecArgs) (*wfrunExecResult, error) {
				legacyCalls++
				return &wfrunExecResult{resultsReport: report.NewReport(report.Report{Result: "PASS"})}, nil
			}
			args := dcgmReplayArgs()
			args.publishResults = tc.optIn
			_, _, err := executeDCGMWorkflowArgsTest(t, module, args, func(env *testsuite.TestWorkflowEnvironment) {
				env.OnGetVersion("runbooks-dcgm-result-publication", workflow.DefaultVersion, 1).Return(tc.version)
			})
			if err != nil {
				t.Fatal(err)
			}
			if (legacyCalls == 1) != tc.wantLegacy {
				t.Fatalf("legacy calls = %d, want legacy %v", legacyCalls, tc.wantLegacy)
			}
		})
	}
}

func TestDCGMStoredResultPreservesConsumerContract(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("offset", 3600))
	args := dcgmPublicationArgs{
		TestID: "example-run/123-single_node_validation", Command: "dcgmi diag -r 2 -j -v", EndedAt: start.Add(time.Minute),
		Result: &DcgmValidationResult{
			StartedAt: start,
			Results: report.NewReport(report.Report{
				Result: "FAIL", Category: "EUD", Message: "memory failure", Retryable: false, Schema: ResultsSchemaVersion,
				Attempts: []report.Attempt{{Attempt: 0, Result: "FAIL", Message: "memory failure"}},
			}),
			Evidence: &DCGMExecutionEvidence{ProcessExitCode: 7, StderrSummary: "diagnostic warning"},
		},
	}
	body, err := marshalDCGMStoredResult(args)
	if err != nil {
		t.Fatal(err)
	}
	var stored map[string]any
	if err := json.Unmarshal(body, &stored); err != nil {
		t.Fatal(err)
	}
	wfrun := stored["wfrun"].(map[string]any)
	if len(wfrun) != 3 || wfrun["command"] != args.Command || wfrun["start"] != "2026-01-02T02:04:05Z" || wfrun["end"] != "2026-01-02T02:05:05Z" {
		t.Fatalf("compatibility execution metadata = %v", wfrun)
	}
	for _, field := range []string{"result", "category", "message", "exit_code", "retryable", "attempts", "schema", "execution_evidence"} {
		if _, ok := stored[field]; !ok {
			t.Errorf("stored report lost %s", field)
		}
	}
	if len(reportWire(args.Result.Results)["wfrun"].(map[string]any)) != 0 || stored["shoreline"] != nil || stored["temporal"] != nil {
		t.Fatal("publication mutated the immediate result or fabricated transport metadata")
	}
}

func TestSingleNodeValidationPropagatesPublicationFailureAfterOtherTests(t *testing.T) {
	t.Parallel()
	executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{result: &command.ExecuteCommandResult{Stdout: dcgmPublicationPassOutput}}}}
	module := directDCGMTestModule(executor)
	module.objectstore = &objectstore.Module{}
	module.dcgmValidationImpl = dcgmValidationImpl
	module.testSuiteGb200Impl = testSuiteGb200Impl
	module.validateHostPresentImpl = func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
		return &validateHostPresentResult{}, nil
	}
	healthChecks := 0
	var healthCheckStarted time.Time
	module.testSuiteHealthValidationImpl = func(ctx workflow.Context, _ *Module, _ *TestSuiteHealthValidationArgs) (*TestSuiteHealthValidationResult, error) {
		healthChecks++
		healthCheckStarted = workflow.Now(ctx)
		return &TestSuiteHealthValidationResult{Healthy: true}, nil
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	env.SetStartTime(start)
	uploads := 0
	var lastUploadAt time.Time
	registerDCGMTestPublisher(env, module, func(context.Context, dcgmPublicationArgs) (*dcgmPublicationResult, error) {
		uploads++
		lastUploadAt = env.Now()
		return nil, errors.New("synthetic unavailable store")
	})
	var got *SingleNodeValidationResult
	var publicationErr *temporal.ApplicationError
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx, _ = withTestID(ctx, "single_node_validation")
		var err error
		got, err = singleNodeValidationImpl(ctx, module, &SingleNodeValidationArgs{
			config: &ClusterConfig{FeatureFlags: []string{FeatureFlagEud, FeatureFlagHealthcheck}, DCGMRunLevel: 2, EudCleanupWait: "90s"}, nodeID: "fake-node",
			publishEUDResults: true,
		})
		errors.As(err, &publicationErr)
		return err
	})
	if env.GetWorkflowError() == nil || publicationErr == nil || publicationErr.Type() != "DCGMResultPublicationFailed" || !publicationErr.NonRetryable() {
		t.Fatalf("publication failure was swallowed: %v", env.GetWorkflowError())
	}
	if uploads != 3 || len(executor.calls) != 1 || healthChecks != 1 || got == nil || got.Healthy {
		t.Fatalf("uploads/diagnostics/healthchecks/result = %d/%d/%d/%#v", uploads, len(executor.calls), healthChecks, got)
	}
	if healthCheckStarted.Sub(lastUploadAt) != 90*time.Second {
		t.Errorf("next test started %s after publication failed, want 90s stabilization", healthCheckStarted.Sub(lastUploadAt))
	}
	var details *SingleNodeValidationResult
	if err := publicationErr.Details(&details); err != nil {
		t.Fatalf("decode retained result: %v", err)
	}
	retained := false
	eudOutputs := 0
	for _, output := range details.TestOutputs {
		if output.ResultType == "eud" {
			eudOutputs++
		}
		var result report.Report
		if err := json.Unmarshal(output.Result, &result); err != nil {
			t.Fatal(err)
		}
		retained = retained || result.Result == "PASS"
	}
	if !retained || eudOutputs != 1 {
		t.Fatalf("publication failure must retain exactly one EUD verdict: retained=%t, eud outputs=%d", retained, eudOutputs)
	}
}

func TestSingleNodeValidationDistinguishesUnavailableDCGMResult(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		preflightErr error
		executionErr error
		wantCalls    int
		wantCanceled bool
	}{
		{name: "preflight", preflightErr: errors.New("synthetic preflight failure")},
		{name: "exhausted SSH", executionErr: errors.New("synthetic SSH failure"), wantCalls: 3},
		{name: "timeout", executionErr: temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil), wantCalls: 3},
		{name: "cancellation", executionErr: temporal.NewCanceledError(), wantCalls: 1, wantCanceled: true},
	} {
		tc := tc
		for _, failFast := range []bool{false, true} {
			failFast := failFast
			t.Run(fmt.Sprintf("%s/fail_fast=%t", tc.name, failFast), func(t *testing.T) {
				t.Parallel()
				executor := &recordingDCGMExecutor{preflightErr: tc.preflightErr}
				for range tc.wantCalls {
					executor.responses = append(executor.responses, dcgmCommandResponse{err: tc.executionErr})
				}
				module := directDCGMTestModule(executor)
				module.objectstore = &objectstore.Module{}
				module.dcgmValidationImpl = dcgmValidationImpl
				module.testSuiteGb200Impl = testSuiteGb200Impl
				module.validateHostPresentImpl = func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
					return &validateHostPresentResult{}, nil
				}
				healthChecks := 0
				module.testSuiteHealthValidationImpl = func(workflow.Context, *Module, *TestSuiteHealthValidationArgs) (*TestSuiteHealthValidationResult, error) {
					healthChecks++
					return &TestSuiteHealthValidationResult{Healthy: true}, nil
				}
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				uploads := 0
				registerDCGMTestPublisher(env, module, func(context.Context, dcgmPublicationArgs) (*dcgmPublicationResult, error) {
					uploads++
					return &dcgmPublicationResult{}, nil
				})
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					ctx, _ = withTestID(ctx, "single_node_validation")
					_, err := singleNodeValidationImpl(ctx, module, &SingleNodeValidationArgs{
						config: &ClusterConfig{FeatureFlags: []string{FeatureFlagEud, FeatureFlagHealthcheck}, DCGMRunLevel: 2},
						nodeID: "fake-node", publishEUDResults: true, failFast: failFast,
					})
					return err
				})
				err := env.GetWorkflowError()
				if tc.wantCanceled {
					if !temporal.IsCanceledError(err) {
						t.Fatalf("error = %v, want cancellation", err)
					}
				} else {
					var applicationErr *temporal.ApplicationError
					if !errors.As(err, &applicationErr) || applicationErr.Type() != "DCGMResultUnavailable" || !applicationErr.NonRetryable() {
						t.Fatalf("error = %v, want nonretryable DCGMResultUnavailable", err)
					}
				}
				wantHealthChecks := 0
				if !failFast && !tc.wantCanceled {
					wantHealthChecks = 1
				}
				if uploads != 0 || len(executor.calls) != tc.wantCalls || healthChecks != wantHealthChecks {
					t.Fatalf("uploads/diagnostics/later tests = %d/%d/%d, want 0/%d/%d", uploads, len(executor.calls), healthChecks, tc.wantCalls, wantHealthChecks)
				}
			})
		}
	}
}

func TestSingleNodeValidationPublicationCancellationStopsLaterTests(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		cancelAfter time.Duration
		wantUploads int
	}{
		{name: "upload retry backoff", cancelAfter: time.Second, wantUploads: 1},
		{name: "post-failure stabilization", cancelAfter: 30 * time.Second, wantUploads: 3},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{result: &command.ExecuteCommandResult{Stdout: dcgmPublicationPassOutput}}}}
			module := directDCGMTestModule(executor)
			module.objectstore = &objectstore.Module{}
			module.dcgmValidationImpl = dcgmValidationImpl
			module.testSuiteGb200Impl = testSuiteGb200Impl
			module.validateHostPresentImpl = func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
				return &validateHostPresentResult{}, nil
			}
			healthChecks := 0
			module.testSuiteHealthValidationImpl = func(workflow.Context, *Module, *TestSuiteHealthValidationArgs) (*TestSuiteHealthValidationResult, error) {
				healthChecks++
				return &TestSuiteHealthValidationResult{Healthy: true}, nil
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			uploads := 0
			registerDCGMTestPublisher(env, module, func(context.Context, dcgmPublicationArgs) (*dcgmPublicationResult, error) {
				uploads++
				return nil, errors.New("synthetic unavailable store")
			})
			env.RegisterDelayedCallback(env.CancelWorkflow, tc.cancelAfter)
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx, _ = withTestID(ctx, "single_node_validation")
				_, err := singleNodeValidationImpl(ctx, module, &SingleNodeValidationArgs{
					config: &ClusterConfig{FeatureFlags: []string{FeatureFlagEud, FeatureFlagHealthcheck}, DCGMRunLevel: 2, EudCleanupWait: "90s"}, nodeID: "fake-node",
					publishEUDResults: true,
				})
				return err
			})
			err := env.GetWorkflowError()
			if !temporal.IsCanceledError(err) {
				t.Fatalf("workflow error = %v, want cancellation", err)
			}
			var applicationErr *temporal.ApplicationError
			if errors.As(err, &applicationErr) && applicationErr.Type() == "DCGMResultPublicationFailed" {
				t.Fatalf("cancellation converted to publication failure: %v", err)
			}
			if uploads != tc.wantUploads || len(executor.calls) != 1 || healthChecks != 0 {
				t.Fatalf("uploads/diagnostics/later tests = %d/%d/%d, want %d/1/0", uploads, len(executor.calls), healthChecks, tc.wantUploads)
			}
		})
	}
}

func TestSingleNodeValidationRejectsDuplicatePublishedEUD(t *testing.T) {
	t.Parallel()
	module := &Module{
		validateHostPresentImpl: func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
			return nil, errors.New("host validation must not run for duplicate reporting keys")
		},
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := singleNodeValidationImpl(ctx, module, &SingleNodeValidationArgs{
			config: &ClusterConfig{FeatureFlags: []string{FeatureFlagEud, FeatureFlagEud}}, publishEUDResults: true,
		})
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "at most one eud") {
		t.Fatalf("duplicate reporting configuration error = %v", err)
	}
}

// registerDCGMTestPublisher substitutes only the external storage activity;
// workflow retries and diagnostic execution use their production orchestration.
func registerDCGMTestPublisher(env *testsuite.TestWorkflowEnvironment, module *Module, fn func(context.Context, dcgmPublicationArgs) (*dcgmPublicationResult, error)) {
	env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "runbooks/publish_dcgm_result"})
	module.publishDCGMResultFn = temporalutil.NewExecuteActivityFunc("runbooks", "publish_dcgm_result", fn,
		dcgmPublicationTimeout, temporalutil.WithActivityRetryPolicy(dcgmPublicationRetryPolicy()))
}

func TestDCGMPublicationDoesNotReadRolloutFlag(t *testing.T) {
	t.Parallel()
	executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{result: &command.ExecuteCommandResult{Stdout: dcgmPublicationPassOutput}}}}
	module := directDCGMTestModule(executor)
	flags := &dcgmFeatureFlagGetter{}
	module.featureFlags = flags
	module.objectstore = &objectstore.Module{}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerDCGMTestPublisher(env, module, func(_ context.Context, args dcgmPublicationArgs) (*dcgmPublicationResult, error) {
		if args.Command != "dcgmi diag -r 2 -p 'nvbandwidth.is_allowed=false' -j -v" {
			t.Errorf("configured command = %s", args.Command)
		}
		return &dcgmPublicationResult{Path: "stored"}, nil
	})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx, _ = withTestID(ctx, "single_node_validation")
		_, err := dcgmValidationImpl(ctx, module, &DcgmValidationArgs{config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2, publishResults: true})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if len(flags.names) != 0 {
		t.Fatalf("publication consulted deprecated rollout flag: %v", flags.names)
	}
}

func TestDCGMResultPublication(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		outputs        []string
		uploadFailures int
		wantVerdict    string
		wantError      bool
	}{
		{name: "pass", outputs: []string{dcgmPublicationPassOutput}, wantVerdict: "PASS"},
		{name: "hardware fail", outputs: []string{dcgmWarningArrayOutput}, wantVerdict: "FAIL"},
		{name: "runtime failure exhausted", outputs: []string{dcgmPublicationRuntimeError, dcgmPublicationRuntimeError, dcgmPublicationRuntimeError, dcgmPublicationRuntimeError}, wantVerdict: "FAIL"},
		{name: "retry then pass publishes only terminal", outputs: []string{dcgmPublicationRuntimeError, dcgmPublicationPassOutput}, wantVerdict: "PASS"},
		{name: "upload retry does not rerun diagnostic", outputs: []string{dcgmPublicationPassOutput}, uploadFailures: 1, wantVerdict: "PASS"},
		{name: "upload exhausted retains hardware verdict", outputs: []string{dcgmWarningArrayOutput}, uploadFailures: 3, wantVerdict: "FAIL", wantError: true},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			executor := &recordingDCGMExecutor{}
			for _, output := range tc.outputs {
				executor.responses = append(executor.responses, dcgmCommandResponse{result: &command.ExecuteCommandResult{Stdout: output}})
			}
			module := directDCGMTestModule(executor)
			flags := &dcgmFeatureFlagGetter{}
			module.featureFlags = flags
			module.objectstore = &objectstore.Module{}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			env.SetStartTime(start)
			var uploads []dcgmPublicationArgs
			registerDCGMTestPublisher(env, module, func(_ context.Context, args dcgmPublicationArgs) (*dcgmPublicationResult, error) {
				uploads = append(uploads, args)
				if len(uploads) <= tc.uploadFailures {
					return nil, errors.New("synthetic upload failure")
				}
				return &dcgmPublicationResult{Path: "stored"}, nil
			})
			var got *DcgmValidationResult
			var testID TestID
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx, testID = withTestID(ctx, "single_node_validation")
				var err error
				got, err = dcgmValidationImpl(ctx, module, &DcgmValidationArgs{
					config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2, publishResults: true,
				})
				return err
			})
			if err := env.GetWorkflowError(); (err != nil) != tc.wantError {
				t.Fatalf("workflow error = %v, want error %v", err, tc.wantError)
			}
			if got == nil || got.Results.Result != tc.wantVerdict {
				t.Fatalf("diagnostic result = %#v, want %s", got, tc.wantVerdict)
			}
			if len(flags.names) != 0 {
				t.Fatalf("publication consulted deprecated rollout flag: %v", flags.names)
			}
			wantUploads := min(tc.uploadFailures+1, 3)
			if len(uploads) != wantUploads || len(executor.calls) != len(tc.outputs) {
				t.Fatalf("uploads/diagnostics = %d/%d, want %d/%d", len(uploads), len(executor.calls), wantUploads, len(tc.outputs))
			}
			for _, upload := range uploads {
				if upload.TestID != testID || upload.Result.Results.Result != tc.wantVerdict || len(upload.Result.Results.Attempts) != len(tc.outputs) {
					t.Fatalf("terminal upload = %#v", upload)
				}
				if upload.Result.StartedAt != start || upload.EndedAt.Before(start) || upload.Command != "dcgmi diag -r 2 -p 'nvbandwidth.is_allowed=false' -j -v" {
					t.Errorf("execution metadata = %#v", upload)
				}
			}
		})
	}
}

func TestDCGMStoredResultRejectsInvalidEnvelopeBeforeWriting(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, name := range []string{"missing result", "missing report", "missing start", "negative duration", "missing id", "missing command", "missing store"} {
		t.Run(name, func(t *testing.T) {
			args := dcgmPublicationArgs{TestID: "id", Command: "dcgmi diag", EndedAt: start.Add(time.Minute), Result: &DcgmValidationResult{StartedAt: start, Results: report.NewReport(report.Report{Result: "PASS"})}}
			switch name {
			case "missing result":
				args.Result = nil
			case "missing report":
				args.Result.Results = nil
			case "missing start":
				args.Result.StartedAt = time.Time{}
			case "negative duration":
				args.EndedAt = start.Add(-time.Minute)
			case "missing id":
				args.TestID = ""
			case "missing command":
				args.Command = ""
			}
			for _, configured := range []bool{false, true} {
				if name == "missing store" && configured {
					continue
				}
				writes := 0
				activities := &runbookActivities{}
				if configured {
					activities.objectstore = dcgmResultWriterFunc(func(context.Context, string, io.ReadCloser) (*scriptrt.File, error) { writes++; return nil, nil })
				}
				result, err := activities.publishDCGMResult(t.Context(), args)
				var app *temporal.ApplicationError
				kind := "InvalidDCGMResult"
				if name == "missing store" {
					kind = "MissingObjectstore"
				}
				if result != nil || !errors.As(err, &app) || app.Type() != kind || !app.NonRetryable() || writes != 0 {
					t.Errorf("configured=%t result=%v error=%v writes=%d", configured, result, err, writes)
				}
			}
		})
	}
}

func TestDCGMPublicationRejectsMissingIdentityBeforeDiagnosis(t *testing.T) {
	executor := &recordingDCGMExecutor{}
	m := directDCGMTestModule(executor)
	m.objectstore = &objectstore.Module{}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		result, err := dcgmValidationWithPublicationImpl(ctx, m, &DcgmValidationArgs{config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2})
		var publication *dcgmPublicationError
		if result != nil || !errors.As(err, &publication) || !strings.Contains(err.Error(), "resolve EUD publication test ID") {
			t.Errorf("result=%v error=%v", result, err)
		}
		return nil
	})
	if env.GetWorkflowError() != nil || len(executor.calls) != 0 {
		t.Fatalf("diagnoses=%d error=%v", len(executor.calls), env.GetWorkflowError())
	}
}
