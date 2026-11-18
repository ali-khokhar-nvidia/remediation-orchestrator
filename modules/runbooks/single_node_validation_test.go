// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

func TestSingleNodeValidation(t *testing.T) {
	t.Parallel()

	// When testBehavior is a pointer and if the pointer is nil, the expectation
	// is that the mocked implementation is not called.
	type testBehavior struct {
		err     error
		healthy bool
	}
	testCases := []struct {
		name         string
		failFast     bool
		featureFlags []string

		hostPresent                   bool
		mockTestSuiteHealthValidation *testBehavior
		mockTestSuiteNvssvt           *testBehavior
		mockTestSuiteFieldDiags       *testBehavior
		want                          testBehavior
	}{
		{
			name:     "all healthy",
			failFast: true,
			featureFlags: []string{
				FeatureFlagHealthcheck,
				FeatureFlagNvssvt,
				FeatureFlagEud,
				FeatureFlagFieldDiags,
			},
			hostPresent: true,
			mockTestSuiteHealthValidation: &testBehavior{
				healthy: true,
			},
			mockTestSuiteNvssvt: &testBehavior{
				healthy: true,
			},
			mockTestSuiteFieldDiags: &testBehavior{
				healthy: true,
			},
			want: testBehavior{
				healthy: true,
			},
		},
		{
			name:     "host not present",
			failFast: true,
			featureFlags: []string{
				FeatureFlagHealthcheck,
				FeatureFlagNvssvt,
				FeatureFlagEud,
				FeatureFlagFieldDiags,
			},
			hostPresent: false,
			want: testBehavior{
				err: errors.New("host not present"),
			},
		},
		{
			name:     "healthcheck fails, failFast true, others shouldn't run",
			failFast: true,
			featureFlags: []string{
				FeatureFlagHealthcheck,
				FeatureFlagNvssvt,
				FeatureFlagEud,
				FeatureFlagFieldDiags,
			},
			hostPresent: true,
			mockTestSuiteHealthValidation: &testBehavior{
				healthy: false,
			},
			want: testBehavior{
				healthy: false,
			},
		},
		{
			name:     "healthcheck fails, failFast false, others should still run",
			failFast: false,
			featureFlags: []string{
				FeatureFlagHealthcheck,
				FeatureFlagNvssvt,
				FeatureFlagEud,
				FeatureFlagFieldDiags,
			},
			hostPresent: true,
			mockTestSuiteHealthValidation: &testBehavior{
				healthy: false,
			},
			mockTestSuiteNvssvt: &testBehavior{
				healthy: true,
			},
			mockTestSuiteFieldDiags: &testBehavior{
				healthy: true,
			},
			want: testBehavior{
				healthy: false,
			},
		},
		{
			name:     "bail on first error, say nvssvt errors",
			failFast: true,
			featureFlags: []string{
				FeatureFlagHealthcheck,
				FeatureFlagNvssvt,
				FeatureFlagEud,
				FeatureFlagFieldDiags,
			},
			hostPresent: true,
			mockTestSuiteHealthValidation: &testBehavior{
				healthy: true,
			},
			mockTestSuiteNvssvt: &testBehavior{
				err: errors.New("error with testSuiteNvssvt"),
			},
			want: testBehavior{
				err: errors.New("error with testSuiteNvssvt"),
			},
		},
		{
			name:     "nvssvt and eud disabled, so testSuiteNvssvt shouldn't run",
			failFast: true,
			featureFlags: []string{
				FeatureFlagHealthcheck,
				FeatureFlagFieldDiags,
			},
			hostPresent: true,
			mockTestSuiteHealthValidation: &testBehavior{
				healthy: true,
			},
			mockTestSuiteFieldDiags: &testBehavior{
				healthy: true,
			},
			want: testBehavior{
				healthy: true,
			},
		},
	}

	ts := testsuite.WorkflowTestSuite{}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			// Module setup
			m := &Module{}

			m.validateHostPresentImpl = func(ctx workflow.Context, m *Module, args *validateHostPresentArgs) (*validateHostPresentResult, error) {
				if testCase.hostPresent {
					return &validateHostPresentResult{}, nil
				}
				return nil, errors.New("host not present")
			}
			m.testSuiteHealthValidationImpl = func(ctx workflow.Context, m *Module, args *TestSuiteHealthValidationArgs) (*TestSuiteHealthValidationResult, error) {
				if testCase.mockTestSuiteHealthValidation != nil {
					if testCase.mockTestSuiteHealthValidation.err != nil {
						return nil, testCase.mockTestSuiteHealthValidation.err
					}
					return &TestSuiteHealthValidationResult{
						Healthy:     testCase.mockTestSuiteHealthValidation.healthy,
						TestOutputs: []*TestOutput{},
					}, nil
				}
				t.Errorf("unexpected call to testSuiteHealthValidation")
				return nil, errors.New("unexpected call to testSuiteHealthValidation")
			}
			m.testSuiteGb200Impl = func(ctx workflow.Context, m *Module, args *TestSuiteGb200Args) (*TestSuiteGb200Result, error) {
				if testCase.mockTestSuiteNvssvt != nil {
					if testCase.mockTestSuiteNvssvt.err != nil {
						return nil, testCase.mockTestSuiteNvssvt.err
					}
					return &TestSuiteGb200Result{
						Healthy:     testCase.mockTestSuiteNvssvt.healthy,
						TestOutputs: []*TestOutput{},
					}, nil
				}
				t.Errorf("unexpected call to testSuiteNvssvt")
				return nil, errors.New("unexpected call to testSuiteNvssvt")
			}
			m.testSuiteFieldDiagsImpl = func(ctx workflow.Context, m *Module, args *TestSuiteFieldDiagsArgs) (*TestSuiteFieldDiagsResult, error) {
				if testCase.mockTestSuiteFieldDiags != nil {
					if testCase.mockTestSuiteFieldDiags.err != nil {
						return nil, testCase.mockTestSuiteFieldDiags.err
					}
					return &TestSuiteFieldDiagsResult{
						Healthy: testCase.mockTestSuiteFieldDiags.healthy,
					}, nil
				}
				t.Errorf("unexpected call to testSuiteFieldDiags")
				return nil, errors.New("unexpected call to testSuiteFieldDiags")
			}
			config := &ClusterConfig{
				HealthImage: &ImageConfig{
					Host: "test-host",
					Org:  "the-org",
					Team: "the-team",
					Name: "healthcheck",
					Tag:  "the-tag",
				},
				FeatureFlags: testCase.featureFlags,
			}

			// Test case execution
			env := ts.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) (*SingleNodeValidationResult, error) {
				result, err := singleNodeValidationImpl(ctx, m, &SingleNodeValidationArgs{
					config:      config,
					nodeID:      NodeID("test-node"),
					failFast:    testCase.failFast,
					performSnst: true, // Default to true for existing tests
				})
				return result, err
			})

			// Test case verification
			if testCase.want.err != nil {
				workflowErr := env.GetWorkflowError()
				if workflowErr == nil {
					t.Fatalf("expected error, got nil")
				}

				err := workflowErr
				for err != nil {
					if err.Error() == testCase.want.err.Error() {
						break
					}
					err = errors.Unwrap(err)
				}
				if err == nil {
					t.Fatalf("expected error %v, but got workflow error %v", testCase.want.err, workflowErr)
				}
			} else {
				var result *SingleNodeValidationResult
				err := env.GetWorkflowResult(&result)
				if err != nil {
					t.Fatalf("Failed to get workflow result: %v", err)
				}
				if result.Healthy != testCase.want.healthy {
					t.Errorf("expected healthy %v, got %v", testCase.want.healthy, result.Healthy)
				}
			}
		})
	}
}

func TestSingleNodeValidationPreservesSSHMountOption(t *testing.T) {
	t.Parallel()
	for _, version := range []workflow.Version{workflow.DefaultVersion, 1} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("version=%d/option=%t", version, enabled), func(t *testing.T) {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				env.OnGetVersion("single-node-validation-skip-ssh-mount", workflow.DefaultVersion, workflow.Version(1)).Return(version)
				env.OnGetVersion("eud-cleanup-delay", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
				flags := []string{FeatureFlagSnstEnabled, FeatureFlagSnstNccl, FeatureFlagNvssvt, FeatureFlagEud, "other-option"}
				if enabled {
					flags = append(flags, FeatureFlagWfrunSkipSSHMount)
				}
				originalFlags := append([]string(nil), flags...)
				image := &ImageConfig{Host: "registry.example.test", Org: "sample", Team: "validation", Name: "screen", Tag: "v1"}
				config := &ClusterConfig{FeatureFlags: flags, ScreenTestImage: image, NvssvtProfile: "synthetic-profile"}
				wantSkip := enabled && version == 1
				var suites, commands []string
				m := &Module{command: &mockCommandModule{executeCommandFunc: func(workflow.Context, command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					return &command.ExecuteCommandResult{}, nil
				}}}
				m.validateHostPresentImpl = func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
					return &validateHostPresentResult{}, nil
				}
				m.createDirectoryImpl = func(workflow.Context, *Module, *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
					return &CreateDirectoryResult{}, nil
				}
				m.wfrunExecImpl = func(_ workflow.Context, _ *Module, a *wfrunExecArgs) (*wfrunExecResult, error) {
					commands = append(commands, a.options.Name)
					found := false
					for _, arg := range a.options.ToArgs() {
						if arg == "-skip-ssh-mount=true" {
							found = true
						}
					}
					if found != wantSkip {
						t.Errorf("%s serialized skip flag = %t, want %t", a.options.Name, found, wantSkip)
					}
					return &wfrunExecResult{resultsReport: report.NewReport(report.Report{Result: "PASS"})}, nil
				}
				m.snstValidationImpl = func(ctx workflow.Context, m *Module, a *SnstValidationArgs) (*SnstValidationResult, error) {
					suites = append(suites, "snst")
					want := []string{FeatureFlagSnstEnabled, FeatureFlagSnstNccl}
					if wantSkip {
						want = append(want, FeatureFlagWfrunSkipSSHMount)
					}
					if !reflect.DeepEqual(a.config.FeatureFlags, want) {
						t.Errorf("SNST flags = %v, want %v", a.config.FeatureFlags, want)
					}
					result, err := snstTest(ctx, m, &SnstTestArgs{config: a.config, nodeID: a.nodeID, testName: SnstTestNccl, imageConfig: image})
					if err != nil {
						return nil, err
					}
					return &SnstValidationResult{Healthy: true, DetailedResults: map[string]*report.Report{SnstTestNccl: result.ResultsReport}}, nil
				}
				m.testSuiteGb200Impl = func(ctx workflow.Context, m *Module, a *TestSuiteGb200Args) (*TestSuiteGb200Result, error) {
					if a.config.IsFeatureEnabled(FeatureFlagEud) {
						suites = append(suites, "eud")
						if !reflect.DeepEqual(a.config.FeatureFlags, []string{FeatureFlagEud}) {
							t.Errorf("EUD flags = %v", a.config.FeatureFlags)
						}
						return &TestSuiteGb200Result{Healthy: true}, nil
					}
					suites = append(suites, "nvssvt")
					want := []string{FeatureFlagNvssvt}
					if wantSkip {
						want = append(want, FeatureFlagWfrunSkipSSHMount)
					}
					if !reflect.DeepEqual(a.config.FeatureFlags, want) {
						t.Errorf("NVSSVT flags = %v, want %v", a.config.FeatureFlags, want)
					}
					_, err := nvssvtTest(ctx, m, &NvssvtTestArgs{config: a.config, nodeID: a.nodeID, test: "dgemm"})
					return &TestSuiteGb200Result{Healthy: true}, err
				}
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					_, err := singleNodeValidationImpl(ctx, m, &SingleNodeValidationArgs{config: config, nodeID: "node-1", performSnst: true, failFast: true})
					return err
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(suites, []string{"snst", "nvssvt", "eud"}) {
					t.Errorf("suite execution order = %v", suites)
				}
				if !reflect.DeepEqual(commands, []string{"SNST_" + SnstTestNccl, "nvssvt_dgemm"}) {
					t.Errorf("wfrun commands = %v", commands)
				}
				if !reflect.DeepEqual(config.FeatureFlags, originalFlags) {
					t.Errorf("original flags changed: %v", config.FeatureFlags)
				}
			})
		}
	}
}

func TestSingleNodeValidation_SNSTTestOutputs(t *testing.T) {
	t.Parallel()

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	mockModule := &Module{}

	// Mock snstValidationImpl to return results with DetailedResults
	mockModule.snstValidationImpl = func(ctx workflow.Context, m *Module, args *SnstValidationArgs) (*SnstValidationResult, error) {
		return &SnstValidationResult{
			Healthy: true,
			DetailedResults: map[string]*report.Report{
				SnstTestNccl: {
					Result:   "PASS",
					Message:  "NCCL test passed",
					Category: "performance",
				},
				SnstTestNemotron: {
					Result:   "PASS",
					Message:  "Nemotron test passed",
					Category: "functionality",
				},
				SnstTestNcclLoopback: {
					Result:   "FAIL",
					Message:  "NCCL loopback test failed",
					Category: "connectivity",
				},
			},
		}, nil
	}

	// Test executeTestByFeatureFlag which populates TestOutputs from SNST DetailedResults
	type result struct {
		Healthy     bool
		TestOutputs []*TestOutput
		Err         error
	}

	env.ExecuteWorkflow(func(ctx workflow.Context) (*result, error) {
		healthy, testOutputs, err := mockModule.executeTestByFeatureFlag(ctx, FeatureFlagSnstNccl, &SingleNodeValidationArgs{
			config: &ClusterConfig{
				FeatureFlags: []string{FeatureFlagSnstEnabled, FeatureFlagSnstNccl},
			},
			nodeID:      "test-node-01",
			failFast:    false,
			performSnst: true, // Required to execute SNST tests
		})
		return &result{Healthy: healthy, TestOutputs: testOutputs, Err: err}, nil
	})

	var res *result
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatalf("workflow execution failed: %v", err)
	}

	if res.Err != nil {
		t.Fatalf("executeTestByFeatureFlag returned error: %v", res.Err)
	}

	// Verify TestOutputs are populated
	if res.TestOutputs == nil {
		t.Fatalf("TestOutputs should not be nil - got healthy=%v", res.Healthy)
	}

	if len(res.TestOutputs) == 0 {
		t.Fatal("TestOutputs should not be empty")
	}

	if len(res.TestOutputs) != 3 {
		t.Fatalf("expected 3 TestOutputs (all SNST tests in DetailedResults), got %d", len(res.TestOutputs))
	}

	// Verify all three SNST tests are present in the expected order
	expectedTests := []string{SnstTestNcclLoopback, SnstTestNccl, SnstTestNemotron}
	for i, expectedTest := range expectedTests {
		if string(res.TestOutputs[i].ResultType) != expectedTest {
			t.Errorf("TestOutput[%d] ResultType = %s, want %s", i, res.TestOutputs[i].ResultType, expectedTest)
		}

		// Verify Result field contains valid JSON
		var resultsReport report.Report
		if err := json.Unmarshal(res.TestOutputs[i].Result, &resultsReport); err != nil {
			t.Errorf("TestOutput[%d] Result is not valid JSON: %v", i, err)
		}
	}

	// Verify specific test content - NCCL is at index 1
	var ncclResult report.Report
	if err := json.Unmarshal(res.TestOutputs[1].Result, &ncclResult); err != nil {
		t.Fatalf("failed to unmarshal NCCL result: %v", err)
	}
	if ncclResult.Result != "PASS" {
		t.Errorf("NCCL result = %s, want PASS", ncclResult.Result)
	}
	if ncclResult.Message != "NCCL test passed" {
		t.Errorf("NCCL message = %s, want 'NCCL test passed'", ncclResult.Message)
	}
}

func TestExtractHobbitsTestResultJSONAndParsePass(t *testing.T) {
	t.Parallel()

	const (
		begin = "----TESTBEGIN---"
		end   = "----TESTEND---"
	)

	tests := []struct {
		name     string
		stdout   string
		wantRaw  string
		wantPass bool
	}{
		{
			name:     "empty",
			stdout:   "",
			wantRaw:  "",
			wantPass: false,
		},
		{
			name:     "no marker",
			stdout:   `{"result":"PASS"}`,
			wantRaw:  "",
			wantPass: false,
		},
		{
			name:     "sdl-style pass",
			stdout:   "prefix\n" + begin + "\n  {\"success\": true, \"result\": \"PASS\"}\n" + end + "\nsuffix",
			wantRaw:  `{"success": true, "result": "PASS"}`,
			wantPass: true,
		},
		{
			name:     "llmb-style pass",
			stdout:   "[ RUN ] test_llmb\n" + begin + "\n{\"success\": true, \"result\": \"PASS\", \"results\": {}}\n" + end + "\n[ OK ]",
			wantRaw:  `{"success": true, "result": "PASS", "results": {}}`,
			wantPass: true,
		},
		{
			name:     "fail result",
			stdout:   begin + "\n{\"result\": \"FAIL\"}" + end,
			wantRaw:  `{"result": "FAIL"}`,
			wantPass: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := extractHobbitsTestResultJSON(tt.stdout)
			if tt.wantRaw == "" {
				if len(raw) != 0 {
					t.Errorf("extractHobbitsTestResultJSON() = %q, want empty", string(raw))
				}
				return
			}
			if string(raw) != tt.wantRaw {
				t.Errorf("extractHobbitsTestResultJSON() = %q, want %q", string(raw), tt.wantRaw)
			}
			gotPass := parseHobbitsTestResultPass(raw)
			if gotPass != tt.wantPass {
				t.Errorf("parseHobbitsTestResultPass() = %v, want %v", gotPass, tt.wantPass)
			}
		})
	}
}

func TestSingleNodeValidationReadsFeaturesAfterPresenceAndFailFastAfterExecution(t *testing.T) {
	for _, executionError := range []bool{false, true} {
		t.Run(fmt.Sprintf("execution_error=%t", executionError), func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			args := &SingleNodeValidationArgs{config: &ClusterConfig{FeatureFlags: []string{"before-presence"}}, nodeID: "node"}
			calls := 0
			cause := errors.New("feature failed")
			m := &Module{
				validateHostPresentImpl: func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
					args.config.FeatureFlags = []string{FeatureFlagHealthcheck, FeatureFlagFieldDiags}
					return &validateHostPresentResult{}, nil
				},
				testSuiteHealthValidationImpl: func(workflow.Context, *Module, *TestSuiteHealthValidationArgs) (*TestSuiteHealthValidationResult, error) {
					calls++
					args.failFast = true
					if executionError {
						return nil, cause
					}
					return &TestSuiteHealthValidationResult{Healthy: false, TestOutputs: []*TestOutput{{ResultType: "health"}}}, nil
				},
				testSuiteFieldDiagsImpl: func(workflow.Context, *Module, *TestSuiteFieldDiagsArgs) (*TestSuiteFieldDiagsResult, error) {
					t.Error("field diagnostic ran after fail-fast was set")
					return &TestSuiteFieldDiagsResult{}, nil
				},
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, err := singleNodeValidationImpl(ctx, m, args)
				if executionError {
					if !errors.Is(err, cause) || result != nil {
						t.Errorf("result=%+v error=%v", result, err)
					}
				} else if err != nil || result == nil || result.Healthy || len(result.TestOutputs) != 1 {
					t.Errorf("result=%+v error=%v", result, err)
				}
				return nil
			})
			if env.GetWorkflowError() != nil || calls != 1 {
				t.Fatalf("calls=%d error=%v", calls, env.GetWorkflowError())
			}
		})
	}
}

func TestEUDCleanupTimingAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name                string
		version             workflow.Version
		delay               time.Duration
		cancel, unpublished bool
	}{
		{name: "legacy does not schedule cleanup", version: workflow.DefaultVersion, delay: time.Minute},
		{name: "zero delay", version: 1},
		{name: "configured timer", version: 1, delay: 13 * time.Second},
		{name: "canceled unpublished diagnosis", version: 1, delay: time.Minute, cancel: true, unpublished: true},
		{name: "ordinary cleanup cancellation remains ignored", version: 1, delay: time.Minute, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion("eud-cleanup-delay", workflow.DefaultVersion, workflow.Version(1)).Return(tc.version)
			var timers []time.Duration
			env.SetOnTimerScheduledListener(func(_ string, d time.Duration) { timers = append(timers, d) })
			if tc.cancel {
				env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)
			}
			var got error
			var elapsed time.Duration
			m := &Module{testSuiteGb200Impl: func(workflow.Context, *Module, *TestSuiteGb200Args) (*TestSuiteGb200Result, error) {
				if tc.unpublished {
					return nil, &dcgmPublicationError{cause: errors.New("upload failed"), result: &DcgmValidationResult{}}
				}
				return &TestSuiteGb200Result{Healthy: true}, nil
			}}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				start := workflow.Now(ctx)
				_, _, got = m.executeTestByFeatureFlag(ctx, FeatureFlagEud, &SingleNodeValidationArgs{config: &ClusterConfig{EudCleanupWait: tc.delay.String()}})
				elapsed = workflow.Now(ctx).Sub(start)
				return nil
			})
			if env.GetWorkflowError() != nil {
				t.Fatal(env.GetWorkflowError())
			}
			if tc.cancel && tc.unpublished {
				var publication *dcgmPublicationError
				if !errors.As(got, &publication) || !temporal.IsCanceledError(got) || !strings.Contains(got.Error(), "wait for EUD stabilization") {
					t.Errorf("error=%v", got)
				}
			} else if got != nil {
				t.Error(got)
			}
			if tc.version == workflow.DefaultVersion || tc.delay == 0 {
				if len(timers) != 0 || elapsed != 0 {
					t.Errorf("unexpected wait=%v %s", timers, elapsed)
				}
			} else {
				if !reflect.DeepEqual(timers, []time.Duration{tc.delay}) {
					t.Errorf("timers=%v", timers)
				}
				want := tc.delay
				if tc.cancel {
					want = time.Second
				}
				if elapsed != want {
					t.Errorf("elapsed=%s want=%s", elapsed, want)
				}
			}
		})
	}
}

func TestHobbitsPresigning(t *testing.T) {
	for _, name := range []string{"", "synthetic", "failure"} {
		t.Run("name="+name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			storage, err := objectstore.NewModule("objectstore", &objectstore.ModuleConfig{Backend: "gcs", BucketName: "synthetic"}, worker.NewMockWorker())
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			env.RegisterActivityWithOptions(func(_ context.Context, a objectstore.CreateWritePresignedPostArgs) (*objectstore.CreateWritePresignedPostResult, error) {
				calls++
				if a.Path != hobbitsSnstObjectStorePrefix || a.Duration != 168*time.Hour {
					t.Errorf("presign inputs=%+v", a)
				}
				if name == "failure" {
					return nil, temporal.NewNonRetryableApplicationError("store unavailable", "SyntheticStoreError", nil)
				}
				return &objectstore.CreateWritePresignedPostResult{Post: &objectstore.PresignedPost{URL: "https://storage.example.test/upload", Fields: map[string]string{"key": "synthetic"}}}, nil
			}, activity.RegisterOptions{Name: "objectstore/create_write_presigned_post"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				encoded, prefix, err := createHobbitsPresignedPost(ctx, &Module{objectstore: storage}, name)
				if name == "failure" {
					if err == nil || !strings.Contains(err.Error(), "store unavailable") || encoded != "" || prefix != "" {
						t.Errorf("failure=%q %q %v", encoded, prefix, err)
					}
					return nil
				}
				if err != nil {
					return err
				}
				want := workflow.GetInfo(ctx).WorkflowExecution.RunID
				if name != "" {
					want += "/" + name
				}
				if prefix != want {
					t.Errorf("prefix=%q want=%q", prefix, want)
				}
				decoded, decodeErr := base64.StdEncoding.DecodeString(encoded)
				if decodeErr != nil {
					return decodeErr
				}
				var post objectstore.PresignedPost
				if err := json.Unmarshal(decoded, &post); err != nil || post.URL != "https://storage.example.test/upload" || post.Fields["key"] != "synthetic" {
					t.Errorf("post=%s err=%v", decoded, err)
				}
				return nil
			})
			if env.GetWorkflowError() != nil || calls != 1 {
				t.Fatalf("calls=%d error=%v", calls, env.GetWorkflowError())
			}
		})
	}
}

func TestHobbitsSlurmAccountArg(t *testing.T) {
	t.Parallel()
	for account, wantArg := range map[string]string{
		"":                  "",
		"synthetic-account": " --slurm-account 'synthetic-account'",
		"synthetic'account": ` --slurm-account 'synthetic'"'"'account'`,
	} {
		t.Run("account="+account, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			storage, err := objectstore.NewModule("objectstore", &objectstore.ModuleConfig{Backend: "gcs", BucketName: "synthetic"}, worker.NewMockWorker())
			if err != nil {
				t.Fatal(err)
			}
			env.RegisterActivityWithOptions(func(context.Context, objectstore.CreateWritePresignedPostArgs) (*objectstore.CreateWritePresignedPostResult, error) {
				return &objectstore.CreateWritePresignedPostResult{Post: &objectstore.PresignedPost{URL: "https://storage.example.test/upload", Fields: map[string]string{"key": "synthetic"}}}, nil
			}, activity.RegisterOptions{Name: "objectstore/create_write_presigned_post"})
			var gotCommand string
			m := &Module{objectstore: storage, nodeRegistry: &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{{DatacenterNodeID: "node", Hostname: "host.example.test"}}}}
			m.ssh = &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				gotCommand = a.Command
				return &command.ExecuteCommandResult{Stdout: "----TESTBEGIN---\n{\"result\":\"PASS\"}\n----TESTEND---"}, nil
			}}
			args := &SingleNodeValidationArgs{config: &ClusterConfig{ScontrolNodeID: "control-1", HobbitsPath: "/operator/hobbits", SnstSlurmReservation: "synthetic", HobbitsSlurmAccount: account}, nodeID: "node"}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, _, err := m.runHobbitsSnstTest(ctx, args, &hobbitsSnstTestSpec{featureFlag: FeatureFlagSnstLlmbNemotron, script: "/operator/validate", testLabel: "synthetic", timeout: time.Minute})
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			wantSuffix := "--slurm-reservation 'synthetic'" + wantArg
			if !strings.HasSuffix(gotCommand, wantSuffix) {
				t.Errorf("command=%q want suffix %q", gotCommand, wantSuffix)
			}
			if account == "" && strings.Contains(gotCommand, "--slurm-account") {
				t.Errorf("unset account must not pass --slurm-account: %q", gotCommand)
			}
		})
	}
}

func TestHobbitsValidationFailureBoundaries(t *testing.T) {
	for _, mode := range []string{"pass", "fail", "empty", "validation failure", "presign failure", "transport failure"} {
		t.Run(mode, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			storage, err := objectstore.NewModule("objectstore", &objectstore.ModuleConfig{Backend: "gcs", BucketName: "synthetic"}, worker.NewMockWorker())
			if err != nil {
				t.Fatal(err)
			}
			presigns, commands := 0, 0
			env.RegisterActivityWithOptions(func(context.Context, objectstore.CreateWritePresignedPostArgs) (*objectstore.CreateWritePresignedPostResult, error) {
				presigns++
				if mode == "presign failure" {
					return nil, temporal.NewNonRetryableApplicationError("store unavailable", "SyntheticStoreError", nil)
				}
				return &objectstore.CreateWritePresignedPostResult{Post: &objectstore.PresignedPost{URL: "https://storage.example.test/upload", Fields: map[string]string{"key": "synthetic"}}}, nil
			}, activity.RegisterOptions{Name: "objectstore/create_write_presigned_post"})
			m := &Module{objectstore: storage, nodeRegistry: &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{{DatacenterNodeID: "node", Hostname: "host.example.test"}}}}
			m.ssh = &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				commands++
				if a.NodeID != "control-1" || a.Timeout != 17*time.Second || !strings.Contains(a.Command, "python3 /operator/validate --target-node 'host.example.test'") {
					t.Errorf("command=%+v", a)
				}
				if mode == "transport failure" {
					return nil, errors.New("transport unavailable")
				}
				stdout := "----TESTBEGIN---\n{\"result\":\"PASS\"}\n----TESTEND---"
				if mode == "fail" {
					stdout = strings.Replace(stdout, "PASS", "FAIL", 1)
				}
				if mode == "empty" {
					stdout = "raw-output"
				}
				return &command.ExecuteCommandResult{Stdout: stdout}, nil
			}}
			args := &SingleNodeValidationArgs{config: &ClusterConfig{ScontrolNodeID: "control-1", HobbitsPath: "/operator/hobbits", SnstSlurmReservation: "synthetic"}, nodeID: "node"}
			if mode == "validation failure" {
				args.config.ScontrolNodeID = ""
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ok, outputs, err := m.runHobbitsSnstTest(ctx, args, &hobbitsSnstTestSpec{featureFlag: FeatureFlagSnstSdl, script: "/operator/validate", testLabel: "synthetic", timeout: 17 * time.Second})
				if strings.HasSuffix(mode, "failure") {
					if err == nil || ok || outputs != nil {
						t.Errorf("healthy=%v outputs=%v error=%v", ok, outputs, err)
					}
				} else if err != nil || ok != (mode == "pass") || (mode == "empty") != (outputs == nil) {
					t.Errorf("healthy=%v outputs=%v error=%v", ok, outputs, err)
				}
				return nil
			})
			wantPresigns, wantCommands := 1, 1
			if mode == "validation failure" {
				wantPresigns, wantCommands = 0, 0
			}
			if mode == "presign failure" {
				wantCommands = 0
			}
			if env.GetWorkflowError() != nil || presigns != wantPresigns || commands != wantCommands {
				t.Fatalf("presigns=%d commands=%d error=%v", presigns, commands, env.GetWorkflowError())
			}
		})
	}
}
