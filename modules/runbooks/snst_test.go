// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

func TestSnstTest(t *testing.T) {
	t.Parallel()

	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name                string
		args                *SnstTestArgs
		validateHostPresent bool
		validateHostError   error
		wfrunResult         *wfrunExecResult
		wfrunError          error
		expectedError       string
		expectedResult      string
	}{
		{
			name: "successful SNST test execution",
			args: &SnstTestArgs{
				config: &ClusterConfig{
					ClusterID:              "test-cluster",
					MellanoxVisibleDevices: "0,1",
					SnstConfigFile:         "config.test.yaml",
				},
				nodeID:   "test-node-01",
				testName: "single_node_nccl_loopback",
				timeout:  30 * time.Minute,
				imageConfig: &ImageConfig{
					Host: "nvcr.io",
					Org:  "nvidia",
					Team: "hpc",
					Name: "screen_test_framework",
					Tag:  "latest",
				},
			},
			validateHostPresent: true,
			wfrunResult: &wfrunExecResult{
				resultsReport: report.NewReport(report.Report{
					Result:    "PASS",
					Category:  "SNST",
					Message:   "Test completed successfully",
					ExitCode:  0,
					Retryable: false,
				}),
			},
			expectedResult: "PASS",
		},
		{
			name: "SNST test with empty MELLANOX_VISIBLE_DEVICES defaults to none",
			args: &SnstTestArgs{
				config: &ClusterConfig{
					ClusterID:              "test-cluster",
					MellanoxVisibleDevices: "",
					SnstConfigFile:         "config.test.yaml",
				},
				nodeID:   "test-node-01",
				testName: "single_node_nccl",
				timeout:  60 * time.Minute,
				imageConfig: &ImageConfig{
					Host: "nvcr.io",
					Org:  "nvidia",
					Team: "hpc",
					Name: "screen_test_framework",
					Tag:  "latest",
				},
			},
			validateHostPresent: true,
			wfrunResult: &wfrunExecResult{
				resultsReport: report.NewReport(report.Report{
					Result:    "PASS",
					Category:  "SNST",
					Message:   "Test completed successfully",
					ExitCode:  0,
					Retryable: false,
				}),
			},
			expectedResult: "PASS",
		},

		{
			name: "missing image configuration",
			args: &SnstTestArgs{
				config: &ClusterConfig{
					ClusterID:      "test-cluster",
					SnstConfigFile: "config.test.yaml",
				},
				nodeID:      "test-node-01",
				testName:    "single_node_nccl_loopback",
				timeout:     30 * time.Minute,
				imageConfig: nil, // Missing image config
			},
			validateHostPresent: true,
			expectedError:       "image configuration is required for test",
		},
		{
			name: "wfrun execution failure",
			args: &SnstTestArgs{
				config: &ClusterConfig{
					ClusterID:      "test-cluster",
					SnstConfigFile: "config.test.yaml",
				},
				nodeID:   "test-node-01",
				testName: "single_node_nccl_loopback",
				timeout:  30 * time.Minute,
				imageConfig: &ImageConfig{
					Host: "nvcr.io",
					Org:  "nvidia",
					Team: "hpc",
					Name: "screen_test_framework",
					Tag:  "latest",
				},
			},
			validateHostPresent: true,
			wfrunError:          errors.New("wfrun failed"),
			expectedError:       "wfrun execution failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			// Mock the functions
			mockModule := &Module{snstPrologScript: "echo synthetic-prolog"}
			mockModule.command = &mockCommandModule{}

			// Mock createDirectoryImpl
			mockModule.createDirectoryImpl = func(ctx workflow.Context, m *Module, args *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
				// Mock successful directory creation
				return &CreateDirectoryResult{}, nil
			}

			// Mock validateHostPresentImpl
			mockModule.validateHostPresentImpl = func(ctx workflow.Context, m *Module, args *validateHostPresentArgs) (*validateHostPresentResult, error) {
				if tt.validateHostError != nil {
					return nil, tt.validateHostError
				}
				if !tt.validateHostPresent {
					return nil, errors.New("host offline")
				}
				return &validateHostPresentResult{}, nil
			}

			// Mock wfrunExecImpl
			mockModule.wfrunExecImpl = func(ctx workflow.Context, m *Module, args *wfrunExecArgs) (*wfrunExecResult, error) {
				if tt.wfrunError != nil {
					return nil, tt.wfrunError
				}
				return tt.wfrunResult, nil
			}

			// Execute the workflow
			env.ExecuteWorkflow(func(ctx workflow.Context) (*SnstTestResult, error) {
				return snstTest(ctx, mockModule, tt.args)
			})

			// Check results
			var result *SnstTestResult
			err := env.GetWorkflowResult(&result)

			if tt.expectedError != "" {
				if err == nil {
					t.Errorf("Expected error containing %q, got nil", tt.expectedError)
					return
				}
				if !strings.Contains(err.Error(), tt.expectedError) {
					t.Errorf("Expected error containing %q, got %q", tt.expectedError, err.Error())
				}
				return
			}

			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if result == nil {
				t.Fatal("Expected result, got nil")
			}

			if result.ResultsReport == nil {
				t.Fatal("Expected results report, got nil")
			}

			if result.ResultsReport.Result != tt.expectedResult {
				t.Errorf("Expected result %q, got %q", tt.expectedResult, result.ResultsReport.Result)
			}
		})
	}
}

func TestValidationSSHMountOptIn(t *testing.T) {
	t.Parallel()

	for _, suite := range []string{"snst", "nvssvt"} {
		for _, enabled := range []bool{false, true} {
			name := suite + "/default"
			if enabled {
				name = suite + "/skip"
			}
			t.Run(name, func(t *testing.T) {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				called := false
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					image := &ImageConfig{Host: "registry.example.test", Org: "sample", Team: "validation", Name: "screen", Tag: "v1"}
					config := &ClusterConfig{FeatureFlags: []string{FeatureFlagNvssvt}, ScreenTestImage: image, NvssvtProfile: "synthetic-profile"}
					if enabled {
						config.FeatureFlags = append(config.FeatureFlags, FeatureFlagWfrunSkipSSHMount)
					}
					m := &Module{command: &mockCommandModule{executeCommandFunc: func(workflow.Context, command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
						return &command.ExecuteCommandResult{}, nil
					}}}
					m.createDirectoryImpl = func(workflow.Context, *Module, *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
						return &CreateDirectoryResult{}, nil
					}
					m.wfrunExecImpl = func(_ workflow.Context, _ *Module, a *wfrunExecArgs) (*wfrunExecResult, error) {
						called = true
						if a.options.SkipSSHMount != enabled || !a.options.WithSudo {
							t.Errorf("SkipSSHMount=%t WithSudo=%t", a.options.SkipSSHMount, a.options.WithSudo)
						}
						found := false
						for _, arg := range a.options.ToArgs() {
							if arg == "-skip-ssh-mount=true" {
								found = true
							}
						}
						if found != enabled {
							t.Errorf("serialized skip flag=%t, want=%t", found, enabled)
						}
						return &wfrunExecResult{resultsReport: report.NewReport(report.Report{Result: "PASS"})}, nil
					}
					if suite == "snst" {
						_, err := snstTest(ctx, m, &SnstTestArgs{config: config, nodeID: "node-1", testName: SnstTestNccl, imageConfig: image})
						return err
					}
					_, err := nvssvtTest(ctx, m, &NvssvtTestArgs{config: config, nodeID: "node-1", test: "dgemm"})
					return err
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				if !called {
					t.Fatal("validation did not invoke wfrun")
				}
			})
		}
	}
}

func TestSnstValidationImpl(t *testing.T) {
	t.Parallel()

	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name                 string
		args                 *SnstValidationArgs
		prepareTestRunnerErr error
		mockSnstTestResults  map[string]*SnstTestResult
		mockSnstTestErrors   map[string]error
		expectedHealthy      bool
		expectedError        string
	}{
		{
			name: "test-specific image takes priority over ScreenTestImage",
			args: &SnstValidationArgs{
				config: &ClusterConfig{
					ClusterID:      "test-cluster",
					SnstConfigFile: "config.test.yaml",
					FeatureFlags:   []string{FeatureFlagSnstEnabled, FeatureFlagSnstNccl},
					ScreenTestImage: &ImageConfig{
						Host: "nvcr.io",
						Org:  "nvidia",
						Team: "hpc",
						Name: "screen_test_framework",
						Tag:  "default",
					},
					SnstNcclImage: &ImageConfig{
						Host: "nvcr.io",
						Org:  "nvidia",
						Team: "hpc",
						Name: "nccl_optimized",
						Tag:  "v2.0",
					},
				},
				nodeID:   "test-node-01",
				failFast: false,
			},
			mockSnstTestResults: map[string]*SnstTestResult{
				"single_node_nccl": {
					ResultsReport: report.NewReport(report.Report{Result: "PASS"}),
				},
			},
			expectedHealthy: true,
		},
		{
			name: "falls back to ScreenTestImage when test-specific image is nil",
			args: &SnstValidationArgs{
				config: &ClusterConfig{
					ClusterID:      "test-cluster",
					SnstConfigFile: "config.test.yaml",
					FeatureFlags:   []string{FeatureFlagSnstEnabled, FeatureFlagSnstNccl},
					ScreenTestImage: &ImageConfig{
						Host: "nvcr.io",
						Org:  "nvidia",
						Team: "hpc",
						Name: "screen_test_framework",
						Tag:  "default",
					},
					SnstNcclImage: nil, // Not specified, should use ScreenTestImage
				},
				nodeID:   "test-node-01",
				failFast: false,
			},
			mockSnstTestResults: map[string]*SnstTestResult{
				"single_node_nccl": {
					ResultsReport: report.NewReport(report.Report{Result: "PASS"}),
				},
			},
			expectedHealthy: true,
		},
		{
			name: "error when neither test-specific nor ScreenTestImage is set",
			args: &SnstValidationArgs{
				config: &ClusterConfig{
					ClusterID:       "test-cluster",
					SnstConfigFile:  "config.test.yaml",
					FeatureFlags:    []string{FeatureFlagSnstEnabled, FeatureFlagSnstNccl},
					ScreenTestImage: nil, // Not set
					SnstNcclImage:   nil, // Also not set
				},
				nodeID:   "test-node-01",
				failFast: false,
			},
			expectedHealthy: false, // snstValidationImpl returns (result, nil) with failure set, not (nil, err)
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			// Mock the module functions
			mockModule := &Module{snstPrologScript: "echo synthetic-prolog"}

			// Mock command so prolog (55-imex-check.sh) runs successfully before SNST tests (unmapped = success)
			mockModule.command = commandtest.NewMockCommandExecutor(nil)

			// Mock prepareTestRunnerImpl
			mockModule.prepareTestRunnerImpl = func(ctx workflow.Context, m *Module, args *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
				if tt.prepareTestRunnerErr != nil {
					return nil, tt.prepareTestRunnerErr
				}
				return &prepareTestRunnerResult{}, nil
			}

			// Mock snstTestImpl
			mockModule.snstTestImpl = func(ctx workflow.Context, m *Module, args *SnstTestArgs) (*SnstTestResult, error) {
				if err, exists := tt.mockSnstTestErrors[args.testName]; exists {
					return nil, err
				}
				if result, exists := tt.mockSnstTestResults[args.testName]; exists {
					// Ensure Results.Success is set based on ResultsReport
					if result.Results == nil {
						result.Results = &Results{}
					}
					result.Results.Success = result.ResultsReport == nil || result.ResultsReport.Result == "PASS"
					return result, nil
				}
				return &SnstTestResult{
					Results:       &Results{Success: true},
					ResultsReport: report.NewReport(report.Report{Result: "PASS"}),
				}, nil
			}

			// Execute the workflow
			env.ExecuteWorkflow(func(ctx workflow.Context) (*SnstValidationResult, error) {
				return snstValidationImpl(ctx, mockModule, tt.args)
			})

			// Check results
			var result *SnstValidationResult
			err := env.GetWorkflowResult(&result)

			if tt.expectedError != "" {
				if err == nil {
					t.Errorf("Expected error containing %q, got nil", tt.expectedError)
					return
				}
				if !strings.Contains(err.Error(), tt.expectedError) {
					t.Errorf("Expected error containing %q, got %q", tt.expectedError, err.Error())
				}
				return
			}

			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if result == nil {
				t.Fatal("Expected result, got nil")
			}

			if result.Healthy != tt.expectedHealthy {
				t.Errorf("Expected healthy=%v, got healthy=%v", tt.expectedHealthy, result.Healthy)
				// Debug info
				t.Logf("Result: %+v", result)
				if result.DetailedResults != nil {
					for testName, testResult := range result.DetailedResults {
						t.Logf("Test %s: %+v", testName, testResult)
					}
				}
			}
		})
	}
}

func TestGetSnstImageForTest(t *testing.T) {
	t.Parallel()

	defaultImage := &ImageConfig{
		Host: "nvcr.io",
		Org:  "nvidia",
		Team: "hpc",
		Name: "screen_test_framework",
		Tag:  "default",
	}

	ncclImage := &ImageConfig{
		Host: "nvcr.io",
		Org:  "nvidia",
		Team: "hpc",
		Name: "nccl_optimized",
		Tag:  "v2.0",
	}

	loopbackImage := &ImageConfig{
		Host: "nvcr.io",
		Org:  "nvidia",
		Team: "hpc",
		Name: "nccl_loopback",
		Tag:  "v1.5",
	}

	nemotronImage := &ImageConfig{
		Host: "nvcr.io",
		Org:  "nvidia",
		Team: "hpc",
		Name: "nemotron_test",
		Tag:  "v3.0",
	}

	tests := []struct {
		name          string
		config        *ClusterConfig
		testName      string
		expectedImage *ImageConfig
		expectedError string
	}{
		{
			name: "nccl test uses specific image when set",
			config: &ClusterConfig{
				ScreenTestImage: defaultImage,
				SnstNcclImage:   ncclImage,
			},
			testName:      "single_node_nccl",
			expectedImage: ncclImage,
		},
		{
			name: "nccl test falls back to ScreenTestImage",
			config: &ClusterConfig{
				ScreenTestImage: defaultImage,
				SnstNcclImage:   nil,
			},
			testName:      "single_node_nccl",
			expectedImage: defaultImage,
		},
		{
			name: "nccl_loopback test uses specific image when set",
			config: &ClusterConfig{
				ScreenTestImage:       defaultImage,
				SnstNcclLoopbackImage: loopbackImage,
			},
			testName:      "single_node_nccl_loopback",
			expectedImage: loopbackImage,
		},
		{
			name: "nccl_loopback test falls back to ScreenTestImage",
			config: &ClusterConfig{
				ScreenTestImage:       defaultImage,
				SnstNcclLoopbackImage: nil,
			},
			testName:      "single_node_nccl_loopback",
			expectedImage: defaultImage,
		},
		{
			name: "nemotron test uses specific image when set",
			config: &ClusterConfig{
				ScreenTestImage:   defaultImage,
				SnstNemotronImage: nemotronImage,
			},
			testName:      "single_node_nemotron",
			expectedImage: nemotronImage,
		},
		{
			name: "nemotron test falls back to ScreenTestImage",
			config: &ClusterConfig{
				ScreenTestImage:   defaultImage,
				SnstNemotronImage: nil,
			},
			testName:      "single_node_nemotron",
			expectedImage: defaultImage,
		},
		{
			name: "error when no image configured",
			config: &ClusterConfig{
				ScreenTestImage: nil,
				SnstNcclImage:   nil,
			},
			testName:      "single_node_nccl",
			expectedError: "no image configured for SNST test",
		},
		{
			name: "error for unknown test name",
			config: &ClusterConfig{
				ScreenTestImage: defaultImage,
			},
			testName:      "unknown_test",
			expectedError: "unknown SNST test name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := getSnstImageForTest(tt.config, tt.testName)

			if tt.expectedError != "" {
				if err == nil {
					t.Errorf("Expected error containing %q, got nil", tt.expectedError)
					return
				}
				if !strings.Contains(err.Error(), tt.expectedError) {
					t.Errorf("Expected error containing %q, got %q", tt.expectedError, err.Error())
				}
				return
			}

			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if result != tt.expectedImage {
				t.Errorf("Expected image %+v, got %+v", tt.expectedImage, result)
			}
		})
	}
}

func TestSnstCleanupAndOutcome(t *testing.T) {
	for _, mode := range []string{"success", "nil report", "create failure", "execution failure", "test failure", "cleanup failure"} {
		t.Run(mode, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var trace []string
			cause := errors.New("synthetic failure")
			expected := report.NewReport(report.Report{Result: "PASS"})
			var got *SnstTestResult
			var gotErr error
			var identity TestID
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx, identity = withTestID(ctx, "cleanup")
				directory := "/tmp/wfrun_snst_" + workflow.GetInfo(ctx).WorkflowExecution.RunID
				m := &Module{command: &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					trace = append(trace, "cleanup")
					want := command.ExecuteCommandArgs{NodeID: "node-1", Command: "sudo", Args: []string{"rm", "-rf", directory}}
					if !reflect.DeepEqual(a, want) {
						t.Errorf("cleanup=%+v want=%+v", a, want)
					}
					if mode == "cleanup failure" {
						return nil, cause
					}
					return &command.ExecuteCommandResult{}, nil
				}}}
				m.createDirectoryImpl = func(_ workflow.Context, _ *Module, a *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
					trace = append(trace, "create")
					if a.dirPath != directory || a.nodeID != "node-1" {
						t.Errorf("directory=%+v", a)
					}
					if mode == "create failure" {
						return nil, cause
					}
					return &CreateDirectoryResult{}, nil
				}
				m.wfrunExecImpl = func(_ workflow.Context, _ *Module, a *wfrunExecArgs) (*wfrunExecResult, error) {
					trace = append(trace, "run")
					if !reflect.DeepEqual(a.options.Mounts, []string{directory + ":/wfrun_tmp"}) {
						t.Errorf("mounts=%v", a.options.Mounts)
					}
					if mode == "execution failure" {
						return nil, cause
					}
					if mode == "test failure" {
						return nil, errors.New("TEST_FAILURE (code 1)")
					}
					if mode == "nil report" {
						return &wfrunExecResult{}, nil
					}
					return &wfrunExecResult{resultsReport: expected}, nil
				}
				got, gotErr = snstTest(ctx, m, &SnstTestArgs{nodeID: "node-1", config: &ClusterConfig{}, testName: SnstTestNccl, imageConfig: &ImageConfig{Host: "registry.example.test", Org: "sample", Team: "validation", Name: "screen", Tag: "v1"}})
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			want := []string{"create", "run", "cleanup"}
			if mode == "create failure" {
				want = want[:1]
			}
			if !reflect.DeepEqual(trace, want) {
				t.Errorf("trace=%v want=%v", trace, want)
			}
			switch mode {
			case "create failure", "execution failure":
				if !errors.Is(gotErr, cause) || got != nil {
					t.Fatalf("result=%+v err=%v", got, gotErr)
				}
			case "test failure":
				if gotErr != nil || got == nil || got.Results.Success || got.ResultsReport == nil || got.ResultsReport.Result != "FAIL" {
					t.Fatalf("result=%+v err=%v", got, gotErr)
				}
				raw, err := got.ResultsReport.JSON()
				if err != nil || string(raw) != `{"result":"FAIL","category":"test","message":"Test failed","exit_code":1,"retryable":false,"wfrun":{},"shoreline":{},"temporal":{},"schema":""}` {
					t.Errorf("failure report=%s err=%v", raw, err)
				}
			case "nil report":
				if gotErr != nil || got == nil || got.Results.Success || got.ResultsReport != nil {
					t.Fatalf("result=%+v err=%v", got, gotErr)
				}
			default:
				if gotErr != nil || got == nil || !got.Results.Success || got.ResultsReport != expected {
					t.Fatalf("result=%+v err=%v", got, gotErr)
				}
			}
			if got != nil && got.Results.TestID != identity {
				t.Errorf("identity=%q want=%q", got.Results.TestID, identity)
			}
		})
	}
}
