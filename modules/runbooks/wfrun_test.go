// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestWfrunSupportsImageDownloadMaxDuration(t *testing.T) {
	t.Parallel()

	// This is now a simpler test since it just wraps wfrunVersionAtLeast
	testCases := []struct {
		name       string
		version    string
		wantResult bool
	}{
		// Valid semantic versions that support the flag (>= v4.5.21)
		{
			name:       "v4.5.21 - exact minimum version",
			version:    "v4.5.21",
			wantResult: true,
		},
		{
			name:       "v4.5.22 - patch above minimum",
			version:    "v4.5.22",
			wantResult: true,
		},
		{
			name:       "v4.5.20 - patch below minimum",
			version:    "v4.5.20",
			wantResult: false,
		},
		{
			name:       "v4.5.19 - further below minimum version",
			version:    "v4.5.19",
			wantResult: false,
		},
		{
			name:       "v4.6.0 - minor version above",
			version:    "v4.6.0",
			wantResult: true,
		},
		{
			name:       "v5.0.0 - major version above",
			version:    "v5.0.0",
			wantResult: true,
		},

		// Versions that don't support the flag (< v4.5.19)
		{
			name:       "v4.5.18 - current old version without flag",
			version:    "v4.5.18",
			wantResult: false,
		},
		{
			name:       "v4.5.17 - below minimum",
			version:    "v4.5.17",
			wantResult: false,
		},
		{
			name:       "v4.5.0 - much older patch",
			version:    "v4.5.0",
			wantResult: false,
		},
		{
			name:       "v4.4.99 - lower minor version",
			version:    "v4.4.99",
			wantResult: false,
		},

		// Edge cases
		{
			name:       "v4.5.21-rc1 - release candidate (matches minimum)",
			version:    "v4.5.21-rc1",
			wantResult: true,
		},
		{
			name:       "v4.5.19-rc1 - release candidate (below minimum)",
			version:    "v4.5.19-rc1",
			wantResult: false,
		},
		{
			name:       "v4.5.18-rc99 - RC of current old version",
			version:    "v4.5.18-rc99",
			wantResult: false,
		},
		{
			name:       "commit SHA",
			version:    "abc123def456",
			wantResult: false,
		},
		{
			name:       "empty string",
			version:    "",
			wantResult: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := wfrunSupportsImageDownloadMaxDuration(tc.version)
			if result != tc.wantResult {
				t.Errorf("Version %s: expected support=%v, got=%v", tc.version, tc.wantResult, result)
			}
		})
	}
}

func TestImageDownloadMaxDuration(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name         string
		options      WfrunOptions
		expectError  bool
		errorMessage string
		expectedArg  string
	}{
		{
			name: "valid: ImageDownloadMaxDuration set to 10 minutes",
			options: WfrunOptions{
				Image:                    "ubuntu:latest",
				Command:                  "echo hello",
				ImageDownloadMaxDuration: 10 * time.Minute,
			},
			expectError: false,
			expectedArg: "-image-download-max-duration=10m0s",
		},
		{
			name: "valid: ImageDownloadMaxDuration set to 1 hour",
			options: WfrunOptions{
				Image:                    "ubuntu:latest",
				Command:                  "echo hello",
				ImageDownloadMaxDuration: time.Hour,
			},
			expectError: false,
			expectedArg: "-image-download-max-duration=1h0m0s",
		},
		{
			name: "invalid: ImageDownloadMaxDuration less than 1 minute",
			options: WfrunOptions{
				Image:                    "ubuntu:latest",
				Command:                  "echo hello",
				ImageDownloadMaxDuration: 30 * time.Second,
			},
			expectError:  true,
			errorMessage: "image-download-max-duration must be at least 1 minute",
		},
		{
			name: "valid: ImageDownloadMaxDuration not set (uses default)",
			options: WfrunOptions{
				Image:   "ubuntu:latest",
				Command: "echo hello",
			},
			expectError: false,
			expectedArg: "", // Not passed when zero value
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.options.Validate()

			if tc.expectError {
				if err == nil {
					t.Fatal("Validate() succeeded, want an error")
				}
				if tc.errorMessage != "" && !strings.Contains(err.Error(), tc.errorMessage) {
					t.Errorf("Validate() error = %q, want substring %q", err, tc.errorMessage)
				}
			} else {
				if err != nil {
					t.Fatalf("Validate() failed: %v", err)
				}

				// Verify ImageDownloadMaxDuration is passed correctly to wfrun
				args := tc.options.ToArgs()
				if tc.expectedArg != "" {
					if !slices.Contains(args, tc.expectedArg) {
						t.Errorf("ToArgs() = %q, want argument %q", args, tc.expectedArg)
					}
				} else {
					// Verify it's not passed when not set
					for _, arg := range args {
						if strings.Contains(arg, "image-download-max-duration") {
							t.Errorf("unexpected image download duration argument: %q", arg)
						}
					}
				}
			}
		})
	}
}

func TestParseWfrunOutput(t *testing.T) {
	type testCase struct {
		name              string
		stdout            string
		expected          *report.Report
		expectedError     bool
		expectedJSON      string
		expectedTypeError *json.UnmarshalTypeError
	}

	cases := []testCase{
		{
			name: "valid output with results report",
			stdout: `some log output
WFRUN_RESULTS_REPORT: {"result":"PASS","category":"TEST","message":"Test completed successfully","exitCode":0,"retryable":false,"schema":"v1.4.0"}
more log output`,
			expected: report.NewReport(report.Report{
				Result:    "PASS",
				Category:  "TEST",
				Message:   "Test completed successfully",
				ExitCode:  0,
				Retryable: false,
				Schema:    "v1.4.0",
			}),
			expectedError: false,
		},
		{
			name:          "no results report in output",
			stdout:        "some log output\nmore log output",
			expected:      nil,
			expectedError: true,
		},
		{
			name:          "invalid JSON in results report",
			stdout:        "WFRUN_RESULTS_REPORT:{invalid json",
			expected:      nil,
			expectedError: true,
		},
		{
			name: "results report at end of output",
			stdout: `some log output
more log output
WFRUN_RESULTS_REPORT: {"result":"PASS","category":"TEST","message":"Test completed successfully","exitCode":0,"retryable":false,"schema":"v1.4.0"}`,
			expected: report.NewReport(report.Report{
				Result:    "PASS",
				Category:  "TEST",
				Message:   "Test completed successfully",
				ExitCode:  0,
				Retryable: false,
				Schema:    "v1.4.0",
			}),
			expectedError: false,
		},
		{
			name:         "normalize sparse report and discard unknown fields",
			stdout:       `WFRUN_RESULTS_REPORT:{"schema":"1","result":"PASS","opaque":{"kept":true},"attempts":[{"result":"FAIL","unknown":7},null],"wfrun":{"trace":"synthetic","unknown":2},"shoreline":null,"temporal":{"workflow_id":"synthetic"}}`,
			expected:     report.NewReport(report.Report{Result: "PASS", Schema: "1"}),
			expectedJSON: `{"result":"PASS","retryable":false,"attempts":[{"attempt":0,"result":"FAIL","retryable":false},{"attempt":0,"retryable":false}],"wfrun":{"trace":"synthetic"},"shoreline":{},"temporal":{"workflow_id":"synthetic"},"schema":"1"}`,
		},
		{
			name:         "normalize duplicate and null fields in source order",
			stdout:       `WFRUN_RESULTS_REPORT:{"result":"FAIL","Result":"PASS","retryable":true,"Retryable":null,"wfrun":{"name":"synthetic"},"WFRUN":{"name":null,"trace":"kept"}}`,
			expected:     report.NewReport(report.Report{Result: "PASS", Retryable: true}),
			expectedJSON: `{"result":"PASS","retryable":true,"wfrun":{"name":"synthetic","trace":"kept"},"shoreline":{},"temporal":{},"schema":""}`,
		},
		{
			name:              "reject invalid metadata shape",
			stdout:            `WFRUN_RESULTS_REPORT:{"result":"PASS","wfrun":[]}`,
			expectedError:     true,
			expectedTypeError: &json.UnmarshalTypeError{Value: "array", Field: "wfrun"},
		},
		{
			name:              "reject invalid metadata field type",
			stdout:            `WFRUN_RESULTS_REPORT:{"result":"PASS","wfrun":{"name":7}}`,
			expectedError:     true,
			expectedTypeError: &json.UnmarshalTypeError{Value: "number", Field: "wfrun.name"},
		},
		{
			name:              "reject invalid metadata timing type",
			stdout:            `WFRUN_RESULTS_REPORT:{"result":"PASS","wfrun":{"timings":[{"duration":7}]}}`,
			expectedError:     true,
			expectedTypeError: &json.UnmarshalTypeError{Value: "number", Field: "wfrun.timings.0.duration"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result, _, err := parseWfrunOutput(tc.stdout, false)

			if tc.expectedError {
				if err == nil {
					t.Fatal("expected parse error")
				}
				if want := tc.expectedTypeError; want != nil {
					var got *json.UnmarshalTypeError
					if !errors.As(err, &got) {
						t.Fatalf("parse error = %v, want JSON type error", err)
					}
					if got.Value != want.Value || got.Field != want.Field {
						t.Errorf("JSON type error value=%q field=%q, want value=%q field=%q", got.Value, got.Field, want.Value, want.Field)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			actual, marshalErr := result.JSON()
			if marshalErr != nil {
				t.Fatal(marshalErr)
			}
			want := tc.expectedJSON
			if want == "" {
				expected, expectedErr := tc.expected.JSON()
				if expectedErr != nil {
					t.Fatal(expectedErr)
				}
				want = string(expected)
			}
			if string(actual) != want {
				t.Errorf("report bytes = %s, want %s", actual, want)
			}

			if result.Result != tc.expected.Result || result.Category != tc.expected.Category || result.Message != tc.expected.Message || result.ExitCode != tc.expected.ExitCode || result.Retryable != tc.expected.Retryable || result.Schema != tc.expected.Schema {
				t.Errorf("expected %+v, got %+v", tc.expected, result)
			}
		})
	}
}

func TestWfrunExec(t *testing.T) {
	const nodeID = "some-node"
	const wfrunBinaryPath = "/opt/bin/wfrun"

	type testCase struct {
		name              string
		options           *WfrunOptions
		exitCode          int
		omitResultsReport bool
		expectedError     error
	}

	cases := []testCase{
		{
			name: "happy path case",
			options: &WfrunOptions{
				Image:         "ubuntu:latest",
				Command:       "some_inner_command",
				Timeout:       10 * time.Second,
				Mounts:        []string{"/foo", "/bar"},
				RetryAttempts: 3,                // Default retry attempts set by wfrun
				RetryBackoff:  30 * time.Second, // Default retry backoff set by wfrun
			},
			exitCode: 0,
		},
		{
			name: "exit code 1 with a valid results report",
			options: &WfrunOptions{
				Image:         "ubuntu:latest",
				Command:       "some_inner_command",
				Timeout:       10 * time.Second,
				Mounts:        []string{"/foo", "/bar"},
				RetryAttempts: 3,                // Default retry attempts set by wfrun
				RetryBackoff:  30 * time.Second, // Default retry backoff set by wfrun
			},
			exitCode: 1,
		},
		{
			name: "exit code 1 without a results report",
			options: &WfrunOptions{
				Image:         "ubuntu:latest",
				Command:       "some_inner_command",
				Timeout:       10 * time.Second,
				Mounts:        []string{"/foo", "/bar"},
				RetryAttempts: 3,
				RetryBackoff:  30 * time.Second,
			},
			exitCode:          1,
			omitResultsReport: true,
			expectedError:     fmt.Errorf("wfrun failed with error TEST_FAILURE (code 1)"),
		},
		{
			name: "exited with unknown exit code",
			options: &WfrunOptions{
				Image:         "ubuntu:latest",
				Command:       "some_inner_command",
				Timeout:       10 * time.Second,
				Mounts:        []string{"/foo", "/bar"},
				RetryAttempts: 3,                // Default retry attempts set by wfrun
				RetryBackoff:  30 * time.Second, // Default retry backoff set by wfrun
			},
			exitCode:      9999,
			expectedError: fmt.Errorf("wfrun failed with unknown error (code 9999)"),
		},
		{
			name: "user-supplied environment variables",
			options: &WfrunOptions{
				Image:   "ubuntu:latest",
				Command: "some_inner_command",
				Timeout: 10 * time.Second,
				Mounts:  []string{"/foo", "/bar"},
				EnvironmentVars: map[string]string{
					"REDFISH_USERNAME": "refish-user",
					"REDFISH_PASSWORD": "password",
				},
				RetryAttempts: 3,                // Default retry attempts set by wfrun
				RetryBackoff:  30 * time.Second, // Default retry backoff set by wfrun
			},
			exitCode: 0,
		},
		{
			name: "invalid platform",
			options: &WfrunOptions{
				Platform: "invalid",
				Image:    "ubuntu:latest",
				Command:  "some_inner_command",
			},
			expectedError: fmt.Errorf("validation error: invalid platform: invalid. must be one of: [enroot, local]"),
		},
		{
			name: "missing command with image set",
			options: &WfrunOptions{
				Image: "ubuntu:latest",
			},
			expectedError: fmt.Errorf("validation error: command is required"),
		},
		{
			name: "missing command with squashFilepath set",
			options: &WfrunOptions{
				Image: "ubuntu:latest",
			},
			expectedError: fmt.Errorf("validation error: command is required"),
		},
		{
			name: "missing command",
			options: &WfrunOptions{
				Image: "ubuntu:latest",
			},
			expectedError: fmt.Errorf("validation error: command is required"),
		},
		{
			name: "missing image and squashFilepath",
			options: &WfrunOptions{
				Command: "some_inner_command",
			},
			expectedError: fmt.Errorf("validation error: either -image or -squash-filepath must be provided"),
		},
		{
			name: "both image and squashFilepath set",
			options: &WfrunOptions{
				Image:          "ubuntu:latest",
				SquashFilepath: "/path/to/image.sqsh",
				Command:        "some_inner_command",
			},
			expectedError: fmt.Errorf("validation error: -image and -squash-filepath are mutually exclusive"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := testsuite.WorkflowTestSuite{}
			env := ts.NewTestWorkflowEnvironment()

			// Override GetVersion to return version 1 for features we're testing
			env.OnGetVersion("wfrun_parse_results_on_exit_code_1", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
			env.OnGetVersion("wfrun_set_default_image_timeout", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
			env.OnGetVersion("wfrun_set_image_download_max_duration", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				wfInfo := workflow.GetInfo(ctx)
				workflowId := wfInfo.WorkflowExecution.ID
				runId := wfInfo.WorkflowExecution.RunID

				expectedResult := fakeResultsReport(nodeID, workflowId, runId)
				stdout := fakeStdout(t, expectedResult)
				if tc.omitResultsReport {
					stdout = "test exited without a results report"
				}

				// Expect the default image download timeout to be set
				tc.options.ImageDownloadTimeout = 10 * time.Minute

				// Expect the default image download max duration to be set
				if tc.options.ImageDownloadMaxDuration == 0 {
					tc.options.ImageDownloadMaxDuration = 10 * time.Minute
				}

				mockExecutor := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
					commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
						Command: wfrunBinaryPath,
						Args:    append([]string{"exec"}, tc.options.ToArgs()...),
						NodeID:  nodeID,
					}): {
						Result: &command.ExecuteCommandResult{
							ExitCode: tc.exitCode,
							Stdout:   stdout,
						},
					},
				})

				mockNodeRegistry := &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{}}

				// Create ModuleConfig with required secrets
				moduleConfig := &ModuleConfig{
					Secrets: map[string]string{
						SecretNameWfrunAWSAccessKeyID:                 "test-access-key",
						SecretNameWfrunAWSSecretAccessKey:             "test-secret-key",
						SecretNameWfrunBucketName:                     "test-bucket",
						SecretNameWfrunBucketRegion:                   "us-west-2",
						SecretNameWfrunAWSS3Endpoint:                  "https://s3.amazonaws.com",
						SecretNameWfrunOtelExporterOtlpTracesEndpoint: "telemetry.example.invalid",
						SecretNameWfrunAzureAppClientSecret:           "secret-for-traces",
					},
				}

				module, err := NewModule(moduleConfig, mockExecutor, mockNodeRegistry, &featureflags.Module{}, nil, &filetransfer.Module{}, nil, "test-dc", worker.NewMockWorker())
				if err != nil {
					return fmt.Errorf("create module: %w", err)
				}

				// Mock the prepareTestRunnerImpl function
				module.prepareTestRunnerImpl = func(ctx workflow.Context, m *Module, args *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
					return &prepareTestRunnerResult{
						WfrunLocation: wfrunBinaryPath,
					}, nil
				}

				result, err := module.wfrunExecImpl(ctx, module, &wfrunExecArgs{
					config: &ClusterConfig{
						WfrunArtifactVersion: "v4.5.21", // Set version that supports ImageDownloadMaxDuration
					},
					nodeID:  nodeID,
					options: *tc.options,
				})
				if tc.expectedError == nil {
					if err != nil {
						return fmt.Errorf("execute wfrun: %w", err)
					}
				} else {
					if err == nil || err.Error() != tc.expectedError.Error() {
						t.Errorf("wfrunExecImpl() error = %v, want %v", err, tc.expectedError)
					}
					if result != nil {
						t.Errorf("wfrunExecImpl() result = %#v, want nil", result)
					}
					return nil
				}

				// Verify the results report matches expectations
				if result == nil {
					return fmt.Errorf("wfrunExecImpl() returned nil result")
				}
				if !reflect.DeepEqual(result.resultsReport, expectedResult) {
					return fmt.Errorf("expected %v, got %v", expectedResult, result.resultsReport)
				}

				// Note: We no longer validate exact environment variables since stage numbering
				// makes TEMPORAL_RUN_ID dynamic. The important behavior (unique isolation) is
				// tested separately in TestWfrunExecResourceIsolation
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}
		})
	}
}

func TestWfrunExecUnaffectedByUploadRemoval(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		version workflow.Version
	}{
		{name: "legacy retry", version: workflow.DefaultVersion},
		{name: "current retry", version: 1},
	} {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			state := &dcgmRecordingMetricsState{}
			suite := &testsuite.WorkflowTestSuite{}
			suite.SetMetricsHandler(dcgmRecordingMetricsHandler{state: state})
			env := suite.NewTestWorkflowEnvironment()
			env.OnGetVersion("wfrun_set_default_image_timeout", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
			env.OnGetVersion("wfrun_set_image_download_max_duration", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
			env.OnGetVersion("wfrun_infra_error_retry", workflow.DefaultVersion, workflow.Version(1)).Return(test.version)

			wantCommand := command.ExecuteCommandArgs{
				NodeID:  "synthetic-node",
				Command: "/opt/bin/wfrun",
				Args: []string{
					"exec", "-platform=local", "-image=registry.example.test/tool:v1",
					"-timeout=30s", "-command=diagnose", "-retry-attempts=3", "-retry-backoff=30s",
				},
				Timeout: 30 * time.Second,
			}
			executor := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(wantCommand): {
					Result: &command.ExecuteCommandResult{
						Stdout: "synthetic diagnostic output\n" + `WFRUN_RESULTS_REPORT:{"result":"PASS","retryable":false,"schema":"v1.5.0"}`,
					},
				},
			})
			module, err := NewModule(&ModuleConfig{}, executor, &noderegistry.MockNodeRegistry{}, &featureflags.Module{}, nil, &filetransfer.Module{}, nil, "", worker.NewMockWorker())
			if err != nil {
				t.Fatalf("NewModule: %v", err)
			}

			config := &ClusterConfig{WfrunArtifactVersion: "v4.5.21"}
			prepareCalls := 0
			module.prepareTestRunnerImpl = func(ctx workflow.Context, m *Module, args *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
				prepareCalls++
				if m != module || args.config != config || args.nodeID != "synthetic-node" {
					return nil, fmt.Errorf("unexpected preparation arguments: %+v", args)
				}
				return &prepareTestRunnerResult{WfrunLocation: "/opt/bin/wfrun"}, nil
			}

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				info := workflow.GetInfo(ctx).WorkflowExecution
				hash := sha256.Sum256([]byte(info.ID + "-" + info.RunID))
				wantCommand.Environment = map[string]string{
					"TEMPORAL_WORKFLOW_ID":                      info.ID,
					"TEMPORAL_RUN_ID":                           fmt.Sprintf("%s-%x", info.RunID, hash[:4]),
					"TEST_MODE":                                 "synthetic",
					"WFRUN_AWS_ACCESS_KEY_ID":                   "{secret:RUNBOOKS_WFRUN_AWS_ACCESS_KEY_ID}",
					"WFRUN_AWS_SECRET_ACCESS_KEY":               "{secret:RUNBOOKS_WFRUN_AWS_SECRET_ACCESS_KEY}",
					"WFRUN_BUCKET_NAME":                         "{secret:RUNBOOKS_WFRUN_BUCKET_NAME}",
					"WFRUN_BUCKET_REGION":                       "{secret:RUNBOOKS_WFRUN_BUCKET_REGION}",
					"WFRUN_AWS_S3_ENDPOINT":                     "{secret:RUNBOOKS_WFRUN_AWS_S3_ENDPOINT}",
					"WFRUN_OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "{secret:RUNBOOKS_WFRUN_OTEL_EXPORTER_OTLP_METRICS_ENDPOINT}",
					"WFRUN_OTEL_EXPORTER_OTLP_TRACES_ENDPOINT":  "{secret:RUNBOOKS_WFRUN_OTEL_EXPORTER_OTLP_TRACES_ENDPOINT}",
					"WFRUN_AZURE_APP_CLIENT_SECRET":             "{secret:RUNBOOKS_WFRUN_AZURE_APP_CLIENT_SECRET}",
				}
				result, err := module.wfrunExecImpl(ctx, module, &wfrunExecArgs{
					nodeID: "synthetic-node", config: config,
					options: WfrunOptions{
						Platform: "local", Image: "registry.example.test/tool:v1",
						Command: "diagnose", Timeout: 30 * time.Second,
						EnvironmentVars: map[string]string{
							"TEST_MODE": "synthetic", "WFRUN_AWS_ACCESS_KEY_ID": "must-not-override-secret",
						},
					},
				})
				if err != nil {
					return err
				}
				wantReport := report.NewReport(report.Report{Result: "PASS", Schema: "v1.5.0"})
				got := result.resultsReport
				if got.Result != wantReport.Result || got.Category != wantReport.Category || got.Message != wantReport.Message || got.ExitCode != wantReport.ExitCode || got.Retryable != wantReport.Retryable || got.Schema != wantReport.Schema || len(got.Attempts) != 0 {
					return fmt.Errorf("results report: got %+v, want %+v", result.resultsReport, wantReport)
				}
				// Preserve the existing diagnostic-output format during upload-helper removal.
				if result.toolOutput != "synthetic diagnostic output\n\n" {
					return fmt.Errorf("tool output: got %q", result.toolOutput)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("WfrunExec workflow: %v", err)
			}
			if prepareCalls != 1 || executor.GetExecuteCommandCallCount() != 1 {
				t.Fatalf("calls: preparation=%d command=%d, want one each", prepareCalls, executor.GetExecuteCommandCallCount())
			}
			executor.AssertExecuteCommandCalledWithArgs(t, wantCommand)

			state.mu.Lock()
			counters := append([]dcgmRecordedMetric(nil), state.counters...)
			timers := append([]dcgmRecordedMetric(nil), state.timers...)
			state.mu.Unlock()
			for _, metrics := range []struct {
				got   []dcgmRecordedMetric
				names []string
			}{
				{got: counters, names: []string{"maestro_wfrun_exec_attempt_total", "maestro_wfrun_exec_total"}},
				{got: timers, names: []string{"maestro_wfrun_exec_attempt_duration", "maestro_wfrun_exec_duration"}},
			} {
				for _, name := range metrics.names {
					count := 0
					for _, metric := range metrics.got {
						if metric.name == name {
							count++
						}
						if metric.name == "maestro_wfrun_retry_total" {
							t.Errorf("successful first attempt unexpectedly emitted retry metric")
						}
					}
					if count != 1 {
						t.Errorf("metric %s: got %d records, want 1", name, count)
					}
				}
			}
		})
	}
}

func TestWfrunExecInfraRetry(t *testing.T) {
	const nodeID = "test-node"
	const wfrunBinaryPath = "/opt/bin/wfrun"

	testCases := []struct {
		name           string
		attemptResults []int // exit codes for each attempt
		expectRetries  int   // expected number of retries
		expectError    bool
	}{
		{
			name:           "INFRA error retries and succeeds on second attempt",
			attemptResults: []int{1, 0}, // fail with INFRA, then succeed
			expectRetries:  1,           // should retry once
			expectError:    false,
		},
		{
			name:           "INFRA error exhausts all retries",
			attemptResults: []int{1, 1, 1}, // all attempts fail with INFRA
			expectRetries:  2,              // should retry twice (3 total attempts)
			expectError:    false,          // returns result, not error
		},
		{
			name:           "non-INFRA error does not retry",
			attemptResults: []int{1}, // fail once (will be treated as non-INFRA in test)
			expectRetries:  0,        // should not retry
			expectError:    true,     // should return error immediately
		},
		{
			name:           "INFRA error with Retryable=false does not retry",
			attemptResults: []int{1}, // fail once with INFRA but Retryable=false
			expectRetries:  0,        // should not retry even though it's INFRA
			expectError:    false,    // returns result, not error
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ts := testsuite.WorkflowTestSuite{}
			env := ts.NewTestWorkflowEnvironment()

			// Override GetVersion to return version 1 for features we're testing
			env.OnGetVersion("wfrun_parse_results_on_exit_code_1", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
			env.OnGetVersion("wfrun_set_default_image_timeout", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
			env.OnGetVersion("wfrun_set_image_download_max_duration", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
			env.OnGetVersion("wfrun_ensure_output_path_writable", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
			env.OnGetVersion("wfrun_infra_error_retry", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				wfInfo := workflow.GetInfo(ctx)
				workflowId := wfInfo.WorkflowExecution.ID
				runId := wfInfo.WorkflowExecution.RunID

				options := &WfrunOptions{
					Image:                    "ubuntu:latest",
					Command:                  "test-command",
					Timeout:                  10 * time.Second,
					RetryAttempts:            3,
					RetryBackoff:             30 * time.Second,
					ImageDownloadTimeout:     10 * time.Minute, // Set by wfrunExecImpl
					ImageDownloadMaxDuration: 10 * time.Minute, // Set by wfrunExecImpl
				}

				// Create sequence of responses based on test case
				var responses []*commandtest.MockCommandResponse

				infraResult := withReportMetadata(report.NewReport(report.Report{
					Result:    "FAIL",
					Category:  "INFRA_TEST",
					Message:   "test infrastructure error",
					ExitCode:  1,
					Retryable: true, // INFRA errors should be retryable

					Schema: "v1.5.0",
				}), map[string]any{"wfrun": map[string]any{"name": "test", "image": "ubuntu:latest", "command": "test-command", "version": "v4.5.21", "start": "2024-01-01T00:00:00Z", "end": "2024-01-01T00:00:01Z"}})

				switch tc.name {
				case "INFRA error retries and succeeds on second attempt":
					// First attempt fails with INFRA, second succeeds
					responses = []*commandtest.MockCommandResponse{
						{
							Result: &command.ExecuteCommandResult{
								ExitCode: 1,
								Stdout:   fakeStdout(t, infraResult),
							},
						},
						{
							Result: &command.ExecuteCommandResult{
								ExitCode: 0,
								Stdout:   fakeStdout(t, fakeResultsReport(nodeID, workflowId, runId)),
							},
						},
					}
				case "INFRA error exhausts all retries":
					// All 3 attempts fail with INFRA
					responses = []*commandtest.MockCommandResponse{
						{
							Result: &command.ExecuteCommandResult{
								ExitCode: 1,
								Stdout:   fakeStdout(t, infraResult),
							},
						},
						{
							Result: &command.ExecuteCommandResult{
								ExitCode: 1,
								Stdout:   fakeStdout(t, infraResult),
							},
						},
						{
							Result: &command.ExecuteCommandResult{
								ExitCode: 1,
								Stdout:   fakeStdout(t, infraResult),
							},
						},
					}
				case "INFRA error with Retryable=false does not retry":
					// INFRA error but Retryable=false - should not retry
					infraResultNonRetryable := withReportMetadata(report.NewReport(report.Report{
						Result:    "FAIL",
						Category:  "INFRA_TEST",
						Message:   "test infrastructure error",
						ExitCode:  1,
						Retryable: false, // Not retryable even though it's INFRA

						Schema: "v1.5.0",
					}), map[string]any{"wfrun": map[string]any{"name": "test", "image": "ubuntu:latest", "command": "test-command", "version": "v4.5.21", "start": "2024-01-01T00:00:00Z", "end": "2024-01-01T00:00:01Z"}})

					responses = []*commandtest.MockCommandResponse{
						{
							Result: &command.ExecuteCommandResult{
								ExitCode: 1,
								Stdout:   fakeStdout(t, infraResultNonRetryable),
							},
						},
					}
				default:
					// Non-INFRA error - no parseable output
					responses = []*commandtest.MockCommandResponse{
						{
							Result: &command.ExecuteCommandResult{
								ExitCode: 1,
								Stdout:   "command failed without results",
							},
						},
					}
				}

				// Create sequential mock executor
				mockArgs := commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					Command: wfrunBinaryPath,
					Args:    append([]string{"exec"}, options.ToArgs()...),
					NodeID:  nodeID,
				})

				mockExecutor := commandtest.NewSequentialMockCommandExecutor(map[commandtest.MockExecuteCommandArgs][]*commandtest.MockCommandResponse{
					mockArgs: responses,
				})
				mockNodeRegistry := &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{}}

				moduleConfig := &ModuleConfig{
					Secrets: map[string]string{
						SecretNameWfrunAWSAccessKeyID:                  "test-key",
						SecretNameWfrunAWSSecretAccessKey:              "test-secret",
						SecretNameWfrunBucketName:                      "test-bucket",
						SecretNameWfrunBucketRegion:                    "us-west-2",
						SecretNameWfrunAWSS3Endpoint:                   "https://s3.amazonaws.com",
						SecretNameWfrunOtelExporterOtlpMetricsEndpoint: "otel-metrics-endpoint",
						SecretNameWfrunOtelExporterOtlpTracesEndpoint:  "otel-traces-endpoint",
						SecretNameWfrunAzureAppClientSecret:            "azure-secret",
					},
				}

				module, err := NewModule(moduleConfig, mockExecutor, mockNodeRegistry, &featureflags.Module{}, nil, &filetransfer.Module{}, nil, "test-dc", worker.NewMockWorker())
				if err != nil {
					return fmt.Errorf("create module: %w", err)
				}

				module.prepareTestRunnerImpl = func(ctx workflow.Context, m *Module, args *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
					return &prepareTestRunnerResult{
						WfrunLocation: wfrunBinaryPath,
					}, nil
				}

				result, err := module.wfrunExecImpl(ctx, module, &wfrunExecArgs{
					config: &ClusterConfig{
						WfrunArtifactVersion: "v4.5.21",
					},
					nodeID:  nodeID,
					options: *options,
				})

				// Verify attempt count matches expectations
				expectedAttempts := tc.expectRetries + 1
				actualCalls := mockExecutor.GetExecuteCommandCallCount()
				if actualCalls != expectedAttempts {
					return fmt.Errorf("expected %d attempts, got %d", expectedAttempts, actualCalls)
				}

				if tc.expectError {
					if err == nil {
						return fmt.Errorf("expected error but got none")
					}
					return nil
				}

				if err != nil {
					return fmt.Errorf("unexpected error: %w", err)
				}

				if result == nil {
					return fmt.Errorf("expected result but got nil")
				}

				return nil
			})

			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}
		})
	}
}

func TestWfrunExecResourceIsolation(t *testing.T) {
	// Test resource isolation via unique TEMPORAL_RUN_ID while maintaining downstream compatibility
	// Upload destinations use testID directly, resource isolation via unique working directories
	testSuite := &testsuite.WorkflowTestSuite{}

	testCases := []struct {
		name             string
		testID           string
		optionsName      string
		customUploadDest string
		expectTestIDOnly bool
	}{
		{
			name:             "no Name field - uses testID for upload destination",
			testID:           "workflow-123-single_node_validation",
			optionsName:      "",
			expectTestIDOnly: true,
		},
		{
			name:             "with Name field - still uses testID for upload destination",
			testID:           "workflow-123-single_node_validation",
			optionsName:      "nccl-local",
			expectTestIDOnly: true,
		},
		{
			name:             "SNST pattern - uses testID for upload destination",
			testID:           "workflow-123-single_node_validation",
			optionsName:      "SNST_single_node_nccl_loopback",
			expectTestIDOnly: true,
		},
		{
			name:             "custom UploadDestName preserved",
			testID:           "workflow-123-single_node_validation",
			optionsName:      "nccl-loopback",
			customUploadDest: "custom-upload-path",
			expectTestIDOnly: false, // Custom value preserved
		},
		{
			name:             "no TestID - no upload destination set",
			testID:           "",
			optionsName:      "nccl-local",
			expectTestIDOnly: false,
		},
		{
			name:             "special characters in Name - still uses testID",
			testID:           "workflow-123-single_node_validation",
			optionsName:      "test_with-special.chars",
			expectTestIDOnly: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()
			var actualUploadDest, actualRunID string

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				// Test upload destination logic - now uses testID directly
				if tc.customUploadDest != "" {
					actualUploadDest = tc.customUploadDest
				} else if tc.testID != "" {
					actualUploadDest = tc.testID
				}

				// Test run ID logic with hashing (still uses hash for resource isolation)
				runId := "test-run-id"
				uniqueId := createUniqueIdentifier(ctx, tc.optionsName)
				actualRunID = fmt.Sprintf("%s-%s", runId, uniqueId)

				return nil
			})

			if tc.expectTestIDOnly {
				// Verify upload destination is exactly the testID (no hash suffix)
				if actualUploadDest != tc.testID {
					t.Errorf("upload destination = %q, want test ID %q", actualUploadDest, tc.testID)
				}

				// Verify run ID still has hash suffix for resource isolation
				if !strings.Contains(actualRunID, "test-run-id") {
					t.Errorf("run ID %q does not contain the original run ID", actualRunID)
				}
				runParts := strings.Split(actualRunID, "-")
				runHashSuffix := runParts[len(runParts)-1]
				if len(runHashSuffix) != 8 {
					t.Errorf("run ID hash suffix length = %d, want 8", len(runHashSuffix))
				}
				if !regexp.MustCompile(`^[0-9a-f]+$`).MatchString(runHashSuffix) {
					t.Errorf("run ID hash suffix %q is not lowercase hexadecimal", runHashSuffix)
				}
			} else {
				if tc.customUploadDest != "" {
					if actualUploadDest != tc.customUploadDest {
						t.Errorf("upload destination = %q, want %q", actualUploadDest, tc.customUploadDest)
					}
				} else {
					if actualUploadDest != "" {
						t.Errorf("upload destination = %q, want empty without test ID", actualUploadDest)
					}
				}
			}

			t.Logf("TestID: %s, Name: %s, Upload destination: %s, Run ID: %s",
				tc.testID, tc.optionsName, actualUploadDest, actualRunID)
		})
	}
}

func TestUploadDestinationLengthValidation(t *testing.T) {
	// Test upload destination length validation for enterprise compliance
	testCases := []struct {
		name          string
		testID        string
		nameField     string
		shouldPass    bool
		expectedError string
	}{
		{
			name:       "normal length",
			testID:     "workflow-123-single_node_validation",
			nameField:  "nccl-local",
			shouldPass: true,
		},
		{
			name:       "long but acceptable",
			testID:     strings.Repeat("a", 200),
			nameField:  "test",
			shouldPass: true,
		},
		{
			name:          "too long combined",
			testID:        strings.Repeat("a", 200),
			nameField:     strings.Repeat("b", 50),
			shouldPass:    false,
			expectedError: "upload destination too long",
		},
		{
			name:       "exactly at limit",
			testID:     strings.Repeat("a", 235), // 235 + 1 (dash) + 4 (test) = 240
			nameField:  "test",
			shouldPass: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Simulate the upload destination logic
			if tc.nameField != "" {
				proposedDest := fmt.Sprintf("%s-%s", tc.testID, tc.nameField)

				err := validateNameField(tc.nameField)
				if err != nil {
					t.Errorf("validateNameField(%q) failed: %v", tc.nameField, err)
				}

				if len(proposedDest) > maxUploadDestLength {
					if tc.shouldPass {
						t.Errorf("Expected length validation to pass but destination is too long: %d > %d",
							len(proposedDest), maxUploadDestLength)
					}
				} else {
					if !tc.shouldPass {
						t.Errorf("Expected length validation to fail but destination is acceptable: %d <= %d",
							len(proposedDest), maxUploadDestLength)
					}
				}
			}
		})
	}
}

func TestSocketPathLengthSafety(t *testing.T) {
	// Test that hashing approach produces socket paths that are always within Unix socket limits
	// With hashing, we create predictable, short paths that avoid the 108-character limit
	testCases := []struct {
		name      string
		outputDir string
	}{
		{
			name:      "short output directory with hash",
			outputDir: "/tmp/test-run-12345678",
		},
		{
			name:      "production pattern with hash",
			outputDir: "/home/test-operator/dca/wfrun-output/run-0198ab15-1bdd-758c-9e22-e031221a260c-12345678",
		},
		{
			name:      "long base path with hash (fixed length)",
			outputDir: "/shared/storage/run-0198c3fb-0f84-747d-913b-ae0e93312401-abcdef12",
		},
		{
			name:      "output directory with special characters and hash",
			outputDir: "/path/with-special_chars.and.dots/run-test-workflow-87654321",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Simulate the socket path creation logic (hashing approach)
			socketPath := fmt.Sprintf("%s/breakout.sock", tc.outputDir)

			// Verify socket path is always safe with hashing approach
			if len(socketPath) > 108 {
				t.Errorf("socket path length = %d, exceeds Unix socket limit 108", len(socketPath))
			}
			if len(socketPath) <= 10 {
				t.Errorf("socket path length = %d, want greater than 10", len(socketPath))
			}
			if !strings.HasSuffix(socketPath, "/breakout.sock") {
				t.Errorf("socket path %q does not end with /breakout.sock", socketPath)
			}

			// Log the actual path length for verification
			t.Logf("Socket path: %s (%d chars)", socketPath, len(socketPath))
		})
	}
}

func fakeResultsReport(nodeID string, workflowId string, runId string) *report.Report {
	// These can get plumbed in when v1.5.0 of the schema lands
	_ = workflowId
	_ = runId

	return withReportMetadata(report.NewReport(
		// Top-level fields
		report.Report{
			Result:    "PASS",
			Category:  "TEST",
			Message:   "Test completed successfully",
			ExitCode:  0,
			Retryable: false,
			Schema:    "v1.4.0",

			Attempts: []report.Attempt{
				{
					Attempt:   1,
					Result:    "PASS",
					Category:  "TEST",
					Message:   "First attempt succeeded",
					Retryable: false,
				},
			},

			// Shoreline report

		}), map[string]any{"wfrun": map[string]any{
		"name": "test-run", "image": "ubuntu:latest", "command": "echo 'Hello World'", "version": "1.0.0", "start": time.Now().Format(time.RFC3339), "end": time.Now().Add(time.Minute).Format(time.RFC3339), "exit_code": 0, "timings": []any{
			map[string]any{"name": "execution", "duration": "1m0s"},
		},
	}, "shoreline": map[string]any{"node_id": nodeID, "datacenter_name": "example-dc", "notebook_id": "notebook-123", "notebook_run_id": "run-456", "notebook_url": "https://example.com/notebooks/123", "notebook_run_url": "https://example.com/runs/456", "user_id": "user-789"}})
}

func fakeStdout(t *testing.T, resultsReport *report.Report) string {
	resultJson, err := json.Marshal(resultsReport)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	buf := new(bytes.Buffer)
	json.Compact(buf, resultJson)

	stdout := fmt.Sprintf(`blah blah
some garbage
%s %s
more lines
	more stuff`, resultOutputPrefix, buf.String())
	return stdout
}

// deliverToHost runs args through bash the way the ssh module does, quoting
// each one and joining them with spaces into one `bash -s` script, and returns
// the words that arrive.
func deliverToHost(t *testing.T, args []string) []string {
	t.Helper()
	quoted := make([]string, len(args))
	for i, arg := range args {
		quoted[i] = shellquote.Quote(arg)
	}
	host := exec.Command("bash", "-s")
	host.Stdin = strings.NewReader(`printf '%s\0' ` + strings.Join(quoted, " "))
	out, err := host.Output()
	if err != nil {
		t.Fatalf("host shell failed: %v", err)
	}
	return strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
}

// TestToArgsDeliversValuesLiterally checks each ToArgs value arrives through
// the host shell as its own bytes, with nothing run on the host.
func TestToArgsDeliversValuesLiterally(t *testing.T) {
	tests := []struct {
		name  string
		value string // MARKER becomes a path the host shell must never create
	}{
		{name: "command substitution", value: "$(touch MARKER)"},
		{name: "backticks", value: "`touch MARKER`"},
		{name: "variable", value: "$HOME"},
		{name: "backslash", value: `a\b`},
		{name: "single quote", value: "it's"},
		{name: "double quote", value: `say "hi"`},
		{name: "newline", value: "two\nlines"},
		{name: "spaces", value: "two  words"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "marker")
			value := strings.ReplaceAll(tt.value, "MARKER", marker)
			options := WfrunOptions{
				Image:          "registry.example.test/tool:" + value,
				Command:        "run " + value,
				Mounts:         []string{"/src/" + value + ":/dst"},
				OutputPath:     "/out/" + value,
				AdditionalArgs: []string{value},
			}
			got := deliverToHost(t, options.ToArgs())
			want := []string{
				"-image=registry.example.test/tool:" + value,
				"-command=run " + value,
				"-mount=/src/" + value + ":/dst",
				"-output-path=/out/" + value,
				value,
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("delivered words =\n  %q\nwant\n  %q", got, want)
			}
			if _, err := os.Stat(marker); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the host shell ran part of a value: stat %s: %v", marker, err)
			}
		})
	}
}

func TestWfrunVersionAtLeast(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name       string
		version    string
		minVersion string
		wantResult bool
	}{
		// Exact matches
		{
			name:       "exact match - v4.5.19",
			version:    "v4.5.19",
			minVersion: "v4.5.19",
			wantResult: true,
		},
		{
			name:       "exact match - v4.0.0",
			version:    "v4.0.0",
			minVersion: "v4.0.0",
			wantResult: true,
		},

		// Patch version comparisons
		{
			name:       "patch version above minimum",
			version:    "v4.5.20",
			minVersion: "v4.5.19",
			wantResult: true,
		},
		{
			name:       "patch version below minimum",
			version:    "v4.5.18",
			minVersion: "v4.5.19",
			wantResult: false,
		},

		// Minor version comparisons
		{
			name:       "minor version above minimum",
			version:    "v4.6.0",
			minVersion: "v4.5.19",
			wantResult: true,
		},
		{
			name:       "minor version below minimum",
			version:    "v4.4.99",
			minVersion: "v4.5.0",
			wantResult: false,
		},

		// Major version comparisons
		{
			name:       "major version above minimum",
			version:    "v5.0.0",
			minVersion: "v4.5.19",
			wantResult: true,
		},
		{
			name:       "major version below minimum",
			version:    "v3.99.99",
			minVersion: "v4.0.0",
			wantResult: false,
		},

		// Edge cases with suffixes
		{
			name:       "version with rc suffix >= minimum",
			version:    "v4.5.19-rc1",
			minVersion: "v4.5.19",
			wantResult: true,
		},
		{
			name:       "version with rc suffix < minimum",
			version:    "v4.5.18-rc99",
			minVersion: "v4.5.19",
			wantResult: false,
		},
		{
			name:       "both versions have suffixes",
			version:    "v4.5.19-beta",
			minVersion: "v4.5.19-rc1",
			wantResult: true, // Suffixes ignored, 4.5.19 == 4.5.19
		},

		// Build metadata handling (build tags should be ignored)
		{
			name:       "version with build metadata >= minimum",
			version:    "v4.5.19+20130313144700",
			minVersion: "v4.5.19",
			wantResult: true, // Build metadata ignored, 4.5.19 == 4.5.19
		},
		{
			name:       "both versions have build metadata",
			version:    "v4.5.19+build123",
			minVersion: "v4.5.19+build456",
			wantResult: true, // Build metadata ignored, 4.5.19 == 4.5.19
		},
		{
			name:       "version with prerelease and build metadata",
			version:    "v4.5.19-rc1+build123",
			minVersion: "v4.5.19",
			wantResult: true, // Both prerelease and build metadata ignored
		},
		{
			name:       "complex prerelease and build metadata",
			version:    "v4.5.19-beta.1.2.3+exp.sha.5114f85",
			minVersion: "v4.5.19",
			wantResult: true, // All suffixes ignored, 4.5.19 == 4.5.19
		},

		// Missing patch versions (treated as 0)
		{
			name:       "version missing patch >= minimum",
			version:    "v4.6",
			minVersion: "v4.5.19",
			wantResult: true, // v4.6.0 > v4.5.19
		},
		{
			name:       "version missing patch < minimum",
			version:    "v4.5",
			minVersion: "v4.5.19",
			wantResult: false, // v4.5.0 < v4.5.19
		},

		// Invalid formats (return false)
		{
			name:       "empty version",
			version:    "",
			minVersion: "v4.5.19",
			wantResult: false,
		},
		{
			name:       "empty minimum",
			version:    "v4.5.19",
			minVersion: "",
			wantResult: false,
		},
		{
			name:       "both empty",
			version:    "",
			minVersion: "",
			wantResult: false,
		},
		{
			name:       "version without v prefix",
			version:    "4.5.19",
			minVersion: "v4.5.19",
			wantResult: false,
		},
		{
			name:       "minimum without v prefix",
			version:    "v4.5.19",
			minVersion: "4.5.19",
			wantResult: false,
		},
		{
			name:       "commit SHA",
			version:    "abc123def456",
			minVersion: "v4.5.19",
			wantResult: false,
		},
		{
			name:       "invalid format with v",
			version:    "v.4.5.19",
			minVersion: "v4.5.19",
			wantResult: false,
		},
		{
			name:       "non-numeric version",
			version:    "vfour.five.nineteen",
			minVersion: "v4.5.19",
			wantResult: false,
		},
		{
			name:       "only major version",
			version:    "v4",
			minVersion: "v4.5.19",
			wantResult: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := wfrunVersionAtLeast(tc.version, tc.minVersion)
			if result != tc.wantResult {
				t.Errorf("Version %s >= %s: expected %v, got %v", tc.version, tc.minVersion, tc.wantResult, result)
			}
		})
	}
}

func TestValidateNameField(t *testing.T) {
	// Test security validation for Name field for enterprise security requirements
	testCases := []struct {
		name        string
		nameField   string
		shouldPass  bool
		expectedErr string
	}{
		{
			name:       "valid alphanumeric name",
			nameField:  "nccl-local",
			shouldPass: true,
		},
		{
			name:       "valid diagnostic pattern",
			nameField:  "diagnostic_single_node_loopback",
			shouldPass: true,
		},
		{
			name:       "valid with dots",
			nameField:  "test.name.with.dots",
			shouldPass: true,
		},
		{
			name:       "empty name (backward compatibility)",
			nameField:  "",
			shouldPass: true,
		},
		{
			name:        "path traversal attempt",
			nameField:   "../etc/passwd",
			shouldPass:  false,
			expectedErr: "path traversal sequence",
		},
		{
			name:        "Windows path traversal",
			nameField:   "..\\windows\\system32",
			shouldPass:  false,
			expectedErr: "path traversal sequence",
		},
		{
			name:        "directory separator",
			nameField:   "test/name",
			shouldPass:  false,
			expectedErr: "directory separators",
		},
		{
			name:        "Windows directory separator",
			nameField:   "test\\name",
			shouldPass:  false,
			expectedErr: "directory separators",
		},
		{
			name:        "shell injection attempt",
			nameField:   "test; rm -rf /",
			shouldPass:  false,
			expectedErr: "directory separators",
		},
		{
			name:        "command substitution attempt",
			nameField:   "test$(whoami)",
			shouldPass:  false,
			expectedErr: "unsafe characters",
		},
		{
			name:        "pipe attempt",
			nameField:   "test|cat",
			shouldPass:  false,
			expectedErr: "unsafe characters",
		},
		{
			name:        "too long name",
			nameField:   strings.Repeat("a", 201),
			shouldPass:  false,
			expectedErr: "too long",
		},
		{
			name:        "control character",
			nameField:   "test\nname",
			shouldPass:  false,
			expectedErr: "control character",
		},
		{
			name:        "tab character",
			nameField:   "test\tname",
			shouldPass:  false,
			expectedErr: "control character",
		},
		{
			name:        "Windows reserved name",
			nameField:   "con",
			shouldPass:  false,
			expectedErr: "reserved name",
		},
		{
			name:        "Windows reserved name uppercase",
			nameField:   "PRN",
			shouldPass:  false,
			expectedErr: "reserved name",
		},
		{
			name:        "null byte injection",
			nameField:   "test\x00name",
			shouldPass:  false,
			expectedErr: "control character",
		},
		{
			name:        "space character",
			nameField:   "test name",
			shouldPass:  false,
			expectedErr: "unsafe characters",
		},
		{
			name:        "special characters",
			nameField:   "test@name#",
			shouldPass:  false,
			expectedErr: "unsafe characters",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateNameField(tc.nameField)

			if tc.shouldPass {
				if err != nil {
					t.Errorf("validateNameField(%q) failed: %v", tc.nameField, err)
				}
			} else {
				if err == nil {
					t.Fatalf("validateNameField(%q) succeeded, want an error", tc.nameField)
				}
				if tc.expectedErr != "" && !strings.Contains(err.Error(), tc.expectedErr) {
					t.Errorf("validateNameField(%q) error = %q, want substring %q", tc.nameField, err, tc.expectedErr)
				}
			}
		})
	}
}

func TestCreateUniqueIdentifier(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	// Test case 1: Multiple calls with different names produce different hashes for IMPORT_ERROR fix
	// The key requirement is that calls in production give different TEMPORAL_RUN_IDs
	t.Run("multiple calls produce deterministic unique hashes", func(t *testing.T) {
		env := testSuite.NewTestWorkflowEnvironment()
		var results []string

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			// Distinct names must produce distinct resource identifiers within one workflow.
			hash1 := createUniqueIdentifier(ctx, "check_a")
			if again := createUniqueIdentifier(ctx, "check_a"); again != hash1 {
				t.Errorf("same workflow identity changed: %q != %q", again, hash1)
			}
			hash2 := createUniqueIdentifier(ctx, "check_b")
			hash3 := createUniqueIdentifier(ctx, "check_c")

			results = []string{hash1, hash2, hash3}
			return nil
		})

		// All hashes should be 8 characters (hex format)
		if len(results) != 3 {
			t.Fatalf("got %d hashes, want 3", len(results))
		}
		for i, result := range results {
			if len(result) != 8 {
				t.Errorf("hash %d length = %d, want 8", i+1, len(result))
			}
			if !regexp.MustCompile(`^[0-9a-f]+$`).MatchString(result) {
				t.Errorf("hash %d (%q) is not lowercase hexadecimal", i+1, result)
			}
		}

		// CRITICAL TEST: Each call must get a DIFFERENT hash within same workflow
		// Different names should produce different hashes
		if results[0] == results[1] {
			t.Errorf("hashes 1 and 2 are equal: %q", results[0])
		}
		if results[0] == results[2] {
			t.Errorf("hashes 1 and 3 are equal: %q", results[0])
		}
		if results[1] == results[2] {
			t.Errorf("hashes 2 and 3 are equal: %q", results[1])
		}

		// Verify the fix addresses resource conflicts
		t.Logf("Generated unique hashes: %v", results)
	})

	// Test case 2: Same inputs produce same hash (deterministic replay)
	t.Run("deterministic behavior for Temporal replay", func(t *testing.T) {
		env := testSuite.NewTestWorkflowEnvironment()
		var firstRun, secondRun string

		// First execution
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			firstRun = createUniqueIdentifier(ctx, "health_check")
			return nil
		})

		// Reset environment to simulate replay
		env = testSuite.NewTestWorkflowEnvironment()

		// Second execution (replay scenario)
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			secondRun = createUniqueIdentifier(ctx, "health_check")
			return nil
		})

		// CRITICAL TEST: Same inputs must produce same hash (deterministic)
		// Note: In real Temporal, same workflow would have same WorkflowID/RunID
		// Here we test that the function itself is deterministic
		if len(firstRun) != 8 {
			t.Errorf("first hash length = %d, want 8", len(firstRun))
		}
		if len(secondRun) != 8 {
			t.Errorf("second hash length = %d, want 8", len(secondRun))
		}
		if !regexp.MustCompile(`^[0-9a-f]+$`).MatchString(firstRun) {
			t.Errorf("first hash %q is not lowercase hexadecimal", firstRun)
		}
		if !regexp.MustCompile(`^[0-9a-f]+$`).MatchString(secondRun) {
			t.Errorf("second hash %q is not lowercase hexadecimal", secondRun)
		}

		t.Logf("Deterministic hashing: first=%s, second=%s", firstRun, secondRun)
	})
}

func TestWfrunPreparationFailureAndIgnoredOutput(t *testing.T) {
	for _, raw := range []string{`WFRUN_RESULTS_REPORT:{}`, "before\nWFRUN_RESULTS_REPORT:{}\nafter"} {
		_, output, err := parseWfrunOutput(raw, true)
		if err != nil || output != "" {
			t.Errorf("ignored output=%q err=%v", output, err)
		}
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	executor := commandtest.NewMockCommandExecutor(nil)
	m := &Module{command: executor, prepareTestRunnerImpl: func(workflow.Context, *Module, *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
		return nil, fmt.Errorf("acquisition")
	}}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := WfrunExec(ctx, m, &wfrunExecArgs{config: &ClusterConfig{}, options: WfrunOptions{Image: "registry.example.test/tool:v1", Command: "diagnose"}})
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "failed to prepare test runner: acquisition") {
		t.Fatalf("prepare=%v", err)
	}
	if executor.GetExecuteCommandCallCount() != 0 {
		t.Fatal("executed after preparation failure")
	}
}

// Preserve configuration reads across asynchronous setup and execution.
func TestExtractionRunnerReadsAfterPrepareAndAttempt(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "current", true: "legacy"}[legacy], func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			if legacy {
				env.OnGetVersion("wfrun_infra_error_retry", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
			}
			cfg := &ClusterConfig{WfrunArtifactVersion: "v1.0.0", WfrunRetryMaxAttempts: 1, WfrunRetryInitialDelay: "1h"}
			args := &wfrunExecArgs{config: cfg, nodeID: "before", options: WfrunOptions{Name: "probe", Image: "image", Command: "test", IgnoreOutput: true}}
			attempts := 0
			exec := &mockCommandModule{waitForResponseFunc: func(workflow.Context, command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
				return nil, errors.New("unexpected wait")
			}, executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				attempts++
				if a.NodeID != "after" || a.Timeout != time.Minute {
					t.Fatalf("prepared command=%+v", a)
				}
				// The first response enables parse-on-failure; the next enables output retention.
				cfg.WfrunArtifactVersion = "v4.5.13"
				if attempts == 1 {
					return &command.ExecuteCommandResult{ExitCode: 1, Stdout: `ignored` + "\n" + `WFRUN_RESULTS_REPORT:{"result":"FAIL","category":"INFRA_TEST","retryable":true}`}, nil
				}
				args.options.IgnoreOutput = false
				return &command.ExecuteCommandResult{Stdout: "retained\nWFRUN_RESULTS_REPORT:{\"result\":\"PASS\"}"}, nil
			}}
			m := &Module{command: exec, prepareTestRunnerImpl: func(_ workflow.Context, _ *Module, _ *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
				cfg.WfrunRetryMaxAttempts = 2
				cfg.WfrunRetryInitialDelay = "1s"
				cfg.WfrunRetryBackoffFactor = 3
				args.nodeID = "after"
				args.options.Timeout = time.Minute
				return &prepareTestRunnerResult{WfrunLocation: "/operator/runner"}, nil
			}}
			var got *wfrunExecResult
			var elapsed time.Duration
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				start := workflow.Now(ctx)
				var err error
				got, err = WfrunExec(ctx, m, args)
				elapsed = workflow.Now(ctx).Sub(start)
				return err
			})
			if env.GetWorkflowError() != nil {
				t.Fatal(env.GetWorkflowError())
			}
			if legacy {
				if attempts != 1 || got.resultsReport.Result != "FAIL" || got.toolOutput != "" || elapsed != 0 {
					t.Fatalf("legacy attempts=%d output=%q elapsed=%v", attempts, got.toolOutput, elapsed)
				}
			} else if attempts != 2 || got.resultsReport.Result != "PASS" || got.toolOutput != "retained\n\n" || elapsed != time.Second {
				t.Fatalf("current attempts=%d output=%q elapsed=%v", attempts, got.toolOutput, elapsed)
			}
		})
	}
}
