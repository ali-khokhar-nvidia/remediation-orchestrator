// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// wfrunVersionScript is the command isValidWfrun runs with the runner path as
// its argument.
const wfrunVersionScript = `run() { "$1" version; }; run`

func TestIsValidWfrun(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name          string
		expectVersion string
		exitCode      int
		stdout        string
		mockError     error
		want          bool
		wantErr       bool
		errContains   string
	}{
		{
			name:          "valid wfrun - success case",
			expectVersion: "abc123",
			exitCode:      0,
			stdout:        "{\"version\": \"abc123\"}",
			want:          true,
			wantErr:       false,
		},
		{
			name:          "invalid wfrun - exit code not 0",
			expectVersion: "abc123",
			exitCode:      1,
			stdout:        "{\"version\": \"abc123\"}",
			want:          false,
			wantErr:       false,
		},
		{
			name:          "invalid wfrun - invalid JSON",
			expectVersion: "abc123",
			exitCode:      0,
			stdout:        "{",
			want:          false,
			wantErr:       true,
			errContains:   "Unmarshaling stdout: ",
		},
		{
			name:          "invalid wfrun - version not found",
			expectVersion: "abc123",
			exitCode:      0,
			stdout:        "{}",
			want:          false,
			wantErr:       false,
		},
		{
			name:        "command execution error",
			mockError:   fmt.Errorf("execution failed"),
			want:        false,
			wantErr:     true,
			errContains: "failed to check if wfrun",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			wfrunPath := "/path/to/wfrun"
			nodeID := "test-node"

			// Setup command arguments
			commandArgs := command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: wfrunVersionScript,
				Args:    []string{wfrunPath},
			}
			mockArgs := commandtest.NewMockExecuteCommandArgs(commandArgs)

			// Create mapping with MockCommandResponse
			mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				mockArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: tt.exitCode,
						Stdout:   tt.stdout,
					},
					Error: tt.mockError,
				},
			}

			mockModule := &Module{
				wfrunResourceBaseURL: "https://packages.example.invalid/test/resources",
				command:              commandtest.NewMockCommandExecutor(mapping),
			}

			// Execute the workflow
			var result bool
			env.ExecuteWorkflow(func(ctx workflow.Context) (bool, error) {
				return isValidWfrun(ctx, mockModule, NodeID(nodeID), wfrunPath, tt.expectVersion)
			})

			// Get the result
			err := env.GetWorkflowResult(&result)

			// Check error case
			if (err != nil) != tt.wantErr {
				t.Errorf("isValidWfrun() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			// Check error message if expecting an error
			if tt.wantErr && tt.errContains != "" && (err == nil || !strings.Contains(err.Error(), tt.errContains)) {
				t.Errorf("isValidWfrun() error = %v, should contain %v", err, tt.errContains)
			}

			// Check result
			if result != tt.want {
				t.Errorf("isValidWfrun() = %v, want %v", result, tt.want)
			}
		})
	}
}

func TestDownloadAndInstallWfrun(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name             string
		urlExitCode      int
		urlStdout        string
		urlError         error
		downloadExitCode int
		downloadError    error
		chmodExitCode    int
		chmodError       error
		validationResult bool
		validationError  error
		createDirError   error
		moveExitCode     int
		moveError        error
		wantErr          bool
		errContains      string
	}{
		{
			name:             "successful download and install",
			urlExitCode:      0,
			urlStdout:        "https://example.com/wfrun",
			downloadExitCode: 0,
			chmodExitCode:    0,
			validationResult: true,
			moveExitCode:     0,
			wantErr:          false,
		},
		{
			name:        "url fetch fails",
			urlExitCode: 1,
			wantErr:     true,
			errContains: "failed to get signed URL for wfrun: exit code 1",
		},
		{
			name:        "url fetch execution error",
			urlError:    fmt.Errorf("url fetch failed"),
			wantErr:     true,
			errContains: "failed to get signed URL for wfrun:",
		},
		{
			name:             "download fails",
			urlExitCode:      0,
			urlStdout:        "https://example.com/wfrun",
			downloadExitCode: 1,
			wantErr:          true,
			errContains:      "unable to download wfrun: exit code 1",
		},
		{
			name:          "download execution error",
			urlExitCode:   0,
			urlStdout:     "https://example.com/wfrun",
			downloadError: fmt.Errorf("download failed"),
			wantErr:       true,
			errContains:   "failed to download wfrun",
		},
		{
			name:             "chmod fails",
			urlExitCode:      0,
			urlStdout:        "https://example.com/wfrun",
			downloadExitCode: 0,
			chmodExitCode:    1,
			wantErr:          true,
			errContains:      "unable to chmod wfrun: exit code 1",
		},
		{
			name:             "chmod execution error",
			urlExitCode:      0,
			urlStdout:        "https://example.com/wfrun",
			downloadExitCode: 0,
			chmodError:       fmt.Errorf("chmod failed"),
			wantErr:          true,
			errContains:      "failed to chmod wfrun",
		},
		{
			name:             "validation fails",
			urlExitCode:      0,
			urlStdout:        "https://example.com/wfrun",
			downloadExitCode: 0,
			chmodExitCode:    0,
			validationResult: false,
			wantErr:          true,
			errContains:      "unable to verify downloaded wfrun: validation failed",
		},
		{
			name:             "validation error",
			urlExitCode:      0,
			urlStdout:        "https://example.com/wfrun",
			downloadExitCode: 0,
			chmodExitCode:    0,
			validationError:  fmt.Errorf("validation failed"),
			wantErr:          true,
			errContains:      "failed to verify downloaded wfrun",
		},
		{
			name:             "create directory error",
			urlExitCode:      0,
			urlStdout:        "https://example.com/wfrun",
			downloadExitCode: 0,
			chmodExitCode:    0,
			validationResult: true,
			createDirError:   fmt.Errorf("directory creation failed"),
			wantErr:          true,
			errContains:      "failed to create directory for wfrun",
		},
		{
			name:             "move fails",
			urlExitCode:      0,
			urlStdout:        "https://example.com/wfrun",
			downloadExitCode: 0,
			chmodExitCode:    0,
			validationResult: true,
			moveError:        fmt.Errorf("move failed"),
			wantErr:          true,
			errContains:      "failed to move wfrun",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()
			env.OnGetVersion("atomic-download-wfrun", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)

			// Test parameters
			nodeID := "test-node"
			wfrunTempLocation := "/tmp/wfrun_123"
			wfrunLocation := "/opt/bin/wfrun"
			wfrunName := "test-wfrun"
			wfrunVersion := "1.0.0"

			// Mock the URL fetch command
			urlCmd := `run() { curl -H "Authorization: Bearer $NVCR_TOKEN" -H "Content-Type: application/json" "$1" | jq -r '.urls[0]'; }; run`
			urlArgv := []string{fmt.Sprintf("https://packages.example.invalid/%s/resources/%s/%s/files", "test", wfrunName, wfrunVersion)}
			urlArgs := command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: urlCmd,
				Args:    urlArgv,
				Environment: map[string]string{
					"NVCR_TOKEN": "{secret:RUNBOOKS_NVCR_TOKEN}",
				},
			}
			mockUrlArgs := commandtest.NewMockExecuteCommandArgs(urlArgs)

			// Mock the download command
			downloadCmd := "curl -v -s --retry-all-errors --retry-max-time 600 --retry-delay 15 --retry 32 -o"
			downloadArgv := []string{wfrunTempLocation, strings.TrimSpace(tt.urlStdout)}
			downloadArgs := command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: downloadCmd,
				Args:    downloadArgv,
				Timeout: 700 * 1000000000, // 700 seconds in nanoseconds
			}
			mockDownloadArgs := commandtest.NewMockExecuteCommandArgs(downloadArgs)

			// Mock the chmod command
			chmodCmd := "chmod +xw"
			chmodArgv := []string{wfrunTempLocation}
			chmodArgs := command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: chmodCmd,
				Args:    chmodArgv,
			}
			mockChmodArgs := commandtest.NewMockExecuteCommandArgs(chmodArgs)

			// Mock the validation command (via isValidWfrun)
			validationCmd := wfrunVersionScript
			validationArgs := command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: validationCmd,
				Args:    []string{wfrunTempLocation},
			}
			mockValidationArgs := commandtest.NewMockExecuteCommandArgs(validationArgs)

			// Mock the move command
			moveArgs := command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: "sudo",
				Args:    []string{"mv", wfrunTempLocation, wfrunLocation},
			}
			mockMoveArgs := commandtest.NewMockExecuteCommandArgs(moveArgs)

			// Create mapping with MockCommandResponse for all commands
			mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				mockUrlArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: tt.urlExitCode,
						Stdout:   tt.urlStdout,
					},
					Error: tt.urlError,
				},
				mockDownloadArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: tt.downloadExitCode,
					},
					Error: tt.downloadError,
				},
				mockChmodArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: tt.chmodExitCode,
					},
					Error: tt.chmodError,
				},
				mockValidationArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: map[bool]int{true: 0, false: 1}[tt.validationResult],
						Stdout:   map[bool]string{true: fmt.Sprintf("{\"version\": \"%s\"}", wfrunVersion), false: ""}[tt.validationResult],
					},
					Error: tt.validationError,
				},
				mockMoveArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: tt.moveExitCode,
					},
					Error: tt.moveError,
				},
			}

			mockModule := &Module{
				wfrunResourceBaseURL: "https://packages.example.invalid/test/resources",
				command:              commandtest.NewMockCommandExecutor(mapping),
				featureFlags:         featureflags.NewMockFeatureFlags(nil), // Feature flag disabled by default
			}

			// Mock createDirectoryImpl
			origCreateDirImpl := mockModule.createDirectoryImpl
			mockModule.createDirectoryImpl = func(ctx workflow.Context, module *Module, args *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
				if tt.createDirError != nil {
					return nil, tt.createDirError
				}
				return &CreateDirectoryResult{}, nil
			}
			defer func() { mockModule.createDirectoryImpl = origCreateDirImpl }()

			// Execute the workflow
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				return downloadAndInstallWfrun(
					ctx,
					mockModule,
					NodeID(nodeID),
					wfrunTempLocation,
					wfrunLocation,
					wfrunName,
					wfrunVersion,
				)
			})

			// Get the result
			err := env.GetWorkflowError()

			// Check error case
			if (err != nil) != tt.wantErr {
				t.Errorf("downloadAndInstallWfrun() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			// Check error message if expecting an error
			if tt.wantErr && tt.errContains != "" && (err == nil || !strings.Contains(err.Error(), tt.errContains)) {
				t.Errorf("downloadAndInstallWfrun() error = %v, should contain %v", err, tt.errContains)
			}
		})
	}
}

func TestDownloadAndInstallWfrunWithRetryTogether(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name             string
		featureFlagValue bool
		urlExitCode      int
		urlResponse      string
		downloadExitCode int
		downloadError    error
		chmodExitCode    int
		chmodError       error
		validationResult bool
		validationError  error
		createDirError   error
		moveExitCode     int
		moveError        error
		wantErr          bool
		errContains      string
	}{
		{
			name:             "successful download with retry_together flag enabled",
			featureFlagValue: true,
			urlExitCode:      0,
			urlResponse:      `{"requestStatus":{"statusCode":"SUCCESS","requestId":"test-123"},"urls":["https://example.com/wfrun"]}`,
			downloadExitCode: 0,
			chmodExitCode:    0,
			validationResult: true,
			moveExitCode:     0,
			wantErr:          false,
		},
		{
			name:             "NGC API returns UNAUTHORIZED",
			featureFlagValue: true,
			urlExitCode:      0,
			urlResponse:      `{"requestStatus":{"statusCode":"UNAUTHORIZED","statusDescription":"Not Authenticated","requestId":"da48cedc-2901567"}}`,
			wantErr:          true,
			errContains:      "NGC API error: UNAUTHORIZED - Not Authenticated",
		},
		{
			name:             "NGC API returns empty URLs array",
			featureFlagValue: true,
			urlExitCode:      0,
			urlResponse:      `{"requestStatus":{"statusCode":"SUCCESS","requestId":"test-123"},"urls":[]}`,
			wantErr:          true,
			errContains:      "NGC response contains no download URLs",
		},
		{
			name:             "download fails after getting URL",
			featureFlagValue: true,
			urlExitCode:      0,
			urlResponse:      `{"requestStatus":{"statusCode":"SUCCESS","requestId":"test-123"},"urls":["https://example.com/wfrun"]}`,
			downloadExitCode: 1,
			wantErr:          true,
			errContains:      "unable to download wfrun: exit code 1",
		},
		{
			name:             "feature flag disabled uses two-command approach",
			featureFlagValue: false,
			wantErr:          false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()
			// Force test to use version 1 which checks the feature flag
			env.OnGetVersion("atomic-download-wfrun", workflow.DefaultVersion, 1).Return(workflow.Version(1))

			// Test parameters
			nodeID := "test-node"
			wfrunTempLocation := "/tmp/wfrun_123"
			wfrunLocation := "/opt/bin/wfrun"
			wfrunName := "test-wfrun"
			wfrunVersion := "1.0.0"

			// Create a mock feature flag getter that returns the configured value
			mockFeatureFlags := featureflags.NewMockFeatureFlags(map[string]bool{"wfrun_retry_together": tt.featureFlagValue})

			if tt.featureFlagValue {
				// Mock Activity 1: Get the signed URL from NGC (returns raw JSON)
				urlCmd := `curl -s -H "Authorization: Bearer $NVCR_TOKEN" -H "Content-Type: application/json"`
				urlArgv := []string{"https://packages.example.invalid/test/resources/test-wfrun/1.0.0/files"}
				urlArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: urlCmd,
					Args:    urlArgv,
					Environment: map[string]string{
						"NVCR_TOKEN": "{secret:RUNBOOKS_NVCR_TOKEN}",
					},
				}
				mockUrlArgs := commandtest.NewMockExecuteCommandArgs(urlArgs)

				// Mock Activity 2: Download using the signed URL
				downloadCmd := "curl -f -v -s --retry-all-errors --retry-max-time 600 --retry-delay 15 --retry 32 -o"
				downloadArgv := []string{wfrunTempLocation, "https://example.com/wfrun"}
				downloadArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: downloadCmd,
					Args:    downloadArgv,
					Timeout: 700000000000, // 700 seconds in nanoseconds
				}
				mockDownloadArgs := commandtest.NewMockExecuteCommandArgs(downloadArgs)

				// Mock the chmod command
				chmodCmd := "chmod +xw"
				chmodArgv := []string{wfrunTempLocation}
				chmodArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: chmodCmd,
					Args:    chmodArgv,
				}
				mockChmodArgs := commandtest.NewMockExecuteCommandArgs(chmodArgs)

				// Mock the validation command
				validationCmd := wfrunVersionScript
				validationArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: validationCmd,
					Args:    []string{wfrunTempLocation},
				}
				mockValidationArgs := commandtest.NewMockExecuteCommandArgs(validationArgs)

				// Mock the move command
				moveArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: "sudo",
					Args:    []string{"mv", wfrunTempLocation, wfrunLocation},
				}
				mockMoveArgs := commandtest.NewMockExecuteCommandArgs(moveArgs)

				mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
					mockUrlArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: tt.urlExitCode,
							Stdout:   tt.urlResponse,
						},
					},
					mockDownloadArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: tt.downloadExitCode,
						},
						Error: tt.downloadError,
					},
					mockChmodArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: tt.chmodExitCode,
						},
						Error: tt.chmodError,
					},
					mockValidationArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: map[bool]int{true: 0, false: 1}[tt.validationResult],
							Stdout:   map[bool]string{true: "{\"version\": \"1.0.0\"}", false: ""}[tt.validationResult],
						},
						Error: tt.validationError,
					},
					mockMoveArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: tt.moveExitCode,
						},
						Error: tt.moveError,
					},
				}

				mockModule := &Module{
					wfrunResourceBaseURL: "https://packages.example.invalid/test/resources",
					command:              commandtest.NewMockCommandExecutor(mapping),
					featureFlags:         mockFeatureFlags,
				}

				// Mock createDirectoryImpl
				origCreateDirImpl := mockModule.createDirectoryImpl
				mockModule.createDirectoryImpl = func(ctx workflow.Context, module *Module, args *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
					if tt.createDirError != nil {
						return nil, tt.createDirError
					}
					return &CreateDirectoryResult{}, nil
				}
				defer func() { mockModule.createDirectoryImpl = origCreateDirImpl }()

				// Execute the workflow
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					return downloadAndInstallWfrun(
						ctx,
						mockModule,
						NodeID(nodeID),
						wfrunTempLocation,
						wfrunLocation,
						wfrunName,
						wfrunVersion,
					)
				})

				// Get the result
				err := env.GetWorkflowError()

				// Check error case
				if (err != nil) != tt.wantErr {
					t.Errorf("downloadAndInstallWfrun() error = %v, wantErr %v", err, tt.wantErr)
					return
				}

				// Check error message if expecting an error
				if tt.wantErr && tt.errContains != "" && (err == nil || !strings.Contains(err.Error(), tt.errContains)) {
					t.Errorf("downloadAndInstallWfrun() error = %v, should contain %v", err, tt.errContains)
				}
			} else {
				// Feature flag disabled - uses two-command approach
				// Mock the URL fetch command
				urlCmd := `run() { curl -H "Authorization: Bearer $NVCR_TOKEN" -H "Content-Type: application/json" "$1" | jq -r '.urls[0]'; }; run`
				urlArgv := []string{fmt.Sprintf("https://packages.example.invalid/%s/resources/%s/%s/files", "test", wfrunName, wfrunVersion)}
				urlArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: urlCmd,
					Args:    urlArgv,
					Environment: map[string]string{
						"NVCR_TOKEN": "{secret:RUNBOOKS_NVCR_TOKEN}",
					},
				}
				mockUrlArgs := commandtest.NewMockExecuteCommandArgs(urlArgs)

				// Mock the download command
				downloadCmd := "curl -v -s --retry-all-errors --retry-max-time 600 --retry-delay 15 --retry 32 -o"
				downloadArgv := []string{wfrunTempLocation, "https://example.com/wfrun"}
				downloadArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: downloadCmd,
					Args:    downloadArgv,
					Timeout: 700000000000,
				}
				mockDownloadArgs := commandtest.NewMockExecuteCommandArgs(downloadArgs)

				// Mock the chmod command
				chmodCmd := "chmod +xw"
				chmodArgv := []string{wfrunTempLocation}
				chmodArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: chmodCmd,
					Args:    chmodArgv,
				}
				mockChmodArgs := commandtest.NewMockExecuteCommandArgs(chmodArgs)

				// Mock the validation command
				validationCmd := wfrunVersionScript
				validationArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: validationCmd,
					Args:    []string{wfrunTempLocation},
				}
				mockValidationArgs := commandtest.NewMockExecuteCommandArgs(validationArgs)

				// Mock the move command
				moveArgs := command.ExecuteCommandArgs{
					NodeID:  nodeID,
					Command: "sudo",
					Args:    []string{"mv", wfrunTempLocation, wfrunLocation},
				}
				mockMoveArgs := commandtest.NewMockExecuteCommandArgs(moveArgs)

				mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
					mockUrlArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: 0,
							Stdout:   "https://example.com/wfrun",
						},
					},
					mockDownloadArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: 0,
						},
					},
					mockChmodArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: 0,
						},
					},
					mockValidationArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: 0,
							Stdout:   "{\"version\": \"1.0.0\"}",
						},
					},
					mockMoveArgs: {
						Result: &command.ExecuteCommandResult{
							ExitCode: 0,
						},
					},
				}

				mockModule := &Module{
					wfrunResourceBaseURL: "https://packages.example.invalid/test/resources",
					command:              commandtest.NewMockCommandExecutor(mapping),
					featureFlags:         mockFeatureFlags,
				}

				// Mock createDirectoryImpl
				origCreateDirImpl := mockModule.createDirectoryImpl
				mockModule.createDirectoryImpl = func(ctx workflow.Context, module *Module, args *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
					return &CreateDirectoryResult{}, nil
				}
				defer func() { mockModule.createDirectoryImpl = origCreateDirImpl }()

				// Execute the workflow
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					return downloadAndInstallWfrun(
						ctx,
						mockModule,
						NodeID(nodeID),
						wfrunTempLocation,
						wfrunLocation,
						wfrunName,
						wfrunVersion,
					)
				})

				// Get the result
				err := env.GetWorkflowError()
				// Should succeed with two-command approach
				if err != nil {
					t.Errorf("downloadAndInstallWfrun() with feature flag disabled should succeed, got error: %v", err)
				}
			}
		})
	}
}

func TestSetupWfrun(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name               string
		artifactoryUser    string
		newArtifactoryUser string
		wfrunVersion       string
		setupExitCode      int
		setupError         error
		versionExitCode    int
		versionError       error
		wantErr            bool
		errContains        string
	}{
		{
			name:            "successful setup",
			artifactoryUser: "art-user",
			wfrunVersion:    "v4.5.22",
			setupExitCode:   0,
			versionExitCode: 0,
			wantErr:         false,
		},
		{
			name:               "successful setup with new artifactory token",
			artifactoryUser:    "art-user",
			newArtifactoryUser: "new-art-user",
			wfrunVersion:       "v4.5.36",
			setupExitCode:      0,
			versionExitCode:    0,
			wantErr:            false,
		},
		{
			name:            "empty artifactory user",
			artifactoryUser: "",
			wfrunVersion:    "v4.5.22",
			wantErr:         true,
			errContains:     "artifactory user is empty",
		},
		{
			name:            "setup command fails",
			artifactoryUser: "art-user",
			wfrunVersion:    "v4.5.22",
			setupExitCode:   1,
			wantErr:         true,
			errContains:     "failed to set up wfrun working directory: exit code 1",
		},
		{
			name:            "setup execution error",
			artifactoryUser: "art-user",
			wfrunVersion:    "v4.5.22",
			setupError:      fmt.Errorf("setup failed"),
			wantErr:         true,
			errContains:     "failed to set up wfrun working directory",
		},
		{
			name:            "version check error",
			artifactoryUser: "art-user",
			wfrunVersion:    "v4.5.22",
			setupExitCode:   0,
			versionError:    fmt.Errorf("version check failed"),
			wantErr:         true,
			errContains:     "failed to check wfrun version",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			// Test parameters
			nodeID := "test-node"
			wfrunLocation := "/opt/bin/wfrun"

			// Mock the setup command
			var setupCmd string
			var setupArgv []string
			setupEnv := map[string]string{
				"ARTIFACTORY_TOKEN": "{secret:RUNBOOKS_ARTIFACTORY_TOKEN}",
				"NVCR_TOKEN":        "{secret:RUNBOOKS_NVCR_TOKEN}",
			}
			if wfrunSupportsNewArtifactoryToken(tt.wfrunVersion) {
				setupCmd = fmt.Sprintf(`run() { %s setup --artifactory-user="$1" --artifactory-token=$ARTIFACTORY_TOKEN --new-artifactory-user="$2" --new-artifactory-token=$NEW_ARTIFACTORY_TOKEN --nvcr-token=$NVCR_TOKEN; }; run`, wfrunLocation)
				setupArgv = []string{tt.artifactoryUser, tt.newArtifactoryUser}
				setupEnv["NEW_ARTIFACTORY_TOKEN"] = "{secret:RUNBOOKS_NEW_ARTIFACTORY_TOKEN}"
			} else {
				setupCmd = fmt.Sprintf(`run() { %s setup --artifactory-user="$1" --artifactory-token=$ARTIFACTORY_TOKEN --nvcr-token=$NVCR_TOKEN; }; run`, wfrunLocation)
				setupArgv = []string{tt.artifactoryUser}
			}
			setupArgs := command.ExecuteCommandArgs{
				NodeID:      nodeID,
				Command:     setupCmd,
				Args:        setupArgv,
				Environment: setupEnv,
			}
			mockSetupArgs := commandtest.NewMockExecuteCommandArgs(setupArgs)

			// Mock the version command
			versionCmd := fmt.Sprintf("%s version || echo \"wfrun version precedes versioning\"", wfrunLocation)
			versionArgs := command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: versionCmd,
			}
			mockVersionArgs := commandtest.NewMockExecuteCommandArgs(versionArgs)

			// Create mapping with MockCommandResponse
			mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				mockSetupArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: tt.setupExitCode,
					},
					Error: tt.setupError,
				},
				mockVersionArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: tt.versionExitCode,
					},
					Error: tt.versionError,
				},
			}

			mockModule := &Module{
				wfrunResourceBaseURL: "https://packages.example.invalid/test/resources",
				command:              commandtest.NewMockCommandExecutor(mapping),
			}

			// Execute the workflow
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				return setupWfrun(ctx, mockModule, NodeID(nodeID), wfrunLocation, tt.artifactoryUser, tt.newArtifactoryUser, tt.wfrunVersion)
			})

			// Get the result
			err := env.GetWorkflowError()

			// Check error case
			if (err != nil) != tt.wantErr {
				t.Errorf("setupWfrun() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			// Check error message if expecting an error
			if tt.wantErr && tt.errContains != "" && (err == nil || !strings.Contains(err.Error(), tt.errContains)) {
				t.Errorf("setupWfrun() error = %v, should contain %v", err, tt.errContains)
			}
		})
	}
}

func TestPrepareTestRunnerProdRunbook(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name                  string
		config                *ClusterConfig
		initialWfrunExitCode  int // For the initial isValidWfrun check
		downloadWfrunExitCode int // For the download validation isValidWfrun check
		wantErr               bool
		errContains           string
	}{
		{
			name: "fail when no existing wfrun and download validation fails",
			config: &ClusterConfig{
				WfrunArtifactName:    "wfrun",
				WfrunArtifactVersion: "v1.0.0",
				ArtifactoryUser:      "test-user",
			},
			initialWfrunExitCode:  127, // Command not found - no existing wfrun
			downloadWfrunExitCode: 126, // Downloaded file can't execute - download failed
			wantErr:               true,
			errContains:           "failed to download and install wfrun",
		},
		{
			name: "succeed when existing wfrun valid and download fails",
			config: &ClusterConfig{
				WfrunArtifactName:    "wfrun",
				WfrunArtifactVersion: "v1.0.0",
				ArtifactoryUser:      "test-user",
			},
			initialWfrunExitCode:  0,   // Existing wfrun is valid
			downloadWfrunExitCode: 126, // Downloaded file can't execute, but we have existing
			wantErr:               false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			args := &prepareTestRunnerArgs{
				config: tt.config,
				nodeID: NodeID("test-node"),
			}

			// Mock all the command executions that will happen
			commandMappings := make(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse)

			// 1. Initial isValidWfrun check for existing wfrun
			initialCheckArgs := command.ExecuteCommandArgs{
				NodeID:  "test-node",
				Command: wfrunVersionScript,
				Args:    []string{"/opt/bin/wfrun"},
			}
			commandMappings[commandtest.NewMockExecuteCommandArgs(initialCheckArgs)] = &commandtest.MockCommandResponse{
				Result: &command.ExecuteCommandResult{
					ExitCode: tt.initialWfrunExitCode,
					Stdout:   map[bool]string{true: fmt.Sprintf("{\"version\": \"%s\"}", tt.config.WfrunArtifactVersion), false: ""}[tt.initialWfrunExitCode == 0],
				},
			}

			// 2. URL fetch for download (this will succeed)
			urlCmd := `run() { curl -H "Authorization: Bearer $NVCR_TOKEN" -H "Content-Type: application/json" "$1" | jq -r '.urls[0]'; }; run`
			urlArgv := []string{fmt.Sprintf("https://packages.example.invalid/%s/resources/%s/%s/files", "test", tt.config.WfrunArtifactName, tt.config.WfrunArtifactVersion)}
			urlArgs := command.ExecuteCommandArgs{
				NodeID:  "test-node",
				Command: urlCmd,
				Args:    urlArgv,
				Environment: map[string]string{
					"NVCR_TOKEN": "test-nvcr-token",
				},
			}
			commandMappings[commandtest.NewMockExecuteCommandArgs(urlArgs)] = &commandtest.MockCommandResponse{
				Result: &command.ExecuteCommandResult{
					ExitCode: 0,
					Stdout:   "https://example.com/wfrun",
				},
			}

			// 3. Download command (this will succeed)
			// Since we can't predict the UUID, we'll mock any download command
			for i := 0; i < 10; i++ { // Mock several possible UUIDs
				testUUID := fmt.Sprintf("test-uuid-%d", i)
				downloadCmd := "curl -v -s --retry-all-errors --retry-max-time 600 --retry-delay 15 --retry 32 -o"
				downloadArgv := []string{fmt.Sprintf("/tmp/wfrun_%s", testUUID), "https://example.com/wfrun"}
				downloadArgs := command.ExecuteCommandArgs{
					NodeID:  "test-node",
					Command: downloadCmd,
					Args:    downloadArgv,
					Timeout: 700000000000, // 700 seconds in nanoseconds
				}
				commandMappings[commandtest.NewMockExecuteCommandArgs(downloadArgs)] = &commandtest.MockCommandResponse{
					Result: &command.ExecuteCommandResult{ExitCode: 0},
				}

				// 4. Chmod command
				chmodArgs := command.ExecuteCommandArgs{
					NodeID:  "test-node",
					Command: "chmod +xw",
					Args:    []string{fmt.Sprintf("/tmp/wfrun_%s", testUUID)},
				}
				commandMappings[commandtest.NewMockExecuteCommandArgs(chmodArgs)] = &commandtest.MockCommandResponse{
					Result: &command.ExecuteCommandResult{ExitCode: 0},
				}

				// 5. Downloaded wfrun validation check (this is where our bug scenario happens)
				downloadedCheckArgs := command.ExecuteCommandArgs{
					NodeID:  "test-node",
					Command: fmt.Sprintf("/tmp/wfrun_%s exec --help", testUUID),
					Args:    []string{},
				}
				commandMappings[commandtest.NewMockExecuteCommandArgs(downloadedCheckArgs)] = &commandtest.MockCommandResponse{
					Result: &command.ExecuteCommandResult{
						ExitCode: tt.downloadWfrunExitCode,
						Stderr:   map[bool]string{true: "DESCRIPTION", false: ""}[tt.downloadWfrunExitCode == 0],
					},
				}
			}

			// 6. Setup command (only if we get this far)
			setupArgs := command.ExecuteCommandArgs{
				NodeID:  "test-node",
				Command: "/opt/bin/wfrun setup --artifactory-user=test-user --artifactory-token=test-token --nvcr-token=test-nvcr-token",
			}
			commandMappings[commandtest.NewMockExecuteCommandArgs(setupArgs)] = &commandtest.MockCommandResponse{
				Result: &command.ExecuteCommandResult{ExitCode: 0},
			}

			// 7. Version check command
			versionArgs := command.ExecuteCommandArgs{
				NodeID:  "test-node",
				Command: "/opt/bin/wfrun version || echo \"wfrun version precedes versioning\"",
			}
			commandMappings[commandtest.NewMockExecuteCommandArgs(versionArgs)] = &commandtest.MockCommandResponse{
				Result: &command.ExecuteCommandResult{ExitCode: 0},
			}

			// Create mock module
			mockModule := &Module{
				wfrunResourceBaseURL: "https://packages.example.invalid/test/resources",
				command:              commandtest.NewMockCommandExecutor(commandMappings),
				featureFlags:         featureflags.NewMockFeatureFlags(nil), // Feature flag disabled by default
			}

			// Mock createDirectoryImpl
			mockModule.createDirectoryImpl = func(ctx workflow.Context, module *Module, args *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
				return &CreateDirectoryResult{}, nil
			}

			// Execute the REAL function
			env.ExecuteWorkflow(func(ctx workflow.Context) (*prepareTestRunnerResult, error) {
				return prepareTestRunnerProdRunbook(ctx, mockModule, args)
			})

			// Get the result
			var result *prepareTestRunnerResult
			err := env.GetWorkflowResult(&result)

			// Check error case
			if (err != nil) != tt.wantErr {
				t.Errorf("prepareTestRunnerProdRunbook() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			// Check error message if expecting an error
			if tt.wantErr && tt.errContains != "" && (err == nil || !strings.Contains(err.Error(), tt.errContains)) {
				t.Errorf("prepareTestRunnerProdRunbook() error = %v, should contain %v", err, tt.errContains)
				return
			}
		})
	}
}

// Mock Secret implementation for testing
type mockSecret struct {
	clearText string
}

func (s *mockSecret) ClearText() string {
	return s.clearText
}

// Historical tenant TOML omits these fields. Process inputs must be captured
// during construction so a workflow never rereads mutable environment state.
func TestValidationDefaultsCapturedByConstructor(t *testing.T) {
	t.Setenv("RUNBOOKS_WFRUN_RESOURCE_BASE_URL", "process-wfrun_resource_base_url")
	t.Setenv("RUNBOOKS_GPU_FIELD_DIAG_SOURCE", "process-gpu_field_diag_source")
	t.Setenv("RUNBOOKS_NVSSVT_PROFILE", "process-nvssvt_profile")
	t.Setenv("RUNBOOKS_SNST_PROLOG_SCRIPT", "process-snst_prolog_script")
	t.Setenv("RUNBOOKS_SNST_LLMB_NEMOTRON_SCRIPT", "process-snst_llmb_nemotron_script")
	t.Setenv("RUNBOOKS_ARTIFACTORY_REGISTRY_HOST", "process-artifactory_registry_host")
	t.Setenv("RUNBOOKS_ARTIFACTORY_REGISTRY_LOGIN", "process-artifactory_registry_login")
	t.Setenv("RUNBOOKS_NVCR_REGISTRY_HOST", "process-nvcr_registry_host")
	t.Setenv("RUNBOOKS_NVCR_REGISTRY_LOGIN", "process-nvcr_registry_login")

	for _, input := range []string{"", `wfrun_resource_base_url = ""
gpu_field_diag_source = ""
nvssvt_profile = ""
snst_prolog_script = ""
snst_llmb_nemotron_script = ""
artifactory_registry_host = ""
artifactory_registry_login = ""
nvcr_registry_host = ""
nvcr_registry_login = ""`} {
		var cfg ModuleConfig
		if _, err := toml.Decode(input, &cfg); err != nil {
			t.Fatal(err)
		}
		m, err := NewModule(&cfg, commandtest.NewMockCommandExecutor(nil), &noderegistry.MockNodeRegistry{}, &featureflags.Module{}, nil, nil, nil, "synthetic", worker.NewMockWorker())
		if err != nil {
			t.Fatal(err)
		}
		if m.wfrunResourceBaseURL != "process-wfrun_resource_base_url" {
			t.Fatalf("wfrun_resource_base_url process fallback: %q", m.wfrunResourceBaseURL)
		}
		if m.gpuFieldDiagSource != "process-gpu_field_diag_source" {
			t.Fatalf("gpu_field_diag_source process fallback: %q", m.gpuFieldDiagSource)
		}
		if m.nvssvtProfile != "process-nvssvt_profile" {
			t.Fatalf("nvssvt_profile process fallback: %q", m.nvssvtProfile)
		}
		if m.snstPrologScript != "process-snst_prolog_script" {
			t.Fatalf("snst_prolog_script process fallback: %q", m.snstPrologScript)
		}
		if m.snstLlmbNemotronScript != "process-snst_llmb_nemotron_script" {
			t.Fatalf("snst_llmb_nemotron_script process fallback: %q", m.snstLlmbNemotronScript)
		}
		if m.artifactoryRegistryHost != "process-artifactory_registry_host" {
			t.Fatalf("artifactory_registry_host process fallback: %q", m.artifactoryRegistryHost)
		}
		if m.artifactoryRegistryLogin != "process-artifactory_registry_login" {
			t.Fatalf("artifactory_registry_login process fallback: %q", m.artifactoryRegistryLogin)
		}
		if m.nvcrRegistryHost != "process-nvcr_registry_host" {
			t.Fatalf("nvcr_registry_host process fallback: %q", m.nvcrRegistryHost)
		}
		if m.nvcrRegistryLogin != "process-nvcr_registry_login" {
			t.Fatalf("nvcr_registry_login process fallback: %q", m.nvcrRegistryLogin)
		}
	}
	var cfg ModuleConfig
	cfg.WfrunResourceBaseURL = "explicit-wfrun_resource_base_url"
	cfg.GPUFieldDiagSource = "explicit-gpu_field_diag_source"
	cfg.NVSSVTProfile = "explicit-nvssvt_profile"
	cfg.SnstPrologScript = "explicit-snst_prolog_script"
	cfg.SnstLlmbNemotronScript = "explicit-snst_llmb_nemotron_script"
	cfg.ArtifactoryRegistryHost = "explicit-artifactory_registry_host"
	cfg.ArtifactoryRegistryLogin = "explicit-artifactory_registry_login"
	cfg.NVCRRegistryHost = "explicit-nvcr_registry_host"
	cfg.NVCRRegistryLogin = "explicit-nvcr_registry_login"
	m, err := NewModule(&cfg, commandtest.NewMockCommandExecutor(nil), &noderegistry.MockNodeRegistry{}, &featureflags.Module{}, nil, nil, nil, "synthetic", worker.NewMockWorker())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("RUNBOOKS_WFRUN_RESOURCE_BASE_URL", "changed")
	if m.wfrunResourceBaseURL != "explicit-wfrun_resource_base_url" {
		t.Fatalf("wfrun_resource_base_url explicit/capture: %q", m.wfrunResourceBaseURL)
	}
	t.Setenv("RUNBOOKS_GPU_FIELD_DIAG_SOURCE", "changed")
	if m.gpuFieldDiagSource != "explicit-gpu_field_diag_source" {
		t.Fatalf("gpu_field_diag_source explicit/capture: %q", m.gpuFieldDiagSource)
	}
	t.Setenv("RUNBOOKS_NVSSVT_PROFILE", "changed")
	if m.nvssvtProfile != "explicit-nvssvt_profile" {
		t.Fatalf("nvssvt_profile explicit/capture: %q", m.nvssvtProfile)
	}
	t.Setenv("RUNBOOKS_SNST_PROLOG_SCRIPT", "changed")
	if m.snstPrologScript != "explicit-snst_prolog_script" {
		t.Fatalf("snst_prolog_script explicit/capture: %q", m.snstPrologScript)
	}
	t.Setenv("RUNBOOKS_SNST_LLMB_NEMOTRON_SCRIPT", "changed")
	if m.snstLlmbNemotronScript != "explicit-snst_llmb_nemotron_script" {
		t.Fatalf("snst_llmb_nemotron_script explicit/capture: %q", m.snstLlmbNemotronScript)
	}
	t.Setenv("RUNBOOKS_ARTIFACTORY_REGISTRY_HOST", "changed")
	if m.artifactoryRegistryHost != "explicit-artifactory_registry_host" {
		t.Fatalf("artifactory_registry_host explicit/capture: %q", m.artifactoryRegistryHost)
	}
	t.Setenv("RUNBOOKS_ARTIFACTORY_REGISTRY_LOGIN", "changed")
	if m.artifactoryRegistryLogin != "explicit-artifactory_registry_login" {
		t.Fatalf("artifactory_registry_login explicit/capture: %q", m.artifactoryRegistryLogin)
	}
	t.Setenv("RUNBOOKS_NVCR_REGISTRY_HOST", "changed")
	if m.nvcrRegistryHost != "explicit-nvcr_registry_host" {
		t.Fatalf("nvcr_registry_host explicit/capture: %q", m.nvcrRegistryHost)
	}
	t.Setenv("RUNBOOKS_NVCR_REGISTRY_LOGIN", "changed")
	if m.nvcrRegistryLogin != "explicit-nvcr_registry_login" {
		t.Fatalf("nvcr_registry_login explicit/capture: %q", m.nvcrRegistryLogin)
	}
}

func TestDownloadAndInstallWfrunInstallationFailures(t *testing.T) {
	for _, mode := range []string{"download error", "download exit", "chmod error", "chmod exit", "verify error", "verify false", "create", "move", "move exit"} {
		t.Run(mode, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			cause := errors.New("injected failure")
			var trace []string
			var gotErr error
			exec := &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				stage := "download"
				if strings.Contains(a.Command, "jq -r") {
					stage = "url"
				}
				if a.Command == wfrunVersionScript {
					stage = "verify"
				}
				if strings.HasPrefix(a.Command, "chmod") {
					stage = "chmod"
				}
				if a.Command == "sudo" {
					stage = "move"
				}
				trace = append(trace, stage)
				if mode == stage+" error" || mode == stage {
					return nil, cause
				}
				code := 0
				if mode == stage+" exit" {
					code = 1
				}
				stdout := ""
				if stage == "url" {
					stdout = "https://tools.example.invalid/runner"
				}
				if stage == "verify" {
					stdout = `{"version":"v4.5.36"}`
					if mode == "verify false" {
						stdout = `{"version":"other"}`
					}
				}
				return &command.ExecuteCommandResult{ExitCode: code, Stdout: stdout}, nil
			}}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				m := &Module{command: exec, featureFlags: featureflags.NewMockFeatureFlags(nil), wfrunResourceBaseURL: "https://tools.example.invalid/resources"}
				m.createDirectoryImpl = func(workflow.Context, *Module, *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
					trace = append(trace, "create")
					if mode == "create" {
						return nil, cause
					}
					return &CreateDirectoryResult{}, nil
				}
				gotErr = downloadAndInstallWfrun(ctx, m, "node", "/tmp/runner", "/bin/runner", "runner", "v4.5.36")
				return nil
			})
			if env.GetWorkflowError() != nil {
				t.Fatal(env.GetWorkflowError())
			}
			if (gotErr == nil) != (mode == "move exit") {
				t.Fatalf("error=%v", gotErr)
			}
			stage := strings.Split(mode, " ")[0]
			want := []string{"url", "download", "chmod", "verify", "create", "move"}
			for i, s := range want {
				if s == stage {
					want = want[:i+1]
					break
				}
			}
			if strings.Join(trace, ",") != strings.Join(want, ",") {
				t.Fatalf("trace=%v want=%v", trace, want)
			}
			if strings.HasSuffix(mode, "error") || mode == "create" || mode == "move" {
				if !errors.Is(gotErr, cause) {
					t.Errorf("lost cause: %v", gotErr)
				}
			}
		})
	}
}

func TestDownloadAndInstallWfrunRetryTiming(t *testing.T) {
	for _, atomic := range []bool{false, true} {
		for _, failure := range []string{"url", "download"} {
			t.Run(fmt.Sprintf("atomic=%t/%s", atomic, failure), func(t *testing.T) {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				requests, downloads := 0, 0
				cause := errors.New("synthetic failure")
				m := &Module{wfrunResourceBaseURL: "https://tools.example.invalid/resources", featureFlags: featureflags.NewMockFeatureFlags(map[string]bool{"wfrun_retry_together": atomic})}
				m.command = &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					if strings.Contains(a.Command, "Authorization:") {
						requests++
						if failure == "url" {
							return nil, cause
						}
						stdout := "https://tools.example.invalid/runner"
						if atomic {
							stdout = `{"requestStatus":{"statusCode":"SUCCESS"},"urls":["https://tools.example.invalid/runner"]}`
						}
						return &command.ExecuteCommandResult{Stdout: stdout}, nil
					}
					downloads++
					if a.Timeout != 700*time.Second {
						t.Errorf("download timeout=%s", a.Timeout)
					}
					return nil, cause
				}}
				m.createDirectoryImpl = func(workflow.Context, *Module, *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
					t.Error("created directory after acquisition failed")
					return nil, nil
				}
				var elapsed time.Duration
				var gotErr error
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					start := workflow.Now(ctx)
					gotErr = downloadAndInstallWfrun(ctx, m, "node", "/tmp/runner", "/bin/runner", "runner", "v4.5.36")
					elapsed = workflow.Now(ctx).Sub(start)
					return nil
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				attempts := 1
				wantElapsed := time.Duration(0)
				if atomic {
					attempts = 3
					wantElapsed = 20 * time.Second
				}
				if requests != attempts || elapsed != wantElapsed || !errors.Is(gotErr, cause) {
					t.Fatalf("requests=%d elapsed=%s err=%v", requests, elapsed, gotErr)
				}
				wantDownloads := 0
				if failure == "download" {
					wantDownloads = attempts
				}
				if downloads != wantDownloads {
					t.Errorf("downloads=%d want=%d", downloads, wantDownloads)
				}
			})
		}
	}
}
