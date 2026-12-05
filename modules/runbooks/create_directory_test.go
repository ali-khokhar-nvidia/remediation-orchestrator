// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
)

func TestCreateDirectory(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name        string
		mockError   error
		wantErr     bool
		errContains string
	}{
		{
			name:    "successful directory creation",
			wantErr: false,
		},
		{
			name:        "command execution error",
			mockError:   fmt.Errorf("execution failed"),
			wantErr:     true,
			errContains: "failed to execute command to create directory",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			dirPath := "/test/directory/path"
			nodeID := "test-node"
			maestroGroup := "test-group"

			// Setup command arguments
			commandArgs := command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: "sudo install -d -o $USER",
				Args: []string{
					"-g", maestroGroup,
					"-m", "775",
					dirPath,
				},
			}
			mockArgs := commandtest.NewMockExecuteCommandArgs(commandArgs)

			// Create mapping with MockCommandResponse
			mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				mockArgs: {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
					},
					Error: tt.mockError,
				},
			}

			mockModule := &Module{
				command:      commandtest.NewMockCommandExecutor(mapping),
				maestroGroup: maestroGroup,
			}

			// Execute the workflow
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := CreateDirectoryProdRunbook(ctx, mockModule, &CreateDirectoryArgs{
					nodeID:  NodeID(nodeID),
					dirPath: dirPath,
				})
				return err
			})

			// Get the result
			err := env.GetWorkflowError()

			// Check error case
			if (err != nil) != tt.wantErr {
				t.Errorf("CreateDirectory() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			// Check error message if expecting an error
			if tt.wantErr && tt.errContains != "" && (err == nil || !strings.Contains(err.Error(), tt.errContains)) {
				t.Errorf("CreateDirectory() error = %v, should contain %v", err, tt.errContains)
			}
		})
	}
}
