// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
)

func TestBmcPasswordReset(t *testing.T) {
	tests := []struct {
		name           string
		args           *bmcPasswordResetArgs
		commandResults map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse
		wantErr        bool
		errContains    string
	}{
		{
			name: "ipmitool user list returns EMPTY",
			args: &bmcPasswordResetArgs{
				config: &ClusterConfig{
					BmcRedfishUser: "admin",
				},
				nodeID: "node",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: `run() { sudo ipmitool -L OPERATOR user list 1 | awk '{print $1 " " $2}' | grep "$1" | awk '{print $1}'; }; run`,
					Args:    []string{"admin"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "",
					},
				},
			},
			wantErr:     true,
			errContains: "Failed to read BMC account user ID",
		},
		{
			name: "ipmitool password set fails",
			args: &bmcPasswordResetArgs{
				config: &ClusterConfig{
					BmcRedfishUser: "admin",
				},
				nodeID: "node",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: `run() { sudo ipmitool -L OPERATOR user list 1 | awk '{print $1 " " $2}' | grep "$1" | awk '{print $1}'; }; run`,
					Args:    []string{"admin"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "1",
					},
				},
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: `run() { sudo ipmitool -L OPERATOR user set password "$1" $REDFISH_PASSWORD; }; run`,
					Args:    []string{"1"},
					Environment: map[string]string{
						"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 1,
					},
				},
			},
			wantErr:     true,
			errContains: "Failed to set BMC account password",
		},
		{
			name: "ipmitool enable fails",
			args: &bmcPasswordResetArgs{
				config: &ClusterConfig{
					BmcRedfishUser: "admin",
				},
				nodeID: "node",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: `run() { sudo ipmitool -L OPERATOR user list 1 | awk '{print $1 " " $2}' | grep "$1" | awk '{print $1}'; }; run`,
					Args:    []string{"admin"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "1",
					},
				},
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: `run() { sudo ipmitool -L OPERATOR user set password "$1" $REDFISH_PASSWORD; }; run`,
					Args:    []string{"1"},
					Environment: map[string]string{
						"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
					},
				},
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: "sudo",
					Args:    []string{"ipmitool", "-L", "OPERATOR", "user", "enable", "1"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 1,
					},
				},
			},
			wantErr:     true,
			errContains: "Failed to enable BMC account",
		},
		{
			name: "bmc password reset success",
			args: &bmcPasswordResetArgs{
				config: &ClusterConfig{
					BmcRedfishUser: "admin",
				},
				nodeID: "node",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: `run() { sudo ipmitool -L OPERATOR user list 1 | awk '{print $1 " " $2}' | grep "$1" | awk '{print $1}'; }; run`,
					Args:    []string{"admin"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "1",
					},
				},
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: `run() { sudo ipmitool -L OPERATOR user set password "$1" $REDFISH_PASSWORD; }; run`,
					Args:    []string{"1"},
					Environment: map[string]string{
						"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
					},
				},
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node",
					Command: "sudo",
					Args:    []string{"ipmitool", "-L", "OPERATOR", "user", "enable", "1"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
					},
				},
			},
			wantErr: false,
		},
	}

	testSuite := &testsuite.WorkflowTestSuite{}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			m := &Module{
				command: commandtest.NewMockCommandExecutor(tt.commandResults),
			}

			env.ExecuteWorkflow(func(ctx workflow.Context) (*bmcPasswordResetResult, error) {
				return bmcPasswordResetProdRunbook(ctx, m, tt.args)
			})
			err := env.GetWorkflowError()

			if (err != nil) != tt.wantErr {
				t.Errorf("err was %v but wantErr was %v", err, tt.wantErr)
				return
			}

			if tt.wantErr && !strings.Contains(err.Error(), tt.errContains) {
				t.Errorf("expected error to contain %s but was %s", tt.errContains, err.Error())
			}
		})
	}
}
