// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
)

func TestTriageBmcReset(t *testing.T) {
	config := &ClusterConfig{
		ClusterID:        "test-cluster",
		BmcNetwork:       "mgmt",
		BmcRedfishUser:   "admin",
		HardwareModel:    "H100",
		ArtifactoryUser:  "testuser",
		ControlHostnames: []NodeHostname{"control-host1"},
	}

	tests := []struct {
		name                 string
		triageArgs           TriageBmcResetArgs
		registryNodes        []*noderegistry.DatacenterNode
		getNodeErr           error
		getNodeByHostnameErr error
		commandResults       map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse
		healthCheckErr       error
		healthCheckPass      bool
		wantErr              bool
		expectedErr          error
		expectedSuccess      bool
	}{
		{
			name: "successful bmc reset with passing health check",
			triageArgs: TriageBmcResetArgs{
				config: config,
				nodeID: "node1",
			},
			registryNodes: []*noderegistry.DatacenterNode{
				{
					DatacenterNodeID: "node1",
					ClusterID:        "test-cluster",
					Hostname:         "test-node",
				},
				{
					DatacenterNodeID: "control-node1",
					ClusterID:        "test-cluster",
					Hostname:         "control-host1",
				},
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"mc",
						"reset",
						"cold",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "Success",
					},
				},
			},
			healthCheckPass: true,
			wantErr:         false,
			expectedSuccess: true,
		},
		{
			name: "successful bmc reset but failing health check",
			triageArgs: TriageBmcResetArgs{
				config: config,
				nodeID: "node1",
			},
			registryNodes: []*noderegistry.DatacenterNode{
				{
					DatacenterNodeID: "node1",
					ClusterID:        "test-cluster",
					Hostname:         "test-node",
				},
				{
					DatacenterNodeID: "control-node1",
					ClusterID:        "test-cluster",
					Hostname:         "control-host1",
				},
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"mc",
						"reset",
						"cold",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "Success",
					},
				},
			},
			healthCheckPass: false,
			wantErr:         false,
			expectedSuccess: false,
		},
		{
			name: "config is nil",
			triageArgs: TriageBmcResetArgs{
				config: nil,
				nodeID: "node1",
			},
			wantErr:     true,
			expectedErr: fmt.Errorf("config cannot be nil"),
		},
		{
			name: "nodeID is empty",
			triageArgs: TriageBmcResetArgs{
				config: config,
				nodeID: "",
			},
			wantErr:     true,
			expectedErr: fmt.Errorf("nodeID cannot be empty"),
		},
		{
			name: "get node failure",
			triageArgs: TriageBmcResetArgs{
				config: config,
				nodeID: "node1",
			},
			getNodeErr:  fmt.Errorf("unexpected error"),
			wantErr:     true,
			expectedErr: fmt.Errorf("failed to get node: unexpected error"),
		},
		{
			name: "get control host failure",
			triageArgs: TriageBmcResetArgs{
				config: config,
				nodeID: "node1",
			},
			registryNodes: []*noderegistry.DatacenterNode{
				{
					DatacenterNodeID: "node1",
					ClusterID:        "test-cluster",
					Hostname:         "test-node",
				},
			},
			wantErr:     true,
			expectedErr: fmt.Errorf("failed to get control host: failed to get control host"),
		},
		{
			name: "get control host from noderegistry failure",
			triageArgs: TriageBmcResetArgs{
				config: config,
				nodeID: "node1",
			},
			registryNodes: []*noderegistry.DatacenterNode{
				{
					DatacenterNodeID: "node1",
					ClusterID:        "test-cluster",
					Hostname:         "test-node",
				},
			},
			getNodeByHostnameErr: fmt.Errorf("registry error"),
			wantErr:              true,
			expectedErr:          fmt.Errorf("failed to get control host from noderegistry: registry error"),
		},
		{
			name: "bmc reset command failure",
			triageArgs: TriageBmcResetArgs{
				config: config,
				nodeID: "node1",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"mc",
						"reset",
						"cold",
					},
				}): {
					Error: fmt.Errorf("command execution failed"),
				},
			},
			wantErr:     true,
			expectedErr: fmt.Errorf("failed to reset BMC: command execution failed"),
		},
		{
			name: "health check failure after bmc reset",
			triageArgs: TriageBmcResetArgs{
				config: config,
				nodeID: "node1",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"mc",
						"reset",
						"cold",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "Success",
					},
				},
			},
			healthCheckErr: fmt.Errorf("health check failed"),
			wantErr:        true,
			expectedErr:    fmt.Errorf("failed to run health check after BMC reset: health check failed; RMA required"),
		},
	}

	ts := testsuite.WorkflowTestSuite{}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := ts.NewTestWorkflowEnvironment()

			mockExecutor := commandtest.NewMockCommandExecutor(tc.commandResults)
			module := &Module{
				command: mockExecutor,
				nodeRegistry: &noderegistry.MockNodeRegistry{
					Nodes:                tc.registryNodes,
					GetNodeErr:           tc.getNodeErr,
					GetNodeByHostnameErr: tc.getNodeByHostnameErr,
				},
				healthCheckImpl: func(ctx workflow.Context, m *Module, args *HealthCheckArgs) (*HealthCheckResult, error) {
					if tc.healthCheckErr != nil {
						return nil, tc.healthCheckErr
					}
					result := "FAIL"
					if tc.healthCheckPass {
						result = "PASS"
					}
					return &HealthCheckResult{
						Results: &ResultsReport{
							Result: result,
						},
					}, nil
				},
			}

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, err := triageBmcResetProdRunbook(ctx, module, &tc.triageArgs)

				if tc.wantErr {
					if err == nil {
						t.Error("expected error but got none")
					} else if err.Error() != tc.expectedErr.Error() {
						t.Errorf("expected error %q but got %q", tc.expectedErr, err.Error())
					}
				} else {
					if err != nil {
						t.Errorf("unexpected error: %v", err)
					} else {
						if result.Success != tc.expectedSuccess {
							t.Errorf("expected Success=%v but got Success=%v", tc.expectedSuccess, result.Success)
						}
					}
				}
				return nil
			})
		})
	}
}
