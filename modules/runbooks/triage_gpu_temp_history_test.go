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

func TestTriageGpuTempHistory(t *testing.T) {
	config := &ClusterConfig{
		ClusterID:        "test-cluster",
		BmcNetwork:       "mgmt",
		BmcRedfishUser:   "admin",
		BmcRoute:         "198.18.0.0/15",
		ControlHostnames: []NodeHostname{"control-host1"},
	}

	tests := []struct {
		name                 string
		triageArgs           TriageGpuTempHistoryArgs
		registryNodes        []*noderegistry.DatacenterNode
		getNodeErr           error
		getNodeByHostnameErr error
		commandResults       map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse
		bmcPasswordResetErr  error
		healthCheckErr       error
		healthCheckPass      bool
		wantErr              bool
		expectedErr          string
		expectedSuccess      bool
	}{
		{
			name: "successful gpu temp history triage with passing health check",
			triageArgs: TriageGpuTempHistoryArgs{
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
				// Control host route check with JSON output
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   `[{"dst":"198.18.0.0/15","gateway":"198.51.100.1","dev":"eth0"}]`,
					},
				},
				// SEL clear command with environment variable for password
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"sel", "clear",
					},
					Environment: map[string]string{
						"REDFISH_PASSWORD": "redfish-password",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "Clearing SEL",
					},
				},
			},
			healthCheckPass: true,
			wantErr:         false,
			expectedSuccess: true,
		},
		{
			name: "successful gpu temp history triage with failing health check",
			triageArgs: TriageGpuTempHistoryArgs{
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
				// Control host route check with JSON output
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   `[{"dst":"198.18.0.0/15","gateway":"198.51.100.1","dev":"eth0"}]`,
					},
				},
				// SEL clear command with environment variable for password
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"sel", "clear",
					},
					Environment: map[string]string{
						"REDFISH_PASSWORD": "redfish-password",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "Clearing SEL",
					},
				},
			},
			healthCheckPass: false,
			wantErr:         false,
			expectedSuccess: false,
		},
		{
			name: "nil config error",
			triageArgs: TriageGpuTempHistoryArgs{
				config: nil,
				nodeID: "node1",
			},
			wantErr:     true,
			expectedErr: "config cannot be nil",
		},
		{
			name: "empty nodeId error",
			triageArgs: TriageGpuTempHistoryArgs{
				config: config,
				nodeID: "",
			},
			wantErr:     true,
			expectedErr: "nodeId cannot be empty",
		},
		{
			name: "bmc password reset failure",
			triageArgs: TriageGpuTempHistoryArgs{
				config: config,
				nodeID: "node1",
			},
			bmcPasswordResetErr: fmt.Errorf("password reset failed"),
			wantErr:             true,
			expectedErr:         "BMC password reset failed: password reset failed",
		},
		{
			name: "nil nodeRegistry error",
			triageArgs: TriageGpuTempHistoryArgs{
				config: config,
				nodeID: "node1",
			},
			wantErr:     true,
			expectedErr: "module does not have a nodeRegistry set",
		},
		{
			name: "get node from registry failure",
			triageArgs: TriageGpuTempHistoryArgs{
				config: config,
				nodeID: "node1",
			},
			getNodeErr:  fmt.Errorf("node not found"),
			wantErr:     true,
			expectedErr: "failed to get node from noderegistry: node not found",
		},
		{
			name: "control host has no matching route",
			triageArgs: TriageGpuTempHistoryArgs{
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
				// Control host route check with JSON output but no matching route
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   `[{"dst":"203.0.113.0/24","gateway":"198.51.100.1","dev":"eth0"}]`,
					},
				},
			},
			wantErr:     true,
			expectedErr: "failed to get control host: no valid control host found",
		},
		{
			name: "get control host failure - invalid JSON",
			triageArgs: TriageGpuTempHistoryArgs{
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
				// Control host route check with invalid JSON
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "invalid json",
					},
				},
			},
			wantErr:     true,
			expectedErr: "failed to get control host: no valid control host found",
		},
		{
			name: "missing redfish password secret",
			triageArgs: TriageGpuTempHistoryArgs{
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
				// Control host route check
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   `[{"dst":"198.18.0.0/15","gateway":"198.51.100.1","dev":"eth0"}]`,
					},
				},
			},
			wantErr:     true,
			expectedErr: "required secret REDFISH_PASSWORD not set",
		},
		{
			name: "ipmitool sel clear command failure",
			triageArgs: TriageGpuTempHistoryArgs{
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
				// Control host route check
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   `[{"dst":"198.18.0.0/15","gateway":"198.51.100.1","dev":"eth0"}]`,
					},
				},
				// SEL clear command with environment variable for password
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"sel", "clear",
					},
					Environment: map[string]string{
						"REDFISH_PASSWORD": "redfish-password",
					},
				}): {
					Error: fmt.Errorf("ipmitool command failed"),
				},
			},
			wantErr:     true,
			expectedErr: "failed to execute ipmitool sel clear command: ipmitool command failed",
		},
		{
			name: "ipmitool sel clear command non-zero exit code",
			triageArgs: TriageGpuTempHistoryArgs{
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
				// Control host route check
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   `[{"dst":"198.18.0.0/15","gateway":"198.51.100.1","dev":"eth0"}]`,
					},
				},
				// SEL clear command with environment variable for password
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"sel", "clear",
					},
					Environment: map[string]string{
						"REDFISH_PASSWORD": "redfish-password",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 1,
						Stderr:   "Error clearing SEL",
					},
				},
			},
			wantErr:     true,
			expectedErr: "ipmitool sel clear failed with exit code 1",
		},
		{
			name: "health check error",
			triageArgs: TriageGpuTempHistoryArgs{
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
				// Control host route check
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   `[{"dst":"198.18.0.0/15","gateway":"198.51.100.1","dev":"eth0"}]`,
					},
				},
				// SEL clear command
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control-node1",
					Command: ipmitoolCommand,
					Args: []string{
						"test-node.mgmt", "admin",
						"sel", "clear",
					},
					Environment: map[string]string{
						"REDFISH_PASSWORD": "redfish-password",
					},
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: 0,
						Stdout:   "Clearing SEL",
					},
				},
			},
			healthCheckErr: fmt.Errorf("health check timeout"),
			wantErr:        true,
			expectedErr:    "health check failed with error: health check timeout",
		},
	}

	ts := testsuite.WorkflowTestSuite{}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := ts.NewTestWorkflowEnvironment()

			mockExecutor := commandtest.NewMockCommandExecutor(tc.commandResults)

			var nodeRegistry noderegistry.NodeRegistry
			if tc.name != "nil nodeRegistry error" {
				nodeRegistry = &noderegistry.MockNodeRegistry{
					Nodes:                tc.registryNodes,
					GetNodeErr:           tc.getNodeErr,
					GetNodeByHostnameErr: tc.getNodeByHostnameErr,
				}
			}

			module := &Module{
				command:      mockExecutor,
				nodeRegistry: nodeRegistry,
				bmcPasswordResetImpl: func(ctx workflow.Context, m *Module, args *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
					if tc.bmcPasswordResetErr != nil {
						return nil, tc.bmcPasswordResetErr
					}
					return &bmcPasswordResetResult{}, nil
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
				result, err := triageGpuTempHistoryProdRunbook(ctx, module, &tc.triageArgs)

				if tc.wantErr {
					if err == nil {
						t.Error("expected error but got none")
					} else if err.Error() != tc.expectedErr {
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
