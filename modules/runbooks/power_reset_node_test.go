// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
)

func TestPowerResetNode(t *testing.T) {
	nodes := []*noderegistry.DatacenterNode{
		{
			DatacenterNodeID: "node1",
			Hostname:         "host1.bmc.net",
		},
		{
			DatacenterNodeID: "control_host",
			Hostname:         "control_host",
		},
	}
	config := &ClusterConfig{
		ControlHostnames: []NodeHostname{"control_host"},
		BmcRedfishUser:   "user",
		BmcNetwork:       "bmc.net",
		BmcRoute:         "198.18.0.0/16",
	}
	nodeRegistry := &noderegistry.MockNodeRegistry{Nodes: nodes}
	tests := []struct {
		name                 string
		args                 PowerResetNodeArgs
		commandResults       map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse
		prepareTestRunnerErr error
		bmcPasswordResetErr  error
		wantErr              bool
		wantSuccess          bool
	}{
		{
			name: "successful power reset",
			args: PowerResetNodeArgs{
				config: config,
				nodeID: "node1",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control_host",
					Command: "ip",
					Args:    []string{"--json", "route"},
				}): {
					Result: &command.ExecuteCommandResult{ExitCode: 0, Stdout: `[{"dst":"198.18.0.0/16","gateway":"192.0.2.10","dev":"eth0","flags":[]}]`},
				},
				// Power reset command
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control_host",
					Command: ipmitoolCommand,
					Args: []string{
						"host1.bmc.net", "user",
						"chassis", "power", "reset",
					},
				}): {
					Result: &command.ExecuteCommandResult{ExitCode: 0},
				},
				// Uptime check after reboot confirmed
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node1",
					Command: "cat",
					Args:    []string{"/proc/uptime"},
				}): {
					Result: &command.ExecuteCommandResult{ExitCode: 0, Stdout: "5.00 4.50\n"},
				},
			},
			prepareTestRunnerErr: nil,
			wantErr:              false,
			wantSuccess:          true,
		},
		{
			name: "power reset command fails",
			args: PowerResetNodeArgs{
				config: &ClusterConfig{},
				nodeID: "node1",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control_host",
					Command: ipmitoolCommand,
					Args: []string{
						"host1.bmc.net", "user",
						"chassis", "power", "reset",
					},
				}): {
					Result: &command.ExecuteCommandResult{ExitCode: 1},
				},
			},
			prepareTestRunnerErr: nil,
			wantErr:              true,
			wantSuccess:          false,
		},
		{
			name: "node never comes back online",
			args: PowerResetNodeArgs{
				config: &ClusterConfig{},
				nodeID: "node1",
			},
			commandResults: func() map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse {
				results := make(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse)
				// Power reset command succeeds
				results[commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control_host",
					Command: ipmitoolCommand,
					Args: []string{
						"host1.bmc.net", "user",
						"chassis", "power", "reset",
					},
				})] = &commandtest.MockCommandResponse{
					Result: &command.ExecuteCommandResult{ExitCode: 0},
				}
				// All poll attempts fail
				for i := 0; i < 60; i++ {
					results[commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
						NodeID:  "control_host",
						Command: "echo",
						Args:    []string{fmt.Sprintf("test%d", i)},
					})] = &commandtest.MockCommandResponse{
						Result: &command.ExecuteCommandResult{ExitCode: 1},
					}
				}
				return results
			}(),
			prepareTestRunnerErr: nil,
			wantErr:              true,
			wantSuccess:          false,
		},
		{
			name: "prepareTestRunner returns error",
			args: PowerResetNodeArgs{
				config: &ClusterConfig{},
				nodeID: "node1",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				// Power reset command
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control_host",
					Command: ipmitoolCommand,
					Args: []string{
						"host1.bmc.net", "user",
						"chassis", "power", "reset",
					},
				}): {
					Result: &command.ExecuteCommandResult{ExitCode: 0},
				},
				// Poll reboot command (first attempt)
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control_host",
					Command: "echo",
					Args:    []string{"test0"},
				}): {
					Result: &command.ExecuteCommandResult{ExitCode: 0},
				},
			},
			prepareTestRunnerErr: fmt.Errorf("prepareTestRunner failed"),
			wantErr:              true,
			wantSuccess:          false,
		},
		{
			name: "bmc password reset fails",
			args: PowerResetNodeArgs{
				config: config,
				nodeID: "node1",
			},
			commandResults: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				// Power reset command
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "control_host",
					Command: ipmitoolCommand,
					Args: []string{
						"host1.bmc.net", "user",
						"chassis", "power", "reset",
					},
				}): {
					Result: &command.ExecuteCommandResult{ExitCode: 0},
				},
				// Uptime check after reboot confirmed
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "node1",
					Command: "cat",
					Args:    []string{"/proc/uptime"},
				}): {
					Result: &command.ExecuteCommandResult{ExitCode: 0, Stdout: "5.00 4.50\n"},
				},
			},
			prepareTestRunnerErr: nil,
			bmcPasswordResetErr:  fmt.Errorf("failed to reset BMC password"),
			wantErr:              false,
			wantSuccess:          true,
		},
	}

	ts := &testsuite.WorkflowTestSuite{}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := ts.NewTestWorkflowEnvironment()
			mockExecutor := commandtest.NewMockCommandExecutor(tt.commandResults)
			module := &Module{command: mockExecutor, featureFlags: featureflags.NewMockFeatureFlags(nil)}
			module.nodeRegistry = nodeRegistry

			// Set a default implementation for prepareTestRunnerImpl
			module.prepareTestRunnerImpl = func(ctx workflow.Context, m *Module, args *prepareTestRunnerArgs) (*prepareTestRunnerResult, error) {
				if tt.prepareTestRunnerErr != nil {
					return nil, tt.prepareTestRunnerErr
				}
				return &prepareTestRunnerResult{}, nil
			}
			module.bmcPasswordResetImpl = func(ctx workflow.Context, m *Module, args *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
				if tt.bmcPasswordResetErr != nil {
					return nil, tt.bmcPasswordResetErr
				}
				return &bmcPasswordResetResult{}, nil
			}
			module.getControlHostImpl = func(ctx workflow.Context, m *Module, args *getControlHostArgs) (*getControlHostResult, error) {
				// Return the control host from the mock cluster
				for _, hostname := range args.config.ControlHostnames {
					node := &noderegistry.DatacenterNode{
						DatacenterNodeID: "control_host",
						Hostname:         string(hostname),
					}
					return &getControlHostResult{
						node: node,
					}, nil
				}
				return nil, fmt.Errorf("no control host found")
			}

			// Create a workflow that calls powerResetNode
			workflowFn := func(ctx workflow.Context) (*PowerResetNodeResult, error) {
				return powerResetNode(ctx, module, &tt.args)
			}

			// Execute the workflow
			env.ExecuteWorkflow(workflowFn)

			// Get the result
			var result *PowerResetNodeResult
			var err error
			env.GetWorkflowResult(&result)
			err = env.GetWorkflowError()

			if tt.wantErr {
				if err == nil {
					t.Error("expected error but got nil")
				}
				if result != nil {
					t.Error("expected nil result but got non-nil")
				}
			} else {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
					return
				}
				if result == nil {
					t.Error("expected non-nil result but got nil")
					return
				}
				if result.Success != tt.wantSuccess {
					t.Errorf("got Success=%v, want Success=%v", result.Success, tt.wantSuccess)
				}
			}
		})
	}
}
