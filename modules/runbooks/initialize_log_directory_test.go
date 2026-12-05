// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func TestInitializeLogDirectory(t *testing.T) {
	t.Parallel()

	ts := testsuite.WorkflowTestSuite{}

	testCases := []struct {
		name            string
		nodeIsReachable bool
		commandSucceeds bool
	}{
		{
			name:            "node is reachable and command succeeds",
			nodeIsReachable: true,
			commandSucceeds: true,
		},
		{
			name:            "node is reachable and command fails",
			nodeIsReachable: true,
			commandSucceeds: false,
		},
		{
			name:            "node is unreachable",
			nodeIsReachable: false,
			commandSucceeds: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			// Test case setup
			env := ts.NewTestWorkflowEnvironment()
			cluster := CreateMockCluster(t, env)
			n := cluster.AddNode("node1234", "node-hostname")

			if testCase.nodeIsReachable {
				var commandResult basicCommandHandlerResult
				if testCase.commandSucceeds {
					commandResult = basicCommandHandlerResult{
						stdout: "Directory created successfully",
					}
				} else {
					commandResult = basicCommandHandlerResult{
						stderr:   "Failed to create directory",
						exitCode: 1,
					}
				}
				n.AddBasicCommandHandler(`sudo install -d -o $USER -m 1770 /tmp/maestro-logs/default-test-run-id`, commandResult)
			} else {
				n.SetOfflineForDuration(1000 * time.Hour)
			}

			mockModule := &Module{
				command:      cluster,
				nodeRegistry: cluster.BuildMockNodeRegistry(),
			}

			config := &ClusterConfig{
				LogOutputBasePath: "/tmp/maestro-logs",
			}

			// Test case expectations
			workflowShouldSucceed := testCase.nodeIsReachable && testCase.commandSucceeds

			// Test case execution
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := initializeLogDirectoryImpl(ctx, mockModule, &initializeLogDirectoryArgs{
					config: config,
					nodeID: n.nodeID,
				})
				return err
			})

			// Test case assertions
			err := env.GetWorkflowError()
			if workflowShouldSucceed {
				if err != nil {
					t.Errorf("expected workflow to succeed, but it failed with %v", err)
				}
			} else {
				if err == nil {
					t.Errorf("expected workflow to fail, but it succeeded")
				}
			}
		})
	}
}
