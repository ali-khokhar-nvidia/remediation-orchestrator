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
)

func TestLockGPUServices(t *testing.T) {
	testCases := []struct {
		name           string
		args           *lockGPUServicesArgs
		mockResponses  map[string]*command.ExecuteCommandResult
		mockErrors     map[string]error
		expectError    bool
		errorContains  string
		expectServices []string
	}{
		{
			name: "successful service locking",
			args: &lockGPUServicesArgs{
				nodeID:   "test-node",
				services: []string{"nvidia-persistenced", "nvidia-fabricmanager"},
			},
			mockResponses: map[string]*command.ExecuteCommandResult{
				`run() { systemctl | grep loaded | grep "$1"; }; run nvidia-persistenced`: {
					ExitCode: 0,
					Stdout:   "loaded active running nvidia-persistenced.service",
					Stderr:   "",
				},
				`run() { systemctl | grep loaded | grep "$1"; }; run nvidia-fabricmanager`: {
					ExitCode: 0,
					Stdout:   "loaded active running nvidia-fabricmanager.service",
					Stderr:   "",
				},
				"sudo systemctl stop nvidia-persistenced": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
				"sudo systemctl disable nvidia-persistenced": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
				"sudo systemctl mask nvidia-persistenced": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
				"sudo systemctl stop nvidia-fabricmanager": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
				"sudo systemctl disable nvidia-fabricmanager": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
				"sudo systemctl mask nvidia-fabricmanager": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
			},
			expectError:    false,
			expectServices: []string{"nvidia-persistenced", "nvidia-fabricmanager"},
		},
		{
			name: "service not found",
			args: &lockGPUServicesArgs{
				nodeID:   "test-node",
				services: []string{"nonexistent-service"},
			},
			mockErrors: map[string]error{
				`run() { systemctl | grep loaded | grep "$1"; }; run nonexistent-service`: fmt.Errorf("exit status 1"),
			},
			expectError:    false,
			expectServices: []string{},
		},
		{
			name: "service check failure",
			args: &lockGPUServicesArgs{
				nodeID:   "test-node",
				services: []string{"nvidia-persistenced"},
			},
			mockErrors: map[string]error{
				`run() { systemctl | grep loaded | grep "$1"; }; run nvidia-persistenced`: fmt.Errorf("command failed"),
			},
			expectError:   true,
			errorContains: "failed to check service nvidia-persistenced status",
		},
		{
			name: "service stop failure after retries",
			args: &lockGPUServicesArgs{
				nodeID:   "test-node",
				services: []string{"nvidia-persistenced"},
			},
			mockResponses: map[string]*command.ExecuteCommandResult{
				`run() { systemctl | grep loaded | grep "$1"; }; run nvidia-persistenced`: {
					ExitCode: 0,
					Stdout:   "loaded active running nvidia-persistenced.service",
					Stderr:   "",
				},
			},
			mockErrors: map[string]error{
				"sudo systemctl stop nvidia-persistenced": fmt.Errorf("stop failed"),
			},
			expectError:   true,
			errorContains: "failed to lock service nvidia-persistenced on node test-node after 3 attempts",
		},
		{
			name: "service disable failure after retries",
			args: &lockGPUServicesArgs{
				nodeID:   "test-node",
				services: []string{"nvidia-persistenced"},
			},
			mockResponses: map[string]*command.ExecuteCommandResult{
				`run() { systemctl | grep loaded | grep "$1"; }; run nvidia-persistenced`: {
					ExitCode: 0,
					Stdout:   "loaded active running nvidia-persistenced.service",
					Stderr:   "",
				},
				"sudo systemctl stop nvidia-persistenced": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
			},
			mockErrors: map[string]error{
				"sudo systemctl disable nvidia-persistenced": fmt.Errorf("disable failed"),
			},
			expectError:   true,
			errorContains: "failed to lock service nvidia-persistenced on node test-node after 3 attempts",
		},
		{
			name: "service mask failure after retries",
			args: &lockGPUServicesArgs{
				nodeID:   "test-node",
				services: []string{"nvidia-persistenced"},
			},
			mockResponses: map[string]*command.ExecuteCommandResult{
				`run() { systemctl | grep loaded | grep "$1"; }; run nvidia-persistenced`: {
					ExitCode: 0,
					Stdout:   "loaded active running nvidia-persistenced.service",
					Stderr:   "",
				},
				"sudo systemctl stop nvidia-persistenced": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
				"sudo systemctl disable nvidia-persistenced": {
					ExitCode: 0,
					Stdout:   "",
					Stderr:   "",
				},
			},
			mockErrors: map[string]error{
				"sudo systemctl mask nvidia-persistenced": fmt.Errorf("mask failed"),
			},
			expectError:   true,
			errorContains: "failed to lock service nvidia-persistenced on node test-node after 3 attempts",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			// Create mock command module
			mockCmd := &mockCommandModule{
				executeCommandFunc: func(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					cmd := args.Command
					if len(args.Args) > 0 {
						cmd = cmd + " " + joinArgs(args.Args)
					}
					if err, ok := tc.mockErrors[cmd]; ok {
						fmt.Printf("MOCK ERROR: cmd='%s', err='%v'\n", cmd, err)
						return nil, err
					}
					if result, ok := tc.mockResponses[cmd]; ok {
						fmt.Printf("MOCK RESPONSE: cmd='%s', result='%+v'\n", cmd, result)
						return result, nil
					}
					if strings.Contains(cmd, "systemctl | grep loaded | grep") {
						fmt.Printf("MOCK DEFAULT NOT FOUND: cmd='%s'\n", cmd)
						return &command.ExecuteCommandResult{ExitCode: 1, Stdout: "", Stderr: ""}, nil
					}
					fmt.Printf("MOCK DEFAULT: cmd='%s'\n", cmd)
					return &command.ExecuteCommandResult{ExitCode: 0, Stdout: "", Stderr: ""}, nil
				},
			}

			// Use a real *Module and set its command field to the mock
			mod := &Module{
				command: mockCmd,
			}

			// Execute the workflow
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, err := lockGPUServicesImpl(ctx, mod, tc.args)

				if tc.expectError {
					if err == nil {
						t.Errorf("Expected error but got nil")
						return err
					}
					if tc.errorContains != "" && !contains(err.Error(), tc.errorContains) {
						t.Errorf("Error message doesn't contain expected text. Got: %v, Expected to contain: %v",
							err.Error(), tc.errorContains)
					}
					return err
				}

				if err != nil {
					t.Errorf("Unexpected error: %v", err)
					return err
				}

				if result == nil {
					t.Error("Expected non-nil result")
					return nil
				}

				// Check if the locked services match expectations
				if len(result.lockedServices) != len(tc.expectServices) {
					t.Errorf("Expected %d locked services, got %d", len(tc.expectServices), len(result.lockedServices))
					return nil
				}

				for i, service := range tc.expectServices {
					if result.lockedServices[i] != service {
						t.Errorf("Expected locked service %s at index %d, got %s", service, i, result.lockedServices[i])
					}
				}

				return nil
			})
		})
	}
}
