// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

func TestDcgmValidationImpl(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name                 string
		args                 *DcgmValidationArgs
		wfrunExecImplResult  *wfrunExecResult
		wfrunExecImplError   error
		wantError            bool
		expectedErrorMessage string
		expectedResult       *DcgmValidationResult
	}{
		{
			name: "successful DCGM validation",
			args: &DcgmValidationArgs{
				config: &ClusterConfig{
					DcgmImage: &ImageConfig{
						Host: "registry.example.test",
						Org:  "org",
						Team: "team",
						Name: "dcgm",
						Tag:  "latest",
					},
				},
				nodeID:     NodeID("node-001"),
				screenTest: false,
				runLevel:   1,
			},
			wfrunExecImplResult: &wfrunExecResult{
				resultsReport: report.NewReport(report.Report{
					Result: "PASS",
				}),
			},
			wfrunExecImplError: nil,
			wantError:          false,
			expectedResult: &DcgmValidationResult{
				Results: report.NewReport(report.Report{
					Result: "PASS",
				}),
			},
		},
		{
			name: "successful DCGM validation with Mellanox devices",
			args: &DcgmValidationArgs{
				config: &ClusterConfig{
					DcgmImage: &ImageConfig{
						Host: "registry.example.test",
						Org:  "org",
						Team: "team",
						Name: "dcgm",
						Tag:  "latest",
					},
					MellanoxVisibleDevices: "0,1",
				},
				nodeID:     NodeID("node-002"),
				screenTest: true,
				runLevel:   3,
			},
			wfrunExecImplResult: &wfrunExecResult{
				resultsReport: report.NewReport(report.Report{
					Result: "PASS",
				}),
			},
			wfrunExecImplError: nil,
			wantError:          false,
			expectedResult: &DcgmValidationResult{
				Results: report.NewReport(report.Report{
					Result: "PASS",
				}),
			},
		},
		{
			name: "missing DCGM image configuration",
			args: &DcgmValidationArgs{
				config: &ClusterConfig{
					DcgmImage: nil,
				},
				nodeID:     NodeID("node-003"),
				screenTest: false,
				runLevel:   1,
			},
			wantError:            true,
			expectedErrorMessage: "DCGM image configuration is required",
		},
		{
			name: "failed to get image path",
			args: &DcgmValidationArgs{
				config: &ClusterConfig{
					DcgmImage: &ImageConfig{
						Host: "", // Empty host will cause GetFullImagePath to fail
						Org:  "org",
						Team: "team",
						Name: "dcgm",
						Tag:  "latest",
					},
				},
				nodeID:     NodeID("node-004"),
				screenTest: false,
				runLevel:   2,
			},
			wantError:            true,
			expectedErrorMessage: "failed to get DCGM image path",
		},
		{
			name: "wfrunExecImpl execution failure",
			args: &DcgmValidationArgs{
				config: &ClusterConfig{
					DcgmImage: &ImageConfig{
						Host: "registry.example.test",
						Org:  "org",
						Team: "team",
						Name: "dcgm",
						Tag:  "latest",
					},
				},
				nodeID:     NodeID("node-005"),
				screenTest: false,
				runLevel:   1,
			},
			wfrunExecImplError:   errors.New("wfrun execution failed"),
			wantError:            true,
			expectedErrorMessage: "failed to execute DCGM validation",
		},
	}

	// Add EUD restriction test cases
	eudRestrictionTestCases := []struct {
		name                string
		args                *DcgmValidationArgs
		expectedCommandPart string
		wantError           bool
	}{
		{
			name: "Cloud/VM environment with EUD restrictions",
			args: &DcgmValidationArgs{
				config: &ClusterConfig{
					DCGMEUDRestrictions: "run_tests=compute,high_vf,memory,misc",
					DcgmImage: &ImageConfig{
						Host: "registry.example.test",
						Org:  "org",
						Team: "team",
						Name: "dcgm",
						Tag:  "latest",
					},
				},
				nodeID:     NodeID("node-cloud"),
				screenTest: false,
				runLevel:   4,
			},
			expectedCommandPart: `-p "nvbandwidth.is_allowed=false;eud.passthrough_args='run_tests=compute,high_vf,memory,misc'"`,
			wantError:           false,
		},
		{
			name: "Custom EUD restrictions",
			args: &DcgmValidationArgs{
				config: &ClusterConfig{
					DCGMEUDRestrictions: "run_tests=compute,memory",
					DcgmImage: &ImageConfig{
						Host: "registry.example.test",
						Org:  "org",
						Team: "team",
						Name: "dcgm",
						Tag:  "latest",
					},
				},
				nodeID:     NodeID("node-custom"),
				screenTest: false,
				runLevel:   4,
			},
			expectedCommandPart: `-p "nvbandwidth.is_allowed=false;eud.passthrough_args='run_tests=compute,memory'"`,
			wantError:           false,
		},
		{
			name: "Bare metal environment - no EUD restrictions",
			args: &DcgmValidationArgs{
				config: &ClusterConfig{
					DCGMEUDRestrictions: "", // Empty = no restrictions
					DcgmImage: &ImageConfig{
						Host: "registry.example.test",
						Org:  "org",
						Team: "team",
						Name: "dcgm",
						Tag:  "latest",
					},
				},
				nodeID:     NodeID("node-baremetal"),
				screenTest: false,
				runLevel:   4,
			},
			expectedCommandPart: `-p "nvbandwidth.is_allowed=false"`,
			wantError:           false,
		},
	}

	testSuite := &testsuite.WorkflowTestSuite{}

	// Test EUD restriction cases
	for _, eudTestCase := range eudRestrictionTestCases {
		eudTestCase := eudTestCase
		t.Run(eudTestCase.name, func(t *testing.T) {
			t.Parallel()

			env := testSuite.NewTestWorkflowEnvironment()
			env.OnGetVersion("runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 2).Return(workflow.DefaultVersion)

			mockModule := &Module{}
			mockModule.wfrunExecImpl = func(ctx workflow.Context, m *Module, args *wfrunExecArgs) (*wfrunExecResult, error) {
				// Verify the command contains the expected EUD restriction parameters
				if !strings.Contains(args.options.Command, eudTestCase.expectedCommandPart) {
					return nil, fmt.Errorf("expected command to contain %s, got: %s", eudTestCase.expectedCommandPart, args.options.Command)
				}

				return &wfrunExecResult{
					resultsReport: report.NewReport(report.Report{
						Result: "PASS",
					}),
				}, nil
			}

			env.ExecuteWorkflow(func(ctx workflow.Context) (*DcgmValidationResult, error) {
				return dcgmValidationImpl(ctx, mockModule, eudTestCase.args)
			})

			var result *DcgmValidationResult
			err := env.GetWorkflowResult(&result)

			if eudTestCase.wantError {
				if err == nil {
					t.Errorf("expected error but got none")
				}
			} else {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				if result == nil || result.Results == nil || result.Results.Result != "PASS" {
					t.Errorf("expected successful result")
				}
			}
		})
	}

	// Original test cases
	for _, testCase := range testCases {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			env := testSuite.NewTestWorkflowEnvironment()
			env.OnGetVersion("runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 2).Return(workflow.DefaultVersion)

			// Set up mock module with wfrunExecImpl
			mockModule := &Module{}
			mockModule.wfrunExecImpl = func(ctx workflow.Context, m *Module, args *wfrunExecArgs) (*wfrunExecResult, error) {
				if testCase.wfrunExecImplError != nil {
					return nil, testCase.wfrunExecImplError
				}

				// Validate that wfrunExecArgs are set correctly
				// Since test configs don't set EUD restrictions, expect nvbandwidth.is_allowed=false only
				expectedCommand := fmt.Sprintf("PATH=/opt/bin/shims:$PATH; dcgmi diag -r %d -p \"nvbandwidth.is_allowed=false\" -j -v > /logs/dcgmi.json; python3 /opt/dcgm_diag/dcgmdiag.py -v -r %d", testCase.args.runLevel, testCase.args.runLevel)
				if args.options.Command != expectedCommand {
					return nil, fmt.Errorf("unexpected command: got %s, want %s", args.options.Command, expectedCommand)
				}

				if args.options.Name != "dcgm" {
					return nil, fmt.Errorf("unexpected name: got %s, want dcgm", args.options.Name)
				}

				if args.options.Timeout != 180*time.Minute {
					return nil, fmt.Errorf("unexpected timeout: got %v, want %v", args.options.Timeout, 180*time.Minute)
				}

				// For validation purposes, we need to construct the expected image path
				expectedImagePath, err := testCase.args.config.DcgmImage.GetFullImagePath()
				if err != nil {
					// If GetFullImagePath fails, that's expected for some test cases
					return nil, err
				}
				expectedImage := fmt.Sprintf("docker://%s", expectedImagePath)
				if args.options.Image != expectedImage {
					return nil, fmt.Errorf("unexpected image: got %s, want %s", args.options.Image, expectedImage)
				}

				// Validate environment variables
				if testCase.args.config.MellanoxVisibleDevices != "" {
					if args.options.EnvironmentVars["MELLANOX_VISIBLE_DEVICES"] != testCase.args.config.MellanoxVisibleDevices {
						return nil, fmt.Errorf("unexpected MELLANOX_VISIBLE_DEVICES: got %s, want %s",
							args.options.EnvironmentVars["MELLANOX_VISIBLE_DEVICES"],
							testCase.args.config.MellanoxVisibleDevices)
					}
				} else {
					if val, exists := args.options.EnvironmentVars["MELLANOX_VISIBLE_DEVICES"]; exists {
						return nil, fmt.Errorf("unexpected MELLANOX_VISIBLE_DEVICES set: %s", val)
					}
				}

				return testCase.wfrunExecImplResult, nil
			}

			// Execute the workflow with real workflow context
			env.ExecuteWorkflow(func(ctx workflow.Context) (*DcgmValidationResult, error) {
				return dcgmValidationImpl(ctx, mockModule, testCase.args)
			})

			// Get and validate results
			var result *DcgmValidationResult
			err := env.GetWorkflowResult(&result)

			if testCase.wantError {
				if err == nil {
					t.Errorf("expected error but got none")
					return
				}
				if !strings.Contains(err.Error(), testCase.expectedErrorMessage) {
					t.Errorf("expected error to contain %q, got %q", testCase.expectedErrorMessage, err.Error())
				}
				return
			}

			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}

			if result == nil {
				t.Error("expected result, got nil")
				return
			}

			if testCase.expectedResult != nil {
				if result.Results == nil && testCase.expectedResult.Results != nil {
					t.Error("expected Results to be set, got nil")
					return
				}
				if result.Results != nil && testCase.expectedResult.Results != nil {
					if result.Results.Result != testCase.expectedResult.Results.Result {
						t.Errorf("expected Results.Result %q, got %q", testCase.expectedResult.Results.Result, result.Results.Result)
					}
				}
			}
		})
	}
}
