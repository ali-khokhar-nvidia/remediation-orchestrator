// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

func TestDiagnosticBoundaryStageOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		final workflow.Version
		want  string
	}{
		{"final reset", 1, "reset,ist,reset,hgx,reset,gpu,reset"},
		{"legacy final reset", workflow.DefaultVersion, "reset,ist,reset,hgx,reset,gpu"},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.OnGetVersion("diag_reset_node", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
			env.OnGetVersion("field_diags_final_reset", workflow.DefaultVersion, workflow.Version(1)).Return(tc.final).Once()
			var events []string
			stage := func(label string) *report.Report {
				events = append(events, label)
				return report.NewReport(report.Report{Result: "PASS"})
			}
			m := &Module{
				powerCycleNodeImpl: func(workflow.Context, *Module, *PowerCycleNodeArgs) (*PowerCycleNodeResult, error) {
					events = append(events, "reset")
					return &PowerCycleNodeResult{Success: true}, nil
				},
				fieldDiagsIstImpl: func(workflow.Context, *Module, *fieldDiagsIstArgs) (*fieldDiagsIstResult, error) {
					return &fieldDiagsIstResult{Results: stage("ist")}, nil
				},
				fieldDiagsHgxImpl: func(workflow.Context, *Module, *fieldDiagsHgxArgs) (*fieldDiagsHgxResult, error) {
					return &fieldDiagsHgxResult{Results: stage("hgx")}, nil
				},
				fieldDiagsGpuImpl: func(workflow.Context, *Module, *fieldDiagsGpuArgs) (*fieldDiagsGpuResult, error) {
					return &fieldDiagsGpuResult{Results: stage("gpu")}, nil
				},
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) (*TestSuiteFieldDiagsResult, error) {
				return testSuiteFieldDiags(ctx, m, &TestSuiteFieldDiagsArgs{config: &ClusterConfig{}, nodeID: "node-1"})
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var result TestSuiteFieldDiagsResult
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatal(err)
			}
			if !result.Healthy {
				t.Errorf("health=%v", result.Healthy)
			}
			if got := strings.Join(events, ","); got != tc.want {
				t.Errorf("events=%s want %s", got, tc.want)
			}
			env.AssertExpectations(t)
		})
	}
}

func TestDiagnosticBoundaryPostCode(t *testing.T) {
	t.Parallel()
	for _, caller := range []string{"direct", "wait", "ensure"} {
		t.Run(caller, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			executor := &mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, result: &command.ExecuteCommandResult{Stdout: "ab"}}
			m := &Module{nodeRegistry: &mockRegistry{node: &noderegistry.DatacenterNode{Hostname: "node.example.test"}}, command: executor, getControlHostImpl: func(workflow.Context, *Module, *getControlHostArgs) (*getControlHostResult, error) {
				return &getControlHostResult{node: &noderegistry.DatacenterNode{DatacenterNodeID: "control-1"}}, nil
			}}
			m.getPostCodeImpl = getPostCodeImpl
			m.waitBootImpl = waitBootImpl
			env.ExecuteWorkflow(func(ctx workflow.Context) (*GetPostCodeResult, error) {
				config := &ClusterConfig{BmcNetwork: "example.test", BmcRedfishUser: "operator"}
				switch caller {
				case "wait":
					result, err := waitBootImpl(ctx, m, &WaitBootArgs{config: config, nodeID: "node-1", targetPost: "ab", maxPolls: 1})
					if err != nil {
						return nil, err
					}
					if !result.Booted {
						return nil, errors.New("boot did not observe configured POST")
					}
					return &GetPostCodeResult{PostCode: result.PostCode}, nil
				case "ensure":
					result, err := ensureBootImpl(ctx, m, &EnsureBootArgs{config: config, nodeID: "node-1", targetPost: "ab", maxPolls: 1, maxRetries: 1})
					if err != nil {
						return nil, err
					}
					if !result.Booted {
						return nil, errors.New("ensure boot did not observe configured POST")
					}
					return &GetPostCodeResult{PostCode: result.PostCode}, nil
				default:
					return getPostCodeImpl(ctx, m, &GetPostCodeArgs{config: config, nodeID: "node-1"})
				}
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var result GetPostCodeResult
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatal(err)
			}
			if result.PostCode != "ab" {
				t.Errorf("code=%q", result.PostCode)
			}
			want := []command.ExecuteCommandArgs{{
				NodeID:  "control-1",
				Command: ipmitoolCommand,
				Args: []string{
					"node.example.test.example.test", "operator", "raw", "0x30", "0x9a",
				},
				Environment: map[string]string{"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}"},
			}}
			if !reflect.DeepEqual(executor.calls, want) {
				t.Errorf("commands=%#v want %#v", executor.calls, want)
			}
		})
	}
}

func TestDiagnosticBoundaryGPUFailureCleanup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, output, wantErr, wantEvents string
		runErr, checkErr                  error
	}{
		{name: "check error", checkErr: errors.New("synthetic check failure"), wantErr: "failed to execute grep command, defaulting to fieldiag fail: synthetic check failure", wantEvents: "run,check,upload,cleanup"},
		{name: "parse error", output: "not-a-code", wantErr: "failed to convert code to int, defaulting to fieldiag fail", wantEvents: "run,check,upload,cleanup"},
		{name: "cancel", runErr: temporal.NewCanceledError("synthetic cancellation"), wantErr: "failed to execute fieldiag script", wantEvents: "run,cleanup"},
		{name: "upload is best effort", output: "0", wantEvents: "run,check,upload,cleanup"},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var events []string
			e := &mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, executeCommandFunc: func(_ workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				switch {
				case strings.Contains(args.Command, "/fieldiag.sh"):
					events = append(events, "run")
					return &command.ExecuteCommandResult{}, tc.runErr
				case strings.Contains(args.Command, "grep -qi"):
					events = append(events, "check")
					return &command.ExecuteCommandResult{Stdout: tc.output}, tc.checkErr
				case strings.HasPrefix(args.Command, "sudo rm -f"):
					events = append(events, "cleanup")
				}
				return &command.ExecuteCommandResult{}, nil
			}}
			m := &Module{gpuFieldDiagSource: "diagnostics.example.invalid::bundle/synthetic", command: e, nodeRegistry: &mockRegistry{node: &noderegistry.DatacenterNode{Hostname: "node.example.test"}}, createDirectoryImpl: mockCreateDirectorySuccess, filetransfer: &recordingFiletransfer{err: errors.New("synthetic upload failure"), onUpload: func(filetransfer.UploadDirectoryArgs) { events = append(events, "upload") }}}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) (*fieldDiagsGpuResult, error) {
				ctx, _ = withTestID(ctx, "diagnostic-boundary")
				return fieldDiagsGpuProdRunbook(ctx, m, &fieldDiagsGpuArgs{config: &ClusterConfig{}, nodeID: "node-1"})
			})
			err := env.GetWorkflowError()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("error=%v want %s", err, tc.wantErr)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(events, ","); got != tc.wantEvents {
				t.Errorf("events=%s want %s", got, tc.wantEvents)
			}
		})
	}
}

func TestDiagnosticBoundaryPostSelectionFailureOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                string
		registry            bool
		nodeErr, controlErr error
		want                string
	}{
		{name: "registry first", want: "node registry is not set"},
		{name: "node first", registry: true, nodeErr: errors.New("node failure"), want: "failed to get node from noderegistry: node failure"},
		{name: "control first", registry: true, controlErr: errors.New("control failure"), want: "failed to get control host: control failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse}
			m := &Module{command: e}
			if tc.registry {
				m.nodeRegistry = &mockRegistry{node: &noderegistry.DatacenterNode{Hostname: "node.example.test"}, err: tc.nodeErr}
			}
			m.getControlHostImpl = func(workflow.Context, *Module, *getControlHostArgs) (*getControlHostResult, error) {
				return &getControlHostResult{node: &noderegistry.DatacenterNode{DatacenterNodeID: "control-1"}}, tc.controlErr
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := getPostCodeImpl(ctx, m, &GetPostCodeArgs{config: &ClusterConfig{}, nodeID: "node-1"})
				return err
			})
			if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error=%v want %q", err, tc.want)
			}
			if len(e.calls) != 0 {
				t.Fatal("failed selection emitted a POST command")
			}
		})
	}
}
