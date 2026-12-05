// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	reportpkg "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

func TestFieldDiagnosticFailureBoundaries(t *testing.T) {
	for _, gpu := range []bool{false, true} {
		for _, mode := range []string{"registry", "work mkdir", "log mkdir", "rsync", "config", "chmod", "unload", "execute", "timeout", "test identity", "grep", "invalid result", "failed result", "upload"} {
			if !gpu && (mode == "registry" || mode == "test identity" || mode == "invalid result") || gpu && mode == "chmod" {
				continue
			}
			name := mode
			if gpu {
				name = "gpu " + name
			}
			t.Run(name, func(t *testing.T) {
				var suite testsuite.WorkflowTestSuite
				env := suite.NewTestWorkflowEnvironment()
				cause := errors.New("injected failure")
				var trace []string
				var gotErr error
				var report *reportpkg.Report
				var elapsed time.Duration
				unloads, uploads, creates := 0, 0, 0
				executor := &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					joined := a.Command + " " + strings.Join(a.Args, " ")
					stage := ""
					switch {
					case strings.Contains(joined, "sudo rm -f"):
						stage = "cleanup"
					case strings.Contains(joined, "rsync"):
						stage = "rsync"
					case strings.Contains(joined, "blacklist nvidia"):
						stage = "config"
					case strings.Contains(joined, "chmod"):
						stage = "chmod"
					case strings.Contains(joined, "lsmod"):
						stage = "lsmod"
					case strings.Contains(joined, "/unloaddriver.sh"):
						stage = "unload"
						unloads++
					case strings.Contains(joined, "/fieldiag.sh"):
						stage = "execute"
					case strings.Contains(joined, "Final Result: PASS"):
						stage = "grep"
					default:
						t.Errorf("unexpected command %s", joined)
					}
					trace = append(trace, stage)
					if a.NodeID != "node" {
						t.Errorf("node=%s", a.NodeID)
					}
					if stage == "execute" {
						want := 3 * time.Hour
						if gpu {
							want = 11 * time.Hour
						}
						if a.Timeout != want {
							t.Errorf("timeout=%v", a.Timeout)
						}
					}
					if mode == stage {
						return nil, cause
					}
					if mode == "timeout" && stage == "execute" {
						return &command.ExecuteCommandResult{ExitCode: 124, Stderr: "deadline"}, nil
					}
					if stage == "grep" {
						if mode == "invalid result" {
							return &command.ExecuteCommandResult{Stdout: "bad"}, nil
						}
						if mode == "failed result" {
							return &command.ExecuteCommandResult{ExitCode: 1, Stdout: "1"}, nil
						}
						return &command.ExecuteCommandResult{Stdout: "0"}, nil
					}
					return &command.ExecuteCommandResult{}, nil
				}}
				m := &Module{command: executor, gpuFieldDiagSource: "diagnostics.example.invalid::bundle/synthetic"}
				m.createDirectoryImpl = func(_ workflow.Context, _ *Module, _ *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
					creates++
					trace = append(trace, "create")
					if mode == "work mkdir" && creates == 1 || mode == "log mkdir" && creates == 2 {
						return nil, cause
					}
					return &CreateDirectoryResult{}, nil
				}
				m.filetransfer = &recordingFiletransfer{onUpload: func(filetransfer.UploadDirectoryArgs) { uploads++; trace = append(trace, "upload") }}
				if mode == "upload" {
					m.filetransfer.(*recordingFiletransfer).err = cause
				}

				registry := &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{{DatacenterNodeID: "node", Hostname: "host"}}}
				if mode == "registry" {
					registry.Nodes = nil
				}
				m.nodeRegistry = registry
				config := &ClusterConfig{FieldiagSrc: "/source", IstTar: "archive", GpuDriverUnloadWait: "1s"}
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					start := workflow.Now(ctx)
					if mode != "test identity" {
						ctx = workflow.WithValue(ctx, testIDContextKey{}, TestID("id"))
					}
					if gpu {
						result, err := fieldDiagsGpuProdRunbook(ctx, m, &fieldDiagsGpuArgs{config: config, nodeID: "node"})
						gotErr = err
						if result != nil {
							report = result.Results
						}
					} else {
						report, gotErr = runCommonFieldDiagnostics(ctx, m, &fieldDiagsArgs{config: config, nodeID: "node"}, "--mode synthetic", "SYNTHETIC")
					}
					elapsed = workflow.Now(ctx).Sub(start)
					return nil
				})
				if env.GetWorkflowError() != nil {
					t.Fatal(env.GetWorkflowError())
				}
				success := mode == "upload" || mode == "failed result" || gpu && mode == "unload" || !gpu && mode == "grep"
				if success {
					if gotErr != nil || report == nil {
						t.Fatalf("report=%v error=%v", report, gotErr)
					}
					want := "PASS"
					if mode == "failed result" || mode == "grep" {
						want = "FAIL"
					}
					if report.Result != want {
						t.Errorf("result=%s want=%s", report.Result, want)
					}
				} else if gotErr == nil || report != nil {
					t.Fatalf("report=%v error=%v", report, gotErr)
				}
				wantUploads := 0
				if success || gpu && (mode == "grep" || mode == "invalid result") {
					wantUploads = 1
				}
				if uploads != wantUploads {
					t.Errorf("uploads=%d trace=%v", uploads, trace)
				}
				if mode == "unload" {
					if unloads != 5 {
						t.Errorf("unloads=%d", unloads)
					}
					want := time.Duration(0)
					if !gpu {
						want = 4 * time.Second
					}
					if elapsed != want {
						t.Errorf("retry elapsed=%v", elapsed)
					}
				}
				cleanup := gpu && mode != "registry" && mode != "work mkdir" && mode != "log mkdir" && mode != "rsync"
				if cleanup && (len(trace) == 0 || trace[len(trace)-1] != "cleanup") {
					t.Errorf("missing final cleanup: %v", trace)
				}
			})
		}
	}
}
