// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

type hostSelectionRegistry struct {
	*noderegistry.MockNodeRegistry
	lookup func(workflow.Context, string) (*noderegistry.DatacenterNode, error)
}

func (r *hostSelectionRegistry) GetNodeByHostname(ctx workflow.Context, _ string, name string) (*noderegistry.DatacenterNode, error) {
	return r.lookup(ctx, name)
}

func TestHostPreparationControlNamesWiring(t *testing.T) {
	t.Parallel()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		for _, names := range [][]NodeHostname{nil, {}, {"first", "second"}} {
			result, err := getControlHostnamesImpl(ctx, &Module{}, &getControlHostnamesArgs{config: &ClusterConfig{ControlHostnames: names}})
			if names == nil {
				if result != nil || err == nil {
					return fmt.Errorf("absent configuration: result=%v error=%v", result, err)
				}
				continue
			}
			if err != nil || result == nil || !reflect.DeepEqual(result.hostnames, names) {
				return fmt.Errorf("names=%v result=%v error=%v", names, result, err)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func TestHostPreparationIdentities(t *testing.T) {
	t.Parallel()
	for _, value := range []any{getControlHostResult{}, getControlHostnamesResult{}, validateHostPresentResult{}, CreateDirectoryResult{}} {
		typ := reflect.TypeOf(value)
		if typ.PkgPath() != "github.com/dsx-ai-factory/remediation-orchestrator/modules/runbooks" || typ.Name() == "" {
			t.Fatalf("type identity changed: %v %s", typ, typ.PkgPath())
		}
	}
}

// Exercise the existing callers through the production directory callback and
// command module; a substituted directory callback cannot prove this boundary.
func TestHostPreparationCallerCommandBoundary(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"runner", "diagnostic"} {
		for _, version := range []workflow.Version{workflow.DefaultVersion, 1} {
			for _, failAt := range []int{0, 1, 2} {
				if route == "runner" && failAt == 2 {
					continue
				}
				t.Run(fmt.Sprintf("%s/%d/fail-%d", route, version, failAt), func(t *testing.T) {
					env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
					env.OnGetVersion("runbooks-directory-creation-method", workflow.DefaultVersion, workflow.Version(1)).Return(version)
					cause := errors.New("directory transport failed")
					var calls []command.ExecuteCommandArgs
					directoryCalls := 0
					backend := &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
						calls = append(calls, a)
						if a.Command == "sudo install -d -o $USER" || a.Command == "sudo" && len(a.Args) > 0 && a.Args[0] == "mkdir" {
							directoryCalls++
							if a.Timeout != 2*time.Minute {
								t.Errorf("directory timeout=%v", a.Timeout)
							}
							if directoryCalls == failAt {
								return nil, cause
							}
						}
						output := "https://example.test/artifact"
						if a.Command == wfrunVersionScript {
							output = `{"version":"1.0.0"}`
						}
						return &command.ExecuteCommandResult{Stdout: output}, nil
					}}
					flags := featureflags.NewMockFeatureFlags(map[string]bool{})
					executor, err := command.NewModule(&command.ModuleConfig{ExecutionMethod: "ssh", DefaultTimeout: "2m"}, map[string]command.CommandExecutor{"ssh": backend}, flags)
					if err != nil {
						t.Fatal(err)
					}
					m := &Module{wfrunResourceBaseURL: "https://packages.example.invalid/test/resources", command: executor, featureFlags: flags, maestroGroup: "operators", createDirectoryImpl: CreateDirectoryProdRunbook}
					env.ExecuteWorkflow(func(ctx workflow.Context) error {
						var err error
						var paths []string
						if route == "runner" {
							paths = []string{"/opt/bin/"}
							err = downloadAndInstallWfrun(ctx, m, "node-1", "/tmp/operator-runner", "/opt/operator/runner", "test-runner", "1.0.0")
						} else {
							now := workflow.Now(ctx)
							paths = []string{defaultFieldiagPath, fmt.Sprintf("%s/%02d%02d%02d-%02d%02d%02d", defaultLogPath, now.Year()%100, now.Month(), now.Day(), now.Hour(), now.Minute(), now.Second())}
							_, _, err = setupPaths(ctx, m, &fieldDiagsArgs{nodeID: "node-1"})
						}
						if failAt > 0 {
							if !errors.Is(err, cause) {
								t.Errorf("lost caller error cause: %v", err)
							}
							wantPrefix := "failed to create directory for wfrun: "
							if route == "diagnostic" {
								wantPrefix = "failed to create fieldiag directory: "
								if failAt == 2 {
									wantPrefix = "failed to create log directory: "
								}
							}
							if err == nil || !strings.HasPrefix(err.Error(), wantPrefix) {
								t.Errorf("caller error=%v prefix=%q", err, wantPrefix)
							}
							paths = paths[:failAt]
						} else if err != nil {
							t.Errorf("caller failed: %v", err)
						}
						var got []command.ExecuteCommandArgs
						for _, a := range calls {
							if a.Command == "sudo install -d -o $USER" || a.Command == "sudo" && len(a.Args) > 0 && a.Args[0] == "mkdir" {
								got = append(got, a)
							}
						}
						var want []command.ExecuteCommandArgs
						for _, path := range paths {
							directory := command.ExecuteCommandArgs{NodeID: "node-1", Command: "sudo install -d -o $USER", Args: []string{"-g", "operators", "-m", "775", path}, Timeout: 2 * time.Minute}
							if version == workflow.DefaultVersion {
								directory.Command, directory.Args = "sudo", []string{"mkdir", "-p", path + "/"}
							}
							want = append(want, directory)
						}
						if !reflect.DeepEqual(got, want) {
							t.Errorf("directory commands=%+v want=%+v", got, want)
						}
						if route == "runner" {
							wantCount := 6
							if failAt > 0 {
								wantCount = 5
							}
							if len(calls) != wantCount {
								t.Errorf("runner calls=%d want=%d", len(calls), wantCount)
							}
							if failAt == 0 && !reflect.DeepEqual(calls[len(calls)-1], command.ExecuteCommandArgs{NodeID: "node-1", Command: "sudo", Args: []string{"mv", "/tmp/operator-runner", "/opt/operator/runner"}, Timeout: 2 * time.Minute}) {
								t.Errorf("runner did not move only after directory creation")
							}
						} else if len(calls) != len(paths) {
							t.Errorf("diagnostic calls=%d want=%d", len(calls), len(paths))
						}
						return nil
					})
					if err := env.GetWorkflowError(); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestHostPreparationControlNamesSnapshot(t *testing.T) {
	t.Parallel()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	config := &ClusterConfig{ControlHostnames: []NodeHostname{"first", "selected"}, BmcRoute: "198.51.100.0/24"}
	var looked []string
	registry := &hostSelectionRegistry{MockNodeRegistry: &noderegistry.MockNodeRegistry{}, lookup: func(_ workflow.Context, name string) (*noderegistry.DatacenterNode, error) {
		looked = append(looked, name)
		if name == "first" {
			config.ControlHostnames[1] = "changed"
			return nil, fmt.Errorf("missing")
		}
		return &noderegistry.DatacenterNode{DatacenterNodeID: name, Hostname: name}, nil
	}}
	m := &Module{nodeRegistry: registry, command: &mockCommandModule{executeCommandFunc: func(workflow.Context, command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
		return &command.ExecuteCommandResult{Stdout: `[{"dst":"198.51.100.0/24"}]`}, nil
	}}}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		result, err := getControlHostImpl(ctx, m, &getControlHostArgs{config: config})
		if err != nil {
			return err
		}
		if result.node.Hostname != "selected" {
			t.Errorf("selected=%s", result.node.Hostname)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(looked, []string{"first", "selected"}) {
		t.Errorf("lookups=%v", looked)
	}
}

func TestHostPreparationRouteReadTiming(t *testing.T) {
	t.Parallel()
	for _, mutateAt := range []string{"lookup", "command"} {
		t.Run(mutateAt, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			config := &ClusterConfig{ControlHostnames: []NodeHostname{"selected"}, BmcRoute: "198.51.100.0/25"}
			registry := &hostSelectionRegistry{MockNodeRegistry: &noderegistry.MockNodeRegistry{}, lookup: func(_ workflow.Context, name string) (*noderegistry.DatacenterNode, error) {
				if mutateAt == "lookup" {
					config.BmcRoute = "198.51.100.0/24"
				}
				return &noderegistry.DatacenterNode{DatacenterNodeID: name, Hostname: name}, nil
			}}
			m := &Module{nodeRegistry: registry, command: &mockCommandModule{executeCommandFunc: func(workflow.Context, command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				if mutateAt == "command" {
					config.BmcRoute = "198.51.100.0/24"
				}
				return &command.ExecuteCommandResult{Stdout: `[{"dst":"198.51.100.0/24"}]`}, nil
			}}}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, err := getControlHostImpl(ctx, m, &getControlHostArgs{config: config})
				if err != nil {
					return err
				}
				if result.node.Hostname != "selected" {
					t.Errorf("selected=%s", result.node.Hostname)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
