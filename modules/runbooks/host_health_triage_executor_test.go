// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

// The only command substitution is below the real command module. Password,
// power/BMC reset, reboot confirmation and health parsing remain production calls.
func TestHostHealthTriageProductionCallbacks(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"health repair", "power", "bmc", "temperature"} {
		for _, failure := range []string{"none", "password", "operation", "health"} {
			route := route
			failure := failure
			t.Run(route+"/"+failure, func(t *testing.T) {
				t.Parallel()
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				env.OnGetVersion("poll_reboot_wait_for_response", workflow.DefaultVersion, workflow.Version(2)).Return(workflow.Version(2))
				sentinel := errors.New("transport sentinel")
				var commands []command.ExecuteCommandArgs
				var steps []string
				var waits []command.WaitForResponseArgs
				checks := 0
				backend := &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					commands = append(commands, a)
					step := ""
					r := &command.ExecuteCommandResult{}
					switch {
					case strings.Contains(a.Command, "user list"):
						step = "password lookup"
						r.Stdout = "2\n"
					case strings.Contains(a.Command, "set password"):
						step = "password set"
					case slices.Contains(a.Args, "enable"):
						step = "password enable"
					case slices.Contains(a.Args, "chassis"):
						step = "power reset"
					case slices.Contains(a.Args, "cold"):
						step = "bmc reset"
					case slices.Contains(a.Args, "clear"):
						step = "sel clear"
					case a.Command == "cat":
						step = "uptime"
						r.Stdout = "0 0"
					case slices.Contains(a.Args, "--no-slurm"):
						step = "health"
						checks++
						r.Stdout = `{"checks_count":1,"unknown":"raw"}`
						if route == "health repair" && checks == 1 {
							r.Stdout = `{"checks_count":1,"fail_count":1,"summary":"initial"}`
						}
					default:
						t.Errorf("unexpected command=%+v", a)
					}
					steps = append(steps, step)
					if (failure == "password" && step == "password lookup") || (failure == "operation" && (step == "power reset" || step == "bmc reset" || step == "sel clear")) || (failure == "health" && step == "health") {
						return nil, sentinel
					}
					return r, nil
				}, waitForResponseFunc: func(_ workflow.Context, a command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
					waits = append(waits, a)
					steps = append(steps, "wait response")
					return &command.WaitForResponseResult{Reachable: true}, nil
				}}
				flags := featureflags.NewMockFeatureFlags(map[string]bool{})
				executor, constructErr := command.NewModule(&command.ModuleConfig{ExecutionMethod: "ssh", DefaultTimeout: "2m"}, map[string]command.CommandExecutor{"ssh": backend}, flags)
				if constructErr != nil {
					t.Fatal(constructErr)
				}
				c := &ClusterConfig{BmcNetwork: "example.test", BmcRedfishUser: "operator", BmcOperationWait: "2s", BmcRecoveryWait: "3s", RebootPollInterval: "4s", HealthCheckScriptPath: "/opt/operator/health.py"}
				m := &Module{command: executor, featureFlags: flags, nodeRegistry: &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{{DatacenterNodeID: "node-1", Hostname: "worker"}}}, bmcPasswordResetImpl: bmcPasswordResetProdRunbook, bmcResetImpl: bmcResetImpl, powerResetNodeImpl: powerResetNode, healthCheckImpl: healthCheckProdRunbook}
				m.getControlHostImpl = func(workflow.Context, *Module, *getControlHostArgs) (*getControlHostResult, error) {
					return &getControlHostResult{node: &noderegistry.DatacenterNode{DatacenterNodeID: "control-1"}}, nil
				}
				var observed error
				var success bool
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					switch route {
					case "health repair":
						r, e := triageAttemptHealthcheckProdRunbook(ctx, m, &TriageAttemptHealthcheckArgs{config: c, nodeID: "node-1"})
						observed = e
						if r != nil {
							success = r.Success
							if success && (len(r.TestOutputs) != 1 || string(r.TestOutputs[0].Result) != `{"checks_count":1,"unknown":"raw"}`) {
								t.Errorf("repaired evidence=%+v", r.TestOutputs)
							}
						}
					case "power":
						r, e := triageAttemptPowerCycle(ctx, m, &TriageAttemptPowerCycleArgs{config: c, nodeID: "node-1"})
						observed = e
						if r != nil {
							success = r.Success
						}
					case "bmc":
						r, e := triageBmcResetProdRunbook(ctx, m, &TriageBmcResetArgs{config: c, nodeID: "node-1"})
						observed = e
						if r != nil {
							success = r.Success
						}
					case "temperature":
						r, e := triageGpuTempHistoryProdRunbook(ctx, m, &TriageGpuTempHistoryArgs{config: c, nodeID: "node-1"})
						observed = e
						if r != nil {
							success = r.Success
						}
					}
					return nil
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				wantSteps := []string{"password lookup", "password set", "password enable"}
				switch route {
				case "health repair":
					wantSteps = append([]string{"health"}, wantSteps...)
					fallthrough
				case "power":
					wantSteps = append(wantSteps, "power reset", "wait response", "uptime", "health")
				case "bmc":
					wantSteps = append(wantSteps, "bmc reset", "health")
				case "temperature":
					wantSteps = append(wantSteps, "sel clear", "health")
				}
				fails := failure != "none"
				if failure == "password" && route != "temperature" {
					fails = false
					filtered := []string{}
					for _, v := range wantSteps {
						if v != "password set" && v != "password enable" {
							filtered = append(filtered, v)
						}
					}
					wantSteps = filtered
				}
				if fails {
					stop := "health"
					if failure == "password" {
						stop = "password lookup"
					}
					if failure == "operation" {
						stop = map[string]string{"power": "power reset", "health repair": "power reset", "bmc": "bmc reset", "temperature": "sel clear"}[route]
					}
					wantSteps = wantSteps[:slices.Index(wantSteps, stop)+1]
					if observed == nil || !errors.Is(observed, sentinel) || success {
						t.Fatalf("error=%v success=%v", observed, success)
					}
				} else if observed != nil || !success {
					t.Fatalf("error=%v success=%v", observed, success)
				}
				if !reflect.DeepEqual(steps, wantSteps) {
					t.Fatalf("steps=%v want=%v", steps, wantSteps)
				}
				for _, a := range commands {
					timeout := 2 * time.Minute
					if slices.Contains(a.Args, "--no-slurm") {
						timeout = 20 * time.Minute
					}
					if a.Timeout != timeout {
						t.Errorf("timeout=%s want=%s command=%+v", a.Timeout, timeout, a)
					}
					if slices.Contains(a.Args, "chassis") || slices.Contains(a.Args, "cold") || slices.Contains(a.Args, "clear") {
						suffix := []string{"chassis", "power", "reset"}
						if slices.Contains(a.Args, "cold") {
							suffix = []string{"mc", "reset", "cold"}
						}
						if slices.Contains(a.Args, "clear") {
							suffix = []string{"sel", "clear"}
						}
						want := command.ExecuteCommandArgs{NodeID: "control-1", Command: ipmitoolCommand, Args: append([]string{"worker.example.test", "operator"}, suffix...), Environment: map[string]string{"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}"}, Timeout: timeout}
						if !reflect.DeepEqual(a, want) {
							t.Errorf("operation=%+v want=%+v", a, want)
						}
					}
				}
				if len(waits) > 0 && (len(waits) != 1 || waits[0].NodeID != "node-1" || waits[0].PollInterval != 4*time.Second) {
					t.Errorf("waits=%+v", waits)
				}
			})
		}
	}
}

type hostHealthTimingFlags struct {
	*featureflags.MockFeatureFlags
	enabled func(workflow.Context, string) (bool, error)
}

func (f *hostHealthTimingFlags) IsEnabled(ctx workflow.Context, name string) (bool, error) {
	return f.enabled(ctx, name)
}

func TestHostHealthTriageFlagReadTiming(t *testing.T) {
	t.Parallel()
	for _, version := range []workflow.Version{workflow.DefaultVersion, 1} {
		version := version
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			t.Parallel()
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion("healthcheck-via-ssh", workflow.DefaultVersion, workflow.Version(2)).Return(version)
			args := &HealthCheckArgs{config: &ClusterConfig{HealthCheckScriptPath: "/before"}, nodeID: "before"}
			var got command.ExecuteCommandArgs
			m := &Module{}
			m.featureFlags = &hostHealthTimingFlags{enabled: func(_ workflow.Context, name string) (bool, error) {
				if name != "healthcheck_via_ssh" {
					t.Errorf("flag=%s", name)
				}
				args.config = &ClusterConfig{HealthCheckScriptPath: "/after"}
				args.nodeID = "after"
				m.command = &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					got = a
					return &command.ExecuteCommandResult{Stdout: `{"checks_count":1}`}, nil
				}}
				return true, nil
			}}
			result, err := executeHealthBoundary(t, env, func(ctx workflow.Context) (*HealthCheckResult, error) { return healthCheckProdRunbook(ctx, m, args) })
			if err != nil || result == nil || got.NodeID != "after" || !reflect.DeepEqual(got.Args, []string{"/after", "-v", "--no-slurm"}) {
				t.Fatalf("result=%+v command=%+v err=%v", result, got, err)
			}
		})
	}
}

func TestHostHealthTriageTemperatureReadTiming(t *testing.T) {
	t.Parallel()
	args := &TriageGpuTempHistoryArgs{config: &ClusterConfig{}, nodeID: "before"}
	var steps []string
	m := &Module{nodeRegistry: &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{{DatacenterNodeID: "after-password", Hostname: "worker"}}}}
	m.bmcPasswordResetImpl = func(_ workflow.Context, _ *Module, a *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
		if a.nodeID != "before" {
			t.Errorf("password node=%s", a.nodeID)
		}
		steps = append(steps, "password")
		args.nodeID = "after-password"
		args.config = &ClusterConfig{BmcNetwork: "before.invalid", BmcRedfishUser: "before"}
		return nil, nil
	}
	m.healthCheckImpl = func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error) {
		return nil, fmt.Errorf("stale health callback")
	}
	m.getControlHostImpl = func(_ workflow.Context, _ *Module, a *getControlHostArgs) (*getControlHostResult, error) {
		if a.config != args.config {
			t.Error("stale control config")
		}
		steps = append(steps, "control")
		args.config = &ClusterConfig{BmcNetwork: "after.test", BmcRedfishUser: "after"}
		m.command = &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
			steps = append(steps, "clear")
			if a.NodeID != "control-1" || !slices.Contains(a.Args, "worker.after.test") || !slices.Contains(a.Args, "after") {
				t.Errorf("clear=%+v", a)
			}
			args.nodeID = "after-clear"
			args.config = &ClusterConfig{HealthCheckScriptPath: "/after-clear"}
			m.healthCheckImpl = func(_ workflow.Context, _ *Module, a *HealthCheckArgs) (*HealthCheckResult, error) {
				steps = append(steps, "health")
				if a.nodeID != "after-clear" || a.config != args.config || a.config.HealthCheckScriptPath != "/after-clear" {
					t.Errorf("health=%+v", a)
				}
				return &HealthCheckResult{Results: &ResultsReport{Result: "PASS"}}, nil
			}
			return &command.ExecuteCommandResult{}, nil
		}}
		return &getControlHostResult{node: &noderegistry.DatacenterNode{DatacenterNodeID: "control-1"}}, nil
	}
	got, err := executeTriageWorkflow(t, func(ctx workflow.Context) (*TriageGpuTempHistoryResult, error) {
		return triageGpuTempHistoryProdRunbook(ctx, m, args)
	})
	if err != nil || got == nil || !got.Success || !reflect.DeepEqual(steps, []string{"password", "control", "clear", "health"}) {
		t.Fatalf("result=%+v steps=%v err=%v", got, steps, err)
	}
}
