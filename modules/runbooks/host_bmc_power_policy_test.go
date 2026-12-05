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
)

func TestBMCPowerCancellation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		cancelAt time.Duration
		want     []string
		prefix   string
	}{
		{"cold", time.Microsecond, []string{"cold"}, "failed to sleep after BMC reset:"},
		{"cycle recovery", time.Microsecond, []string{"cold"}, "failed to sleep after BMC reset:"},
		{"cycle before off", time.Second, []string{"cold", "off", "on", "wait"}, "failed to poll for reboot: failed to wait for node response:"},
		{"cycle before on", 3 * time.Second, []string{"cold", "off", "on", "wait"}, "failed to poll for reboot: failed to wait for node response:"},
		{"reset", time.Second, []string{"reset"}, "failed to wait for reboot:"},
		{"online", time.Second, []string{"info"}, "failed to sleep during BMC online poll:"},
		{"legacy poll", time.Second, []string{"echo"}, "sleep interrupted:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var cancel workflow.CancelFunc
			var trace []string
			e := &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				name := a.Command
				if name == ipmitoolCommand {
					name = a.Args[len(a.Args)-1]
				}
				trace = append(trace, name)
				exit := 0
				if name == "info" || name == "echo" {
					exit = 1
				}
				return &command.ExecuteCommandResult{ExitCode: exit}, nil
			}, waitForResponseFunc: func(ctx workflow.Context, _ command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
				trace = append(trace, "wait")
				return nil, ctx.Err()
			}}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx, cancel = workflow.WithCancel(ctx)
				env.RegisterDelayedCallback(func() { cancel() }, tc.cancelAt)

				var r any
				var err error
				switch tc.name {
				case "legacy poll":
					r, err = pollRebootLegacy(ctx, &Module{command: e}, &PollRebootArgs{NodeID: "node-1", config: &ClusterConfig{RebootPollInterval: "2s", RebootPollCount: 2}})
				case "online":
					r, err = verifyBmcOnlineImpl(ctx, bmcPowerModule(e), &VerifyBmcOnlineArgs{config: bmcPowerConfig(), nodeID: "node-1"})
				default:
					op := strings.Fields(tc.name)[0]
					r, err = bmcOperation(ctx, e, op)
				}
				if err == nil || !strings.HasPrefix(err.Error(), tc.prefix) || !reflect.ValueOf(r).IsNil() {
					t.Errorf("result=%v err=%v want prefix=%s", r, err, tc.prefix)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(trace, tc.want) {
				t.Errorf("post-cancellation commands=%v want=%v", trace, tc.want)
			}
		})
	}
}

func TestBMCPowerCommandFailures(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"cold", "reset", "cycle"} {
		for _, step := range []string{"cold", "off", "on", "reset"} {
			if op == "cold" && step != "cold" || op == "reset" && step != "reset" || op == "cycle" && step == "reset" {
				continue
			}
			for _, transport := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/transport=%v", op, step, transport), func(t *testing.T) {
					env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
					sentinel := errors.New("transport")
					var trace []string
					var timers []time.Duration
					env.SetOnTimerScheduledListener(func(_ string, d time.Duration) { timers = append(timers, d) })
					e := &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
						last := a.Args[len(a.Args)-1]
						trace = append(trace, last)
						if last == step {
							if transport {
								return nil, sentinel
							}
							return &command.ExecuteCommandResult{ExitCode: 7}, nil
						}
						return &command.ExecuteCommandResult{}, nil
					}, waitForResponseFunc: func(workflow.Context, command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
						t.Error("wait after failed command")
						return nil, sentinel
					}}
					env.ExecuteWorkflow(func(ctx workflow.Context) error {
						r, err := bmcOperation(ctx, e, op)
						want := "chassis power " + step + " failed"
						if step == "cold" {
							want = "mc reset cold failed"
						}
						if step == "reset" {
							want = "chassis power reset failed with exit code 7 INFRA_IPMI"
						}
						if transport {
							want = "transport"
							if op == "reset" {
								want = "failed to execute power reset command: transport"
							}
						}
						if err == nil || err.Error() != want || !reflect.ValueOf(r).IsNil() {
							t.Errorf("result=%v err=%v want=%s", r, err, want)
						}
						if transport && !errors.Is(err, sentinel) {
							t.Error("cause lost")
						}
						return nil
					})
					if err := env.GetWorkflowError(); err != nil {
						t.Fatal(err)
					}
					want := []string{step}
					var wantTimers []time.Duration
					if op == "cycle" && step != "cold" {
						want = []string{"cold", "off"}
						wantTimers = []time.Duration{time.Millisecond, 2 * time.Second}
						if step == "on" {
							want = append(want, "on")
							wantTimers = append(wantTimers, 2*time.Second)
						}
					}
					if !reflect.DeepEqual(trace, want) || !reflect.DeepEqual(timers, wantTimers) {
						t.Errorf("trace=%v timers=%v want=%v/%v", trace, timers, want, wantTimers)
					}
				})
			}
		}
	}
}

func TestBMCPowerPollFailureMatrix(t *testing.T) {
	t.Parallel()
	for _, version := range []workflow.Version{1, 2} {
		for _, mode := range []string{"wait error", "unreachable", "uptime error", "uptime exit", "uptime empty", "uptime parse", "uptime equal", "uptime recent", "uptime stale"} {
			t.Run(fmt.Sprintf("v%d/%s", version, mode), func(t *testing.T) {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				env.OnGetVersion("poll_reboot_wait_for_response", workflow.DefaultVersion, workflow.Version(2)).Return(version)
				calls, waits := 0, 0
				sentinel := errors.New("transport")
				e := &mockCommandModule{waitForResponseFunc: func(_ workflow.Context, a command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
					waits++
					want := command.WaitForResponseArgs{NodeID: "node-1", PollInterval: 2 * time.Second, MaxDuration: 6 * time.Second}
					if !reflect.DeepEqual(a, want) {
						t.Errorf("wait=%+v want=%+v", a, want)
					}
					if mode == "wait error" {
						return nil, sentinel
					}
					return &command.WaitForResponseResult{Reachable: mode != "unreachable"}, nil
				}, executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					calls++
					want := command.ExecuteCommandArgs{NodeID: "node-1", Command: "cat", Args: []string{"/proc/uptime"}}
					if !reflect.DeepEqual(a, want) {
						t.Errorf("uptime=%+v", a)
					}
					switch mode {
					case "uptime error":
						return nil, sentinel
					case "uptime exit":
						return &command.ExecuteCommandResult{ExitCode: 8, Stderr: "denied"}, nil
					case "uptime empty":
						return &command.ExecuteCommandResult{Stdout: " \n"}, nil
					case "uptime parse":
						return &command.ExecuteCommandResult{Stdout: "bad 0"}, nil
					case "uptime equal":
						return &command.ExecuteCommandResult{Stdout: "60 0"}, nil
					case "uptime stale":
						return &command.ExecuteCommandResult{Stdout: "61 0"}, nil
					default:
						return &command.ExecuteCommandResult{Stdout: "59 0"}, nil
					}
				}}

				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					r, err := pollReboot(ctx, &Module{command: e}, &PollRebootArgs{NodeID: "node-1", config: &ClusterConfig{RebootPollInterval: "2s", RebootPollCount: 3}, rebootIssuedAt: workflow.Now(ctx).Add(-time.Minute)})
					if mode == "wait error" {
						if r != nil || err == nil || err.Error() != "failed to wait for node response: transport" || !errors.Is(err, sentinel) {
							t.Errorf("result=%v err=%v", r, err)
						}
					} else {
						want := &PollRebootResult{Reachable: mode != "unreachable", RebootConfirmed: mode != "unreachable" && (version == 1 || mode == "uptime recent")}
						if err != nil || !reflect.DeepEqual(r, want) {
							t.Errorf("result=%v err=%v want=%v", r, err, want)
						}
					}
					return nil
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				want := 0
				if version == 2 && mode != "unreachable" && mode != "wait error" {
					want = 1
				}
				if calls != want || waits != 1 {
					t.Errorf("calls/waits=%d/%d want=%d/1", calls, waits, want)
				}
				env.AssertExpectations(t)
			})
		}
	}
}

// These unchecked nil responses panic in the parent. Extraction must not invent a
// successful result or a new error contract for a dependency violating that contract.
func TestBMCPowerNilDependencyResults(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"password lookup", "password reset", "password enable", "cold", "reset", "cycle off", "cycle on", "legacy poll", "wait v1", "wait v2", "uptime"} {
		t.Run(mode, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			if mode == "wait v1" {
				env.OnGetVersion("poll_reboot_wait_for_response", workflow.DefaultVersion, workflow.Version(2)).Return(workflow.Version(1))
			}
			calls := 0
			panicked := false
			e := &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				calls++
				nilAt := 1
				switch mode {
				case "password reset", "cycle off":
					nilAt = 2
				case "password enable", "cycle on":
					nilAt = 3
				}
				if calls == nilAt {
					return nil, nil
				}
				return &command.ExecuteCommandResult{Stdout: "7"}, nil
			}, waitForResponseFunc: func(workflow.Context, command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
				if mode == "uptime" {
					return &command.WaitForResponseResult{Reachable: true}, nil
				}
				return nil, nil
			}}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				defer func() {
					if recover() != nil {
						panicked = true
					}
				}()

				switch {
				case strings.HasPrefix(mode, "password"):
					_, _ = bmcPasswordResetProdRunbook(ctx, &Module{command: e}, &bmcPasswordResetArgs{config: bmcPowerConfig(), nodeID: "node-1"})
				case mode == "legacy poll":
					_, _ = pollRebootLegacy(ctx, &Module{command: e}, &PollRebootArgs{NodeID: "node-1", config: &ClusterConfig{RebootPollInterval: "1s", RebootPollCount: 2}})
				case strings.HasPrefix(mode, "wait") || mode == "uptime":
					_, _ = pollReboot(ctx, &Module{command: e}, &PollRebootArgs{NodeID: "node-1", config: &ClusterConfig{RebootPollInterval: "1s", RebootPollCount: 2}, rebootIssuedAt: workflow.Now(ctx)})
				default:
					_, _ = bmcOperation(ctx, e, strings.Fields(mode)[0])
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if !panicked {
				t.Error("nil dependency result was normalized")
			}
		})
	}
}

func TestBMCPowerUptimeErrorDetails(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, output, want string
		exit               int
		transport          bool
	}{
		{name: "transport", transport: true, want: "failed to read /proc/uptime: transport"},
		{name: "exit", exit: 8, want: "cat /proc/uptime exited with code 8: denied"},
		{name: "empty", want: `unexpected /proc/uptime output: ""`},
		{name: "parse", output: "bad 0", want: `failed to parse /proc/uptime "bad": strconv.ParseFloat: parsing "bad": invalid syntax`},
		{name: "equal", output: "60 0", want: "uptime 1m0s is not less than time since reboot was issued (1m0s): reboot may not have occurred"},
		{name: "recent", output: "59 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			sentinel := errors.New("transport")
			e := &mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, executeCommandFunc: func(workflow.Context, command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				if tc.transport {
					return nil, sentinel
				}
				return &command.ExecuteCommandResult{Stdout: tc.output, ExitCode: tc.exit, Stderr: "denied"}, nil
			}}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				err := verifyRebootUptime(ctx, &Module{command: e}, "node-1", workflow.Now(ctx).Add(-time.Minute))
				got := ""
				if err != nil {
					got = err.Error()
				}
				if got != tc.want {
					t.Errorf("error=%q want=%q", got, tc.want)
				}
				if tc.transport && !errors.Is(err, sentinel) {
					t.Error("cause lost")
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func bmcResult(success bool, err error) *bool {
	if err != nil {
		return nil
	}
	return &success
}

func bmcOperation(ctx workflow.Context, e command.CommandExecutor, op string) (any, error) {
	return bmcRunOperation(ctx, bmcPowerModule(e), bmcPowerConfig(), op)
}
