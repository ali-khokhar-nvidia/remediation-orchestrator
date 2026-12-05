// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

func TestBMCPowerProbeAndStateMatrix(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"get", "set", "offline", "online"} {
		for _, response := range []string{"on", "off", "unknown", "nil", "exit", "error"} {
			t.Run(op+"/"+response, func(t *testing.T) {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				calls := 0
				var timers []time.Duration
				env.SetOnTimerScheduledListener(func(_ string, d time.Duration) { timers = append(timers, d) })
				e := &mockCommandModule{waitForResponseFunc: unexpectedWaitForResponse, executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
					calls++
					suffix := []string{"chassis", "power", "status"}
					if op == "set" {
						suffix = []string{"chassis", "power", "soft"}
					}
					if op == "offline" || op == "online" {
						suffix = []string{"bmc", "info"}
					}
					want := command.ExecuteCommandArgs{NodeID: "control-1", Command: ipmitoolCommand, Args: append([]string{"node.example.test.example.test", "operator"}, suffix...), Environment: map[string]string{"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}"}}
					if !reflect.DeepEqual(a, want) {
						t.Errorf("invocation=%+v want=%+v", a, want)
					}
					switch response {
					case "nil":
						return nil, nil
					case "exit":
						return &command.ExecuteCommandResult{ExitCode: 7, Stderr: "denied"}, nil
					case "error":
						return nil, errors.New("transport")
					case "on":
						return &command.ExecuteCommandResult{Stdout: "Chassis Power is ON"}, nil
					case "off":
						return &command.ExecuteCommandResult{Stdout: "Chassis Power is off"}, nil
					default:
						return &command.ExecuteCommandResult{Stdout: "other"}, nil
					}
				}}
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					var result any
					var err error
					wantErr := ""
					var want any
					bad := response == "nil" || response == "exit" || response == "error"
					switch op {
					case "get":
						result, err = getPowerStateImpl(ctx, bmcPowerModule(e), &GetPowerStateArgs{config: bmcPowerConfig(), nodeID: "node-1"})
						state := map[string]string{"on": "On", "off": "Off", "unknown": "Unknown"}[response]
						want = &GetPowerStateResult{State: state}
						if bad {
							want = (*GetPowerStateResult)(nil)
							wantErr = map[string]string{"nil": "power status command returned nil result", "exit": "chassis power status failed with exit code 7: denied", "error": "failed to execute power status command: transport"}[response]
						}
					case "set":
						_, err = setPowerStateImpl(ctx, bmcPowerModule(e), &SetPowerStateArgs{config: bmcPowerConfig(), nodeID: "node-1", State: "GracefulShutdown"})
						result = bmcResult(err == nil, err)
						want = bmcResult(true, nil)
						if bad {
							want = (*bool)(nil)
							wantErr = map[string]string{"nil": "power soft command returned nil result", "exit": "chassis power soft failed with exit code 7: denied", "error": "failed to execute power soft command: transport"}[response]
						}
					case "offline":
						r, e := verifyBmcOfflineImpl(ctx, bmcPowerModule(e), &VerifyBmcOfflineArgs{config: bmcPowerConfig(), nodeID: "node-1"})
						err = e
						result = r.Offline
						want = bad
					case "online":
						r, e := verifyBmcOnlineImpl(ctx, bmcPowerModule(e), &VerifyBmcOnlineArgs{config: bmcPowerConfig(), nodeID: "node-1", pollInterval: time.Second, maxAttempts: 2})
						err = e
						result = r.Online
						want = !bad
					}
					gotErr := ""
					if err != nil {
						gotErr = err.Error()
					}
					if gotErr != wantErr || !reflect.DeepEqual(result, want) {
						t.Errorf("got %v/%q want %v/%q", result, gotErr, want, wantErr)
					}
					return nil
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				expected := 1
				if op == "online" && (response == "nil" || response == "exit" || response == "error") {
					expected = 2
					if !reflect.DeepEqual(timers, []time.Duration{time.Second, time.Second}) {
						t.Errorf("final poll sleep lost: %v", timers)
					}
				}
				if calls != expected {
					t.Errorf("calls=%d want %d", calls, expected)
				}
			})
		}
	}
}
