// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

// The retained corpus substitutes WaitForResponse. Exercise the real command
// dispatcher and SSH wait loop here; only the remote activity is substituted.
func TestBMCPowerRealWaitExecutor(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"transient exit", "transient transport", "deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			flags := featureflags.NewMockFeatureFlags(nil)
			transport, err := ssh.NewModule(&ssh.ModuleConfig{User: "operator", AllowInsecureHostKey: true}, workertest.NewRecordingWorker(), nil, flags, "test")
			if err != nil {
				t.Fatal(err)
			}
			dispatcher, err := command.NewModule(&command.ModuleConfig{ExecutionMethod: "ssh", DefaultTimeout: "30s"}, map[string]command.CommandExecutor{"ssh": transport}, flags)
			if err != nil {
				t.Fatal(err)
			}
			attempts := 0
			var timers []time.Duration
			env.SetOnTimerScheduledListener(func(_ string, d time.Duration) {
				if d > time.Millisecond {
					timers = append(timers, d)
				}
			})
			activityFn := func(context.Context, map[string]json.RawMessage) (map[string]any, error) {
				panic("activity mock not installed")
			}
			env.RegisterActivityWithOptions(activityFn, activity.RegisterOptions{Name: "ssh/bash"})
			env.OnActivity("ssh/bash", mock.Anything, mock.Anything).Return(func(_ context.Context, a map[string]json.RawMessage) (map[string]any, error) {
				attempts++
				var host, script, handle string
				var timeout time.Duration
				for key, target := range map[string]any{"host": &host, "script": &script, "execution_handle": &handle, "timeout": &timeout} {
					if err := json.Unmarshal(a[key], target); err != nil {
						t.Errorf("decode %s: %v", key, err)
					}
				}
				if host != "host.example.test" || script != "echo 'test'" || timeout != 2*time.Second || handle == "" {
					t.Errorf("activity routing/poll timeout=%s %s %v %s", host, script, timeout, handle)
				}
				if mode == "transient transport" && attempts < 3 {
					return nil, temporal.NewNonRetryableApplicationError("unreachable", "test transport", nil)
				}
				exit := 1
				if (mode == "transient exit" || mode == "transient transport") && attempts == 3 {
					exit = 0
				}
				return map[string]any{"exit_code": exit}, nil
			}).After(time.Millisecond)
			var cancel workflow.CancelFunc
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx, cancel = workflow.WithCancel(ctx)
				if mode == "cancel" {
					env.RegisterDelayedCallback(func() { cancel() }, time.Second)
				}
				result, err := dispatcher.WaitForResponse(ctx, command.WaitForResponseArgs{Hostname: "host.example.test", PollInterval: 2 * time.Second, MaxDuration: 5 * time.Second})
				if mode == "cancel" {
					if result != nil || err == nil || !strings.Contains(err.Error(), "sleep interrupted: canceled") {
						t.Errorf("cancel result=%v error=%v", result, err)
					}
					return nil
				}
				if err != nil {
					t.Error(err)
					return nil
				}
				want := &command.WaitForResponseResult{Reachable: true, Attempts: 3}
				if mode == "deadline" {
					want = &command.WaitForResponseResult{Attempts: 4, LastError: "command exited with code 1"}
				}
				if !reflect.DeepEqual(result, want) {
					t.Errorf("result=%+v want=%+v", result, want)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			wantAttempts := 3
			wantTimers := []time.Duration{2 * time.Second, 2 * time.Second}
			if mode == "cancel" {
				wantAttempts = 1
				wantTimers = []time.Duration{2 * time.Second}
			}
			if mode == "deadline" {
				wantAttempts = 4
				wantTimers = append(wantTimers, 997*time.Millisecond)
			}
			if attempts != wantAttempts || !reflect.DeepEqual(timers, wantTimers) {
				t.Errorf("attempts/timers=%d/%v want=%d/%v", attempts, timers, wantAttempts, wantTimers)
			}
		})
	}
}
