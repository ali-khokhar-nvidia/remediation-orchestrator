// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/workflow"
)

type commandRecorder struct {
	sync.Mutex
	commands []string
}

func (r *commandRecorder) record(command string) {
	r.Lock()
	defer r.Unlock()
	r.commands = append(r.commands, command)
}

type recordingModuleInterceptor struct {
	interceptor.WorkerInterceptorBase
	label    string
	recorder *commandRecorder
}

func (i *recordingModuleInterceptor) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &recordingModuleInbound{WorkflowInboundInterceptorBase: interceptor.WorkflowInboundInterceptorBase{Next: next}, owner: i}
}

type recordingModuleInbound struct {
	interceptor.WorkflowInboundInterceptorBase
	owner *recordingModuleInterceptor
}

func (i *recordingModuleInbound) Init(next interceptor.WorkflowOutboundInterceptor) error {
	return i.Next.Init(&recordingModuleOutbound{WorkflowOutboundInterceptorBase: interceptor.WorkflowOutboundInterceptorBase{Next: next}, owner: i.owner})
}

type recordingModuleOutbound struct {
	interceptor.WorkflowOutboundInterceptorBase
	owner *recordingModuleInterceptor
}

func (i *recordingModuleOutbound) ExecuteActivity(ctx workflow.Context, activityType string, args ...any) workflow.Future {
	i.owner.recorder.record(i.owner.label + "/activity")
	return i.Next.ExecuteActivity(ctx, activityType, args...)
}

func (i *recordingModuleOutbound) NewTimerWithOptions(ctx workflow.Context, duration time.Duration, options workflow.TimerOptions) workflow.Future {
	i.owner.recorder.record(i.owner.label + "/timer")
	return i.Next.NewTimerWithOptions(ctx, duration, options)
}

func TestModuleInterceptorsPreserveExplicitInterceptorsAndOrdinaryCommands(t *testing.T) {
	// Registration normally happens in init. Restore it before any other test runs.
	saved := moduleInterceptorFactories
	moduleInterceptorFactories = nil
	t.Cleanup(func() { moduleInterceptorFactories = saved })
	var instances []*recordingModuleInterceptor
	var recorder commandRecorder
	RegisterModuleInterceptor(func() interceptor.WorkerInterceptor {
		instance := &recordingModuleInterceptor{label: "module", recorder: &recorder}
		instances = append(instances, instance)
		return instance
	})
	server := temporaltest.SetupInProcessTestTemporal(t)
	t.Cleanup(server.Shutdown)
	for _, queue := range []string{"module-interceptors-first", "module-interceptors-second"} {
		w := NewTemporalWorker(server.GetClient(), queue, WithInterceptors(&recordingModuleInterceptor{label: "explicit", recorder: &recorder}))
		w.RegisterActivity("echo", func(_ context.Context, value string) (string, error) { return value, nil })
		w.RegisterWorkflow("ordinary", func(ctx workflow.Context) (string, error) {
			ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
			var value string
			if err := workflow.ExecuteActivity(ctx, "echo", "unchanged").Get(ctx, &value); err != nil {
				return "", err
			}
			return value, workflow.Sleep(ctx, time.Millisecond)
		})
		stop, err := w.Start()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stop)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		run, err := server.GetClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: queue}, "ordinary")
		if err != nil {
			t.Fatal(err)
		}
		var value string
		if err := run.Get(ctx, &value); err != nil {
			t.Fatal(err)
		}
		if value != "unchanged" {
			t.Fatalf("activity input or result changed: %q", value)
		}
	}
	if len(instances) != 2 || instances[0] == instances[1] {
		t.Fatal("workers did not receive independent module interceptors")
	}
	recorder.Lock()
	defer recorder.Unlock()
	// Replay may observe a command again; each command must still traverse both interceptors in order.
	for i := 0; i < len(recorder.commands); i += 2 {
		if i+1 >= len(recorder.commands) {
			t.Fatalf("incomplete interceptor chain: %v", recorder.commands)
		}
		pair := recorder.commands[i : i+2]
		if !reflect.DeepEqual(pair, []string{"module/activity", "explicit/activity"}) && !reflect.DeepEqual(pair, []string{"module/timer", "explicit/timer"}) {
			t.Fatalf("interceptor order changed: %v", recorder.commands)
		}
	}
	if len(recorder.commands) < 8 {
		t.Fatalf("ordinary commands bypassed interceptors: %v", recorder.commands)
	}
}
