// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestInstanceActions(t *testing.T) {
	m := newModule(workertest.NewRecordingWorker(), &client{})
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule(ModuleName, m)))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "actions.star", Contents: `
def submit():
    launchlayer.restart_instance("vm", "restart-1")
    launchlayer.restart_instance("host", "restart-2", reason="kernel hang")
    launchlayer.power_cycle_instance("host", "cycle-1", "unresponsive")

def retired():
    launchlayer.submit_operation("host", "restart-3", "RESTART")

def missing_reason():
    launchlayer.power_cycle_instance("host", "cycle-2")
`})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		want    []submitArgs
		wantErr string
	}{
		{name: "submit", want: []submitArgs{
			{Operation: operationArgs{InstanceID: "vm", OperationID: "restart-1"}, Request: operationRequest{Action: "RESTART"}},
			{Operation: operationArgs{InstanceID: "host", OperationID: "restart-2"}, Request: operationRequest{Action: "RESTART", Reason: "kernel hang"}},
			{Operation: operationArgs{InstanceID: "host", OperationID: "cycle-1"}, Request: operationRequest{Action: "POWER_CYCLE", Reason: "unresponsive"}},
		}},
		{name: "retired", wantErr: "submit_operation is retired"},
		{name: "missing_reason", wantErr: `missing required argument "reason"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fn, err := session.GetGlobal(tc.name)
			if err != nil {
				t.Fatal(err)
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var got []submitArgs
			env.RegisterActivityWithOptions(func(_ context.Context, args submitArgs) (*Operation, error) {
				got = append(got, args)
				return &Operation{OperationID: args.Operation.OperationID, Status: "QUEUED"}, nil
			}, activity.RegisterOptions{Name: "launchlayer/submit_instance_action"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, execErr := scriptrt.ExecuteFn(ctx, rt, fn.(*starlark.Function), nil)
				return execErr
			})
			err = env.GetWorkflowError()
			if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("workflow error = %v, want %q", err, tc.wantErr)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("submitted %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestRetiredSubmitReplaysRecordedCommand(t *testing.T) {
	logger := slogt.New(t)
	rt, _, err := moduleloader.ConstructDocsRuntimeFromTOML(logger, "[modules.launchlayer]")
	if err != nil {
		t.Fatal(err)
	}
	session, err := rt.LoadScript(&scriptrt.Script{Name: "recorded.star", Contents: `
def submit():
    op = launchlayer.submit_operation("host", "restart-1", "RESTART", reason="kernel hang")
    if op.status != "QUEUED":
        fail("unexpected recorded result")
`})
	if err != nil {
		t.Fatal(err)
	}
	fn, err := session.GetGlobal("submit")
	if err != nil {
		t.Fatal(err)
	}
	// The original command predates the version marker. Include its completion
	// so replay must return the recorded operation to the script.
	history, err := temporalclient.HistoryFromJSON(strings.NewReader(`{"events":[
		{"eventId":1,"eventType":"WorkflowExecutionStarted","workflowExecutionStartedEventAttributes":{"workflowType":{"name":"legacy"},"taskQueue":{"name":"test"}}},
		{"eventId":2,"eventType":"WorkflowTaskScheduled","workflowTaskScheduledEventAttributes":{}},
		{"eventId":3,"eventType":"WorkflowTaskStarted","workflowTaskStartedEventAttributes":{"scheduledEventId":2}},
		{"eventId":4,"eventType":"WorkflowTaskCompleted","workflowTaskCompletedEventAttributes":{"scheduledEventId":2,"startedEventId":3}},
		{"eventId":5,"eventType":"ActivityTaskScheduled","activityTaskScheduledEventAttributes":{"activityId":"5","activityType":{"name":"launchlayer/submit_operation"},"taskQueue":{"name":"test"},"workflowTaskCompletedEventId":4}},
		{"eventId":6,"eventType":"ActivityTaskStarted","activityTaskStartedEventAttributes":{"scheduledEventId":5}},
		{"eventId":7,"eventType":"ActivityTaskCompleted","activityTaskCompletedEventAttributes":{"scheduledEventId":5,"startedEventId":6}},
		{"eventId":8,"eventType":"WorkflowTaskScheduled","workflowTaskScheduledEventAttributes":{}},
		{"eventId":9,"eventType":"WorkflowTaskStarted","workflowTaskStartedEventAttributes":{"scheduledEventId":8}},
		{"eventId":10,"eventType":"WorkflowTaskCompleted","workflowTaskCompletedEventAttributes":{"scheduledEventId":8,"startedEventId":9}},
		{"eventId":11,"eventType":"WorkflowExecutionCompleted","workflowExecutionCompletedEventAttributes":{"workflowTaskCompletedEventId":10}}
	]}`), temporalclient.HistoryJSONOptions{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := converter.GetDefaultDataConverter().ToPayloads(&Operation{OperationID: "restart-1", Status: "QUEUED"})
	if err != nil {
		t.Fatal(err)
	}
	history.Events[6].GetActivityTaskCompletedEventAttributes().Result = result
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		_, execErr := scriptrt.ExecuteFn(ctx, rt, fn.(*starlark.Function), nil)
		if execErr != nil {
			t.Errorf("replaying script: %v", execErr)
		}
		return execErr
	}, workflow.RegisterOptions{Name: "legacy"})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(logger), history); err != nil {
		t.Fatal(err)
	}
}

func TestReplayOnlyActivitiesRejectLiveCalls(t *testing.T) {
	api, err := newConfiguredClient(ModuleConfig{})
	if err != nil {
		t.Fatal(err)
	}
	w := workertest.NewRecordingWorker()
	newModule(w, api)
	for name, want := range map[string]string{
		"launchlayer/submit_operation":       errRetiredSubmit.Error(),
		"launchlayer/submit_instance_action": "configure [modules.launchlayer]",
	} {
		submit := w.Activities[name].(func(context.Context, submitArgs) (*Operation, error))
		_, submitErr := submit(t.Context(), submitArgs{
			Operation: operationArgs{InstanceID: "host", OperationID: "restart-1"},
			Request:   operationRequest{Action: "RESTART"},
		})
		var appErr *temporal.ApplicationError
		if !errors.As(submitErr, &appErr) || !appErr.NonRetryable() || !strings.Contains(appErr.Message(), want) {
			t.Errorf("%s error = %v, want non-retryable failure containing %q", name, submitErr, want)
		}
	}
}
