// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package signalstore

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestPollerBatchProgress(t *testing.T) {
	for _, mode := range []string{"success", "filter failure", "retry failure", "transient", "nonmatches", "defunct", "delivery failure", "mark failure", "remove failure", "cancel", "legacy", "unbatched", "partial failure", "unbatched partial failure"} {
		t.Run(mode, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			w := workertest.NewRecordingWorker()
			m := New(&ModuleConfig{}, w, nil, nil, "")
			rows := make([]Signal, 5)
			for i := range rows {
				rows[i] = Signal{ID: uuid.New(), WorkflowID: fmt.Sprintf("waiter-%d", i), RunID: fmt.Sprintf("run-%d", i)}
			}
			var filtered, marked, removed []string
			var batchSizes []int
			attempts := map[string]int{}
			env.RegisterActivityWithOptions(func(_ context.Context, args querySignalsArgs) (*querySignalsResult, error) {
				if !slices.Equal(args.Kinds, []string{"test/condition", "condition"}) || args.AttemptLimit != 3 {
					t.Errorf("query args = %+v", args)
				}
				return &querySignalsResult{Signals: rows}, nil
			}, activity.RegisterOptions{Name: "signalstore/query_signals"})
			env.RegisterActivityWithOptions(func(_ context.Context, args MarkSignalArgs) (*MarkSignalResult, error) {
				marked = append(marked, args.SignalName)
				if mode == "mark failure" && args.SignalName == rows[0].ID.String() {
					return nil, temporal.NewNonRetryableApplicationError("mark failed", "test", nil)
				}
				return &MarkSignalResult{}, nil
			}, activity.RegisterOptions{Name: "signalstore/mark_signal"})
			env.RegisterActivityWithOptions(func(_ context.Context, args RemoveSignalArgs) (*RemoveSignalResult, error) {
				removed = append(removed, args.SignalName)
				if mode == "remove failure" {
					return nil, temporal.NewNonRetryableApplicationError("remove failed", "test", nil)
				}
				return &RemoveSignalResult{}, nil
			}, activity.RegisterOptions{Name: "signalstore/remove_signal"})
			env.RegisterActivityWithOptions(func(_ context.Context, args SignalFilterArgs) (*SignalFilterResult, error) {
				first := args.Signals[0].WorkflowID
				attempts[first]++
				if mode == "transient" && first == rows[2].WorkflowID && attempts[first] == 1 {
					return nil, fmt.Errorf("temporary failure")
				}
				if mode == "filter failure" && first == rows[2].WorkflowID {
					return nil, temporal.NewNonRetryableApplicationError("batch failed", "test", nil)
				}
				if mode == "retry failure" && first == rows[2].WorkflowID {
					return nil, fmt.Errorf("still unavailable")
				}
				result := &SignalFilterResult{Filtered: args.Signals}
				for _, row := range args.Signals {
					result.Args = append(result.Args, row.WorkflowID)
				}
				if mode == "nonmatches" && first == rows[0].WorkflowID {
					return &SignalFilterResult{}, nil
				}
				return result, nil
			}, activity.RegisterOptions{Name: "test/filter"})
			filter := func(ctx workflow.Context, args SignalFilterArgs) (*SignalFilterResult, error) {
				if len(batchSizes) > 0 && mode == "success" && len(marked) != len(filtered) {
					t.Error("next filter ran before earlier matches were delivered and marked")
				}
				batchSizes = append(batchSizes, len(args.Signals))
				for _, row := range args.Signals {
					filtered = append(filtered, row.ID.String())
				}
				if mode == "cancel" {
					workflow.Await(ctx, func() bool { return false })
					return nil, ctx.Err()
				}
				match := temporalutil.NewExecuteActivityFunc[SignalFilterArgs, SignalFilterResult]("test", "filter", nil, temporalutil.DefaultFastTimeout)
				result, err := match(ctx, args).Get(ctx)
				if strings.HasSuffix(mode, "partial failure") {
					return result, fmt.Errorf("another signal could not be checked")
				}
				return result, err
			}
			options := &PollerOptions{AttemptLimit: 3, FilterBatchSize: 2}
			if strings.HasPrefix(mode, "unbatched") {
				options.FilterBatchSize = 0
			}
			if mode == "legacy" {
				env.OnGetVersion("signalstore-poller-filter-batches", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
			}
			reg := m.RegisterPollerWorkflow(w, "test", "condition", filter, time.Minute, options)
			if mode == "cancel" {
				env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)
			}
			var wantMarked []string
			for i, row := range rows {
				if mode == "cancel" || ((mode == "filter failure" || mode == "retry failure") && (i == 2 || i == 3)) || (mode == "nonmatches" && i < 2) {
					continue
				}
				var signalErr error
				defunct := i == 0 && (mode == "defunct" || mode == "remove failure")
				if defunct {
					signalErr = &temporal.UnknownExternalWorkflowExecutionError{}
				} else {
					wantMarked = append(wantMarked, row.ID.String())
				}
				if mode == "delivery failure" && i == 0 {
					signalErr = fmt.Errorf("delivery failed")
				}
				env.OnSignalExternalWorkflow("default-test-namespace", row.WorkflowID, row.RunID, row.ID.String(), row.WorkflowID).Return(signalErr).Once()
			}
			env.ExecuteWorkflow(w.Workflows[reg.WorkflowName])
			wantError := strings.Contains(mode, "failure") || mode == "cancel"
			if err := env.GetWorkflowError(); (err != nil) != wantError {
				t.Fatalf("error = %v; want error=%v", err, wantError)
			}
			wantSizes := []int{2, 2, 1}
			switch mode {
			case "unbatched", "legacy", "unbatched partial failure":
				wantSizes = []int{5}
			case "cancel":
				wantSizes = []int{2}
			}
			if !slices.Equal(batchSizes, wantSizes) || !slices.Equal(marked, wantMarked) {
				t.Fatalf("batches=%v marks=%v; want %v %v", batchSizes, marked, wantSizes, wantMarked)
			}
			if mode == "transient" && (attempts[rows[0].WorkflowID] != 1 || attempts[rows[2].WorkflowID] != 2) {
				t.Fatalf("activity retries = %v", attempts)
			}
			if (mode == "defunct" || mode == "remove failure") && !slices.Equal(removed, []string{rows[0].ID.String()}) {
				t.Fatalf("defunct cleanup = %v", removed)
			}
			env.AssertExpectations(t)
		})
	}
}

func TestPollerReplaysUnbatchedHistory(t *testing.T) {
	w := workertest.NewRecordingWorker()
	m := New(&ModuleConfig{}, w, nil, nil, "")
	reg := m.RegisterPollerWorkflow(w, "test", "condition", func(ctx workflow.Context, args SignalFilterArgs) (*SignalFilterResult, error) {
		if len(args.Signals) != 2 {
			return nil, fmt.Errorf("legacy filter got %d signals, want 2", len(args.Signals))
		}
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		var result SignalFilterResult
		err := workflow.ExecuteActivity(ctx, "test/filter", args).Get(ctx, &result)
		return &result, err
	}, time.Minute, &PollerOptions{FilterBatchSize: 1})
	rows := []Signal{
		{ID: uuid.MustParse("00000000-0000-0000-0000-000000000001"), WorkflowID: "waiter", RunID: "run"},
		{ID: uuid.MustParse("00000000-0000-0000-0000-000000000002"), WorkflowID: "waiter2", RunID: "run2"},
	}
	payload := func(value any) string {
		t.Helper()
		p, err := converter.GetDefaultDataConverter().ToPayloads(value)
		if err != nil {
			t.Fatal(err)
		}
		b, err := protojson.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	// No Version marker: this is the command stream recorded before batching.
	encoded := fmt.Sprintf(`{"events":[
{"eventId":"1","eventType":"EVENT_TYPE_WORKFLOW_EXECUTION_STARTED","workflowExecutionStartedEventAttributes":{"workflowType":{"name":"test/condition_poller"},"taskQueue":{"name":"test"}}},
{"eventId":"2","eventType":"EVENT_TYPE_WORKFLOW_TASK_SCHEDULED","workflowTaskScheduledEventAttributes":{}},
{"eventId":"3","eventType":"EVENT_TYPE_WORKFLOW_TASK_STARTED"},
{"eventId":"4","eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED","workflowTaskCompletedEventAttributes":{"scheduledEventId":"2","startedEventId":"3"}},
{"eventId":"5","eventType":"EVENT_TYPE_ACTIVITY_TASK_SCHEDULED","activityTaskScheduledEventAttributes":{"activityId":"5","activityType":{"name":"signalstore/query_signals"},"taskQueue":{"name":"test"},"workflowTaskCompletedEventId":"4"}},
{"eventId":"6","eventType":"EVENT_TYPE_ACTIVITY_TASK_STARTED","activityTaskStartedEventAttributes":{"scheduledEventId":"5"}},
{"eventId":"7","eventType":"EVENT_TYPE_ACTIVITY_TASK_COMPLETED","activityTaskCompletedEventAttributes":{"scheduledEventId":"5","startedEventId":"6","result":%s}},
{"eventId":"8","eventType":"EVENT_TYPE_WORKFLOW_TASK_SCHEDULED","workflowTaskScheduledEventAttributes":{}},
{"eventId":"9","eventType":"EVENT_TYPE_WORKFLOW_TASK_STARTED"},
{"eventId":"10","eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED","workflowTaskCompletedEventAttributes":{"scheduledEventId":"8","startedEventId":"9"}},
{"eventId":"11","eventType":"EVENT_TYPE_ACTIVITY_TASK_SCHEDULED","activityTaskScheduledEventAttributes":{"activityId":"11","activityType":{"name":"test/filter"},"taskQueue":{"name":"test"},"workflowTaskCompletedEventId":"10"}},
{"eventId":"12","eventType":"EVENT_TYPE_ACTIVITY_TASK_STARTED","activityTaskStartedEventAttributes":{"scheduledEventId":"11"}},
{"eventId":"13","eventType":"EVENT_TYPE_ACTIVITY_TASK_COMPLETED","activityTaskCompletedEventAttributes":{"scheduledEventId":"11","startedEventId":"12","result":%s}},
{"eventId":"14","eventType":"EVENT_TYPE_WORKFLOW_TASK_SCHEDULED","workflowTaskScheduledEventAttributes":{}},
{"eventId":"15","eventType":"EVENT_TYPE_WORKFLOW_TASK_STARTED"},
{"eventId":"16","eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED","workflowTaskCompletedEventAttributes":{"scheduledEventId":"14","startedEventId":"15"}},
{"eventId":"17","eventType":"EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED","signalExternalWorkflowExecutionInitiatedEventAttributes":{"workflowTaskCompletedEventId":"16","namespace":"default","workflowExecution":{"workflowId":"waiter","runId":"run"},"signalName":"00000000-0000-0000-0000-000000000001","control":"17","input":%s}},
{"eventId":"18","eventType":"EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED","externalWorkflowExecutionSignaledEventAttributes":{"initiatedEventId":"17","namespace":"default","workflowExecution":{"workflowId":"waiter","runId":"run"}}},
{"eventId":"19","eventType":"EVENT_TYPE_WORKFLOW_TASK_SCHEDULED","workflowTaskScheduledEventAttributes":{}},
{"eventId":"20","eventType":"EVENT_TYPE_WORKFLOW_TASK_STARTED"},
{"eventId":"21","eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED","workflowTaskCompletedEventAttributes":{"scheduledEventId":"19","startedEventId":"20"}},
{"eventId":"22","eventType":"EVENT_TYPE_ACTIVITY_TASK_SCHEDULED","activityTaskScheduledEventAttributes":{"activityId":"22","activityType":{"name":"signalstore/mark_signal"},"taskQueue":{"name":"test"},"workflowTaskCompletedEventId":"21"}},
{"eventId":"23","eventType":"EVENT_TYPE_ACTIVITY_TASK_STARTED","activityTaskStartedEventAttributes":{"scheduledEventId":"22"}},
{"eventId":"24","eventType":"EVENT_TYPE_ACTIVITY_TASK_COMPLETED","activityTaskCompletedEventAttributes":{"scheduledEventId":"22","startedEventId":"23","result":%s}},
{"eventId":"25","eventType":"EVENT_TYPE_WORKFLOW_TASK_SCHEDULED","workflowTaskScheduledEventAttributes":{}},
{"eventId":"26","eventType":"EVENT_TYPE_WORKFLOW_TASK_STARTED"},
{"eventId":"27","eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED","workflowTaskCompletedEventAttributes":{"scheduledEventId":"25","startedEventId":"26"}},
{"eventId":"28","eventType":"EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED","workflowExecutionCompletedEventAttributes":{"workflowTaskCompletedEventId":"27"}}
]}`, payload(querySignalsResult{Signals: rows}), payload(SignalFilterResult{Filtered: rows[:1], Args: []any{"matched"}}), payload("matched"), payload(MarkSignalResult{}))
	var history historypb.History
	if err := protojson.Unmarshal([]byte(encoded), &history); err != nil {
		t.Fatal(err)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(w.Workflows[reg.WorkflowName], workflow.RegisterOptions{Name: reg.WorkflowName})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), &history); err != nil {
		t.Fatal(err)
	}
}
