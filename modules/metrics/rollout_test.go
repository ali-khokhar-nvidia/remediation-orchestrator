// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// The next release records a metric without a marker. After a rollback this one continues its runs.
func TestContinuesARunOfTheNextRelease(t *testing.T) {
	replayer := temporalworker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(recordEachMetric(t), workflow.RegisterOptions{Name: "metrics"})
	if err := replayer.ReplayWorkflowHistory(nil, &historypb.History{Events: []*historypb.HistoryEvent{
		{EventId: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				WorkflowType: &commonpb.WorkflowType{Name: "metrics"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "q"},
			},
		}},
		{EventId: 2, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
			WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{TaskQueue: &taskqueuepb.TaskQueue{Name: "q"}},
		}},
		{EventId: 3, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{
			WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{ScheduledEventId: 2},
		}},
		{EventId: 4, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{
			WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{ScheduledEventId: 2, StartedEventId: 3},
		}},
		{EventId: 5, EventType: enumspb.EVENT_TYPE_TIMER_STARTED, Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{
			TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{
				TimerId: "5", StartToFireTimeout: durationpb.New(time.Hour), WorkflowTaskCompletedEventId: 4,
			},
		}},
	}}); err != nil {
		t.Error(err)
	}
}

// Without the marker, the release before this one schedules an activity that the run never had.
func TestWritesTheMarkerForTheReleaseBefore(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.OnGetVersion("metrics-bypass-activity", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1)).Times(3)
	env.ExecuteWorkflow(recordEachMetric(t))
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	env.AssertExpectations(t)
}

// recordEachMetric returns a workflow that records one metric of each kind and then waits.
func recordEachMetric(t *testing.T) func(workflow.Context) error {
	t.Helper()
	m := NewModule(worker.NewMockWorker(), sdkmetric.NewMeterProvider(), "test-datacenter", slogt.New(t))
	if err := m.DefineIntGauge("gauge", "A gauge."); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineIntCounter("counter", "A counter."); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineFloatHistogram("histogram", "A histogram.", []float64{1}); err != nil {
		t.Fatal(err)
	}
	return func(ctx workflow.Context) error {
		if _, err := m.SetIntGaugeFromWorkflow(ctx, SetIntGaugeArgs{GaugeName: "gauge", GaugeValue: 1}); err != nil {
			return err
		}
		if _, err := m.IncrementIntCounterFromWorkflow(ctx, IncrementIntCounterArgs{CounterName: "counter", IncrementValue: 1}); err != nil {
			return err
		}
		if _, err := m.RecordFloatHistogramFromWorkflow(ctx, RecordFloatHistogramArgs{HistogramName: "histogram", Value: 1}); err != nil {
			return err
		}
		return workflow.Sleep(ctx, time.Hour)
	}
}
