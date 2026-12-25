// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
)

// A script that knows both releases calls the old function in the one before and the new one here.
// A run that is open during the upgrade, or during a rollback, goes from one to the other.
const bothReleases = `metrics.record_histogram("h", 0.5, [7.0]) if hasattr(metrics, "record_histogram") else metrics.record_float_histogram("h", 0.5)`

// Both releases write this history, so the one before continues it after a rollback.
func TestContinuesARunOfTheReleaseBefore(t *testing.T) {
	f := newFixture(t, nil)
	record := f.workflow("both.star", bothReleases)
	replayer := temporalworker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		if err := record(ctx); err != nil {
			return err
		}
		return workflow.Sleep(ctx, time.Hour)
	}, workflow.RegisterOptions{Name: "metrics"})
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
		{EventId: 5, EventType: enumspb.EVENT_TYPE_MARKER_RECORDED, Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{
			MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
				MarkerName:                   "Version",
				Details:                      map[string]*commonpb.Payloads{"change-id": payloads(t, "metrics-bypass-activity"), "version": payloads(t, 1)},
				WorkflowTaskCompletedEventId: 4,
			},
		}},
		{EventId: 6, EventType: enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, Attributes: &historypb.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{
			UpsertWorkflowSearchAttributesEventAttributes: &historypb.UpsertWorkflowSearchAttributesEventAttributes{
				SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
					"TemporalChangeVersion": payloads(t, []string{"metrics-bypass-activity-1"}).Payloads[0],
				}},
				WorkflowTaskCompletedEventId: 4,
			},
		}},
		{EventId: 7, EventType: enumspb.EVENT_TYPE_TIMER_STARTED, Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{
			TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{
				TimerId: "7", StartToFireTimeout: durationpb.New(time.Hour), WorkflowTaskCompletedEventId: 4,
			},
		}},
	}}); err != nil {
		t.Error(err)
	}
	// The replay itself records nothing, so it doesn't choose the buckets either.
	f.wantGoodRecording()
}

func payloads(t *testing.T, value any) *commonpb.Payloads {
	t.Helper()
	encoded, err := converter.GetDefaultDataConverter().ToPayloads(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// Without the marker, the release before this one schedules an activity that the run never had.
func TestWritesTheMarkerForTheReleaseBefore(t *testing.T) {
	f := newFixture(t, nil)
	for _, line := range []string{`metrics.set_int_gauge("a_gauge", 7)`, `metrics.increment_int_counter("a_counter", 2)`, bothReleases} {
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		env.OnGetVersion("metrics-bypass-activity", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1)).Once()
		env.ExecuteWorkflow(f.workflow("a.star", line))
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
		env.AssertExpectations(t)
	}
}
