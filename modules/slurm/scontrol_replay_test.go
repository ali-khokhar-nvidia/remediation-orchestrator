// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

func TestScontrolCommandReplaysHistoriesWithoutQuotingGate(t *testing.T) {
	for _, withMarker := range []bool{false, true} {
		t.Run(fmt.Sprintf("quoting marker=%v", withMarker), func(t *testing.T) {
			const workflowName = "scontrol-quoting-replay"
			sm := &Module{}
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
				name, args, err := sm.scontrolCommand(ctx, "update", "nodename=node-[1-2]", "reason=history reason")
				if err != nil {
					return err
				}
				want := []string{"update", "nodename=node-[1-2]", "reason=history reason"}
				if name != "sudo $(which scontrol)" || !reflect.DeepEqual(args, want) {
					t.Errorf("replayed command = %q %q, want %q %q", name, args, "sudo $(which scontrol)", want)
				}
				ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
				return workflow.ExecuteActivity(ctx, "slurm/capture-command", command.ExecuteCommandArgs{Command: name, Args: args}).Get(ctx, nil)
			}, workflow.RegisterOptions{Name: workflowName})
			if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), scontrolQuotingHistory(t, workflowName, withMarker)); err != nil {
				t.Fatalf("replay scontrol history: %v", err)
			}
		})
	}
}

func scontrolQuotingHistory(t *testing.T, workflowName string, withMarker bool) *historypb.History {
	t.Helper()
	payloads := func(value any) *commonpb.Payloads {
		p, err := converter.GetDefaultDataConverter().ToPayloads(value)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	history := &historypb.History{}
	add := func(event *historypb.HistoryEvent) int64 {
		event.EventId = int64(len(history.Events) + 1)
		history.Events = append(history.Events, event)
		return event.EventId
	}
	add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
		WorkflowType: &commonpb.WorkflowType{Name: workflowName}, TaskQueue: &taskqueuepb.TaskQueue{Name: "scontrol-replay"},
	}}})
	add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{}}})
	add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED})
	add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{ScheduledEventId: 2, StartedEventId: 3}}})
	nodeArgument := "nodename=node-[1-2]"
	if withMarker {
		// These events represent histories recorded before the quoting gate was removed.
		add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_MARKER_RECORDED, Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
			MarkerName: "Version", WorkflowTaskCompletedEventId: 4, Details: map[string]*commonpb.Payloads{"change-id": payloads("slurm_scontrol_literal_args"), "version": payloads(1)},
		}}})
		add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, Attributes: &historypb.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &historypb.UpsertWorkflowSearchAttributesEventAttributes{
			WorkflowTaskCompletedEventId: 4, SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"TemporalChangeVersion": payloads([]string{"slurm_scontrol_literal_args-1"}).Payloads[0]}},
		}}})
		nodeArgument = "'nodename=node-[1-2]'"
	}
	scheduled := add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
		ActivityId: fmt.Sprint(len(history.Events) + 1), ActivityType: &commonpb.ActivityType{Name: "slurm/capture-command"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "scontrol-replay"}, StartToCloseTimeout: durationpb.New(time.Minute), WorkflowTaskCompletedEventId: 4,
		Input: payloads(command.ExecuteCommandArgs{Command: "sudo", Args: []string{"$(which scontrol)", "update", nodeArgument, `reason="history reason"`}}),
	}}})
	started := add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled}}})
	add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: scheduled, StartedEventId: started}}})
	taskScheduled := add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{}}})
	taskStarted := add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED})
	taskCompleted := add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{ScheduledEventId: taskScheduled, StartedEventId: taskStarted}}})
	add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: taskCompleted}}})
	return history
}
