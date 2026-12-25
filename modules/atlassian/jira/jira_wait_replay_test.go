// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
)

func TestWaitForChangeReplaysRepeatedRegistrations(t *testing.T) {
	const name = "legacy-ticket-wait"
	replayer := worker.NewWorkflowReplayer()
	request := &LegacyRequest{wi: &WorkItem{ConnectionName: "example", Key: "TEST-1", ID: "1"}}
	replayer.RegisterWorkflowWithOptions(waitInScript(t, request, "def retry(request):\n    return True\ndef main():\n    ticket().wait_for_change('status = Done', timeout = '1s', retry_timeout_fn = retry)\n", nil), workflow.RegisterOptions{Name: name})
	h := &historypb.History{Events: []*historypb.HistoryEvent{{
		EventId: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
			WorkflowType: &commonpb.WorkflowType{Name: name}, TaskQueue: &taskqueuepb.TaskQueue{Name: "test"},
		}},
	}}}
	var completedTask int64
	task := func() {
		id := int64(len(h.Events) + 1)
		h.Events = append(h.Events, jiraStatusReplayWorkflowTaskScheduledEvent(id), jiraStatusReplayWorkflowTaskStartedEvent(id+1), jiraStatusReplayWorkflowTaskCompletedEvent(id+2, id, id+1))
		completedTask = id + 2
	}
	activity := func(activityName string, result any) {
		id := int64(len(h.Events) + 1)
		h.Events = append(h.Events,
			jiraStatusReplayActivityTaskScheduledEvent(t, id, completedTask, "test", activityName, nil),
			jiraStatusReplayActivityTaskStartedEvent(id+1, id),
			jiraStatusReplayActivityTaskCompletedEvent(t, id+2, id, id+1, result),
		)
	}
	task()
	for attempt := 1; attempt <= 3; attempt++ {
		activity("signalstore/create_signal", &signalstore.CreateSignalResult{SignalName: fmt.Sprintf("wait-%d", attempt)})
		task()
		id := int64(len(h.Events) + 1)
		timerID := strconv.FormatInt(id, 10)
		h.Events = append(h.Events, &historypb.HistoryEvent{
			EventId: id, EventType: enumspb.EVENT_TYPE_TIMER_STARTED,
			Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{
				TimerId: timerID, StartToFireTimeout: durationpb.New(time.Second), WorkflowTaskCompletedEventId: completedTask,
			}},
		})
		if attempt < 3 {
			h.Events = append(h.Events, &historypb.HistoryEvent{
				EventId: id + 1, EventType: enumspb.EVENT_TYPE_TIMER_FIRED,
				Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{TimerId: timerID, StartedEventId: id}},
			})
			task()
			continue
		}
		h.Events = append(h.Events, &historypb.HistoryEvent{
			EventId: id + 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: &historypb.WorkflowExecutionSignaledEventAttributes{SignalName: "wait-3"}},
		})
		task()
	}
	for attempt := 3; attempt > 0; attempt-- {
		activity("signalstore/remove_signal", &signalstore.RemoveSignalResult{})
		task()
	}
	h.Events = append(h.Events, &historypb.HistoryEvent{
		EventId: int64(len(h.Events) + 1), EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: completedTask}},
	})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), h); err != nil {
		t.Fatal(err)
	}
}
