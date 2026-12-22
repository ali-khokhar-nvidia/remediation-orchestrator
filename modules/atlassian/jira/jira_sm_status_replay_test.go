// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
)

func TestGetStatusReplaysPreStatusHistory(t *testing.T) {
	const workflowName = "jira-sm-legacy-status-replay"
	request := &LegacyRequest{
		wi:                  &WorkItem{ConnectionName: "test", Key: "DEMO-1"},
		isServiceManagement: true,
	}

	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(
		func(ctx workflow.Context) (string, error) {
			status, err := getStatus(ctx, request, []string{"Open"})
			if err != nil {
				return "", err
			}
			if status != "" {
				return "", fmt.Errorf("pre-version historical status = %q, want empty", status)
			}
			return status, nil
		},
		workflow.RegisterOptions{Name: workflowName},
	)

	history := jiraReadReplayHistory(t, workflowName, request.wi, map[string]any{
		"created": "2026-06-29T12:00:00.000+0000",
		"updated": "2026-06-29T12:00:00.000+0000",
		"status":  map[string]any{"id": "1", "name": "Agent Working"},
	})

	if err := replayer.ReplayWorkflowHistory(
		temporallog.NewStructuredLogger(slogt.New(t)),
		history,
	); err != nil {
		t.Fatalf("replaying pre-status-history workflow: %v", err)
	}
}

func TestReadLabelsReplaysHistoryWithoutLabels(t *testing.T) {
	const workflowName = "jira-read-labels-replay"
	wi := &WorkItem{ConnectionName: "test", Key: "DEMO-1"}

	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(
		func(ctx workflow.Context) (string, error) {
			revs, err := wi.Read(ctx, WithFieldParticipation([]string{"status", "labels"}))
			if err != nil {
				return "", err
			}
			if labels := FieldValue(revs, "labels", messaging.FormatTokenList); labels != nil {
				return "", fmt.Errorf("pre-version labels = %v, want none", labels)
			}
			return "", nil
		},
		workflow.RegisterOptions{Name: workflowName},
	)
	history := jiraReadReplayHistory(t, workflowName, wi, map[string]any{
		"created": "2026-06-29T12:00:00.000+0000",
		"updated": "2026-06-29T12:00:00.000+0000",
		"status":  map[string]any{"id": "1", "name": "Agent Working"},
		"labels":  []string{"gpu"},
	})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
		t.Fatalf("replaying history recorded before labels were returned: %v", err)
	}
}

// A write used to ignore labels, so it neither fetched them nor sent an edit.
func TestWriteLabelsReplaysHistoryWithoutLabels(t *testing.T) {
	const (
		workflowName = "jira-write-labels-replay"
		taskQueue    = "jira-write-labels-replay"
	)
	wi := &WorkItem{ConnectionName: "test", Key: "DEMO-1"}

	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(
		func(ctx workflow.Context) error {
			return wi.Write(ctx, []*messaging.Revision{
				messaging.Tags(messaging.SetContent(messaging.FormatTokenList, []string{"gpu"})),
			})
		},
		workflow.RegisterOptions{Name: workflowName},
	)
	history := &historypb.History{Events: slices.Concat([]*historypb.HistoryEvent{
		{
			EventId:   1,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				WorkflowType: &commonpb.WorkflowType{Name: workflowName},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: taskQueue},
			}},
		},
		jiraStatusReplayWorkflowTaskScheduledEvent(2),
		jiraStatusReplayWorkflowTaskStartedEvent(3),
		jiraStatusReplayWorkflowTaskCompletedEvent(4, 2, 3),
	}, jiraReplayVersionEvents(t, 5, 4, "jira-narrow-issue-fetch", "jira-read-skip-changelog"), []*historypb.HistoryEvent{
		jiraStatusReplayActivityTaskScheduledEvent(t, 9, 4, taskQueue, ModuleName+"/"+ActivityWorkItemFieldMap, workItemGetArgs{
			workItemArgs: workItemArgs{Connection: &Connection{Name: wi.ConnectionName}, WorkItem: wi},
			Fields:       []string{"created", "updated", "project", "issuetype"},
		}),
		jiraStatusReplayActivityTaskStartedEvent(10, 9),
		jiraStatusReplayActivityTaskCompletedEvent(t, 11, 9, 10, &workItemGetResult{FieldMap: &atlassian.WorkItemScheme{
			Key:      wi.Key,
			EditMeta: labelsEditMeta(),
			Fields: map[string]any{
				"created": "2026-06-29T12:00:00.000+0000",
				"updated": "2026-06-29T12:00:00.000+0000",
			},
		}}),
		jiraStatusReplayWorkflowTaskScheduledEvent(12),
		jiraStatusReplayWorkflowTaskStartedEvent(13),
		jiraStatusReplayWorkflowTaskCompletedEvent(14, 12, 13),
		{
			EventId:   15,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
				WorkflowTaskCompletedEventId: 14,
			}},
		},
	})}
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
		t.Fatalf("replaying a write recorded before labels were written: %v", err)
	}
}

// jiraReadReplayHistory is a finished workflow that read the work item once, recorded
// when "jira-read-skip-changelog" was the only read gate.
func jiraReadReplayHistory(t *testing.T, workflowName string, wi *WorkItem, fields map[string]any) *historypb.History {
	t.Helper()
	const taskQueue = "jira-status-replay"
	return &historypb.History{Events: slices.Concat([]*historypb.HistoryEvent{
		{
			EventId:   1,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				WorkflowType: &commonpb.WorkflowType{Name: workflowName},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: taskQueue},
			}},
		},
		jiraStatusReplayWorkflowTaskScheduledEvent(2),
		jiraStatusReplayWorkflowTaskStartedEvent(3),
		jiraStatusReplayWorkflowTaskCompletedEvent(4, 2, 3),
	}, jiraReplayVersionEvents(t, 5, 4, "jira-read-skip-changelog"), []*historypb.HistoryEvent{
		jiraStatusReplayActivityTaskScheduledEvent(t, 7, 4, taskQueue, ModuleName+"/"+ActivityWorkItemFieldMap, workItemGetArgs{
			workItemArgs: workItemArgs{
				Connection: &Connection{Name: wi.ConnectionName},
				WorkItem:   wi,
			},
			Fields: []string{"*all", "attachment", "created", "updated", "project", "issuetype", "-comment"},
		}),
		jiraStatusReplayActivityTaskStartedEvent(8, 7),
		jiraStatusReplayActivityTaskCompletedEvent(t, 9, 7, 8, &workItemGetResult{FieldMap: &atlassian.WorkItemScheme{
			ID:       "10001",
			Key:      wi.Key,
			Self:     "https://jira.example.com/rest/api/3/issue/10001",
			EditMeta: labelsEditMeta(),
			Fields:   fields,
		}}),
		jiraStatusReplayWorkflowTaskScheduledEvent(10),
		jiraStatusReplayWorkflowTaskStartedEvent(11),
		jiraStatusReplayWorkflowTaskCompletedEvent(12, 10, 11),
		jiraStatusReplayActivityTaskScheduledEvent(t, 13, 12, taskQueue, ModuleName+"/"+ActivityWorkItemProperties, workItemPropertiesArgs{
			workItemArgs: workItemArgs{
				Connection: &Connection{Name: wi.ConnectionName},
				WorkItem:   wi,
			},
			Since: time.Time{},
		}),
		jiraStatusReplayActivityTaskStartedEvent(14, 13),
		jiraStatusReplayActivityTaskCompletedEvent(t, 15, 13, 14, &workItemPropertiesResult{}),
		jiraStatusReplayWorkflowTaskScheduledEvent(16),
		jiraStatusReplayWorkflowTaskStartedEvent(17),
		jiraStatusReplayWorkflowTaskCompletedEvent(18, 16, 17),
		jiraStatusReplayActivityTaskScheduledEvent(t, 19, 18, taskQueue, ModuleName+"/"+ActivityServerInfo, serverInfoArgs{
			Connection: &Connection{Name: wi.ConnectionName},
		}),
		jiraStatusReplayActivityTaskStartedEvent(20, 19),
		jiraStatusReplayActivityTaskCompletedEvent(t, 21, 19, 20, &serverInfoResult{
			Info: &models.ServerInformationScheme{BaseURL: "https://jira.example.com"},
		}),
		jiraStatusReplayWorkflowTaskScheduledEvent(22),
		jiraStatusReplayWorkflowTaskStartedEvent(23),
		jiraStatusReplayWorkflowTaskCompletedEvent(24, 22, 23),
		{
			EventId:   25,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
				Result:                       jiraStatusReplayPayloads(t, ""),
				WorkflowTaskCompletedEventId: 24,
			}},
		},
	})}
}

// jiraReplayVersionEvents records version 1 of each change, two events per change.
func jiraReplayVersionEvents(t *testing.T, eventID, workflowTaskCompletedEventID int64, changeIDs ...string) []*historypb.HistoryEvent {
	t.Helper()
	var events []*historypb.HistoryEvent
	var versions []string
	for _, changeID := range changeIDs {
		versions = append(versions, changeID+"-1")
		events = append(events, &historypb.HistoryEvent{
			EventId:   eventID,
			EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
			Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
				MarkerName: "Version",
				Details: map[string]*commonpb.Payloads{
					"change-id": jiraStatusReplayPayloads(t, changeID),
					"version":   jiraStatusReplayPayloads(t, workflow.Version(1)),
				},
				WorkflowTaskCompletedEventId: workflowTaskCompletedEventID,
			}},
		}, &historypb.HistoryEvent{
			EventId:   eventID + 1,
			EventType: enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
			Attributes: &historypb.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &historypb.UpsertWorkflowSearchAttributesEventAttributes{
				SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
					"TemporalChangeVersion": jiraStatusReplayPayloads(t, versions).Payloads[0],
				}},
				WorkflowTaskCompletedEventId: workflowTaskCompletedEventID,
			}},
		})
		eventID += 2
	}
	return events
}

func jiraStatusReplayPayloads(t *testing.T, values ...any) *commonpb.Payloads {
	t.Helper()
	payloads, err := converter.GetDefaultDataConverter().ToPayloads(values...)
	if err != nil {
		t.Fatalf("encoding replay payloads: %v", err)
	}
	return payloads
}

func jiraStatusReplayWorkflowTaskScheduledEvent(eventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId:   eventID,
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
			WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{},
		},
	}
}

func jiraStatusReplayWorkflowTaskStartedEvent(eventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId:   eventID,
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
	}
}

func jiraStatusReplayWorkflowTaskCompletedEvent(eventID, scheduledEventID, startedEventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId:   eventID,
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
			ScheduledEventId: scheduledEventID,
			StartedEventId:   startedEventID,
		}},
	}
}

func jiraStatusReplayActivityTaskScheduledEvent(t *testing.T, eventID, workflowTaskCompletedEventID int64, taskQueue, activityType string, input any) *historypb.HistoryEvent {
	t.Helper()
	return &historypb.HistoryEvent{
		EventId:   eventID,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
			ActivityId:                   strconv.FormatInt(eventID, 10),
			ActivityType:                 &commonpb.ActivityType{Name: activityType},
			TaskQueue:                    &taskqueuepb.TaskQueue{Name: taskQueue},
			Input:                        jiraStatusReplayPayloads(t, input),
			WorkflowTaskCompletedEventId: workflowTaskCompletedEventID,
		}},
	}
}

func jiraStatusReplayActivityTaskStartedEvent(eventID, scheduledEventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId:   eventID,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{
			ScheduledEventId: scheduledEventID,
		}},
	}
}

func jiraStatusReplayActivityTaskCompletedEvent(t *testing.T, eventID, scheduledEventID, startedEventID int64, result any) *historypb.HistoryEvent {
	t.Helper()
	return &historypb.HistoryEvent{
		EventId:   eventID,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
			ScheduledEventId: scheduledEventID,
			StartedEventId:   startedEventID,
			Result:           jiraStatusReplayPayloads(t, result),
		}},
	}
}
