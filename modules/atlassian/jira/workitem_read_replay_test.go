// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"testing"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
)

// Rendering a field can run an activity, so a recorded read must keep leaving out
// the fields it could not see.
func TestReadReplaysHistoryWithoutOffScreenFields(t *testing.T) {
	const name = "jira-read-off-screen-fields-replay"
	wi := &WorkItem{ConnectionName: "test", Key: "DEMO-1"}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		revs, err := wi.Read(ctx, WithFieldParticipation([]string{"description"}))
		if err == nil && len(revs) > 0 {
			return fmt.Errorf("read %d fields, want none", len(revs))
		}
		return err
	}, workflow.RegisterOptions{Name: name})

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
			jiraStatusReplayActivityTaskScheduledEvent(t, id, completedTask, "test", ModuleName+"/"+activityName, nil),
			jiraStatusReplayActivityTaskStartedEvent(id+1, id),
			jiraStatusReplayActivityTaskCompletedEvent(t, id+2, id, id+1, result),
		)
		task()
	}
	task()
	activity(ActivityWorkItemChangeLog, &workItemChangeLogResult{})
	activity(ActivityWorkItemFieldMap, &workItemGetResult{FieldMap: &atlassian.WorkItemScheme{
		Key:            "DEMO-1",
		EditMeta:       &atlassian.WorkItemEditMeta{Fields: map[string]*atlassian.WorkItemFieldMetadata{}},
		Names:          map[string]string{"description": "Description"},
		Schema:         map[string]*models.IssueFieldSchemaScheme{"description": {Type: "string", System: "description"}},
		RenderedFields: map[string]any{"description": "<p>Broken node</p>"},
		Fields: map[string]any{
			"created":     "2026-06-29T12:00:00.000+0000",
			"updated":     "2026-06-29T12:00:00.000+0000",
			"description": "Broken node",
		},
	}})
	activity(ActivityWorkItemProperties, &workItemPropertiesResult{})
	h.Events = append(h.Events, &historypb.HistoryEvent{
		EventId: int64(len(h.Events) + 1), EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: completedTask}},
	})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), h); err != nil {
		t.Fatal(err)
	}
}
