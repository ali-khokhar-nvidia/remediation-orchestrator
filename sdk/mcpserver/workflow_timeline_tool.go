// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
)

type workflowAnalyzer interface {
	AnalyzeWorkflow(ctx context.Context, workflowID, runID string) (*scriptworkflow.AnalysisLog, error)
}

const (
	workflowTimelineDefaultLimit  = 100
	workflowTimelineMaxLimit      = 1000
	workflowTimelineMaxEventBytes = 256 * 1024
	printActivityType             = "builtins/print"
)

var workflowTimelineTool = &mcp.Tool{
	Name:        "workflow_timeline",
	Description: fmt.Sprintf("Get the timeline of one workflow run in execution order: function calls, activities, child workflows and errors. The events of one response are at most %[1]d KB. An event that is larger than %[1]d KB is returned alone. When more is true, send next_offset as offset to get the next events. Also send the run_id of the response and the same event_types and prints_only.", workflowTimelineMaxEventBytes/1024),
}

type WorkflowTimelineParams struct {
	WorkflowID     string   `json:"workflow_id" jsonschema:"Workflow ID. Required."`
	RunID          string   `json:"run_id,omitempty" jsonschema:"Run ID. Default: the latest run of the workflow."`
	EventTypes     []string `json:"event_types,omitempty" jsonschema:"Return only these event types: FunctionCall, FunctionReturn, FunctionError, ActivityStart, ActivityComplete, ActivityFail, ChildWorkflowStart, ChildWorkflowComplete, ChildWorkflowFail, OnFailureHandlerStarted. Default: all event types."`
	PrintsOnly     bool     `json:"prints_only,omitempty" jsonschema:"Return only the print() calls of the script, each with its message. Do not use with event_types. Default false."`
	IncludeDetails bool     `json:"include_details,omitempty" jsonschema:"Include the arguments, results and other details of each event. Default false."`
	Limit          *int     `json:"limit,omitempty" jsonschema:"Number of events to return, from 1 to 1000. Default 100."`
	Offset         *int     `json:"offset,omitempty" jsonschema:"Number of events to skip. Default 0."`
}

// WorkflowTimelineEvent is one analysis event. Name is the function, activity
// or child workflow type. StartSequenceID links a return, completion or
// failure to the event that started it.
type WorkflowTimelineEvent struct {
	SequenceID      int             `json:"sequence_id"`
	Type            string          `json:"type"`
	Timestamp       *time.Time      `json:"timestamp,omitempty"`
	Name            string          `json:"name,omitempty"`
	Message         string          `json:"message,omitempty"`
	Error           string          `json:"error,omitempty"`
	StartSequenceID int             `json:"start_sequence_id,omitempty"`
	ChildWorkflowID string          `json:"child_workflow_id,omitempty"`
	ChildRunID      string          `json:"child_run_id,omitempty"`
	Details         json.RawMessage `json:"details,omitempty"`
}

// WorkflowTimelineResult is the MCP response for the workflow_timeline tool.
// TotalEvents counts the events that match event_types or prints_only. More is
// true when events after the returned ones match. NextOffset is then the
// offset of the next page.
type WorkflowTimelineResult struct {
	WorkflowID   string                  `json:"workflow_id"`
	RunID        string                  `json:"run_id"`
	WorkflowType string                  `json:"workflow_type,omitempty"`
	Status       string                  `json:"status"`
	StartTime    *time.Time              `json:"start_time,omitempty"`
	CloseTime    *time.Time              `json:"close_time,omitempty"`
	ScriptID     string                  `json:"script_id,omitempty"`
	ScriptName   string                  `json:"script_name,omitempty"`
	TotalEvents  int                     `json:"total_events"`
	Events       []WorkflowTimelineEvent `json:"events"`
	More         bool                    `json:"more"`
	NextOffset   int                     `json:"next_offset,omitempty"`
}

type analysisEventJSON struct {
	SequenceID int                                `json:"sequence_id"`
	Type       string                             `json:"type"`
	Timing     *scriptworkflow.TemporalTimingInfo `json:"timing"`
	Details    json.RawMessage                    `json:"details"`
}

type analysisEventDetailsJSON struct {
	FunctionName                 string            `json:"functionName"`
	ActivityType                 string            `json:"activityType"`
	Args                         []json.RawMessage `json:"args"`
	WorkflowType                 string            `json:"workflowType"`
	WorkflowID                   string            `json:"workflowId"`
	RunID                        string            `json:"runId"`
	Error                        string            `json:"error"`
	FunctionCallSequenceID       int               `json:"functionCallSequenceID"`
	ActivityStartSequenceID      int               `json:"activityStartSequenceID"`
	ChildWorkflowStartSequenceID int               `json:"childWorkflowStartSequenceID"`
}

var workflowTimelineEventTypes = []string{
	string(scriptworkflow.EventTypeFunctionCall),
	string(scriptworkflow.EventTypeFunctionReturn),
	string(scriptworkflow.EventTypeFunctionError),
	string(scriptworkflow.EventTypeActivityStart),
	string(scriptworkflow.EventTypeActivityComplete),
	string(scriptworkflow.EventTypeActivityFail),
	string(scriptworkflow.EventTypeChildWorkflowStart),
	string(scriptworkflow.EventTypeChildWorkflowComplete),
	string(scriptworkflow.EventTypeChildWorkflowFail),
	string(scriptworkflow.OnFailureHandlerStarted),
}

// handleWorkflowTimeline returns the MCP tool handler for workflow_timeline.
// It replays the run like GET /api/v1/script/debug and returns one page of its
// events, without arguments and results unless include_details is set.
func handleWorkflowTimeline(analyzer workflowAnalyzer) func(context.Context, *mcp.CallToolRequest, *WorkflowTimelineParams) (*mcp.CallToolResult, any, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, params *WorkflowTimelineParams) (result *mcp.CallToolResult, structured any, err error) {
		if params.WorkflowID == "" {
			return nil, nil, errors.New("workflow_id is required")
		}
		if params.PrintsOnly && len(params.EventTypes) > 0 {
			return nil, nil, errors.New("use prints_only or event_types, not both")
		}
		for _, eventType := range params.EventTypes {
			if !slices.Contains(workflowTimelineEventTypes, eventType) {
				return nil, nil, fmt.Errorf("event_types: unknown event type %q", eventType)
			}
		}
		limit := workflowTimelineDefaultLimit
		if params.Limit != nil {
			limit = *params.Limit
		}
		if limit < 1 || limit > workflowTimelineMaxLimit {
			return nil, nil, fmt.Errorf("limit must be from 1 to %d, got %d", workflowTimelineMaxLimit, limit)
		}
		offset := 0
		if params.Offset != nil {
			offset = *params.Offset
		}
		if offset < 0 {
			return nil, nil, fmt.Errorf("offset must be 0 or more, got %d", offset)
		}

		analysisLog, err := analyzer.AnalyzeWorkflow(ctx, params.WorkflowID, params.RunID)
		if err != nil {
			return nil, nil, err
		}
		defer func() {
			if closeErr := analysisLog.Close(); closeErr != nil {
				result, structured = nil, nil
				err = errors.Join(err, fmt.Errorf("close workflow analysis: %w", closeErr))
			}
		}()

		out := WorkflowTimelineResult{
			WorkflowID: params.WorkflowID,
			Status:     analysisLog.WorkflowStatus,
			ScriptID:   analysisLog.ScriptID,
			ScriptName: analysisLog.ScriptName,
			Events:     []WorkflowTimelineEvent{},
		}
		out.RunID, _ = analysisLog.WorkflowExecutionInfo["run_id"].(string)
		out.WorkflowType, _ = analysisLog.WorkflowExecutionInfo["type"].(string)
		if !analysisLog.WorkflowStartTime.IsZero() {
			out.StartTime = &analysisLog.WorkflowStartTime
		}
		if !analysisLog.WorkflowCloseTime.IsZero() {
			out.CloseTime = &analysisLog.WorkflowCloseTime
		}

		pageBytes := 0
		pageFull := false
		err = analysisLog.ForEachEventContext(ctx, func(_ scriptworkflow.Event, data json.RawMessage) error {
			event, decodeErr := timelineEvent(data, params.IncludeDetails)
			if decodeErr != nil {
				return decodeErr
			}
			if len(params.EventTypes) > 0 && !slices.Contains(params.EventTypes, event.Type) {
				return nil
			}
			if params.PrintsOnly && !isPrintEvent(event) {
				return nil
			}
			index := out.TotalEvents
			out.TotalEvents++
			if index < offset || pageFull {
				return nil
			}
			encoded, marshalErr := json.Marshal(event)
			if marshalErr != nil {
				return marshalErr
			}
			// The first event of a page is always returned, so paging cannot
			// stall on one event that is larger than the cap.
			if len(out.Events) == limit || (len(out.Events) > 0 && pageBytes+len(encoded) > workflowTimelineMaxEventBytes) {
				pageFull = true
				return nil
			}
			pageBytes += len(encoded)
			out.Events = append(out.Events, event)
			return nil
		})
		if err != nil {
			return nil, nil, fmt.Errorf("read workflow analysis events: %w", err)
		}

		if next := offset + len(out.Events); next < out.TotalEvents {
			out.More = true
			out.NextOffset = next
		}
		return jsonToolResult(out)
	}
}

func timelineEvent(data json.RawMessage, includeDetails bool) (WorkflowTimelineEvent, error) {
	var raw analysisEventJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return WorkflowTimelineEvent{}, fmt.Errorf("decode analysis event: %w", err)
	}
	var details analysisEventDetailsJSON
	if len(raw.Details) > 0 {
		if err := json.Unmarshal(raw.Details, &details); err != nil {
			return WorkflowTimelineEvent{}, fmt.Errorf("decode analysis event %d details: %w", raw.SequenceID, err)
		}
	}
	event := WorkflowTimelineEvent{
		SequenceID:      raw.SequenceID,
		Type:            raw.Type,
		Name:            cmp.Or(details.FunctionName, details.ActivityType, details.WorkflowType),
		Error:           details.Error,
		StartSequenceID: cmp.Or(details.FunctionCallSequenceID, details.ActivityStartSequenceID, details.ChildWorkflowStartSequenceID),
		ChildWorkflowID: details.WorkflowID,
		ChildRunID:      details.RunID,
	}
	if isPrintEvent(event) && len(details.Args) > 0 {
		var args struct {
			Message string `json:"Message"`
		}
		if err := json.Unmarshal(details.Args[0], &args); err != nil {
			return WorkflowTimelineEvent{}, fmt.Errorf("decode print message of analysis event %d: %w", raw.SequenceID, err)
		}
		event.Message = args.Message
	}
	if raw.Timing != nil && !raw.Timing.Timestamp.IsZero() {
		event.Timestamp = &raw.Timing.Timestamp
	}
	if includeDetails {
		event.Details = raw.Details
	}
	return event, nil
}

func isPrintEvent(event WorkflowTimelineEvent) bool {
	return event.Type == string(scriptworkflow.EventTypeActivityStart) && event.Name == printActivityType
}
