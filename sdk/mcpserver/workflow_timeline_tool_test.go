// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
)

type mockWorkflowAnalyzer struct {
	gotWorkflowID string
	gotRunID      string
	build         func(t *testing.T) *scriptworkflow.AnalysisLog
	err           error
	t             *testing.T
}

func (m *mockWorkflowAnalyzer) AnalyzeWorkflow(_ context.Context, workflowID, runID string) (*scriptworkflow.AnalysisLog, error) {
	m.gotWorkflowID = workflowID
	m.gotRunID = runID
	if m.err != nil {
		return nil, m.err
	}
	return m.build(m.t), nil
}

var timelineStart = time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)

// buildTimelineLog returns a run with five events: 1 FunctionCall drain_node,
// 2 ActivityStart run_command, 3 ActivityComplete run_command (linked to 2,
// with a result of outputBytes bytes), 4 ChildWorkflowStart, 5 FunctionError.
func buildTimelineLog(t *testing.T, outputBytes int) *scriptworkflow.AnalysisLog {
	t.Helper()
	al := scriptworkflow.NewAnalysisLog()
	t.Cleanup(func() { _ = al.Close() })
	al.ScriptID = "script-1"
	al.ScriptName = "on_drain_node"
	al.WorkflowStatus = "COMPLETED"
	al.WorkflowStartTime = timelineStart
	al.WorkflowCloseTime = timelineStart.Add(time.Hour)
	al.WorkflowExecutionInfo["run_id"] = "run-1"
	al.WorkflowExecutionInfo["type"] = "ScriptWorkflow"

	appendAt := func(event scriptworkflow.Event, minute int) {
		event.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: timelineStart.Add(time.Duration(minute) * time.Minute)})
		al.AppendTypedEvent(event)
	}
	appendAt(scriptworkflow.NewFunctionCallEvent("drain_node", []any{"pool0-01132"}, nil, ""), 1)
	appendAt(scriptworkflow.NewActivityStartEvent("run_command", []any{"nvidia-smi"}), 2)
	complete := scriptworkflow.NewActivityCompleteEvent("run_command", map[string]any{"stdout": strings.Repeat("x", outputBytes)})
	complete.Details.ActivityStartSequenceID = 2
	appendAt(complete, 3)
	appendAt(scriptworkflow.NewChildWorkflowStartEvent("ScriptWorkflow", "child-wf", nil), 4)
	appendAt(scriptworkflow.NewFunctionErrorEvent("drain_node", "node busy"), 5)
	return al
}

func timelineAt(minute int) *time.Time {
	ts := timelineStart.Add(time.Duration(minute) * time.Minute)
	return &ts
}

func TestHandleWorkflowTimeline(t *testing.T) {
	allEvents := []WorkflowTimelineEvent{
		{SequenceID: 1, Type: "FunctionCall", Timestamp: timelineAt(1), Name: "drain_node"},
		{SequenceID: 2, Type: "ActivityStart", Timestamp: timelineAt(2), Name: "run_command"},
		{SequenceID: 3, Type: "ActivityComplete", Timestamp: timelineAt(3), Name: "run_command", StartSequenceID: 2},
		{SequenceID: 4, Type: "ChildWorkflowStart", Timestamp: timelineAt(4), Name: "ScriptWorkflow", ChildWorkflowID: "child-wf"},
		{SequenceID: 5, Type: "FunctionError", Timestamp: timelineAt(5), Name: "drain_node", Error: "node busy"},
	}
	metadata := WorkflowTimelineResult{
		WorkflowID:   "wf-1",
		RunID:        "run-1",
		WorkflowType: "ScriptWorkflow",
		Status:       "COMPLETED",
		StartTime:    timelineAt(0),
		CloseTime:    timelineAt(60),
		ScriptID:     "script-1",
		ScriptName:   "on_drain_node",
	}
	withPage := func(total int, events []WorkflowTimelineEvent, nextOffset int) WorkflowTimelineResult {
		r := metadata
		r.TotalEvents = total
		r.Events = events
		r.More = nextOffset > 0
		r.NextOffset = nextOffset
		return r
	}

	tests := []struct {
		name        string
		params      WorkflowTimelineParams
		outputBytes int
		want        WorkflowTimelineResult
		wantErr     string
	}{
		{
			name:   "check defaults",
			params: WorkflowTimelineParams{WorkflowID: "wf-1"},
			want:   withPage(5, allEvents, 0),
		},
		{
			name:   "limit and offset page through events",
			params: WorkflowTimelineParams{WorkflowID: "wf-1", RunID: "run-1", Limit: intPtr(2), Offset: intPtr(1)},
			want:   withPage(5, allEvents[1:3], 3),
		},
		{
			name:   "event_types filter applies before paging",
			params: WorkflowTimelineParams{WorkflowID: "wf-1", EventTypes: []string{"FunctionCall", "FunctionError"}, Limit: intPtr(1)},
			want:   withPage(2, []WorkflowTimelineEvent{allEvents[0]}, 1),
		},
		{
			name:        "byte cap ends the page before a large event",
			params:      WorkflowTimelineParams{WorkflowID: "wf-1", IncludeDetails: true},
			outputBytes: workflowTimelineMaxEventBytes,
		},
		{name: "missing workflow_id", params: WorkflowTimelineParams{}, wantErr: "workflow_id is required"},
		{name: "unknown event type", params: WorkflowTimelineParams{WorkflowID: "wf-1", EventTypes: []string{"Print"}}, wantErr: `unknown event type "Print"`},
		{name: "limit above range", params: WorkflowTimelineParams{WorkflowID: "wf-1", Limit: intPtr(1001)}, wantErr: "limit must be from 1 to 1000"},
		{name: "prints_only with event_types", params: WorkflowTimelineParams{WorkflowID: "wf-1", PrintsOnly: true, EventTypes: []string{"ActivityStart"}}, wantErr: "use prints_only or event_types, not both"},
		{name: "negative offset", params: WorkflowTimelineParams{WorkflowID: "wf-1", Offset: intPtr(-1)}, wantErr: "offset must be 0 or more"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			analyzer := &mockWorkflowAnalyzer{t: t, build: func(t *testing.T) *scriptworkflow.AnalysisLog {
				return buildTimelineLog(t, tt.outputBytes)
			}}
			res, _, err := handleWorkflowTimeline(analyzer)(context.Background(), nil, &tt.params)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want one containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if analyzer.gotWorkflowID != tt.params.WorkflowID || analyzer.gotRunID != tt.params.RunID {
				t.Errorf("analyzed %q/%q, want %q/%q", analyzer.gotWorkflowID, analyzer.gotRunID, tt.params.WorkflowID, tt.params.RunID)
			}
			got := decodeWorkflowTimelineResult(t, res)
			if tt.outputBytes > 0 {
				// Events 1 and 2 fit. Event 3 carries the large output and starts the next page.
				if len(got.Events) != 2 || !got.More || got.NextOffset != 2 || got.Events[0].Details == nil {
					t.Errorf("got %d events, more=%v, next_offset=%d, details=%s; want 2 events with details, more, next_offset 2",
						len(got.Events), got.More, got.NextOffset, got.Events[0].Details)
				}
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("result =\n%+v\nwant\n%+v", got, tt.want)
			}
		})
	}
}

func TestHandleWorkflowTimeline_PrintsOnly(t *testing.T) {
	analyzer := &mockWorkflowAnalyzer{t: t, build: func(t *testing.T) *scriptworkflow.AnalysisLog {
		al := buildTimelineLog(t, 0)
		for i, message := range []string{"draining pool0-01132", "drain done"} {
			call := scriptworkflow.NewFunctionCallEvent("print", []any{message}, nil, "")
			al.AppendTypedEvent(call)
			start := scriptworkflow.NewActivityStartEvent(printActivityType, []any{map[string]any{"Message": message}})
			start.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: timelineStart.Add(time.Duration(10+i) * time.Minute)})
			al.AppendTypedEvent(start)
			complete := scriptworkflow.NewActivityCompleteEvent(printActivityType, map[string]any{"Message": message})
			complete.Details.ActivityStartSequenceID = start.GetSequenceID()
			al.AppendTypedEvent(complete)
		}
		return al
	}}
	res, _, err := handleWorkflowTimeline(analyzer)(context.Background(), nil, &WorkflowTimelineParams{WorkflowID: "wf-1", PrintsOnly: true})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := decodeWorkflowTimelineResult(t, res)
	want := []WorkflowTimelineEvent{
		{SequenceID: 7, Type: "ActivityStart", Timestamp: timelineAt(10), Name: printActivityType, Message: "draining pool0-01132"},
		{SequenceID: 10, Type: "ActivityStart", Timestamp: timelineAt(11), Name: printActivityType, Message: "drain done"},
	}
	if got.TotalEvents != 2 || got.More || !reflect.DeepEqual(got.Events, want) {
		t.Errorf("total_events=%d, more=%v, events =\n%+v\nwant\n%+v", got.TotalEvents, got.More, got.Events, want)
	}
}

func TestHandleWorkflowTimeline_OversizedFirstEventIsReturned(t *testing.T) {
	analyzer := &mockWorkflowAnalyzer{t: t, build: func(t *testing.T) *scriptworkflow.AnalysisLog {
		return buildTimelineLog(t, workflowTimelineMaxEventBytes)
	}}
	params := &WorkflowTimelineParams{WorkflowID: "wf-1", IncludeDetails: true, Offset: intPtr(2)}
	res, _, err := handleWorkflowTimeline(analyzer)(context.Background(), nil, params)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := decodeWorkflowTimelineResult(t, res)
	if len(got.Events) != 1 || got.Events[0].SequenceID != 3 || got.NextOffset != 3 {
		t.Errorf("got %d events, next_offset=%d; want only event 3 and next_offset 3", len(got.Events), got.NextOffset)
	}
}

func TestHandleWorkflowTimeline_AnalyzerError(t *testing.T) {
	wantErr := errors.New("workflow not found")
	analyzer := &mockWorkflowAnalyzer{t: t, err: wantErr}
	_, _, err := handleWorkflowTimeline(analyzer)(context.Background(), nil, &WorkflowTimelineParams{WorkflowID: "wf-1"})
	if !errors.Is(err, wantErr) {
		t.Errorf("error = %v, want %v", err, wantErr)
	}
}

func decodeWorkflowTimelineResult(t *testing.T, res *mcp.CallToolResult) WorkflowTimelineResult {
	t.Helper()
	if res == nil || len(res.Content) != 1 {
		t.Fatalf("result = %+v, want one content item", res)
	}
	text, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("content type = %T, want *mcp.TextContent", res.Content[0])
	}
	var out WorkflowTimelineResult
	if err := json.Unmarshal([]byte(text.Text), &out); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	return out
}
