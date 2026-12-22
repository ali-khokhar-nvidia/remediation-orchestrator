// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build !integration

package replserver

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestCellTimeWindow_CompletedCell(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	events := []scriptworkflow.CellEvent{
		{TemporalTimestamp: t0},
		{TemporalTimestamp: t0.Add(5 * time.Second)},
	}

	start, end, live, err := cellTimeWindow(events, time.Time{}, time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if live {
		t.Fatal("expected live=false for completed cell")
	}
	if want := t0.Add(-timeWindowBuffer); !start.Equal(want) {
		t.Errorf("windowStart = %v, want %v", start, want)
	}
	if want := t0.Add(5*time.Second + timeWindowBuffer); !end.Equal(want) {
		t.Errorf("windowEnd = %v, want %v", end, want)
	}
}

func TestCellTimeWindow_LiveCell_FirstCell(t *testing.T) {
	now := time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC)

	start, end, live, err := cellTimeWindow(nil, time.Time{}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !live {
		t.Fatal("expected live=true")
	}
	if !start.IsZero() {
		t.Errorf("windowStart should be zero for first live cell, got %v", start)
	}
	if !end.Equal(now) {
		t.Errorf("windowEnd = %v, want %v", end, now)
	}
}

func TestCellTimeWindow_LiveCell_WithPrecedingCells(t *testing.T) {
	prevEnd := time.Date(2026, 1, 1, 10, 15, 0, 0, time.UTC)
	now := time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC)

	start, end, live, err := cellTimeWindow(nil, prevEnd, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !live {
		t.Fatal("expected live=true")
	}
	if want := prevEnd.Add(timeWindowBuffer); !start.Equal(want) {
		t.Errorf("windowStart = %v, want %v", start, want)
	}
	if !end.Equal(now) {
		t.Errorf("windowEnd = %v, want %v", end, now)
	}
}

func TestCellTimeWindow_MissingTimestamps(t *testing.T) {
	events := []scriptworkflow.CellEvent{
		{TemporalTimestamp: time.Time{}},
	}

	_, _, _, err := cellTimeWindow(events, time.Time{}, time.Now())
	if err == nil {
		t.Fatal("expected error for zero timestamps")
	}
}

func TestFilterCellAnalysisLogStreamsSelectedTimeRange(t *testing.T) {
	start := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	source := scriptworkflow.NewAnalysisLog()
	for i, timestamp := range []time.Time{
		start.Add(-time.Second),
		start,
		start.Add(time.Second),
		start.Add(2 * time.Second),
	} {
		event := scriptworkflow.NewActivityStartEvent("activity", []any{i})
		event.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: timestamp})
		source.AppendTypedEvent(event)
	}

	filtered, err := filterCellAnalysisLog(t.Context(), source, start, start.Add(time.Second), true)
	if err != nil {
		t.Fatalf("filter cell analysis: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := filtered.Close(); closeErr != nil {
			t.Errorf("close filtered analysis: %v", closeErr)
		}
	})

	if filtered.WorkflowStatus != "RUNNING" {
		t.Fatalf("workflow status = %q, want RUNNING", filtered.WorkflowStatus)
	}
	events, readErr := filtered.ReadEvents()
	if readErr != nil {
		t.Fatalf("read filtered events: %v", readErr)
	}
	if len(events) != 2 {
		t.Fatalf("filtered events = %d, want 2", len(events))
	}
	for i, event := range events {
		want := start.Add(time.Duration(i) * time.Second)
		if got := event.GetTiming().Timestamp; !got.Equal(want) {
			t.Fatalf("event %d timestamp = %v, want %v", i, got, want)
		}
	}
}

func TestReplayAndFilterCellUsesExternalAnalysisLog(t *testing.T) {
	logger := slogt.New(t)
	temporalClient := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())
	store := mockstore.NewMockStore(mockstore.MockStoreData{})
	temporalWorker := worker.NewTemporalWorker(temporalClient, "repl-cell-analysis-test")
	server := NewREPLServer(temporalWorker, runtime, false, store, nil, testSingleTenantWorkflowExecutor(t))
	if _, startErr := temporalWorker.Start(); startErr != nil {
		t.Fatalf("start worker: %v", startErr)
	}
	defer temporalWorker.Stop()

	ctx := temporalutil.WithClient(t.Context(), temporalClient)
	wfRun, err := temporalClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: temporalWorker.TaskQueue(),
	}, replWorkflowName, REPLWorkflowArgs{
		UserID:              "test-user",
		InitialFeatureFlags: map[string]bool{},
	})
	if err != nil {
		t.Fatalf("execute REPL workflow: %v", err)
	}
	if waitErr := temporaltest.WaitForTimerStarted(ctx, temporalClient, wfRun); waitErr != nil {
		t.Fatalf("wait for REPL workflow initialization: %v", waitErr)
	}

	code := `
def inner(value):
    return value

def outer():
    return inner("result")

outer()
`
	if signalErr := SendMessageSignal(ctx, temporalClient, wfRun.GetID(), code, "test-user"); signalErr != nil {
		t.Fatalf("send code: %v", signalErr)
	}
	cellEvents, err := waitForCellTimeline(ctx, server, wfRun.GetID())
	if err != nil {
		t.Fatal(err)
	}

	if exitErr := SendMessageSignal(ctx, temporalClient, wfRun.GetID(), cmdExit, "test-user"); exitErr != nil {
		t.Fatalf("exit REPL workflow: %v", exitErr)
	}
	if completionErr := wfRun.Get(ctx, nil); completionErr != nil {
		t.Fatalf("REPL workflow failed: %v", completionErr)
	}

	windowStart, windowEnd, live, err := cellTimeWindow(cellEvents, time.Time{}, time.Now())
	if err != nil {
		t.Fatalf("compute cell window: %v", err)
	}
	if live {
		t.Fatal("completed cell reported as live")
	}
	analysisLog, err := server.replayAndFilterCell(ctx, wfRun.GetID(), windowStart, windowEnd, live)
	if err != nil {
		t.Fatalf("replay and filter cell: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := analysisLog.Close(); closeErr != nil {
			t.Errorf("close analysis log: %v", closeErr)
		}
	})

	if analysisLog.WorkflowStatus != "COMPLETED" {
		t.Fatalf("workflow status = %q, want COMPLETED", analysisLog.WorkflowStatus)
	}
	functionCalls := make(map[string]int)
	if scanErr := analysisLog.ForEachEvent(func(event scriptworkflow.Event, _ json.RawMessage) error {
		if call, ok := event.(*scriptworkflow.FunctionCallEvent); ok {
			functionCalls[call.Details.FunctionName]++
		}
		return nil
	}); scanErr != nil {
		t.Fatalf("scan filtered analysis: %v", scanErr)
	}
	for _, functionName := range []string{"outer", "inner"} {
		if functionCalls[functionName] != 1 {
			t.Errorf("%s calls = %d, want 1", functionName, functionCalls[functionName])
		}
	}
}

func waitForCellTimeline(ctx context.Context, server *REPLServer, workflowID string) ([]scriptworkflow.CellEvent, error) {
	deadline := time.Now().Add(10 * time.Second)
	var lastQueryErr error
	for time.Now().Before(deadline) {
		messages, err := server.queryWorkflow(ctx, workflowID)
		if err != nil {
			lastQueryErr = err
			continue
		}
		for _, message := range messages {
			if len(message.TimelineEvents) == 0 {
				continue
			}
			var events []scriptworkflow.CellEvent
			if decodeErr := json.Unmarshal(message.TimelineEvents, &events); decodeErr != nil {
				return nil, fmt.Errorf("decode cell timeline: %w", decodeErr)
			}
			if len(events) > 0 {
				return events, nil
			}
		}
	}
	return nil, fmt.Errorf("cell timeline was not recorded; last query error: %v", lastQueryErr)
}
