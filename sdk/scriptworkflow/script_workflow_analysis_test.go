// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalstorage"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func cleanupAnalysisLog(t *testing.T, log *AnalysisLog) {
	t.Helper()
	if log == nil {
		return
	}
	t.Cleanup(func() {
		if err := log.Close(); err != nil {
			t.Errorf("close analysis log: %v", err)
		}
	})
}

func TestAnalysisSpoolPreservesJSON(t *testing.T) {
	timestamp := time.Date(2026, time.July, 16, 2, 29, 30, 0, time.UTC)
	log := NewAnalysisLog()
	t.Cleanup(func() {
		if err := log.Close(); err != nil {
			t.Errorf("close analysis log: %v", err)
		}
	})
	event := NewFunctionCallEvent(
		"large_function",
		[]any{map[string]any{"nested": []any{"one", int64(2)}}},
		map[string]any{"enabled": true},
		"workflow.star:42:5",
	)
	event.SetTiming(&TemporalTimingInfo{Timestamp: timestamp})
	log.AppendTypedEvent(event)
	want, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal original event: %v", err)
	}
	var got json.RawMessage
	if scanErr := log.ForEachEvent(func(_ Event, data json.RawMessage) error {
		got = append(got[:0], data...)
		return nil
	}); scanErr != nil {
		t.Fatalf("read spooled event: %v", scanErr)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("spooled JSON differs\ngot:  %s\nwant: %s", got, want)
	}

	returnEvent := NewFunctionReturnEvent("large_function", []any{map[string]any{"status": "done"}})
	returnEvent.Details.FunctionCallSequenceID = event.GetSequenceID()
	log.AppendTypedEvent(returnEvent)
	calls, err := log.FunctionCalls()
	if err != nil {
		t.Fatalf("reconstruct function calls: %v", err)
	}
	if len(calls) != 1 {
		t.Fatalf("function calls = %d, want 1", len(calls))
	}
	callJSON, err := json.Marshal(calls[0])
	if err != nil {
		t.Fatalf("marshal reconstructed function call: %v", err)
	}
	wantCall := FunctionCall{
		FunctionName: "large_function",
		Args:         event.Details.Args,
		Kwargs:       event.Details.Kwargs,
		Position:     event.Details.Position,
		Timestamp:    timestamp,
		ReturnValues: returnEvent.Details.Result,
	}
	wantCallJSON, err := json.Marshal(wantCall)
	if err != nil {
		t.Fatalf("marshal expected function call: %v", err)
	}
	if !bytes.Equal(callJSON, wantCallJSON) {
		t.Fatalf("reconstructed function call differs\ngot:  %s\nwant: %s", callJSON, wantCallJSON)
	}
}

func TestFilterByTimeRangeHonorsCancellation(t *testing.T) {
	analysisLog := NewAnalysisLog()
	cleanupAnalysisLog(t, analysisLog)
	event := NewActivityStartEvent("activity", nil)
	event.SetTiming(&TemporalTimingInfo{Timestamp: time.Now()})
	analysisLog.AppendTypedEvent(event)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	filtered, err := analysisLog.FilterByTimeRange(ctx, time.Time{}, time.Now().Add(time.Hour))
	cleanupAnalysisLog(t, filtered)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("filter error = %v, want context canceled", err)
	}
}

func TestDefaultAnalysisFiltersRemainWorkloadNeutral(t *testing.T) {
	approved := []string{
		"items",
	}
	want := make(map[string]bool, len(approved))
	for _, name := range approved {
		want[name] = true
	}
	for _, name := range DefaultAnalysisIgnoredFunctions() {
		delete(want, name)
	}
	if len(want) != 0 {
		t.Fatalf("default analysis filters missing approved helpers: %v", want)
	}

	first := DefaultAnalysisIgnoredFunctions()
	first[0] = "mutated"
	if DefaultAnalysisIgnoredFunctions()[0] == "mutated" {
		t.Fatal("default analysis filters returned shared mutable storage")
	}

	cfg := applyReplayerOptions([]ReplayerOption{WithDefaultAnalysisFilters()})
	for _, name := range approved {
		if !cfg.ignoredFunctions[name] {
			t.Errorf("default replayer option does not ignore %q", name)
		}
	}
	for _, name := range []string{"_node_in_reservation", "_reconcile_domain_name_for_node"} {
		if cfg.ignoredFunctions[name] {
			t.Errorf("default replayer option unexpectedly ignores workload helper %q", name)
		}
	}
}

func TestSerializedSizeReportAttributesFunctionBytes(t *testing.T) {
	log := NewAnalysisLog()
	defer log.Close()

	call := NewFunctionCallEvent("large", []any{strings.Repeat("x", 128)}, nil, "workflow.star:1:1")
	log.AppendTypedEvent(call)
	ret := NewFunctionReturnEvent("large", []any{"done"})
	ret.Details.FunctionCallSequenceID = call.GetSequenceID()
	log.AppendTypedEvent(ret)
	log.AppendFunctionError("small", "failed")
	log.AppendActivityStart("activity", []any{"input"})

	report, err := log.SerializedSizeReport()
	if err != nil {
		t.Fatalf("build serialized size report: %v", err)
	}
	if report.EventCount != 4 {
		t.Fatalf("event count = %d, want 4", report.EventCount)
	}

	var wantTotal int64
	var wantFunction int64
	if err := log.ForEachEvent(func(event Event, data json.RawMessage) error {
		wantTotal += int64(len(data))
		switch event.GetType() {
		case EventTypeFunctionCall, EventTypeFunctionReturn, EventTypeFunctionError:
			wantFunction += int64(len(data))
		}
		return nil
	}); err != nil {
		t.Fatalf("read analysis events: %v", err)
	}
	if report.TotalSerializedBytes != wantTotal || report.FunctionSerializedBytes != wantFunction {
		t.Fatalf("serialized bytes = (%d total, %d function), want (%d total, %d function)", report.TotalSerializedBytes, report.FunctionSerializedBytes, wantTotal, wantFunction)
	}
	if report.OtherSerializedBytes != wantTotal-wantFunction {
		t.Fatalf("other serialized bytes = %d, want %d", report.OtherSerializedBytes, wantTotal-wantFunction)
	}
	if len(report.EventTypes) != 4 {
		t.Fatalf("event type rows = %d, want 4", len(report.EventTypes))
	}
	for _, eventType := range report.EventTypes {
		if eventType.EventCount < 1 || len(eventType.SHA256) != 64 {
			t.Errorf("invalid event type attribution: %+v", eventType)
		}
	}
	if len(report.Functions) != 2 {
		t.Fatalf("function rows = %d, want 2", len(report.Functions))
	}
	if got := report.Functions[0]; got.FunctionName != "large" || got.CallCount != 1 || got.ReturnCount != 1 || got.ErrorCount != 0 {
		t.Fatalf("largest function row = %+v", got)
	}
	if got := report.Functions[1]; got.FunctionName != "small" || got.CallCount != 0 || got.ReturnCount != 0 || got.ErrorCount != 1 {
		t.Fatalf("small function row = %+v", got)
	}
	for _, row := range report.Functions {
		wantPercent := float64(row.TotalSerializedBytes) / float64(report.TotalSerializedBytes) * 100
		if row.PercentOfAnalysisLog != wantPercent {
			t.Errorf("%s percentage = %f, want %f", row.FunctionName, row.PercentOfAnalysisLog, wantPercent)
		}
	}
}

func TestFinalizedAnalysisLogRejectsLateEvents(t *testing.T) {
	log := NewAnalysisLog()
	defer log.Close()
	log.AppendFunctionCall("running", nil, nil, "workflow.star:1:1")
	log.AppendFunctionError("replay", "failed")
	if err := log.finalize(); err != nil {
		t.Fatalf("finalize analysis log: %v", err)
	}
	log.AppendFunctionReturn("running", []any{"teardown result"})

	if log.EventCount() != 2 {
		t.Fatalf("events after late return = %d, want 2", log.EventCount())
	}
	if got := log.reserveSequenceID(); got != 0 {
		t.Fatalf("sequence reserved after finalize = %d, want 0", got)
	}
}

func readAnalysisEvents(t *testing.T, log *AnalysisLog) []Event {
	t.Helper()
	var events []Event
	if err := log.ForEachEvent(func(event Event, _ json.RawMessage) error {
		events = append(events, event)
		return nil
	}); err != nil {
		t.Fatalf("read analysis events: %v", err)
	}
	return events
}

// testQueue gives each test a task queue of its own. A worker stopped by an
// earlier test can still hold a poll on a shared queue, and a task handed to it
// sits until the workflow task times out, which shifts the event IDs these tests
// assert on.
func testQueue(t *testing.T) string {
	return "test-queue/" + t.Name()
}

func newWorker(t *testing.T, tc client.Client) worker.Worker {
	w := worker.NewTemporalWorker(tc, testQueue(t))

	w.RegisterActivity("success-activity", func(ctx context.Context) error {
		return nil
	})
	w.RegisterActivity("fail-activity", func(ctx context.Context) error {
		return temporal.NewNonRetryableApplicationError("test-error", "test-error", nil, nil)
	})

	if _, err := w.Start(); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	return w
}

func TestReplay(t *testing.T) {
	logger := slogt.New(t)
	tc := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())
	opts := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	}

	testCases := []struct {
		name          string
		workflowFn    any
		newWorkflowFn any
		expectedLine  string
		gotLine       string
	}{
		{
			name: "missing event at the start",
			workflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				if err := workflow.ExecuteActivity(ctx, "fail-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "fail-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			expectedLine: "[EXPECTED] 5. ActivityTaskScheduled: success-activity",
			gotLine:      "[MISMATCH] 5. ActivityTaskScheduled: fail-activity",
		},
		{
			name: "missing event in the middle",
			workflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				workflow.Sleep(ctx, time.Millisecond)
				if err := workflow.ExecuteActivity(ctx, "fail-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				if err := workflow.ExecuteActivity(ctx, "fail-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			expectedLine: "[EXPECTED] 11. TimerStarted",
			gotLine:      "[MISMATCH] 11. ActivityTaskScheduled: fail-activity",
		},
		{
			name: "missing event at the end",
			workflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				if err := workflow.ExecuteActivity(ctx, "fail-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			expectedLine: "[EXPECTED] 11. ActivityTaskScheduled: fail-activity",
			gotLine:      "[MISMATCH] 11.",
		},
		{
			name: "add activity",
			workflowFn: func(ctx workflow.Context) error {
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			gotLine: "[MISMATCH] ?. ActivityTaskScheduled: success-activity",
		},
		{
			name: "mismatch activity",
			workflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "fail-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			expectedLine: "[EXPECTED] 5. ActivityTaskScheduled: success-activity",
			gotLine:      "[MISMATCH] 5. ActivityTaskScheduled: fail-activity",
		},
		{
			name: "add sleep",
			workflowFn: func(ctx workflow.Context) error {
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				workflow.Sleep(ctx, time.Millisecond)
				return nil
			},
			gotLine: "[MISMATCH] ?. TimerStarted",
		},
		{
			name: "reorder timer",
			workflowFn: func(ctx workflow.Context) error {
				workflow.NewTimer(ctx, time.Millisecond).Get(ctx, nil)
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				timer := workflow.NewTimer(ctx, time.Millisecond)
				ctx = workflow.WithActivityOptions(ctx, opts)
				if err := workflow.ExecuteActivity(ctx, "success-activity", nil).Get(ctx, nil); err != nil {
					return err
				}
				timer.Get(ctx, nil)
				return nil
			},
			expectedLine: "[EXPECTED] 6. TimerFired",
			gotLine:      "[MISMATCH] 6. ActivityTaskScheduled: success-activity",
		},
		{
			name: "add execute child workflow",
			workflowFn: func(ctx workflow.Context) error {
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				workflow.ExecuteChildWorkflow(ctx, "test-workflow", nil)
				return nil
			},
			gotLine: "[MISMATCH] ?. StartChildWorkflowExecutionInitiated: test-workflow",
		},
		{
			name: "add signal external workflow",
			workflowFn: func(ctx workflow.Context) error {
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				workflow.SignalExternalWorkflow(ctx, "some-workflow", "", "test-signal", nil)
				return nil
			},
			gotLine: "[MISMATCH] ?. SignalExternalWorkflowExecutionInitiated: test-signal",
		},
		{
			name: "add side effect",
			workflowFn: func(ctx workflow.Context) error {
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
					return nil
				})
				return nil
			},
			gotLine: "[MISMATCH] ?. MarkerRecorded: SideEffect",
		},
		{
			name: "add cancel external workflow",
			workflowFn: func(ctx workflow.Context) error {
				return nil
			},
			newWorkflowFn: func(ctx workflow.Context) error {
				workflow.RequestCancelExternalWorkflow(ctx, "some-workflow", "")
				return nil
			},
			gotLine: "[MISMATCH] ?. RequestCancelExternalWorkflowExecutionInitiated: some-workflow",
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			// Register the workflow
			w := newWorker(t, tc)
			defer w.Stop()
			w.RegisterWorkflow("test-workflow", tt.workflowFn)

			// Execute the workflow
			wfRun, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
				TaskQueue: testQueue(t),
			}, "test-workflow", nil)
			if err != nil {
				t.Fatalf("failed to execute workflow: %v", err)
			}
			wfRun.Get(t.Context(), nil)

			// Replay with the new workflow
			out, err := Replay(t.Context(), tc, logger, rt, wfRun.GetID(), wfRun.GetRunID(), WithWorkflow(tt.newWorkflowFn, workflow.RegisterOptions{Name: "test-workflow"}))
			if err == nil {
				t.Fatalf("expected replay error, got none")
			}
			if !strings.Contains(out, tt.gotLine) {
				t.Fatalf("expected output to contain %q, got:\n%v", tt.gotLine, out)
			}
			if !strings.Contains(out, tt.expectedLine) {
				t.Fatalf("expected output to contain %q, got:\n%v", tt.expectedLine, out)
			}
		})
	}
}

func TestReplayPreservesOriginalExecution(t *testing.T) {
	const (
		workflowID   = "tenant-a:00000000-0000-0000-0000-000000000001:screen-test"
		workflowName = "execution-aware-workflow"
	)

	logger := slogt.New(t)
	tc := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())

	executionAwareWorkflow := func(ctx workflow.Context) error {
		if workflow.GetInfo(ctx).WorkflowExecution.ID != workflowID {
			return nil
		}
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		return workflow.ExecuteActivity(ctx, "success-activity").Get(ctx, nil)
	}

	w := newWorker(t, tc)
	t.Cleanup(w.Stop)
	w.RegisterWorkflow(workflowName, executionAwareWorkflow)

	wfRun, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: testQueue(t),
	}, workflowName)
	if err != nil {
		t.Fatalf("failed to execute workflow: %v", err)
	}
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	replayOption := WithWorkflow(executionAwareWorkflow, workflow.RegisterOptions{Name: workflowName})
	t.Run("live history", func(t *testing.T) {
		out, err := Replay(t.Context(), tc, logger, rt, wfRun.GetID(), wfRun.GetRunID(), replayOption)
		if err != nil {
			t.Fatalf("replay failed: %v\n%s", err, out)
		}
	})

	t.Run("cached JSON history", func(t *testing.T) {
		historyEvents, err := fetchWorkflowHistory(t.Context(), tc, wfRun.GetID(), wfRun.GetRunID())
		if err != nil {
			t.Fatalf("fetch workflow history: %v", err)
		}
		historyEvents[0].GetWorkflowExecutionStartedEventAttributes().WorkflowId = wfRun.GetID()
		historyJSON, err := (temporalproto.CustomJSONMarshalOptions{}).Marshal(&history.History{Events: historyEvents})
		if err != nil {
			t.Fatalf("marshal workflow history: %v", err)
		}
		historyPath := filepath.Join(t.TempDir(), WorkflowHistoryFilename(wfRun.GetRunID()))
		if writeErr := os.WriteFile(historyPath, historyJSON, 0o600); writeErr != nil {
			t.Fatalf("write workflow history: %v", writeErr)
		}

		out, replayErr := ReplayFromJSON(t.Context(), tc, logger, rt, historyPath, replayOption)
		if replayErr != nil {
			t.Fatalf("replay failed: %v\n%s", replayErr, out)
		}
	})
}

func TestPopulateOriginalExecutionFromHistoryUsesCurrentRunID(t *testing.T) {
	const (
		workflowID    = "maintenance-workflow"
		originalRunID = "019fae73-1030-7dfb-8aa0-42eac5450ff1"
		currentRunID  = "019fae73-1030-7dfb-8aa0-42eac5450ff2"
	)
	h := &history.History{Events: []*history.HistoryEvent{{
		Attributes: &history.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &history.WorkflowExecutionStartedEventAttributes{
				WorkflowId:             workflowID,
				OriginalExecutionRunId: originalRunID,
			},
		},
	}}}
	cfg := &replayConfig{}

	if err := populateOriginalExecutionFromHistory(cfg, h, filepath.Join("/tmp", WorkflowHistoryFilename(currentRunID))); err != nil {
		t.Fatalf("populate original execution: %v", err)
	}
	if cfg.originalExecution.ID != workflowID || cfg.originalExecution.RunID != currentRunID {
		t.Fatalf("original execution = %#v, want ID %q and current run ID %q", cfg.originalExecution, workflowID, currentRunID)
	}
}

func TestPopulateOriginalExecutionFromHistoryUsesContentForLossyLegacyFilename(t *testing.T) {
	const (
		workflowID = "tenant:a:maintenance-workflow"
		runID      = "019fae73-1030-7dfb-8aa0-42eac5450ff1"
	)
	h := &history.History{Events: []*history.HistoryEvent{{
		Attributes: &history.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &history.WorkflowExecutionStartedEventAttributes{
				WorkflowId: workflowID,
			},
		},
	}}}
	cfg := &replayConfig{}

	if err := populateOriginalExecutionFromHistory(cfg, h, filepath.Join("/tmp", "tenant_a_maintenance-workflow_"+runID+".json")); err != nil {
		t.Fatalf("populate original execution: %v", err)
	}
	if cfg.originalExecution.ID != workflowID || cfg.originalExecution.RunID != runID {
		t.Fatalf("original execution = %#v, want ID %q and run ID %q", cfg.originalExecution, workflowID, runID)
	}
}

func TestPopulateOriginalExecutionFromHistoryRequiresExactIdentity(t *testing.T) {
	const (
		workflowID = "maintenance-workflow"
		runID      = "019fae73-1030-7dfb-8aa0-42eac5450ff1"
	)
	tests := []struct {
		name string
		path string
		h    *history.History
	}{
		{
			name: "missing workflow ID",
			path: filepath.Join("/tmp", WorkflowHistoryFilename(runID)),
			h: &history.History{Events: []*history.HistoryEvent{{
				Attributes: &history.HistoryEvent_WorkflowExecutionStartedEventAttributes{
					WorkflowExecutionStartedEventAttributes: &history.WorkflowExecutionStartedEventAttributes{},
				},
			}}},
		},
		{
			name: "missing current run ID",
			path: filepath.Join("/tmp", "renamed-history.json"),
			h: &history.History{Events: []*history.HistoryEvent{{
				Attributes: &history.HistoryEvent_WorkflowExecutionStartedEventAttributes{
					WorkflowExecutionStartedEventAttributes: &history.WorkflowExecutionStartedEventAttributes{
						WorkflowId: workflowID,
					},
				},
			}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := populateOriginalExecutionFromHistory(&replayConfig{}, tt.h, tt.path); err == nil {
				t.Fatal("expected incomplete workflow execution identity to fail")
			}
		})
	}
}

func TestOriginalExecutionFromEncodedHistoryPath(t *testing.T) {
	const (
		workflowID = "tenant-a:00000000-0000-0000-0000-000000000001:screen-test"
		runID      = "019fae73-1030-7dfb-8aa0-42eac5450ff1"
	)
	filename := "workflow-" + base64.RawURLEncoding.EncodeToString([]byte(workflowID)) + "_" + runID + ".json"

	got, ok := originalExecutionFromHistoryPath(filepath.Join("/tmp", filename))
	if !ok {
		t.Fatal("expected encoded replay-cache filename to be recognized")
	}
	if got.ID != workflowID || got.RunID != runID {
		t.Fatalf("original execution = %#v, want ID %q and run ID %q", got, workflowID, runID)
	}
}

func TestOriginalExecutionFromSafeLegacyHistoryPath(t *testing.T) {
	const (
		workflowID = "screen-test-screen-test-v2.star-screen-test-sequence-1785338204"
		runID      = "019fae73-1030-7dfb-8aa0-42eac5450ff1"
	)

	got, ok := originalExecutionFromHistoryPath(filepath.Join("/tmp", workflowID+"_"+runID+".json"))
	if !ok {
		t.Fatal("expected legacy replay-cache filename to be recognized")
	}
	if got.ID != workflowID || got.RunID != runID {
		t.Fatalf("original execution = %#v, want ID %q and run ID %q", got, workflowID, runID)
	}
}

// countEventsByType returns the number of events with the given type in an AnalysisLog.
func countEventsByType(t *testing.T, log *AnalysisLog, eventType EventType) int {
	t.Helper()
	n := 0
	if err := log.ForEachEvent(func(event Event, _ json.RawMessage) error {
		if event.GetType() == eventType {
			n++
		}
		return nil
	}); err != nil {
		t.Fatalf("count %s events: %v", eventType, err)
	}
	return n
}

func TestWorkflowReplayerUsesConfiguredRuntimeBuilder(t *testing.T) {
	logger := slogt.New(t)
	baseRuntime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())
	dynamicRuntime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())
	builderCalled := false
	builder := func(configTOML string) (*scriptrt.Runtime, error) {
		builderCalled = true
		if configTOML != "tenant config" {
			t.Fatalf("runtime builder received config %q, want %q", configTOML, "tenant config")
		}
		return dynamicRuntime, nil
	}

	cfg := applyReplayerOptions([]ReplayerOption{WithReplayRuntimeBuilder(builder)})
	wr, err := NewWorkflowRunnerForReplayer(baseRuntime, nil, withRuntimeBuilder(cfg.runtimeBuilder))
	if err != nil {
		t.Fatalf("failed to create workflow replayer runner: %v", err)
	}

	gotRuntime, err := wr.runtimeBuilder("tenant config")
	if err != nil {
		t.Fatalf("runtime builder returned error: %v", err)
	}
	if !builderCalled {
		t.Fatal("runtime builder was not called")
	}
	if gotRuntime != dynamicRuntime {
		t.Fatalf("runtime builder returned %p, want %p", gotRuntime, dynamicRuntime)
	}
}

func TestReplayAndAnalyze_RestoresTenantAndIdentityContextFromHistory(t *testing.T) {
	logger := slogt.New(t)
	tc := temporaltest.GetSharedTemporal(t, temporaltest.WithContextPropagators(tenantcontext.NewPropagator(), identity.NewPropagator())).GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())
	wantIdentity := identity.ForUser("replay@nvidia.com", "request-1").WithTenant(identity.TenantIdentity{
		TenantUUID: "tenant-uuid",
		TenantID:   "tenant-id",
	})

	contextWorkflow := func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		if tenantcontext.FromWorkflowContext(ctx) == "" || identity.FromWorkflowContext(ctx) != wantIdentity {
			return nil
		}
		return workflow.ExecuteActivity(ctx, "success-activity").Get(ctx, nil)
	}

	w := newWorker(t, tc)
	defer w.Stop()
	w.RegisterWorkflow("tenant-context-workflow", contextWorkflow)

	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "tenant-uuid")
	ctx = tenantcontext.WithTenantIDInContext(ctx, "tenant-id")
	ctx = identity.WithIdentity(ctx, wantIdentity)
	wfRun, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: testQueue(t),
	}, "tenant-context-workflow")
	if err != nil {
		t.Fatalf("failed to execute workflow: %v", err)
	}
	if getErr := wfRun.Get(t.Context(), nil); getErr != nil {
		t.Fatalf("workflow failed: %v", getErr)
	}

	analysisLog, err := ReplayAndAnalyze(
		t.Context(),
		tc,
		logger,
		rt,
		wfRun.GetID(),
		wfRun.GetRunID(),
		WithWorkflow(contextWorkflow, workflow.RegisterOptions{Name: "tenant-context-workflow"}),
	)
	cleanupAnalysisLog(t, analysisLog)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if got := countEventsByType(t, analysisLog, EventTypeActivityStart); got != 1 {
		t.Fatalf("expected replay to see tenant context and schedule 1 activity, got %d", got)
	}
}

func TestReplayAndAnalyze_RunningWorkflowRemainsAnalyzable(t *testing.T) {
	logger := slogt.New(t)
	tc := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())

	runningWorkflow := func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		if err := workflow.ExecuteActivity(ctx, "success-activity").Get(ctx, nil); err != nil {
			return err
		}
		return workflow.NewTimer(ctx, time.Hour).Get(ctx, nil)
	}

	w := newWorker(t, tc)
	t.Cleanup(w.Stop)
	w.RegisterWorkflow("running-workflow", runningWorkflow)

	wfRun, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
		TaskQueue: testQueue(t),
	}, "running-workflow")
	if err != nil {
		t.Fatalf("failed to execute workflow: %v", err)
	}
	t.Cleanup(func() {
		if err := tc.CancelWorkflow(context.Background(), wfRun.GetID(), wfRun.GetRunID()); err != nil {
			t.Errorf("failed to cancel workflow: %v", err)
		}
	})

	if err := temporaltest.WaitForTimerStarted(t.Context(), tc, wfRun); err != nil {
		t.Fatalf("workflow did not reach its running state: %v", err)
	}

	replayOpt := WithWorkflow(runningWorkflow, workflow.RegisterOptions{Name: "running-workflow"})
	for i := range 2 {
		analysisLog, err := ReplayAndAnalyze(
			t.Context(),
			tc,
			logger,
			rt,
			wfRun.GetID(),
			wfRun.GetRunID(),
			replayOpt,
		)
		cleanupAnalysisLog(t, analysisLog)
		if err != nil {
			t.Fatalf("replay %d failed: %v", i+1, err)
		}
		if analysisLog.WorkflowStatus != "RUNNING" {
			t.Errorf("replay %d status = %q, want RUNNING", i+1, analysisLog.WorkflowStatus)
		}
		if !analysisLog.WorkflowCloseTime.IsZero() {
			t.Errorf("replay %d close time = %v, want zero", i+1, analysisLog.WorkflowCloseTime)
		}
		if got := countEventsByType(t, analysisLog, EventTypeActivityStart); got != 1 {
			t.Errorf("replay %d activity starts = %d, want 1", i+1, got)
		}
		if got := countEventsByType(t, analysisLog, EventTypeActivityComplete); got != 1 {
			t.Errorf("replay %d activity completions = %d, want 1", i+1, got)
		}
	}
}

// TestReplayAndAnalyzeUpTo_TruncatesLaterActivities verifies that providing a
// history cutoff prevents the replayer from seeing events that happened after
// that time. This is the core property that makes REPL cell timelines stable
// across server restarts: later cells' history cannot cause non-determinism
// errors when replaying an earlier cell.
func TestReplayAndAnalyze_WithCutoff_TruncatesLaterActivities(t *testing.T) {
	logger := slogt.New(t)
	tc := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())

	activityOpts := workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second}

	twoActivityWorkflow := func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, activityOpts)
		if err := workflow.ExecuteActivity(ctx, "success-activity").Get(ctx, nil); err != nil {
			return err
		}
		if err := workflow.ExecuteActivity(ctx, "success-activity").Get(ctx, nil); err != nil {
			return err
		}
		return nil
	}

	w := newWorker(t, tc)
	defer w.Stop()
	w.RegisterWorkflow("two-activity-workflow", twoActivityWorkflow)

	wfRun, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
		TaskQueue: testQueue(t),
	}, "two-activity-workflow", nil)
	if err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}
	err = wfRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	histEvents, err := fetchWorkflowHistory(t.Context(), tc, wfRun.GetID(), wfRun.GetRunID())
	if err != nil {
		t.Fatalf("fetchWorkflowHistory: %v", err)
	}
	var cutoff time.Time
	for _, event := range histEvents {
		if event.EventType == enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED {
			cutoff = event.EventTime.AsTime()
			break
		}
	}
	if cutoff.IsZero() {
		t.Fatal("no ActivityTaskCompleted event found in history")
	}

	replayOpt := WithWorkflow(twoActivityWorkflow, workflow.RegisterOptions{Name: "two-activity-workflow"})

	fullLog, fullReplayErr := ReplayAndAnalyze(t.Context(), tc, logger, rt, wfRun.GetID(), wfRun.GetRunID(), replayOpt)
	cleanupAnalysisLog(t, fullLog)
	if fullReplayErr != nil {
		t.Fatalf("full replay failed: %v", fullReplayErr)
	}
	if fullLog == nil {
		t.Fatal("full replay returned nil analysis log")
	}
	if got := countEventsByType(t, fullLog, EventTypeActivityStart); got != 2 {
		t.Errorf("full replay: want 2 ActivityStart events, got %d", got)
	}

	truncatedLog, truncatedReplayErr := ReplayAndAnalyze(t.Context(), tc, logger, rt, wfRun.GetID(), wfRun.GetRunID(), replayOpt, WithCutoff(cutoff))
	cleanupAnalysisLog(t, truncatedLog)
	if truncatedReplayErr != nil {
		t.Fatalf("truncated replay failed: %v", truncatedReplayErr)
	}
	if truncatedLog == nil {
		t.Fatal("truncated replay returned nil analysis log")
	}
	if got := countEventsByType(t, truncatedLog, EventTypeActivityStart); got != 1 {
		t.Errorf("truncated replay: want 1 ActivityStart event, got %d", got)
	}

	histEvents[0].GetWorkflowExecutionStartedEventAttributes().WorkflowId = wfRun.GetID()
	historyJSON, err := (temporalproto.CustomJSONMarshalOptions{}).Marshal(&history.History{Events: histEvents})
	if err != nil {
		t.Fatalf("marshal workflow history: %v", err)
	}
	historyPath := filepath.Join(t.TempDir(), WorkflowHistoryFilename(wfRun.GetRunID()))
	if err := os.WriteFile(historyPath, historyJSON, 0o600); err != nil {
		t.Fatalf("write workflow history: %v", err)
	}

	jsonLog, jsonErr := ReplayAndAnalyzeFromJSON(logger, tc, rt, historyPath, replayOpt, WithCutoff(cutoff))
	cleanupAnalysisLog(t, jsonLog)
	if jsonErr != nil {
		t.Fatalf("JSON replay failed: %v", jsonErr)
	}
	if got := countEventsByType(t, jsonLog, EventTypeActivityStart); got != 1 {
		t.Errorf("truncated JSON replay: want 1 ActivityStart event, got %d", got)
	}
}

func TestReplayEntryPointsReturnSpoolLimitErrors(t *testing.T) {
	logger := slogt.New(t)
	tc := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())

	activityWorkflow := func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		return workflow.ExecuteActivity(ctx, "success-activity").Get(ctx, nil)
	}

	w := newWorker(t, tc)
	defer w.Stop()
	w.RegisterWorkflow("spool-limit-workflow", activityWorkflow)

	wfRun, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
		TaskQueue: testQueue(t),
	}, "spool-limit-workflow", nil)
	if err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}
	err = wfRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	historyEvents, err := fetchWorkflowHistory(t.Context(), tc, wfRun.GetID(), wfRun.GetRunID())
	if err != nil {
		t.Fatalf("fetch workflow history: %v", err)
	}
	historyEvents[0].GetWorkflowExecutionStartedEventAttributes().WorkflowId = wfRun.GetID()
	historyJSON, err := (temporalproto.CustomJSONMarshalOptions{}).Marshal(&history.History{Events: historyEvents})
	if err != nil {
		t.Fatalf("marshal workflow history: %v", err)
	}
	historyPath := filepath.Join(t.TempDir(), WorkflowHistoryFilename(wfRun.GetRunID()))
	err = os.WriteFile(historyPath, historyJSON, 0o600)
	if err != nil {
		t.Fatalf("write workflow history: %v", err)
	}

	replayOptions := []ReplayerOption{
		WithWorkflow(activityWorkflow, workflow.RegisterOptions{Name: "spool-limit-workflow"}),
		WithAnalysisSpoolLimit(1),
	}

	t.Run("temporal history", func(t *testing.T) {
		analysisLog, replayErr := ReplayAndAnalyze(
			t.Context(), tc, logger, rt, wfRun.GetID(), wfRun.GetRunID(), replayOptions...,
		)
		cleanupAnalysisLog(t, analysisLog)
		if replayErr == nil || !strings.Contains(replayErr.Error(), "analysis spool would exceed") {
			t.Fatalf("replay error = %v, want spool limit error", replayErr)
		}
	})

	t.Run("JSON history", func(t *testing.T) {
		analysisLog, replayErr := ReplayAndAnalyzeFromJSON(logger, tc, rt, historyPath, replayOptions...)
		cleanupAnalysisLog(t, analysisLog)
		if replayErr == nil || !strings.Contains(replayErr.Error(), "analysis spool would exceed") {
			t.Fatalf("replay error = %v, want spool limit error", replayErr)
		}
	})
}

// A cutoff before the history must not return an empty, misleadingly successful result.
func TestReplayAndAnalyze_WithCutoff_BeforeAnyEventsReturnsError(t *testing.T) {
	logger := slogt.New(t)
	tc := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())

	trivialWorkflow := func(ctx workflow.Context) error { return nil }
	w := newWorker(t, tc)
	defer w.Stop()
	w.RegisterWorkflow("trivial-workflow", trivialWorkflow)

	wfRun, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
		TaskQueue: testQueue(t),
	}, "trivial-workflow", nil)
	if err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}
	err = wfRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	historyEvents, err := fetchWorkflowHistory(t.Context(), tc, wfRun.GetID(), wfRun.GetRunID())
	if err != nil {
		t.Fatalf("fetch workflow history: %v", err)
	}
	if len(historyEvents) == 0 || historyEvents[0].EventTime == nil {
		t.Fatal("workflow history has no first event time")
	}
	cutoff := historyEvents[0].EventTime.AsTime().Add(-time.Nanosecond)

	analysisLog, err := ReplayAndAnalyze(
		t.Context(), tc, logger, rt, wfRun.GetID(), wfRun.GetRunID(),
		WithWorkflow(trivialWorkflow, workflow.RegisterOptions{Name: "trivial-workflow"}),
		WithCutoff(cutoff),
	)
	cleanupAnalysisLog(t, analysisLog)
	if err == nil || !strings.Contains(err.Error(), "no history events at or before cutoff") {
		t.Fatalf("replay error = %v, want cutoff-specific error", err)
	}
}

func TestReplayAndAnalyze_WithReplayLogging(t *testing.T) {
	tc := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())

	wf := func(ctx workflow.Context) error {
		workflow.GetLogger(ctx).Info("REPLAY_MARKER")
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		return workflow.ExecuteActivity(ctx, "success-activity").Get(ctx, nil)
	}

	w := newWorker(t, tc)
	defer w.Stop()
	w.RegisterWorkflow("log-workflow", wf)

	wfRun, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{TaskQueue: testQueue(t)}, "log-workflow", nil)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow: %v", err)
	}

	replay := func(opts ...ReplayerOption) string {
		var buf bytes.Buffer
		logger := temporallog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&buf, nil)))
		opts = append(opts, WithWorkflow(wf, workflow.RegisterOptions{Name: "log-workflow"}))
		analysisLog, err := ReplayAndAnalyze(t.Context(), tc, logger, rt, wfRun.GetID(), wfRun.GetRunID(), opts...)
		cleanupAnalysisLog(t, analysisLog)
		if err != nil {
			t.Fatalf("replay: %v", err)
		}
		return buf.String()
	}

	if !strings.Contains(replay(WithReplayLogging(true)), "REPLAY_MARKER") {
		t.Error("enabled: expected REPLAY_MARKER in replay output")
	}
	if got := replay(WithReplayLogging(false)); strings.Contains(got, "REPLAY_MARKER") {
		t.Errorf("disabled: did not expect REPLAY_MARKER in replay output, got %q", got)
	}
}

func TestExtractWorkflowMetadataFromHistory_ContinuedAsNew(t *testing.T) {
	now := time.Now()
	historyEvents := []*history.HistoryEvent{
		{
			EventId:   1,
			EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			EventTime: timestamppb.New(now),
			Attributes: &history.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &history.WorkflowExecutionStartedEventAttributes{
					ContinuedExecutionRunId: "previous-run-id",
					FirstExecutionRunId:     "first-run-id",
				},
			},
		},
		{
			EventId:   2,
			EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
			EventTime: timestamppb.New(now.Add(time.Second)),
		},
	}

	analysisLog := &AnalysisLog{}
	extractWorkflowMetadataFromHistory(analysisLog, historyEvents)

	if analysisLog.WorkflowStatus != "CONTINUED_AS_NEW" {
		t.Errorf("expected workflow status to be CONTINUED_AS_NEW, got %s", analysisLog.WorkflowStatus)
	}

	if analysisLog.WorkflowCloseTime.IsZero() {
		t.Error("expected workflow close time to be set for CONTINUED_AS_NEW status")
	}
	if analysisLog.WorkflowExecutionInfo["previous_run_id"] != "previous-run-id" {
		t.Errorf("previous run ID = %v, want previous-run-id", analysisLog.WorkflowExecutionInfo["previous_run_id"])
	}
	if analysisLog.WorkflowExecutionInfo["first_run_id"] != "first-run-id" {
		t.Errorf("first run ID = %v, want first-run-id", analysisLog.WorkflowExecutionInfo["first_run_id"])
	}
}

// Corrupt history must surface an error rather than appear to have missing workflow metadata.
func TestCorruptCompressedWorkflowMetadata(t *testing.T) {
	// Mark malformed bytes as compressed to exercise the history reader's decode-error path.
	input := &common.Payloads{Payloads: []*common.Payload{{
		Metadata: map[string][]byte{"encoding": []byte("binary/zlib")},
		Data:     []byte("corrupt"),
	}}}
	events := []*history.HistoryEvent{{
		EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		EventTime: timestamppb.Now(),
		Attributes: &history.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &history.WorkflowExecutionStartedEventAttributes{Input: input},
		},
	}}
	if err := extractWorkflowMetadataFromHistory(&AnalysisLog{}, events); err == nil {
		t.Fatal("corrupt compressed metadata accepted")
	}
}

// Checks live replay and analysis with compressed payloads stored inline,
// preserving the workflow name, completed status, and activity-start event.
func TestReplayAndAnalyzeInlineCompressedHistory(t *testing.T) {
	const completedStatus = "COMPLETED"
	logger := slogt.New(t)
	instance := temporaltest.GetSharedTemporal(t, func(o *client.Options) {
		o.DataConverter = temporalcodec.NewDataConverter(true)
	})
	tc := instance.GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())
	// Repeat the name so compression saves space and the codec actually uses it.
	expectedFunctionName := strings.Repeat("sync_nodes", 10000)
	run, replayWorkflow := startCompressedHistoryWorkflow(t, tc, expectedFunctionName)
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("complete fixture workflow: %v", err)
	}

	// Replay and analysis construct separate replayers; both must decode live history.
	t.Run("replay live history", func(t *testing.T) {
		if _, err := Replay(t.Context(), tc, logger, rt, run.GetID(), run.GetRunID(), replayWorkflow); err != nil {
			t.Fatalf("replay live history: %v", err)
		}
	})
	t.Run("analyze live history", func(t *testing.T) {
		analysis, err := ReplayAndAnalyze(t.Context(), tc, logger, rt, run.GetID(), run.GetRunID(), replayWorkflow)
		cleanupAnalysisLog(t, analysis)
		if err != nil {
			t.Fatalf("analyze live history: %v", err)
		}
		if analysis.WorkflowName != expectedFunctionName {
			t.Errorf("workflow name = %q, want %q", analysis.WorkflowName, expectedFunctionName)
		}
		if analysis.WorkflowStatus != completedStatus {
			t.Errorf("workflow status = %q, want %q", analysis.WorkflowStatus, completedStatus)
		}
		if got := countEventsByType(t, analysis, EventTypeActivityStart); got != 1 {
			t.Errorf("activity starts = %d, want 1", got)
		}
	})
}

// Checks live and exported-JSON replay and analysis with compressed payloads in
// fake S3. Storage references must be hydrated to recover workflow metadata.
func TestReplayAndAnalyzeExternalHistory(t *testing.T) {
	const completedStatus = "COMPLETED"
	storage := newReplayTestStorage(t)
	logger := slogt.New(t)
	instance := temporaltest.GetSharedTemporal(t, func(o *client.Options) {
		o.DataConverter = temporalcodec.NewDataConverter(true)
		temporalstorage.ConfigureClient(o, storage)
	})
	tc := instance.GetClient()
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())
	// Repeat the name so compression saves space and the codec actually uses it.
	expectedFunctionName := strings.Repeat("sync_nodes", 10000)
	run, replayWorkflow := startCompressedHistoryWorkflow(t, tc, expectedFunctionName)
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("complete fixture workflow: %v", err)
	}

	// Replay and analysis construct separate replayers; both must decode live history.
	t.Run("replay live history", func(t *testing.T) {
		historyCtx := temporalstorage.WithHistoryStorage(t.Context(), storage)
		if _, err := Replay(historyCtx, tc, logger, rt, run.GetID(), run.GetRunID(), replayWorkflow); err != nil {
			t.Fatalf("replay live history: %v", err)
		}
	})
	t.Run("analyze live history", func(t *testing.T) {
		historyCtx := temporalstorage.WithHistoryStorage(t.Context(), storage)
		analysis, err := ReplayAndAnalyze(historyCtx, tc, logger, rt, run.GetID(), run.GetRunID(), replayWorkflow)
		cleanupAnalysisLog(t, analysis)
		if err != nil {
			t.Fatalf("analyze live history: %v", err)
		}
		if analysis.WorkflowName != expectedFunctionName {
			t.Errorf("workflow name = %q, want %q", analysis.WorkflowName, expectedFunctionName)
		}
		if analysis.WorkflowStatus != completedStatus {
			t.Errorf("workflow status = %q, want %q", analysis.WorkflowStatus, completedStatus)
		}
		if got := countEventsByType(t, analysis, EventTypeActivityStart); got != 1 {
			t.Errorf("activity starts = %d, want 1", got)
		}
	})

	// Export raw references so the JSON paths must hydrate before inspecting metadata.
	rawReader, err := client.Dial(client.Options{HostPort: instance.GetAddress(), Namespace: instance.GetNamespace()})
	if err != nil {
		t.Fatalf("create raw history reader: %v", err)
	}
	t.Cleanup(rawReader.Close)
	rawHistory, err := fetchWorkflowHistory(t.Context(), rawReader, run.GetID(), run.GetRunID())
	if err != nil {
		t.Fatalf("fetch raw history: %v", err)
	}
	payload := rawHistory[0].GetWorkflowExecutionStartedEventAttributes().Input.Payloads[0]
	if got := string(payload.Metadata[converter.MetadataMessageType]); got != temporalstorage.ReferenceMessageType {
		t.Fatalf("workflow input message type = %q, want %q", got, temporalstorage.ReferenceMessageType)
	}
	encodedHistory, err := protojson.Marshal(&history.History{Events: rawHistory})
	if err != nil {
		t.Fatalf("encode raw history: %v", err)
	}
	rawHistoryPath := filepath.Join(t.TempDir(), "history.json")
	if err := os.WriteFile(rawHistoryPath, encodedHistory, 0o600); err != nil {
		t.Fatalf("export raw history: %v", err)
	}
	replayOptions := []ReplayerOption{replayWorkflow, WithExternalStorage(t.Context(), storage), WithOriginalExecution(run.GetID(), run.GetRunID())}

	// Exercise replay and analysis independently with the exported storage references.
	t.Run("replay exported JSON", func(t *testing.T) {
		if _, err := ReplayFromJSON(t.Context(), tc, logger, rt, rawHistoryPath, replayOptions...); err != nil {
			t.Fatalf("replay exported JSON: %v", err)
		}
	})
	t.Run("analyze exported JSON", func(t *testing.T) {
		analysis, err := ReplayAndAnalyzeFromJSON(logger, tc, rt, rawHistoryPath, replayOptions...)
		cleanupAnalysisLog(t, analysis)
		if err != nil {
			t.Fatalf("analyze exported JSON: %v", err)
		}
		if analysis.WorkflowName != expectedFunctionName {
			t.Errorf("workflow name = %q, want %q", analysis.WorkflowName, expectedFunctionName)
		}
		if analysis.WorkflowStatus != completedStatus {
			t.Errorf("workflow status = %q, want %q", analysis.WorkflowStatus, completedStatus)
		}
	})
}

// Creates fake S3 storage with a low threshold so the compressed fixture is offloaded.
func newReplayTestStorage(t *testing.T) *converter.ExternalStorage {
	t.Helper()
	const bucketName = "payloads"
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	backend := s3mem.New()
	if err := backend.CreateBucket(bucketName); err != nil {
		t.Fatalf("create fixture bucket: %v", err)
	}
	server := httptest.NewServer(gofakes3.New(backend).Server())
	t.Cleanup(server.Close)
	cfg := temporalstorage.DefaultConfig()
	cfg.Backend = temporalstorage.BackendS3
	cfg.Mode, cfg.PayloadSizeThresholdBytes = temporalstorage.ModeReadWrite, 128
	cfg.S3 = temporalstorage.S3Config{Bucket: bucketName, Region: "us-east-1", Endpoint: server.URL, UsePathStyle: true}
	storage, err := temporalstorage.New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("configure fixture storage: %v", err)
	}
	return storage
}

// Starts a workflow with one echo activity and returns its replay registration.
func startCompressedHistoryWorkflow(t *testing.T, tc client.Client, functionName string) (client.WorkflowRun, ReplayerOption) {
	t.Helper()
	const workflowName = "compressed-history"
	const activityName = "history-data"
	historyWorkflow := func(ctx workflow.Context, args core.ScriptWorkflowArgs) (string, error) {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		var result string
		err := workflow.ExecuteActivity(ctx, activityName, args.FunctionName).Get(ctx, &result)
		return result, err
	}
	w := worker.NewTemporalWorker(tc, t.Name())
	w.RegisterWorkflow(workflowName, historyWorkflow)
	w.RegisterActivity(activityName, func(_ context.Context, data string) (string, error) { return data, nil })
	if _, err := w.Start(); err != nil {
		t.Fatalf("start fixture worker: %v", err)
	}
	t.Cleanup(w.Stop)
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{TaskQueue: t.Name()}, workflowName, core.ScriptWorkflowArgs{FunctionName: functionName})
	if err != nil {
		t.Fatalf("start fixture workflow: %v", err)
	}
	return run, WithWorkflow(historyWorkflow, workflow.RegisterOptions{Name: workflowName})
}

// namedValue has a name like a function, but a script cannot call it.
type namedValue struct{ starvalue.Value }

func (namedValue) Name() string { return "rack-7" }

func TestAnalysisLogDescribesStarlarkValues(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	s, err := rt.LoadScript(&scriptrt.Script{Name: "values.star", Contents: `
def drain(node):
    """Drains a node."""

builtin = len
nodes = ["a", "b"]
`})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]map[string]any{
		"drain":   {"name": "drain", "doc": "Drains a node."},
		"builtin": {"name": "len"},
		"nodes":   {"starlark_type": "list", "repr": `["a", "b"]`},
	} {
		value, err := s.GetGlobal(name)
		if err != nil {
			t.Fatal(err)
		}
		if got := normalizeEventValue(value); !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	want := map[string]any{"starlark_type": "string", "repr": `"node-42"`}
	if got := normalizeEventValue(namedValue{starvalue.String("node-42")}); !reflect.DeepEqual(got, want) {
		t.Errorf("a value with a name = %v, want %v", got, want)
	}
}
