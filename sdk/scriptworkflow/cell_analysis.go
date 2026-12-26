// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// CellEvent is a simplified, serialization-friendly event for per-cell REPL timeline rendering.
type CellEvent struct {
	// TemporalTimestamp is the workflow clock time (workflow.Now()). It matches the
	// timestamps embedded by the replay interceptor, so it is used to compute the
	// FilterByTimeRange window when a cell timeline is requested.
	TemporalTimestamp time.Time `json:"temporal_timestamp"`
	EventType         EventType `json:"event_type"` // EventTypeFunctionCall, EventTypeFunctionReturn, EventTypeFunctionError
	FunctionName      string    `json:"function_name"`
	Position          string    `json:"position,omitempty"`
	ErrorMessage      string    `json:"error,omitempty"`
}

// CellAnalysisHooks captures function call/return events during a single REPL cell execution.
// Install PreCallHook and PostCallHook via scriptrt.WithFunctionHooks / scriptrt.WithFunctionReturnHooks,
// then retrieve the collected events via Events() after execution completes.
type CellAnalysisHooks struct {
	events []CellEvent

	PreCallHook  scriptrt.FunctionHook
	PostCallHook scriptrt.FunctionReturnHook
}

func NewCellAnalysisHooks() *CellAnalysisHooks {
	h := &CellAnalysisHooks{}

	h.PreCallHook = func(ctx workflow.Context, fnName string, _ starlark.Tuple, _ []starlark.Tuple, position string) error {
		h.events = append(h.events, CellEvent{
			TemporalTimestamp: temporalTimestamp(ctx),
			EventType:         EventTypeFunctionCall,
			FunctionName:      fnName,
			Position:          position,
		})
		return nil
	}

	h.PostCallHook = func(ctx workflow.Context, fnName string, _ starlark.Value, funcErr error) {
		eventType := EventTypeFunctionReturn
		errMsg := ""
		if funcErr != nil {
			eventType = EventTypeFunctionError
			errMsg = funcErr.Error()
		}
		h.events = append(h.events, CellEvent{
			TemporalTimestamp: temporalTimestamp(ctx),
			EventType:         eventType,
			FunctionName:      fnName,
			ErrorMessage:      errMsg,
		})
	}

	return h
}

func (h *CellAnalysisHooks) Events() []CellEvent {
	return h.events
}

// temporalTimestamp returns workflow.Now(), or zero when no workflow context is available (e.g. in tests).
func temporalTimestamp(ctx workflow.Context) time.Time {
	if ctx == nil {
		return time.Time{}
	}
	return workflow.Now(ctx)
}
