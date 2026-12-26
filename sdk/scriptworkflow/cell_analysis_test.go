// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// callHooks is a helper that fires both the pre- and post-call hooks on h,
// simulating a successful function call.
func callHooks(h *CellAnalysisHooks, fnName, position string) {
	_ = h.PreCallHook(nil, fnName, starlark.Tuple{}, nil, position)
	h.PostCallHook(nil, fnName, starlark.None, nil)
}

// callHooksWithError fires both hooks simulating a failing function call.
func callHooksWithError(h *CellAnalysisHooks, fnName string, err error) {
	_ = h.PreCallHook(nil, fnName, starlark.Tuple{}, nil, "")
	h.PostCallHook(nil, fnName, nil, err)
}

func TestCellAnalysisHooks_SuccessfulCall(t *testing.T) {
	h := NewCellAnalysisHooks()
	callHooks(h, "list_nodes", "repl.star:1:1")

	events := h.Events()
	if len(events) != 2 {
		t.Fatalf("want 2 events (call+return), got %d", len(events))
	}

	call := events[0]
	if call.EventType != "FunctionCall" {
		t.Errorf("events[0].EventType = %q, want %q", call.EventType, "FunctionCall")
	}
	if call.FunctionName != "list_nodes" {
		t.Errorf("events[0].FunctionName = %q, want %q", call.FunctionName, "list_nodes")
	}
	if call.Position != "repl.star:1:1" {
		t.Errorf("events[0].Position = %q, want %q", call.Position, "repl.star:1:1")
	}

	ret := events[1]
	if ret.EventType != "FunctionReturn" {
		t.Errorf("events[1].EventType = %q, want %q", ret.EventType, "FunctionReturn")
	}
	if ret.FunctionName != "list_nodes" {
		t.Errorf("events[1].FunctionName = %q, want %q", ret.FunctionName, "list_nodes")
	}
	if ret.ErrorMessage != "" {
		t.Errorf("events[1].ErrorMessage should be empty on success, got %q", ret.ErrorMessage)
	}
}

func TestCellAnalysisHooks_FailedCall(t *testing.T) {
	h := NewCellAnalysisHooks()
	callHooksWithError(h, "get_node_by_hostname", errors.New("not found"))

	events := h.Events()
	if len(events) != 2 {
		t.Fatalf("want 2 events (call+error), got %d", len(events))
	}

	if events[0].EventType != "FunctionCall" {
		t.Errorf("events[0].EventType = %q, want %q", events[0].EventType, "FunctionCall")
	}

	errEv := events[1]
	if errEv.EventType != "FunctionError" {
		t.Errorf("events[1].EventType = %q, want %q", errEv.EventType, "FunctionError")
	}
	if errEv.ErrorMessage != "not found" {
		t.Errorf("events[1].ErrorMessage = %q, want %q", errEv.ErrorMessage, "not found")
	}
}

func TestCellAnalysisHooks_MultipleCalls(t *testing.T) {
	h := NewCellAnalysisHooks()
	callHooks(h, "fn_a", "")
	callHooks(h, "fn_b", "")
	callHooksWithError(h, "fn_c", errors.New("boom"))

	events := h.Events()
	// 3 calls × 2 events each = 6
	if len(events) != 6 {
		t.Fatalf("want 6 events, got %d", len(events))
	}
}

func TestCellAnalysisHooks_DoesNotCaptureReturnValues(t *testing.T) {
	h := NewCellAnalysisHooks()
	result := strings.Repeat("x", 2_000_001)

	_ = h.PreCallHook(nil, "list_nodes", starlark.Tuple{}, nil, "repl.star:1:1")
	h.PostCallHook(nil, "list_nodes", starlark.String(result), nil)

	eventsJSON, err := json.Marshal(h.Events())
	if err != nil {
		t.Fatalf("marshal events: %v", err)
	}
	if bytes.Contains(eventsJSON, []byte(result)) {
		t.Fatal("cell analysis events captured the function return value")
	}
}
