// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package replserver

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/api/enums/v1"
	temporalclient "go.temporal.io/sdk/client"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/builtins"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	internalworker "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// TestREPLWorkflow_ReplayPreRuntimeBuilderHistory guards the mt-runtime-builder
// GetVersion gate by replaying a real repl_session history captured *before*
// the per-tenant RuntimeBuilder switch landed.
//
// SAFE TO DELETE AFTER 2026-06-27.
//
// The repl_session workflow has a 48h cap. Any history that started before
// the rollout will be gone within days of deployment, so a month from the
// 2026-05-27 capture is well past the point this regression can recur. Once
// you're past that date and prod has flushed, delete:
//   - this file
//   - testdata/replay/default_tenant_pre_runtimebuilder.json
//
//go:embed testdata/replay/default_tenant_pre_runtimebuilder.json
var preRuntimeBuilderHistory []byte

func TestREPLWorkflow_ReplayPreRuntimeBuilderHistory(t *testing.T) {
	logger := slogt.New(t)
	mockW := internalworker.NewMockWorker()
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	// The captured history's cluster_id() Starlark call resolves through the
	// builtins module, whose getter wraps workflow.SideEffect. Without this
	// module loaded the replay diverges (one fewer SideEffect than history).
	builtinsMod, err := builtins.NewModule(builtins.BuiltinModuleConfig{ClusterIdGetter: func() string { return "" }}, mockW)
	if err != nil {
		t.Fatalf("create builtins module: %v", err)
	}
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithBuiltin(builtinsMod)))

	// Pass a non-nil RuntimeBuilder so the runner is configured the same way
	// production is. The captured history is a default-tenant session
	// (IsMTSession=false), so the builder must never be invoked during replay.
	rb := RuntimeBuilder(func(_ string) (*scriptrt.Runtime, error) {
		t.Fatal("runtime builder must not be called for a default-tenant replay")
		return nil, nil
	})
	runner := NewREPLRunner(rt, mockW, ms, rb)

	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{
		ContextPropagators: []workflow.ContextPropagator{identity.NewPropagator()},
	})
	if err != nil {
		t.Fatalf("create replayer: %v", err)
	}
	replayer.RegisterWorkflowWithOptions(GetREPLWorkflow(runner), workflow.RegisterOptions{Name: replWorkflowName})

	hist, err := temporalclient.HistoryFromJSON(bytes.NewReader(preRuntimeBuilderHistory), temporalclient.HistoryJSONOptions{})
	if err != nil {
		t.Fatalf("parse history: %v", err)
	}

	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(logger), hist); err != nil {
		t.Fatalf("replay failed (non-determinism in repl_session workflow): %v", err)
	}
}

// TestREPLWorkflow_ReplayPreRuntimeBuilderHistoryAsMTSession patches the captured
// history's input to set IsMTSession=true, then replays it. This forces the
// new code through the MT branch and verifies the workflow.GetVersion gate is
// what keeps replay deterministic: with the gate, GetVersion returns
// DefaultVersion (no marker in the old history) and the MT branch is skipped;
// without the gate, the workflow would call the RuntimeBuilder (which this
// test fails on) and schedule a different first activity than the history.
//
// SAFE TO DELETE AFTER 2026-06-27. See sibling test for rationale.
func TestREPLWorkflow_ReplayPreRuntimeBuilderHistoryAsMTSession(t *testing.T) {
	logger := slogt.New(t)
	mockW := internalworker.NewMockWorker()
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	builtinsMod, err := builtins.NewModule(builtins.BuiltinModuleConfig{ClusterIdGetter: func() string { return "" }}, mockW)
	if err != nil {
		t.Fatalf("create builtins module: %v", err)
	}
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithBuiltin(builtinsMod)))

	rb := RuntimeBuilder(func(_ string) (*scriptrt.Runtime, error) {
		t.Fatal("RuntimeBuilder must not be called: the mt-runtime-builder GetVersion gate should skip the MT branch when replaying a history that has no marker for it")
		return nil, nil
	})
	runner := NewREPLRunner(rt, mockW, ms, rb)

	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{
		ContextPropagators: []workflow.ContextPropagator{identity.NewPropagator()},
	})
	if err != nil {
		t.Fatalf("create replayer: %v", err)
	}
	replayer.RegisterWorkflowWithOptions(GetREPLWorkflow(runner), workflow.RegisterOptions{Name: replWorkflowName})

	hist, err := temporalclient.HistoryFromJSON(bytes.NewReader(preRuntimeBuilderHistory), temporalclient.HistoryJSONOptions{})
	if err != nil {
		t.Fatalf("parse history: %v", err)
	}

	// Patch the WorkflowExecutionStarted input payload so the workflow sees
	// IsMTSession=true. The original history was a default-tenant run, which
	// short-circuits the MT branch regardless of the gate and therefore can't
	// exercise the regression on its own.
	patched := false
	for _, event := range hist.Events {
		if event.EventType != enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			continue
		}
		attrs := event.GetWorkflowExecutionStartedEventAttributes()
		if attrs == nil || attrs.Input == nil || len(attrs.Input.Payloads) == 0 {
			t.Fatal("history has no workflow input to patch")
		}
		var args REPLWorkflowArgs
		if err := json.Unmarshal(attrs.Input.Payloads[0].Data, &args); err != nil {
			t.Fatalf("unmarshal args: %v", err)
		}
		args.IsMTSession = true
		data, err := json.Marshal(args)
		if err != nil {
			t.Fatalf("marshal args: %v", err)
		}
		attrs.Input.Payloads[0].Data = data
		patched = true
		break
	}
	if !patched {
		t.Fatal("no WorkflowExecutionStarted event found in history")
	}

	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(logger), hist); err != nil {
		// A failure here means the gate did not protect MT-session histories.
		// The most likely cause is that the workflow.GetVersion("mt-runtime-builder", ...)
		// guard around the per-tenant RuntimeBuilder block was removed or
		// broken. See repl_workflow.go.
		if strings.Contains(err.Error(), "nondeterministic") {
			t.Fatalf("MT-session replay diverged from history — the GetVersion gate is missing or broken: %v", err)
		}
		t.Fatalf("MT-session replay failed: %v", err)
	}
}
