// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptindexer

import (
	"encoding/json"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestAnalysisReplayerOptionsApplyIndexerFiltersOnly(t *testing.T) {
	logger := slogt.New(t)
	temporalClient := temporaltest.SetupInProcessTestTemporal(t).GetClient()
	store := mockstore.NewMockStore(mockstore.MockStoreData{})
	runtime := scriptrt.NewRuntime(logger)
	script, err := store.AddNewScript(t.Context(), "analysis-filtering.star", `
def ignored_helper(value):
    return value

def ignored_error():
    fail("expected ignored error")

def kept_helper(value):
    ignored_helper(value)
    return ignored_error()

def test_workflow():
    return kept_helper("result")

register_workflow(test_workflow)
`, "test")
	if err != nil {
		t.Fatalf("add script: %v", err)
	}

	temporalWorker := worker.NewTemporalWorker(temporalClient, "analysis-filtering-test")
	runner, err := scriptworkflow.NewWorkflowRunner(runtime, store, "", temporalWorker, nil, nil)
	if err != nil {
		t.Fatalf("create workflow runner: %v", err)
	}
	temporalWorker.RegisterWorkflow(core.ScriptWorkflowName, runner.GetScriptWorkflowDefinition())
	if _, startErr := temporalWorker.Start(); startErr != nil {
		t.Fatalf("start worker: %v", startErr)
	}
	defer temporalWorker.Stop()

	wfRun, err := temporalClient.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
		TaskQueue: "analysis-filtering-test",
	}, core.ScriptWorkflowName, &core.ScriptWorkflowArgs{
		ScriptID:     script.ID,
		ScriptName:   script.Name,
		FunctionName: "test_workflow",
		FunctionArgs: &scriptrt.Args{},
	})
	if err != nil {
		t.Fatalf("execute workflow: %v", err)
	}
	if workflowErr := wfRun.Get(t.Context(), nil); workflowErr == nil {
		t.Fatal("workflow succeeded, want ignored_error failure")
	}

	unfiltered, err := scriptworkflow.ReplayAndAnalyze(
		t.Context(), temporalClient, logger, runtime, wfRun.GetID(), wfRun.GetRunID(),
		scriptworkflow.WithReplayLogging(false),
	)
	cleanupIndexerAnalysisLog(t, unfiltered)
	if err != nil {
		t.Fatalf("unfiltered replay: %v", err)
	}

	filtered, err := scriptworkflow.ReplayAndAnalyze(
		t.Context(), temporalClient, logger, runtime, wfRun.GetID(), wfRun.GetRunID(),
		analysisReplayerOptions(Config{IgnoredFunctions: []string{"ignored_helper", "ignored_error"}}, nil)...,
	)
	cleanupIndexerAnalysisLog(t, filtered)
	if err != nil {
		t.Fatalf("filtered replay: %v", err)
	}

	unfilteredEvents := functionEventSequences(t, unfiltered)
	filteredEvents := functionEventSequences(t, filtered)
	assertFunctionEventCount(t, unfilteredEvents, "ignored_helper", scriptworkflow.EventTypeFunctionCall, 1)
	assertFunctionEventCount(t, unfilteredEvents, "ignored_helper", scriptworkflow.EventTypeFunctionReturn, 1)
	assertFunctionEventCount(t, unfilteredEvents, "ignored_helper", scriptworkflow.EventTypeFunctionError, 0)
	assertFunctionEventCount(t, unfilteredEvents, "ignored_error", scriptworkflow.EventTypeFunctionCall, 1)
	assertFunctionEventCount(t, unfilteredEvents, "ignored_error", scriptworkflow.EventTypeFunctionReturn, 0)
	assertFunctionEventCount(t, unfilteredEvents, "ignored_error", scriptworkflow.EventTypeFunctionError, 1)
	for _, functionName := range []string{"ignored_helper", "ignored_error"} {
		for _, eventType := range []scriptworkflow.EventType{
			scriptworkflow.EventTypeFunctionCall,
			scriptworkflow.EventTypeFunctionReturn,
			scriptworkflow.EventTypeFunctionError,
		} {
			assertFunctionEventCount(t, filteredEvents, functionName, eventType, 0)
		}
	}
	for _, functionName := range []string{"test_workflow", "kept_helper"} {
		unfilteredCalls := unfilteredEvents[functionName][scriptworkflow.EventTypeFunctionCall]
		filteredCalls := filteredEvents[functionName][scriptworkflow.EventTypeFunctionCall]
		if len(unfilteredCalls) != 1 || len(filteredCalls) != 1 {
			t.Fatalf("%s call sequences = unfiltered %v, filtered %v", functionName, unfilteredCalls, filteredCalls)
		}
		if unfilteredCalls[0] != filteredCalls[0] {
			t.Fatalf("%s sequence changed from %d to %d", functionName, unfilteredCalls[0], filteredCalls[0])
		}
	}
}

func cleanupIndexerAnalysisLog(t *testing.T, analysisLog *scriptworkflow.AnalysisLog) {
	t.Helper()
	if analysisLog == nil {
		return
	}
	t.Cleanup(func() {
		if err := analysisLog.Close(); err != nil {
			t.Errorf("close analysis log: %v", err)
		}
	})
}

func functionEventSequences(t *testing.T, analysisLog *scriptworkflow.AnalysisLog) map[string]map[scriptworkflow.EventType][]int {
	t.Helper()
	sequences := make(map[string]map[scriptworkflow.EventType][]int)
	err := analysisLog.ForEachEvent(func(event scriptworkflow.Event, _ json.RawMessage) error {
		var functionName string
		switch event := event.(type) {
		case *scriptworkflow.FunctionCallEvent:
			functionName = event.Details.FunctionName
		case *scriptworkflow.FunctionReturnEvent:
			functionName = event.Details.FunctionName
		case *scriptworkflow.FunctionErrorEvent:
			functionName = event.Details.FunctionName
		default:
			return nil
		}
		if sequences[functionName] == nil {
			sequences[functionName] = make(map[scriptworkflow.EventType][]int)
		}
		sequences[functionName][event.GetType()] = append(sequences[functionName][event.GetType()], event.GetSequenceID())
		return nil
	})
	if err != nil {
		t.Fatalf("scan analysis events: %v", err)
	}
	return sequences
}

func assertFunctionEventCount(
	t *testing.T,
	events map[string]map[scriptworkflow.EventType][]int,
	functionName string,
	eventType scriptworkflow.EventType,
	want int,
) {
	t.Helper()
	if got := len(events[functionName][eventType]); got != want {
		t.Errorf("%s %s events = %d, want %d", functionName, eventType, got, want)
	}
}
