// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptindexer

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/indexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
)

// EdgeCaseTestData represents the structure of our simplified test data files
type EdgeCaseTestData struct {
	Description   string       `json:"description"`
	WorkflowRun   TestWorkflow `json:"workflow_run"`
	Events        []TestEvent  `json:"events"`
	TestScenarios []string     `json:"test_scenarios"`
}

type TestWorkflow struct {
	WorkflowID  string  `json:"workflow_id"`
	RunID       string  `json:"run_id"`
	ScriptName  string  `json:"script_name"`
	Status      string  `json:"status"`
	StartedAt   string  `json:"started_at"`
	CompletedAt *string `json:"completed_at"`
}

type TestEvent struct {
	SequenceID int            `json:"sequence_id"`
	Type       string         `json:"type"`
	Details    map[string]any `json:"details"`
	Timing     map[string]any `json:"timing"`
}

// TestEdgeCaseFailures tests workflow with failure scenarios
func TestEdgeCaseFailures(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	// Load failure scenarios test data
	testData := loadEdgeCaseTestData(t, "edge_case_failures.json")

	// Create workflow run
	workflowRun := createWorkflowRunFromTestData(t, testData.WorkflowRun)
	err = insertTestWorkflowRun(ctx, indexerStore, workflowRun)
	if err != nil {
		t.Fatalf("Failed to insert test workflow: %v", err)
	}

	// Insert events in bulk
	events := createEventsFromTestData(t, workflowRun.ID, testData.Events)
	err = indexerStore.BulkInsertNewEvents(ctx, workflowRun.ID, analysisLogForEvents(t, events))
	if err != nil {
		t.Fatalf("Failed to insert test events: %v", err)
	}

	// Test basic event insertion and retrieval
	t.Run("event_data_integrity", func(t *testing.T) {
		if len(events) == 0 {
			t.Error("Expected events to be inserted from test data")
		}

		// Verify event data structure
		for _, event := range events {
			if event.GetType() == "" {
				t.Error("Event type should not be empty")
			}
			if event.GetSequenceID() == 0 {
				t.Error("Event sequence ID should not be zero")
			}
		}

		// Test workflow retrieval
		retrieved, err := indexerStore.GetWorkflowRun(ctx, workflowRun.WorkflowID, workflowRun.RunID)
		if err != nil {
			t.Fatalf("Failed to retrieve workflow: %v", err)
		}

		if retrieved.Status != "FAILED" {
			t.Errorf("Expected FAILED status, got %s", retrieved.Status)
		}
	})
}

// TestEdgeCaseLongWaits tests long-running workflows with repeated retries
func TestEdgeCaseLongWaits(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	// Load long-wait scenarios test data
	testData := loadEdgeCaseTestData(t, "edge_case_long_waits.json")

	// Create workflow run
	workflowRun := createWorkflowRunFromTestData(t, testData.WorkflowRun)
	err = insertTestWorkflowRun(ctx, indexerStore, workflowRun)
	if err != nil {
		t.Fatalf("Failed to insert test workflow: %v", err)
	}

	// Insert events in bulk
	events := createEventsFromTestData(t, workflowRun.ID, testData.Events)
	err = indexerStore.BulkInsertNewEvents(ctx, workflowRun.ID, analysisLogForEvents(t, events))
	if err != nil {
		t.Fatalf("Failed to insert test events: %v", err)
	}

	// Test running workflow characteristics
	t.Run("running_workflow_status", func(t *testing.T) {
		retrieved, err := indexerStore.GetWorkflowRun(ctx, workflowRun.WorkflowID, workflowRun.RunID)
		if err != nil {
			t.Fatalf("Failed to retrieve workflow: %v", err)
		}

		if retrieved.Status != "RUNNING" {
			t.Errorf("Expected RUNNING status, got %s", retrieved.Status)
		}

		if retrieved.CompletedAt != nil {
			t.Error("Running workflow should not have completion timestamp")
		}
	})

	// Test long duration detection
	t.Run("long_duration_detection", func(t *testing.T) {
		recentRuns, err := indexerStore.GetRecentRuns(ctx, 10)
		if err != nil {
			t.Fatalf("Failed to get recent runs: %v", err)
		}

		foundRunning := false
		for _, run := range recentRuns {
			if run.Status == "RUNNING" {
				foundRunning = true
				// Verify running workflow has no completion timestamp
				if run.CompletedAt != nil {
					t.Error("Running workflow should not have completion timestamp")
				}
			}
		}
		if !foundRunning {
			t.Error("Expected to find running workflow in recent runs")
		}
	})
}

// TestEdgeCaseTermination tests early termination scenarios
func TestEdgeCaseTermination(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	// Load termination scenarios test data
	testData := loadEdgeCaseTestData(t, "edge_case_termination.json")

	// Create workflow run
	workflowRun := createWorkflowRunFromTestData(t, testData.WorkflowRun)
	err = insertTestWorkflowRun(ctx, indexerStore, workflowRun)
	if err != nil {
		t.Fatalf("Failed to insert test workflow: %v", err)
	}

	// Insert events in bulk
	events := createEventsFromTestData(t, workflowRun.ID, testData.Events)
	err = indexerStore.BulkInsertNewEvents(ctx, workflowRun.ID, analysisLogForEvents(t, events))
	if err != nil {
		t.Fatalf("Failed to insert test events: %v", err)
	}

	// Test termination handling
	t.Run("termination_status", func(t *testing.T) {
		retrieved, err := indexerStore.GetWorkflowRun(ctx, workflowRun.WorkflowID, workflowRun.RunID)
		if err != nil {
			t.Fatalf("Failed to retrieve workflow: %v", err)
		}

		if retrieved.Status != "TERMINATED" {
			t.Errorf("Expected TERMINATED status, got %s", retrieved.Status)
		}

		if retrieved.CompletedAt == nil {
			t.Error("Terminated workflow should have completion timestamp")
		}
	})

	// Test incomplete activity detection
	t.Run("incomplete_activities", func(t *testing.T) {
		// Test that terminated workflows have proper completion timestamps
		retrieved, err := indexerStore.GetWorkflowRun(ctx, workflowRun.WorkflowID, workflowRun.RunID)
		if err != nil {
			t.Fatalf("Failed to retrieve terminated workflow: %v", err)
		}

		if retrieved.CompletedAt == nil {
			t.Error("Terminated workflow should have completion timestamp")
		}

		// Verify events were properly stored
		if len(events) == 0 {
			t.Error("Expected events for terminated workflow")
		}
	})
}

// Helper functions

func loadEdgeCaseTestData(t *testing.T, filename string) EdgeCaseTestData {
	testDataPath := filepath.Join("testdata", filename)
	data, err := os.ReadFile(testDataPath)
	if err != nil {
		t.Fatalf("Failed to read test data file %s: %v", filename, err)
	}

	var testData EdgeCaseTestData
	err = json.Unmarshal(data, &testData)
	if err != nil {
		t.Fatalf("Failed to parse test data file %s: %v", filename, err)
	}

	return testData
}

func createWorkflowRunFromTestData(t *testing.T, testWF TestWorkflow) *store.WorkflowRun {
	startedAt, err := time.Parse(time.RFC3339, testWF.StartedAt)
	if err != nil {
		t.Fatalf("Failed to parse started_at timestamp: %v", err)
	}

	run := &store.WorkflowRun{
		WorkflowID:        testWF.WorkflowID,
		RunID:             testWF.RunID,
		ScriptID:          nil, // Will be populated during analysis
		ScriptName:        testWF.ScriptName,
		ScriptSHA256:      "",
		ExecutionMetadata: []byte(`{}`),
		StartedAt:         startedAt,
		Status:            testWF.Status,
		IndexedByVersion:  indexer.IndexerVersion,
		IndexingRetries:   0,
	}

	if testWF.CompletedAt != nil {
		completedAt, err := time.Parse(time.RFC3339, *testWF.CompletedAt)
		if err != nil {
			t.Fatalf("Failed to parse completed_at timestamp: %v", err)
		}
		run.CompletedAt = &completedAt
	}

	return run
}

func createEventsFromTestData(t *testing.T, workflowRunID int64, testEvents []TestEvent) []scriptworkflow.Event {
	events := make([]scriptworkflow.Event, 0, len(testEvents))

	for _, testEvent := range testEvents {
		var event scriptworkflow.Event

		// Create the appropriate event type based on the test event type
		switch testEvent.Type {
		case "FunctionCall":
			functionName, _ := testEvent.Details["functionName"].(string)
			args, _ := testEvent.Details["args"].([]any)
			kwargs, _ := testEvent.Details["kwargs"].(map[string]any)
			position, _ := testEvent.Details["position"].(string)

			event = scriptworkflow.NewFunctionCallEvent(functionName, args, kwargs, position)

		case "FunctionReturn":
			functionName, _ := testEvent.Details["functionName"].(string)
			result, _ := testEvent.Details["result"].([]any)

			returnEvent := scriptworkflow.NewFunctionReturnEvent(functionName, result)

			// Set the parent sequence ID if available
			if parentSeqID, ok := testEvent.Details["functionCallSequenceID"].(float64); ok {
				returnEvent.Details.FunctionCallSequenceID = int(parentSeqID)
			}
			event = returnEvent

		case "FunctionError":
			functionName, _ := testEvent.Details["functionName"].(string)
			errorMsg, _ := testEvent.Details["error"].(string)

			errorEvent := scriptworkflow.NewFunctionErrorEvent(functionName, errorMsg)

			// Set the parent sequence ID if available
			if parentSeqID, ok := testEvent.Details["functionCallSequenceID"].(float64); ok {
				errorEvent.Details.FunctionCallSequenceID = int(parentSeqID)
			}
			event = errorEvent

		case "ActivityStart":
			activityType, _ := testEvent.Details["activityType"].(string)
			args, _ := testEvent.Details["args"].([]any)

			event = scriptworkflow.NewActivityStartEvent(activityType, args)

		case "ActivityComplete":
			activityType, _ := testEvent.Details["activityType"].(string)
			result, _ := testEvent.Details["result"].(map[string]any)

			completeEvent := scriptworkflow.NewActivityCompleteEvent(activityType, result)

			// Set the parent sequence ID if available
			if parentSeqID, ok := testEvent.Details["activityStartSequenceID"].(float64); ok {
				completeEvent.Details.ActivityStartSequenceID = int(parentSeqID)
			}
			event = completeEvent

		case "ActivityFail":
			activityType, _ := testEvent.Details["activityType"].(string)
			errorMsg, _ := testEvent.Details["error"].(string)

			failEvent := scriptworkflow.NewActivityFailEvent(activityType, errorMsg)

			// Set the parent sequence ID if available
			if parentSeqID, ok := testEvent.Details["activityStartSequenceID"].(float64); ok {
				failEvent.Details.ActivityStartSequenceID = int(parentSeqID)
			}
			event = failEvent

		case "OnFailureHandlerStarted":
			errorHistory, _ := testEvent.Details["errorHistory"].([]string)
			errorMsg, _ := testEvent.Details["error"].(string)
			attempt, _ := testEvent.Details["attempt"].(float64)
			bailoutTimeStr, _ := testEvent.Details["bailoutTime"].(string)

			var bailoutTime time.Time
			if bailoutTimeStr != "" {
				bailoutTime, _ = time.Parse(time.RFC3339Nano, bailoutTimeStr)
			}

			event = scriptworkflow.NewOnFailureHandlerStartedEvent(errorHistory, errorMsg, int(attempt), bailoutTime)

		default:
			// Skip unknown event types
			t.Logf("Skipping unknown event type: %s", testEvent.Type)
			continue
		}

		// Set the sequence ID
		event.SetSequenceID(testEvent.SequenceID)

		// Set timing information if available
		if timestampStr, ok := testEvent.Timing["timestamp"].(string); ok {
			if eventTime, err := time.Parse(time.RFC3339Nano, timestampStr); err == nil {
				event.SetTiming(&scriptworkflow.TemporalTimingInfo{
					Timestamp: eventTime,
				})
			}
		}

		events = append(events, event)
	}

	return events
}

// TestAllAPIEndpointsWithEdgeCases tests all API endpoints using realistic edge case data
func TestAllAPIEndpointsWithEdgeCases(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)

	// Load all edge case scenarios
	failuresData := loadEdgeCaseTestData(t, "edge_case_failures.json")
	longWaitsData := loadEdgeCaseTestData(t, "edge_case_long_waits.json")
	terminationData := loadEdgeCaseTestData(t, "edge_case_termination.json")

	// Insert all test data
	allTestData := []EdgeCaseTestData{failuresData, longWaitsData, terminationData}
	var allWorkflows []*store.WorkflowRun

	for _, testData := range allTestData {
		workflowRun := createWorkflowRunFromTestData(t, testData.WorkflowRun)
		err = insertTestWorkflowRun(ctx, indexerStore, workflowRun)
		if err != nil {
			t.Fatalf("Failed to insert workflow %s: %v", workflowRun.WorkflowID, err)
		}
		allWorkflows = append(allWorkflows, workflowRun)

		events := createEventsFromTestData(t, workflowRun.ID, testData.Events)
		err = indexerStore.BulkInsertNewEvents(ctx, workflowRun.ID, analysisLogForEvents(t, events))
		if err != nil {
			t.Fatalf("Failed to insert events for workflow %s: %v", workflowRun.WorkflowID, err)
		}
	}

	// Test workflows API functionality
	t.Run("workflows_api_filtering", func(t *testing.T) {
		server := NewServer(indexerStore, "test-queue", nil, testSingleTenantWorkflowExecutor())

		// Test status filtering
		failedWorkflows, _, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			Status:    "FAILED",
			Page:      1,
			PageSize:  10,
			SortBy:    "started_at",
			SortOrder: "desc",
		})
		if err != nil {
			t.Fatalf("Failed to query failed workflows: %v", err)
		}

		foundFailedWorkflow := false
		for _, wf := range failedWorkflows {
			if wf.Status == "FAILED" {
				foundFailedWorkflow = true
			}
		}
		if !foundFailedWorkflow {
			t.Error("Expected to find failed workflows in test data")
		}

		// Test script name filtering
		breakfixWorkflows, _, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			ScriptName: "break_fix",
			Page:       1,
			PageSize:   10,
			SortBy:     "started_at",
			SortOrder:  "desc",
		})
		if err != nil {
			t.Fatalf("Failed to query breakfix workflows: %v", err)
		}

		for _, wf := range breakfixWorkflows {
			if wf.ScriptName != "break_fix.star" && wf.ScriptName != "example_break_fix_entry.star" {
				t.Errorf("Script name filter failed: expected breakfix script, got %s", wf.ScriptName)
			}
		}
	})

	// Test events API functionality
	t.Run("events_api_filtering", func(t *testing.T) {
		server := NewServer(indexerStore, "test-queue", nil, testSingleTenantWorkflowExecutor())

		// Test event type filtering
		functionCallEvents, _, err := server.queryWorkflowEvents(ctx, EventQueryParams{
			EventType: "FunctionCall",
			Page:      1,
			PageSize:  10,
			SortBy:    "created_at",
			SortOrder: "desc",
		})
		if err != nil {
			t.Fatalf("Failed to query function call events: %v", err)
		}

		for _, event := range functionCallEvents {
			if event.EventType != "FunctionCall" {
				t.Errorf("Event type filter failed: expected FunctionCall, got %s", event.EventType)
			}
		}

		// Test workflow ID filtering
		specificWorkflow := allWorkflows[0]
		workflowEvents, _, err := server.queryWorkflowEvents(ctx, EventQueryParams{
			WorkflowID: specificWorkflow.WorkflowID,
			Page:       1,
			PageSize:   100,
			SortBy:     "sequence_id",
			SortOrder:  "asc",
		})
		if err != nil {
			t.Fatalf("Failed to query events for specific workflow: %v", err)
		}

		if len(workflowEvents) == 0 {
			t.Error("Expected to find events for specific workflow")
		}

		// Verify all events belong to the specified workflow
		for _, event := range workflowEvents {
			if event.WorkflowRunID != specificWorkflow.ID {
				t.Errorf("Workflow filtering failed: got event from different workflow")
			}
		}
	})

	// Test essential store functionality
	t.Run("essential_store_methods", func(t *testing.T) {
		// Test basic workflow retrieval
		for _, workflow := range allWorkflows {
			retrieved, err := indexerStore.GetWorkflowRun(ctx, workflow.WorkflowID, workflow.RunID)
			if err != nil {
				t.Fatalf("Failed to retrieve workflow %s: %v", workflow.WorkflowID, err)
			}

			if retrieved.WorkflowID != workflow.WorkflowID {
				t.Errorf("Workflow ID mismatch: expected %s, got %s", workflow.WorkflowID, retrieved.WorkflowID)
			}
		}

		// Test runs to index detection
		runsToIndex, err := indexerStore.GetRunsToIndex(ctx, 10, time.Now().Add(-time.Minute))
		if err != nil {
			t.Fatalf("Failed to get runs to index: %v", err)
		}

		// All our test workflows should be unindexed initially
		if len(runsToIndex) != len(allWorkflows) {
			t.Errorf("Expected %d runs to index, got %d", len(allWorkflows), len(runsToIndex))
		}

		// Test recent runs prioritization
		recentRuns, err := indexerStore.GetRecentRuns(ctx, 10)
		if err != nil {
			t.Fatalf("Failed to get recent runs: %v", err)
		}

		if len(recentRuns) == 0 {
			t.Error("Expected to find recent workflow runs")
		}
	})
}

// setupComprehensiveTestData loads all edge case data into the database
func setupComprehensiveTestData(t *testing.T, ctx context.Context, indexerStore *ScriptStore) {
	testFiles := []string{
		"edge_case_failures.json",
		"edge_case_long_waits.json",
		"edge_case_termination.json",
	}

	for _, filename := range testFiles {
		testData := loadEdgeCaseTestData(t, filename)

		workflowRun := createWorkflowRunFromTestData(t, testData.WorkflowRun)
		var err error
		err = insertTestWorkflowRun(ctx, indexerStore, workflowRun)
		if err != nil {
			t.Fatalf("Failed to insert workflow from %s: %v", filename, err)
		}

		events := createEventsFromTestData(t, workflowRun.ID, testData.Events)
		err = indexerStore.BulkInsertNewEvents(ctx, workflowRun.ID, analysisLogForEvents(t, events))
		if err != nil {
			t.Fatalf("Failed to insert events from %s: %v", filename, err)
		}

		t.Logf("Loaded test data from %s: workflow %s with %d events",
			filename, workflowRun.WorkflowID, len(events))
	}
}
