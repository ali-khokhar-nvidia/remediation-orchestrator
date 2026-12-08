// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptindexer

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	commonpb "go.temporal.io/api/common/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/indexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type mockBulkReindexClient struct {
	client.Client
	executeCalls   int
	executedTenant string
	executedArgs   indexer.BulkReindexArgs
	executedWfName interface{}
	executedWfID   string
	queryCalls     int
}

func (m *mockBulkReindexClient) DescribeWorkflowExecution(_ context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if runID == "" {
		runID = "resolved-run"
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			core.SearchAttributeTenantUUID: {Data: []byte(`"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"`)},
		}},
	}}, nil
}

func (m *mockBulkReindexClient) QueryWorkflow(context.Context, string, string, string, ...interface{}) (converter.EncodedValue, error) {
	m.queryCalls++
	return bulkReindexProgressValue{}, nil
}

type bulkReindexProgressValue struct{}

func (bulkReindexProgressValue) HasValue() bool { return true }
func (bulkReindexProgressValue) Get(out interface{}) error {
	return json.Unmarshal([]byte(`{}`), out)
}

func testSingleTenantWorkflowExecutor() *workflowexec.TenantExecutor {
	return workflowexec.NewTenantExecutor(workflowexec.ModeSingle)
}

func (m *mockBulkReindexClient) ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow interface{}, args ...interface{}) (client.WorkflowRun, error) {
	m.executeCalls++
	m.executedTenant = tenantcontext.FromActivityContext(ctx)
	m.executedWfName = workflow
	m.executedWfID = options.ID
	if len(args) == 1 {
		if bulkArgs, ok := args[0].(indexer.BulkReindexArgs); ok {
			m.executedArgs = bulkArgs
		}
	}
	return &mockBulkReindexWorkflowRun{id: options.ID, runID: "test-run-id"}, nil
}

type mockBulkReindexWorkflowRun struct {
	client.WorkflowRun
	id    string
	runID string
}

func (m *mockBulkReindexWorkflowRun) GetID() string { return m.id }

func (m *mockBulkReindexWorkflowRun) GetFirstExecutionRunID() string { return m.GetRunID() }

func (m *mockBulkReindexWorkflowRun) GetRunID() string { return m.runID }

// TestWorkflowFilteringIntegration tests the complete filtering functionality
// from database queries through to HTTP responses
func TestWorkflowFilteringIntegration(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)
	server := NewServer(indexerStore, "test-queue", nil, testSingleTenantWorkflowExecutor())

	// Setup test data
	setupTestWorkflowData(t, ctx, pool)

	t.Run("WorkflowNameFiltering", func(t *testing.T) {
		// Test filtering by workflow name "batch"
		opts := WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			WorkflowName:   "batch",
			Page:           1,
			PageSize:       50,
		}

		result, err := indexerStore.GetWorkflowRuns(ctx, opts)
		if err != nil {
			t.Fatalf("Failed to get workflows with workflow name filter: %v", err)
		}

		// Should find workflows with "batch" in the name
		expectedWorkflows := []string{"wf-batch-processing", "wf-batch-import"}
		if len(result.Workflows) != len(expectedWorkflows) {
			t.Errorf("Expected %d workflows with 'batch' in name, got %d", len(expectedWorkflows), len(result.Workflows))
		}

		for _, wf := range result.Workflows {
			found := false
			for _, expected := range expectedWorkflows {
				if wf.WorkflowID == expected {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("Unexpected workflow in batch filter results: %s", wf.WorkflowID)
			}

			// Verify workflow name contains "batch"
			if wf.WorkflowName == nil || !strings.Contains(strings.ToLower(*wf.WorkflowName), "batch") {
				t.Errorf("Workflow %s should have 'batch' in name, got: %v", wf.WorkflowID, wf.WorkflowName)
			}
		}
	})

	t.Run("ScriptNameFiltering", func(t *testing.T) {
		opts := WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			ScriptName:     "data_proc",
			Page:           1,
			PageSize:       50,
		}

		result, err := indexerStore.GetWorkflowRuns(ctx, opts)
		if err != nil {
			t.Fatalf("Failed to get workflows with script name filter: %v", err)
		}

		// Should find workflows with "data_proc" in script name
		for _, wf := range result.Workflows {
			if !strings.Contains(strings.ToLower(wf.ScriptName), "data_proc") {
				t.Errorf("Workflow %s should have 'data_proc' in script name, got: %s", wf.WorkflowID, wf.ScriptName)
			}
		}
	})

	t.Run("CombinedFiltering", func(t *testing.T) {
		// Filter by both script name and workflow name
		opts := WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			ScriptName:     "data",
			WorkflowName:   "batch",
			Page:           1,
			PageSize:       50,
		}

		result, err := indexerStore.GetWorkflowRuns(ctx, opts)
		if err != nil {
			t.Fatalf("Failed to get workflows with combined filters: %v", err)
		}

		// Should find workflows that match both filters
		for _, wf := range result.Workflows {
			scriptMatch := strings.Contains(strings.ToLower(wf.ScriptName), "data")
			workflowMatch := wf.WorkflowName != nil && strings.Contains(strings.ToLower(*wf.WorkflowName), "batch")

			if !scriptMatch {
				t.Errorf("Workflow %s should have 'data' in script name, got: %s", wf.WorkflowID, wf.ScriptName)
			}
			if !workflowMatch {
				t.Errorf("Workflow %s should have 'batch' in workflow name, got: %v", wf.WorkflowID, wf.WorkflowName)
			}
		}
	})

	t.Run("HTTPEndpointFiltering", func(t *testing.T) {
		// Test the HTTP endpoint with workflow name filtering
		// Note: Table component expects filter_ prefix for query params
		req := httptest.NewRequest("GET", "/indexer/workflow_runs?filter_workflow_name=batch&filter_status=RUNNING", nil)
		req.Header.Set("HX-Request", "true") // Make this an HTMX request to avoid layout rendering issues
		w := httptest.NewRecorder()

		server.getWorkflowRuns(w, req)

		if w.Code != http.StatusOK {
			t.Errorf("Expected status 200, got %d", w.Code)
		}

		body := w.Body.String()

		// Should contain HTML with filtered results
		if !strings.Contains(body, "batch-processing-workflow") || !strings.Contains(body, "batch-import-workflow") {
			t.Error("Response should contain batch workflow names in HTML")
		}

		// Should not contain workflows without "batch" in the name
		if strings.Contains(body, "individual-processing-workflow") {
			t.Error("Response should not contain non-batch workflows")
		}
	})

	t.Run("CaseInsensitiveFiltering", func(t *testing.T) {
		// Test case insensitive filtering
		opts := WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			WorkflowName:   "BATCH", // uppercase
			Page:           1,
			PageSize:       50,
		}

		result, err := indexerStore.GetWorkflowRuns(ctx, opts)
		if err != nil {
			t.Fatalf("Failed to get workflows with uppercase filter: %v", err)
		}

		// Should still find lowercase batch workflows
		if len(result.Workflows) == 0 {
			t.Error("Case insensitive filtering should find lowercase 'batch' workflows when searching for 'BATCH'")
		}
	})

	t.Run("EmptyFilterResults", func(t *testing.T) {
		// Test filtering that should return no results
		opts := WorkflowRunsOptions{
			WorkflowStatus: "RUNNING",
			WorkflowName:   "nonexistent",
			Page:           1,
			PageSize:       50,
		}

		result, err := indexerStore.GetWorkflowRuns(ctx, opts)
		if err != nil {
			t.Fatalf("Failed to get workflows with nonexistent filter: %v", err)
		}

		if len(result.Workflows) != 0 {
			t.Errorf("Expected 0 workflows for nonexistent filter, got %d", len(result.Workflows))
		}
		if result.TotalCount != 0 {
			t.Errorf("Expected 0 total count for nonexistent filter, got %d", result.TotalCount)
		}
	})

	t.Run("HTMLRendering", func(t *testing.T) {
		// Test that filtered results render properly in HTML
		// Note: Table component expects filter_ prefix for query params
		req := httptest.NewRequest("GET", "/indexer/workflow_runs?filter_script_name=data&filter_workflow_name=batch", nil)
		req.Header.Set("HX-Request", "true") // Make this an HTMX request to avoid layout rendering issues
		w := httptest.NewRecorder()

		server.getWorkflowRuns(w, req)

		if w.Code != http.StatusOK {
			t.Errorf("Expected status 200, got %d", w.Code)
		}

		body := w.Body.String()

		// Since this is a partial template (HTMX), we only get the workflow cards, not the input form
		// Check that the expected workflow appears (should only be wf-batch-processing due to both filters)
		if !strings.Contains(body, "wf-batch-processing") {
			t.Error("Expected workflow 'wf-batch-processing' not found in HTML")
		}

		// Check that the workflow name appears
		if !strings.Contains(body, "batch-processing-workflow") {
			t.Error("Expected workflow name 'batch-processing-workflow' not found in HTML")
		}

		// Check that filtered-out workflows are NOT present
		if strings.Contains(body, "wf-batch-import") {
			t.Error("Workflow 'wf-batch-import' should be filtered out but was found in HTML")
		}
		if strings.Contains(body, "wf-individual-processing") {
			t.Error("Workflow 'wf-individual-processing' should be filtered out but was found in HTML")
		}
	})
}

// TestHTTPFilterParameterParsing tests that HTTP parameters are correctly parsed
func TestHTTPFilterParameterParsing(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(t.Context(), pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)
	server := NewServer(indexerStore, "test-queue", nil, testSingleTenantWorkflowExecutor())

	testCases := []struct {
		name        string
		queryParams string
		expectError bool
	}{
		{
			name:        "AllFilters",
			queryParams: "filter_script_name=test&filter_workflow_name=batch&filter_status=RUNNING",
			expectError: false,
		},
		{
			name:        "OnlyWorkflowName",
			queryParams: "filter_workflow_name=processing",
			expectError: false,
		},
		{
			name:        "URLEncodedValues",
			queryParams: "filter_workflow_name=batch%20processing&filter_script_name=data%20proc",
			expectError: false,
		},
		{
			name:        "EmptyValues",
			queryParams: "filter_workflow_name=&filter_script_name=&filter_status=",
			expectError: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			url := "/indexer/workflow_runs"
			if tc.queryParams != "" {
				url += "?" + tc.queryParams
			}

			req := httptest.NewRequest("GET", url, nil)
			req.Header.Set("HX-Request", "true") // Make this an HTMX request to avoid layout rendering issues
			w := httptest.NewRecorder()

			server.getWorkflowRuns(w, req)

			// Just verify the request doesn't crash and returns some response
			if tc.expectError {
				if w.Code < 400 {
					t.Errorf("Expected error response, got status %d", w.Code)
				}
			} else {
				if w.Code >= 400 {
					t.Errorf("Expected success response, got status %d: %s", w.Code, w.Body.String())
				}
			}
		})
	}
}

// TestWorkflowData represents test data and provides helper methods
type TestWorkflowData struct {
	Scripts   map[string]uuid.UUID // script name -> script ID
	Workflows []*store.WorkflowRun
}

// VerifyWorkflowNamesInHTML checks that workflow names appear correctly in rendered HTML
func (td *TestWorkflowData) VerifyWorkflowNamesInHTML(t *testing.T, html string) {
	expectedWorkflowNames := []string{
		"batch-processing-workflow",
		"batch-import-workflow",
		"individual-processing-workflow",
	}

	for _, name := range expectedWorkflowNames {
		if !strings.Contains(html, name) {
			t.Logf("Workflow name '%s' not found in HTML (this may be expected if filtered out)", name)
		}
	}
}

// setupTestWorkflowData creates a comprehensive set of test data for filtering tests
func setupTestWorkflowData(t *testing.T, ctx context.Context, pool *pgxpool.Pool) *TestWorkflowData {
	now := time.Now()

	// Create test scripts
	scripts := map[string]uuid.UUID{
		"data_processing.star": uuid.New(),
		"batch_importer.star":  uuid.New(),
		"validator.star":       uuid.New(),
	}

	// Insert scripts into database
	for name, id := range scripts {
		_, err := pool.Exec(ctx, `
			INSERT INTO scripts (id, name, contents, created_at) 
			VALUES ($1, $2, $3, $4)
		`, id, name, fmt.Sprintf("# Content for %s", name), now.Add(-time.Hour))
		if err != nil {
			t.Fatalf("Failed to insert test script %s: %v", name, err)
		}
	}

	// Create test workflows with variety of names and statuses
	dataProcessingID := scripts["data_processing.star"]
	batchImporterID := scripts["batch_importer.star"]
	validatorID := scripts["validator.star"]

	workflows := []*store.WorkflowRun{
		{
			WorkflowID:        "wf-batch-processing",
			RunID:             "run-bp-1",
			ScriptID:          &dataProcessingID,
			ScriptName:        "data_processing.star",
			WorkflowName:      stringPtr("batch-processing-workflow"),
			StartedAt:         now.Add(-45 * time.Minute),
			Status:            "RUNNING",
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: json.RawMessage(`{"type": "batch"}`),
		},
		{
			WorkflowID:        "wf-batch-import",
			RunID:             "run-bi-1",
			ScriptID:          &batchImporterID,
			ScriptName:        "batch_importer.star",
			WorkflowName:      stringPtr("batch-import-workflow"),
			StartedAt:         now.Add(-30 * time.Minute),
			Status:            "RUNNING",
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: json.RawMessage(`{"type": "import"}`),
		},
		{
			WorkflowID:        "wf-individual-processing",
			RunID:             "run-ip-1",
			ScriptID:          &dataProcessingID,
			ScriptName:        "data_processing.star",
			WorkflowName:      stringPtr("individual-processing-workflow"),
			StartedAt:         now.Add(-60 * time.Minute),
			Status:            "RUNNING",
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: json.RawMessage(`{"type": "individual"}`),
		},
		{
			WorkflowID:        "wf-validation",
			RunID:             "run-v-1",
			ScriptID:          &validatorID,
			ScriptName:        "validator.star",
			WorkflowName:      stringPtr("validation-workflow"),
			StartedAt:         now.Add(-20 * time.Minute),
			Status:            "RUNNING",
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: json.RawMessage(`{"type": "validation"}`),
		},
		{
			WorkflowID:        "wf-completed-batch",
			RunID:             "run-cb-1",
			ScriptID:          &batchImporterID,
			ScriptName:        "batch_importer.star",
			WorkflowName:      stringPtr("completed-batch-workflow"),
			StartedAt:         now.Add(-120 * time.Minute),
			CompletedAt:       timePtr(now.Add(-90 * time.Minute)),
			Status:            "COMPLETED",
			IndexedByVersion:  indexer.IndexerVersion,
			ExecutionMetadata: json.RawMessage(`{"type": "batch"}`),
		},
	}

	// Insert workflows into database
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)
	for _, wf := range workflows {
		// Get the computed SHA256 for the script
		var sha256 string
		err := pool.QueryRow(ctx, `
			SELECT contents_sha256 FROM scripts WHERE id = $1
		`, *wf.ScriptID).Scan(&sha256)
		if err != nil {
			t.Fatalf("Failed to get script SHA256 for %s: %v", wf.WorkflowID, err)
		}
		wf.ScriptSHA256 = sha256

		err = insertTestWorkflowRun(ctx, indexerStore, wf)
		if err != nil {
			t.Fatalf("Failed to insert workflow %s: %v", wf.WorkflowID, err)
		}
	}

	// Add some test events to make the workflows more realistic
	testEvents := map[string][]scriptworkflow.Event{
		"wf-batch-processing": {
			scriptworkflow.NewFunctionCallEvent("initialize_batch", []any{100}, nil, "data_processing.star:10"),
			scriptworkflow.NewFunctionReturnEvent("initialize_batch", []any{true}),
			scriptworkflow.NewFunctionCallEvent("process_batch", []any{"batch_id_123"}, nil, "data_processing.star:25"),
		},
		"wf-batch-import": {
			scriptworkflow.NewFunctionCallEvent("start_import", []any{"/path/to/data"}, nil, "batch_importer.star:5"),
			scriptworkflow.NewFunctionReturnEvent("start_import", []any{"import_id_456"}),
		},
		"wf-validation": {
			scriptworkflow.NewFunctionCallEvent("validate_data", []any{}, map[string]any{"strict": true}, "validator.star:15"),
		},
	}

	for workflowID, events := range testEvents {
		// Find the workflow run ID
		var runID int64
		for _, wf := range workflows {
			if wf.WorkflowID == workflowID {
				runID = wf.ID
				break
			}
		}

		// Set sequence IDs and insert events
		for i, event := range events {
			event.SetSequenceID(i + 1)
			event.SetTiming(&scriptworkflow.TemporalTimingInfo{
				Timestamp: now.Add(-time.Duration(len(events)-i) * 5 * time.Minute),
			})
		}

		err := indexerStore.BulkInsertNewEvents(ctx, runID, analysisLogForEvents(t, events))
		if err != nil {
			t.Fatalf("Failed to insert events for %s: %v", workflowID, err)
		}
	}

	return &TestWorkflowData{
		Scripts:   scripts,
		Workflows: workflows,
	}
}

func TestServer_QueryWorkflows_TenantIsolation(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)
	server := NewServer(indexerStore, "test-queue", nil, testSingleTenantWorkflowExecutor())

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)

	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "server-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "server-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	for _, info := range []struct {
		wfID     string
		scriptID *uuid.UUID
		name     string
	}{
		{"server-wf-a", &scriptA.ID, "server-a.star"},
		{"server-wf-b", &scriptB.ID, "server-b.star"},
	} {
		run := &store.WorkflowRun{
			WorkflowID:        info.wfID,
			RunID:             "run-1",
			ScriptID:          info.scriptID,
			ScriptName:        info.name,
			ScriptSHA256:      "sha256",
			WorkflowName:      stringPtr("main"),
			ExecutionMetadata: json.RawMessage(`{}`),
			StartedAt:         time.Now().Add(-time.Hour),
			Status:            "COMPLETED",
			CompletedAt:       timePtr(time.Now()),
			LastAnalyzedAt:    timePtr(time.Now()),
			IndexedByVersion:  indexer.IndexerVersion,
		}
		err = insertTestWorkflowRun(ctx, indexerStore, run)
		if err != nil {
			t.Fatalf("Failed to insert run %s: %v", info.wfID, err)
		}
	}

	t.Run("queryWorkflows tenant A", func(t *testing.T) {
		workflows, total, err := server.queryWorkflows(ctxA, WorkflowQueryParams{Page: 1, PageSize: 50})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 1 {
			t.Errorf("Expected 1 workflow for tenant A, got %d", total)
		}
		if total == 1 && workflows[0].WorkflowID != "server-wf-a" {
			t.Errorf("Expected server-wf-a, got %s", workflows[0].WorkflowID)
		}
	})

	t.Run("queryWorkflows tenant B", func(t *testing.T) {
		workflows, total, err := server.queryWorkflows(ctxB, WorkflowQueryParams{Page: 1, PageSize: 50})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 1 {
			t.Errorf("Expected 1 workflow for tenant B, got %d", total)
		}
		if total == 1 && workflows[0].WorkflowID != "server-wf-b" {
			t.Errorf("Expected server-wf-b, got %s", workflows[0].WorkflowID)
		}
	})

	t.Run("queryWorkflows no tenant", func(t *testing.T) {
		_, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{Page: 1, PageSize: 50})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 0 {
			t.Errorf("Expected 0 workflows for default-tenant fallback, got %d", total)
		}
	})
}

func TestServer_QueryWorkflowEvents_TenantIsolation(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)
	server := NewServer(indexerStore, "test-queue", nil, testSingleTenantWorkflowExecutor())

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	insertTestTenants(t, pool, tenantA, tenantB)

	ctxA := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	scriptA, err := mainStore.AddNewScript(ctxA, "sevt-a.star", "print('a')", "test")
	if err != nil {
		t.Fatalf("Failed to create script A: %v", err)
	}
	scriptB, err := mainStore.AddNewScript(ctxB, "sevt-b.star", "print('b')", "test")
	if err != nil {
		t.Fatalf("Failed to create script B: %v", err)
	}

	for _, info := range []struct {
		wfID     string
		scriptID *uuid.UUID
		name     string
	}{
		{"sevt-wf-a", &scriptA.ID, "sevt-a.star"},
		{"sevt-wf-b", &scriptB.ID, "sevt-b.star"},
	} {
		run := &store.WorkflowRun{
			WorkflowID:        info.wfID,
			RunID:             "run-1",
			ScriptID:          info.scriptID,
			ScriptName:        info.name,
			ScriptSHA256:      "sha256",
			WorkflowName:      stringPtr("main"),
			ExecutionMetadata: json.RawMessage(`{}`),
			StartedAt:         time.Now().Add(-time.Hour),
			Status:            "COMPLETED",
			CompletedAt:       timePtr(time.Now()),
			LastAnalyzedAt:    timePtr(time.Now()),
			IndexedByVersion:  indexer.IndexerVersion,
		}
		err = insertTestWorkflowRun(ctx, indexerStore, run)
		if err != nil {
			t.Fatalf("Failed to insert run %s: %v", info.wfID, err)
		}

		event := scriptworkflow.NewFunctionCallEvent("test_fn", nil, nil, "test.star:1")
		event.SetSequenceID(1)
		event.SetTiming(&scriptworkflow.TemporalTimingInfo{Timestamp: time.Now()})
		err = indexerStore.BulkInsertNewEvents(ctx, run.ID, analysisLogForEvents(t, []scriptworkflow.Event{event}))
		if err != nil {
			t.Fatalf("Failed to insert events for %s: %v", info.wfID, err)
		}
	}

	t.Run("queryWorkflowEvents tenant A sees own events", func(t *testing.T) {
		events, total, err := server.queryWorkflowEvents(ctxA, EventQueryParams{
			WorkflowID: "sevt-wf-a",
			RunID:      "run-1",
			Page:       1,
			PageSize:   100,
		})
		if err != nil {
			t.Fatalf("queryWorkflowEvents failed: %v", err)
		}
		if total != 1 {
			t.Errorf("Expected 1 event for tenant A, got %d", total)
		}
		if len(events) != 1 {
			t.Errorf("Expected 1 event row, got %d", len(events))
		}
	})

	t.Run("queryWorkflowEvents tenant A cannot see tenant B events", func(t *testing.T) {
		_, total, err := server.queryWorkflowEvents(ctxA, EventQueryParams{
			WorkflowID: "sevt-wf-b",
			RunID:      "run-1",
			Page:       1,
			PageSize:   100,
		})
		if err != nil {
			t.Fatalf("queryWorkflowEvents failed: %v", err)
		}
		if total != 0 {
			t.Errorf("Expected 0 events for cross-tenant, got %d", total)
		}
	})
}

func TestServer_QueryWorkflows_ScriptTagFilter(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	indexerStore := NewScriptStore(mainStore, pool)
	server := NewServer(indexerStore, "test-queue", nil, testSingleTenantWorkflowExecutor())

	tenantUUID := uuid.MustParse("cccccccc-cccc-cccc-cccc-cccccccccccc")
	insertTestTenants(t, pool, tenantUUID)
	ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantUUID}})

	taggedScript, err := mainStore.AddNewScript(ctx, "tag-maintenance.star", "print('maintenance')", "test")
	if err != nil {
		t.Fatalf("Failed to create tagged script: %v", err)
	}
	untaggedScript, err := mainStore.AddNewScript(ctx, "tag-other.star", "print('other')", "test")
	if err != nil {
		t.Fatalf("Failed to create untagged script: %v", err)
	}
	if err := mainStore.UpdateScriptTags(ctx, taggedScript.ID, []string{"maintenance", "gpu"}); err != nil {
		t.Fatalf("Failed to tag script: %v", err)
	}

	for _, info := range []struct {
		wfID      string
		scriptID  *uuid.UUID
		name      string
		createdBy *string
	}{
		{"tag-wf-maintenance", &taggedScript.ID, "tag-maintenance.star", stringPtr("dca_oncall@nvidia.com")},
		{"tag-wf-other", &untaggedScript.ID, "tag-other.star", nil},
	} {
		run := &store.WorkflowRun{
			WorkflowID:        info.wfID,
			RunID:             "run-1",
			ScriptID:          info.scriptID,
			ScriptName:        info.name,
			ScriptSHA256:      "sha256",
			WorkflowName:      stringPtr("main"),
			ExecutionMetadata: json.RawMessage(`{}`),
			StartedAt:         time.Now().Add(-time.Hour),
			Status:            "COMPLETED",
			CompletedAt:       timePtr(time.Now()),
			LastAnalyzedAt:    timePtr(time.Now()),
			IndexedByVersion:  indexer.IndexerVersion,
			CreatedBy:         info.createdBy,
		}
		if err := insertTestWorkflowRun(ctx, indexerStore, run); err != nil {
			t.Fatalf("Failed to insert run %s: %v", info.wfID, err)
		}
	}

	t.Run("single tag returns matching runs", func(t *testing.T) {
		workflows, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			ScriptTags: []string{"maintenance"},
			Page:       1,
			PageSize:   50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 1 {
			t.Fatalf("Expected 1 workflow, got %d", total)
		}
		if workflows[0].WorkflowID != "tag-wf-maintenance" {
			t.Errorf("Expected tag-wf-maintenance, got %s", workflows[0].WorkflowID)
		}
	})

	t.Run("multiple tags AND match returns runs with all tags", func(t *testing.T) {
		workflows, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			ScriptTags: []string{"maintenance", "gpu"},
			Page:       1,
			PageSize:   50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 1 {
			t.Fatalf("Expected 1 workflow, got %d", total)
		}
		if workflows[0].WorkflowID != "tag-wf-maintenance" {
			t.Errorf("Expected tag-wf-maintenance, got %s", workflows[0].WorkflowID)
		}
	})

	t.Run("multiple tags AND match excludes runs missing any tag", func(t *testing.T) {
		_, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			ScriptTags: []string{"maintenance", "nonexistent"},
			Page:       1,
			PageSize:   50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 0 {
			t.Errorf("Expected 0 workflows, got %d", total)
		}
	})

	t.Run("no results for unknown tag", func(t *testing.T) {
		_, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			ScriptTags: []string{"nonexistent-tag"},
			Page:       1,
			PageSize:   50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 0 {
			t.Errorf("Expected 0 workflows, got %d", total)
		}
	})

	t.Run("no tag filter returns all runs", func(t *testing.T) {
		_, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			Page:     1,
			PageSize: 50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 2 {
			t.Errorf("Expected 2 workflows, got %d", total)
		}
	})

	t.Run("created_by exact match returns matching run", func(t *testing.T) {
		workflows, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			CreatedBy: "dca_oncall@nvidia.com",
			Page:      1,
			PageSize:  50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 1 {
			t.Fatalf("Expected 1 workflow, got %d", total)
		}
		if workflows[0].WorkflowID != "tag-wf-maintenance" {
			t.Errorf("Expected tag-wf-maintenance, got %s", workflows[0].WorkflowID)
		}
	})

	t.Run("created_by with no match returns empty", func(t *testing.T) {
		_, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			CreatedBy: "nobody@nvidia.com",
			Page:      1,
			PageSize:  50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 0 {
			t.Errorf("Expected 0 workflows, got %d", total)
		}
	})

	t.Run("created_by combined with tag filter", func(t *testing.T) {
		workflows, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			CreatedBy:  "dca_oncall@nvidia.com",
			ScriptTags: []string{"maintenance"},
			Page:       1,
			PageSize:   50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 1 {
			t.Fatalf("Expected 1 workflow, got %d", total)
		}
		if workflows[0].WorkflowID != "tag-wf-maintenance" {
			t.Errorf("Expected tag-wf-maintenance, got %s", workflows[0].WorkflowID)
		}
	})

	t.Run("created_by with non-matching tag returns empty", func(t *testing.T) {
		_, total, err := server.queryWorkflows(ctx, WorkflowQueryParams{
			CreatedBy:  "dca_oncall@nvidia.com",
			ScriptTags: []string{"nonexistent"},
			Page:       1,
			PageSize:   50,
		})
		if err != nil {
			t.Fatalf("queryWorkflows failed: %v", err)
		}
		if total != 0 {
			t.Errorf("Expected 0 workflows, got %d", total)
		}
	})
}

func TestRegisteredBulkReindexRoutesRespectTenant(t *testing.T) {
	server := NewServer(nil, "queue", authz.NewAllowAllAuthorizer(), workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))
	for _, operation := range []string{"query", "start"} {
		for _, selected := range []struct {
			name, id string
			uuid     uuid.UUID
			want     int
		}{
			{"other", "tenant-b", uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"), http.StatusNotFound},
			{"owner", "tenant-a", uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), http.StatusOK},
		} {
			t.Run(operation+"/"+selected.name, func(t *testing.T) {
				fake := &mockBulkReindexClient{}
				ctx := temporalutil.WithClient(t.Context(), fake)
				ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected.uuid}, TenantID: selected.id})
				method, path, body := http.MethodGet, "/api/v1/indexer/bulk_reindex/run-a", ""
				if operation == "start" {
					method, path, body = http.MethodPost, "/api/v1/indexer/bulk_reindex", `{"workflows":[{"workflow_id":"run-a"}]}`
				}
				req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != selected.want {
					t.Fatalf("status = %d, want %d: %s", rec.Code, selected.want, rec.Body.String())
				}
				if selected.name == "other" && (fake.queryCalls != 0 || fake.executeCalls != 0) {
					t.Fatalf("cross-tenant operations query=%d execute=%d", fake.queryCalls, fake.executeCalls)
				}
				if selected.name == "owner" && ((operation == "query" && fake.queryCalls != 1) || (operation == "start" && fake.executeCalls != 1)) {
					t.Fatalf("owner operations query=%d execute=%d", fake.queryCalls, fake.executeCalls)
				}
			})
		}
	}
}

func TestServer_StartBulkReindexWorkflow_TenantScope(t *testing.T) {
	server := NewServer(nil, "test-queue", nil, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	body := `{"workflows":[{"workflow_id":"wf-1","run_id":"run-1"}]}`

	t.Run("selected tenant is injected into workflow context", func(t *testing.T) {
		tenantUUID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		mockCli := &mockBulkReindexClient{}

		req := httptest.NewRequest(http.MethodPost, "/api/v1/indexer/bulk_reindex", strings.NewReader(body))
		req = req.WithContext(temporalutil.WithClient(req.Context(), mockCli))
		req = req.WithContext(tenant.NewContext(req.Context(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantID:        "tenant-a",
		}))
		w := httptest.NewRecorder()

		server.startBulkReindexWorkflow(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("StatusCode = %d, want 200, body=%s", w.Code, w.Body.String())
		}
		if mockCli.executeCalls != 1 {
			t.Fatalf("ExecuteWorkflow calls = %d, want 1", mockCli.executeCalls)
		}
		if mockCli.executedTenant != tenantUUID.String() {
			t.Fatalf("executed tenant = %q, want %q", mockCli.executedTenant, tenantUUID.String())
		}
		if mockCli.executedWfName != indexer.BulkReindexWorkflowName {
			t.Fatalf("workflow = %v, want %q", mockCli.executedWfName, indexer.BulkReindexWorkflowName)
		}
		if len(mockCli.executedArgs.Workflows) != 1 {
			t.Fatalf("workflow args = %+v, want 1 item", mockCli.executedArgs.Workflows)
		}
	})

	t.Run("missing tenant returns bad request", func(t *testing.T) {
		mockCli := &mockBulkReindexClient{}

		req := httptest.NewRequest(http.MethodPost, "/api/v1/indexer/bulk_reindex", strings.NewReader(body))
		req = req.WithContext(temporalutil.WithClient(req.Context(), mockCli))
		w := httptest.NewRecorder()

		server.startBulkReindexWorkflow(w, req)

		if w.Code != http.StatusBadRequest {
			t.Fatalf("StatusCode = %d, want 400, body=%s", w.Code, w.Body.String())
		}
		if mockCli.executeCalls != 0 {
			t.Fatalf("ExecuteWorkflow calls = %d, want 0", mockCli.executeCalls)
		}
		if !strings.Contains(w.Body.String(), "exactly one selected tenant") {
			t.Fatalf("expected missing-tenant error, got %q", w.Body.String())
		}
	})

	t.Run("multiple tenants returns bad request", func(t *testing.T) {
		mockCli := &mockBulkReindexClient{}
		tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

		req := httptest.NewRequest(http.MethodPost, "/api/v1/indexer/bulk_reindex", strings.NewReader(body))
		req = req.WithContext(temporalutil.WithClient(req.Context(), mockCli))
		req = req.WithContext(tenant.NewContext(req.Context(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantA, tenantB},
		}))
		w := httptest.NewRecorder()

		server.startBulkReindexWorkflow(w, req)

		if w.Code != http.StatusBadRequest {
			t.Fatalf("StatusCode = %d, want 400, body=%s", w.Code, w.Body.String())
		}
		if mockCli.executeCalls != 0 {
			t.Fatalf("ExecuteWorkflow calls = %d, want 0", mockCli.executeCalls)
		}
		if !strings.Contains(w.Body.String(), "exactly one selected tenant") {
			t.Fatalf("expected multi-tenant error, got %q", w.Body.String())
		}
	})
}

func TestServer_BulkSkipIndexing(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	mainStore, _, err := pgxstore.NewPGXStore(ctx, pool.Config().ConnString(), nil, slog.Default())
	if err != nil {
		t.Fatalf("Failed to create main store: %v", err)
	}
	scriptStore := NewScriptStore(mainStore, pool)
	server := NewServer(scriptStore, "test-queue", nil, testSingleTenantWorkflowExecutor())

	const workflowID = "wf-skip-test"
	const runID = "run-skip-test"

	if _, err := mainStore.InsertWorkflowRun(
		ctx,
		workflowID,
		runID,
		"skip_test.star",
		json.RawMessage(`{}`),
		time.Now().Add(-time.Minute),
		nil,
		false,
	); err != nil {
		t.Fatalf("InsertWorkflowRun failed: %v", err)
	}

	body := fmt.Sprintf(`{"workflows":[{"workflow_id":"%s","run_id":"%s"}]}`, workflowID, runID)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/indexer/bulk_skip_indexing", strings.NewReader(body))
	w := httptest.NewRecorder()

	server.bulkSkipIndexing(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("StatusCode = %d, want %d, body=%s", w.Code, http.StatusOK, w.Body.String())
	}

	var skipIndexing bool
	if err := pool.QueryRow(ctx, `
		SELECT skip_indexing
		FROM script_workflow_runs
		WHERE workflow_id = $1 AND run_id = $2`,
		workflowID, runID,
	).Scan(&skipIndexing); err != nil {
		t.Fatalf("Failed to query skip_indexing: %v", err)
	}

	if !skipIndexing {
		t.Fatalf("skip_indexing = false, want true")
	}
}

func TestWorkflowRunActionLinksIncludeTenant(t *testing.T) {
	for _, tenantID := range []string{"fleet-demo", "other&ops", ""} {
		t.Run(tenantID, func(t *testing.T) {
			actions := append(createWorkflowRunsInlineActions("https://temporal.example/", tenantID), createWorkflowRunsContextMenuActions(tenantID)...)
			for _, runID := range []string{"run-id", ""} {
				row := map[string]any{"workflow_id": "workflow/id", "run_id": runID}
				for _, action := range actions {
					href := action.Href(row)
					if action.DisableReason(row) != "" {
						if href != "" {
							t.Errorf("disabled %s link = %q, want empty", action.Label, href)
						}
						continue
					}
					link, err := url.Parse(href)
					if err != nil {
						t.Fatalf("parse %s link: %v", action.Label, err)
					}
					if link.Host != "" {
						if link.Query().Has("tenant") {
							t.Errorf("external %s link includes tenant: %s", action.Label, link)
						}
						continue
					}
					if got := link.Query().Get("tenant"); got != tenantID {
						t.Errorf("%s tenant = %q, want %q", action.Label, got, tenantID)
					}
					if got := link.Query().Get("workflow_id"); got != "workflow/id" {
						t.Errorf("%s workflow_id = %q", action.Label, got)
					}
					if got := link.Query().Get("run_id"); got != runID {
						t.Errorf("%s run_id = %q, want %q", action.Label, got, runID)
					}
					if got := action.Href(map[string]any{}); got != "" {
						t.Errorf("%s missing workflow link = %q, want empty", action.Label, got)
					}
				}
			}
		})
	}
}
