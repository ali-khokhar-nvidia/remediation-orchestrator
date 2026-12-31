// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package results

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results/parser"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// testResultOption is a function that modifies a ParsedResult for testing
type testResultOption func(*parser.ParsedResult)

var customTimestamp = time.Date(2026, 3, 3, 12, 0, 0, 0, time.UTC)

// newTestParsedResult creates a ParsedResult for testing with sensible defaults
func newTestParsedResult(runID string, opts ...testResultOption) *parser.ParsedResult {
	result := &parser.ParsedResult{
		Summary: &parser.ParsedSummary{
			RunID:         runID,
			TestTimestamp: customTimestamp,
			SchemaVersion: "1.0.1",
			TestType:      TestTypeSNST,
			ResultPath:    "s3://bucket/test/results.json",
			OverallPassed: true,
			TotalTests:    1,
			PassedTests:   1,
			FailedTests:   0,
			SkippedTests:  0,
		},
		Results: []*parser.ParsedTest{
			{
				TestName: "test1",
				Status:   StatusPassed,
				Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
			},
		},
	}

	for _, opt := range opts {
		opt(result)
	}

	return result
}

// withOverallPassed sets the overall_passed status
func withOverallPassed(passed bool) testResultOption {
	return func(r *parser.ParsedResult) {
		r.Summary.OverallPassed = passed
	}
}

// withTestResults sets the test results
func withTestResults(results []*parser.ParsedTest) testResultOption {
	return func(r *parser.ParsedResult) {
		r.Results = results
		// Update summary counts
		r.Summary.TotalTests = len(results)
		r.Summary.PassedTests = 0
		r.Summary.FailedTests = 0
		r.Summary.SkippedTests = 0
		for _, result := range results {
			switch result.Status {
			case StatusPassed:
				r.Summary.PassedTests++
			case StatusFailed:
				r.Summary.FailedTests++
			case StatusSkipped:
				r.Summary.SkippedTests++
			}
		}
	}
}

// withResultPath sets the result path
func withResultPath(path string) testResultOption {
	return func(r *parser.ParsedResult) {
		r.Summary.ResultPath = path
	}
}

// withExtensions sets the summary extensions passthrough
func withExtensions(extensions json.RawMessage) testResultOption {
	return func(r *parser.ParsedResult) {
		r.Summary.Extensions = extensions
	}
}

// verifySummaryFields verifies key summary statistics
func verifySummaryFields(t *testing.T, summary *ScreentestRunSummary, expectedTotal, expectedPassed, expectedFailed int) {
	t.Helper()
	if summary.TotalTests != expectedTotal {
		t.Errorf("TotalTests = %d, want %d", summary.TotalTests, expectedTotal)
	}
	if summary.PassedTests != expectedPassed {
		t.Errorf("PassedTests = %d, want %d", summary.PassedTests, expectedPassed)
	}
	if summary.FailedTests != expectedFailed {
		t.Errorf("FailedTests = %d, want %d", summary.FailedTests, expectedFailed)
	}
}

// historyEvent represents a screentest_history record for testing
type historyEvent struct {
	OrchestrationID int64
	EntityType      string // "orchestration", "phase", "group"
	EventType       string // "RUNNING", "PASSED", "FAILED", "SKIPPED"
	WorkflowID      string
	RunID           string
	TestKind        string
	PhaseNumber     *int
	GroupID         *string
	Hostname        *string
}

// insertHistoryEvent inserts a single history event (helper for tests)
func insertHistoryEvent(t *testing.T, pool *pgxpool.Pool, event historyEvent) {
	t.Helper()

	if event.TestKind == "" {
		event.TestKind = "test"
	}

	ctx := context.Background()
	_, err := pool.Exec(ctx, `
		INSERT INTO screentest_history
		(tenant_uuid, orchestration_id, entity_type, test_kind, event_type,
		 workflow_id, run_id, phase_number, group_id, hostname)
		VALUES (@tenant_uuid, @orch_id, @entity_type, @test_kind, @event_type,
		        @workflow_id, @run_id, @phase_number, @group_id, @hostname)`,
		pgx.NamedArgs{
			"tenant_uuid":  tenant.DefaultTenantUUID,
			"orch_id":      event.OrchestrationID,
			"entity_type":  event.EntityType,
			"test_kind":    event.TestKind,
			"event_type":   event.EventType,
			"workflow_id":  event.WorkflowID,
			"run_id":       event.RunID,
			"phase_number": event.PhaseNumber,
			"group_id":     event.GroupID,
			"hostname":     event.Hostname,
		})
	if err != nil {
		t.Fatalf("Failed to insert %s %s event: %v", event.EntityType, event.EventType, err)
	}
}

// insertHistoryEventSequence inserts multiple events (common pattern: RUNNING → PASSED)
func insertHistoryEventSequence(t *testing.T, pool *pgxpool.Pool, events ...historyEvent) {
	t.Helper()
	for _, event := range events {
		insertHistoryEvent(t, pool, event)
	}
}

// setupTestTags creates tags and associates them with a run.
// Returns map of tag value -> tag ID.
func setupTestTags(t *testing.T, pool *pgxpool.Pool, runID string, tagValues ...string) map[string]int64 {
	t.Helper()

	if len(tagValues) == 0 {
		return nil
	}

	ctx := context.Background()
	tagIDs := make(map[string]int64)

	// Insert tags (idempotent)
	for _, value := range tagValues {
		_, err := pool.Exec(ctx, `
			INSERT INTO screentest_tags (tenant_uuid, value) VALUES ($1, $2)
			ON CONFLICT (tenant_uuid, value) DO NOTHING`, tenant.DefaultTenantUUID, value)
		if err != nil {
			t.Fatalf("Failed to insert tag %q: %v", value, err)
		}
	}

	// Query tag IDs
	rows, err := pool.Query(ctx, `
		SELECT value, id FROM screentest_tags
		WHERE value = ANY($1)`, tagValues)
	if err != nil {
		t.Fatalf("Failed to query tag IDs: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var value string
		var id int64
		if err := rows.Scan(&value, &id); err != nil {
			t.Fatalf("Failed to scan tag: %v", err)
		}
		tagIDs[value] = id
	}

	// Associate tags with run
	for _, id := range tagIDs {
		_, err := pool.Exec(ctx, `
			INSERT INTO screentest_run_tag (tenant_uuid, run_id, tag_id)
			VALUES ($1, $2, $3)`, tenant.DefaultTenantUUID, runID, id)
		if err != nil {
			t.Fatalf("Failed to associate tag with run: %v", err)
		}
	}

	return tagIDs
}

// orchestrationSetup contains the IDs and metadata for a test orchestration
type orchestrationSetup struct {
	ParentWorkflowID string
	ParentRunID      string
	ChildRunIDs      []string
	OrchestrationID  int64
	TagIDs           map[string]int64
}

// orchestrationOption configures the setup
type orchestrationOption func(*orchestrationConfig)

type orchestrationConfig struct {
	numChildren         int
	tags                []string
	includePassedEvents bool
	baseTimestamp       time.Time
}

// setupTestOrchestration creates a complete orchestration with parent run,
// orchestration events, and child workflows with summaries.
func setupTestOrchestration(t *testing.T, pool *pgxpool.Pool, store *Store, workflowID string, opts ...orchestrationOption) *orchestrationSetup {
	t.Helper()

	cfg := orchestrationConfig{
		numChildren:         1,
		tags:                nil,
		includePassedEvents: true,
		baseTimestamp:       time.Now(),
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	orchestrationID := time.Now().UnixNano()
	parentRunID := workflowID + "-parent-run"

	ctx := context.Background()

	// Insert parent run in screentest_runs
	_, err := pool.Exec(ctx, `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
		VALUES (@tenant_uuid, @workflow_id, @run_id, 'test.star', 'test_workflow', '{}'::jsonb, 1)`,
		pgx.NamedArgs{
			"tenant_uuid": tenant.DefaultTenantUUID,
			"workflow_id": workflowID,
			"run_id":      parentRunID,
		})
	if err != nil {
		t.Fatalf("Failed to insert parent run: %v", err)
	}

	// Create and associate tags if specified
	var tagIDs map[string]int64
	if len(cfg.tags) > 0 {
		tagIDs = setupTestTags(t, pool, parentRunID, cfg.tags...)
	}

	// Insert orchestration-level events (RUNNING + optionally PASSED)
	insertHistoryEvent(t, pool, historyEvent{
		OrchestrationID: orchestrationID,
		EntityType:      "orchestration",
		EventType:       "RUNNING",
		WorkflowID:      workflowID,
		RunID:           parentRunID,
	})

	if cfg.includePassedEvents {
		insertHistoryEvent(t, pool, historyEvent{
			OrchestrationID: orchestrationID,
			EntityType:      "orchestration",
			EventType:       "PASSED",
			WorkflowID:      workflowID,
			RunID:           parentRunID,
		})
	}

	// Create child workflows and summaries
	childRunIDs := make([]string, cfg.numChildren)
	for i := 0; i < cfg.numChildren; i++ {
		childRunID := fmt.Sprintf("%s-child-%d", workflowID, i+1)
		childRunIDs[i] = childRunID

		// Insert group-level history events (RUNNING + optionally PASSED)
		insertHistoryEvent(t, pool, historyEvent{
			OrchestrationID: orchestrationID,
			EntityType:      "group",
			EventType:       "RUNNING",
			WorkflowID:      fmt.Sprintf("child-workflow-%d", i+1),
			RunID:           childRunID,
			PhaseNumber:     ptr(1),
			GroupID:         ptr(fmt.Sprintf("group-%d", i+1)),
		})

		if cfg.includePassedEvents {
			insertHistoryEvent(t, pool, historyEvent{
				OrchestrationID: orchestrationID,
				EntityType:      "group",
				EventType:       "PASSED",
				WorkflowID:      fmt.Sprintf("child-workflow-%d", i+1),
				RunID:           childRunID,
				PhaseNumber:     ptr(1),
				GroupID:         ptr(fmt.Sprintf("group-%d", i+1)),
			})
		}

		// Create summary for child run
		parsedResult := newTestParsedResult(childRunID,
			withResultPath(fmt.Sprintf("s3://bucket/child-%d/results.json", i+1)),
		)
		parsedResult.Summary.TestTimestamp = cfg.baseTimestamp.Add(time.Duration(i) * time.Second)

		_, err = store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("Failed to store child result: %v", err)
		}
	}

	return &orchestrationSetup{
		ParentWorkflowID: workflowID,
		ParentRunID:      parentRunID,
		ChildRunIDs:      childRunIDs,
		OrchestrationID:  orchestrationID,
		TagIDs:           tagIDs,
	}
}

// withChildren sets the number of child workflows to create
func withChildren(n int) orchestrationOption {
	return func(cfg *orchestrationConfig) { cfg.numChildren = n }
}

// withTags associates tags with the parent run
func withTags(tags ...string) orchestrationOption {
	return func(cfg *orchestrationConfig) { cfg.tags = tags }
}

// withOnlyRunningEvents creates only RUNNING events (no PASSED events)
func withOnlyRunningEvents() orchestrationOption {
	return func(cfg *orchestrationConfig) { cfg.includePassedEvents = false }
}

// withTimestamp sets the base timestamp for test results
func withTimestamp(t time.Time) orchestrationOption {
	return func(cfg *orchestrationConfig) { cfg.baseTimestamp = t }
}

func ptr[T any](v T) *T { return &v }

func TestStore_StoreResult(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	// Create test data using parser types
	parsedResult := newTestParsedResult("test-run-001",
		withOverallPassed(false),
		withResultPath("s3://bucket/test-run-001/combined_results.json"),
		withTestResults([]*parser.ParsedTest{
			{
				TestName:      "artifacts/.../healthcheck/results.json",
				Status:        StatusPassed,
				RetryCount:    0,
				RetryEligible: false,
				Nodes: []parser.ParsedNode{
					{Hostname: "node-001"},
				},
				Failures: []parser.ParsedFailure{}, // Passed test has no failures
			},
			{
				TestName:      "artifacts/.../nccl/results.json",
				Status:        StatusFailed,
				RetryCount:    0,
				RetryEligible: false,
				Nodes: []parser.ParsedNode{
					{Hostname: "node-001"},
				},
				Failures: []parser.ParsedFailure{
					{
						TestName:     "nccl",
						TestStep:     nil,
						ErrorMessage: "NCCL bandwidth below threshold",
					},
				},
			},
		}),
	)

	// Store the result
	summaryID, err := store.StoreResult(ctx, parsedResult)
	if err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}

	if summaryID == 0 {
		t.Error("Expected non-zero summary ID")
	}

	// Verify summary was stored by querying directly with the returned ID
	var summary ScreentestRunSummary
	err = pool.QueryRow(ctx, `
		SELECT id, run_id, total_tests, passed_tests, failed_tests
		FROM screentest_run_summaries WHERE id = $1`, summaryID).Scan(
		&summary.ID, &summary.RunID, &summary.TotalTests, &summary.PassedTests, &summary.FailedTests)
	if err != nil {
		t.Fatalf("Failed to query stored summary: %v", err)
	}
	if summary.RunID != "test-run-001" {
		t.Errorf("RunID = %q, want %q", summary.RunID, "test-run-001")
	}

	verifySummaryFields(t, &summary, 2, 1, 1)

	// Verify results were stored
	results, err := store.GetResultsBySummaryID(ctx, summaryID)
	if err != nil {
		t.Fatalf("GetResultsBySummaryID() failed: %v", err)
	}

	if len(results) != 2 {
		t.Fatalf("Expected 2 results, got %d", len(results))
	}

	// Verify failed test exists
	var failedResult *ScreentestRunResult
	for _, r := range results {
		if r.Status == StatusFailed {
			failedResult = r
			break
		}
	}

	if failedResult == nil {
		t.Fatal("Failed test not found")
	}

	// Verify failure was stored using GetFailuresBySummaryID
	failures, err := store.GetFailuresBySummaryID(ctx, summaryID)
	if err != nil {
		t.Fatalf("GetFailuresBySummaryID() failed: %v", err)
	}

	if len(failures) != 1 {
		t.Fatalf("Expected 1 failure, got %d", len(failures))
	}

	if failures[0].ErrorMessage != "NCCL bandwidth below threshold" {
		t.Errorf("ErrorMessage = %q, want %q", failures[0].ErrorMessage, "NCCL bandwidth below threshold")
	}
}

func TestStore_StoreResult_Idempotency(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	// Create test data using parser types
	parsedResult := newTestParsedResult("idempotent-test")

	// Store twice (should be idempotent)
	id1, err := store.StoreResult(ctx, parsedResult)
	if err != nil {
		t.Fatalf("First StoreResult() failed: %v", err)
	}

	id2, err := store.StoreResult(ctx, parsedResult)
	if err != nil {
		t.Fatalf("Second StoreResult() failed: %v", err)
	}

	// Should return same summary ID
	if id1 != id2 {
		t.Errorf("Idempotency broken: first=%d, second=%d", id1, id2)
	}

	// Verify only one summary exists
	rows, err := pool.Query(ctx, `SELECT COUNT(*) FROM screentest_run_summaries WHERE run_id = $1`, "idempotent-test")
	if err != nil {
		t.Fatalf("Failed to count summaries: %v", err)
	}
	defer rows.Close()

	var count int
	if rows.Next() {
		if err := rows.Scan(&count); err != nil {
			t.Fatalf("Failed to scan count: %v", err)
		}
	}

	if count != 1 {
		t.Errorf("Expected 1 summary, got %d", count)
	}
}

func TestStore_StoreResult_PersistsArtifactLinks(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parsed := newTestParsedResult("run-link-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName:    "T1",
				Status:      StatusPassed,
				Nodes:       []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs: []string{"a-1", "a-2"},
			},
		}),
	)
	parsed.Artifacts = []*parser.ParsedArtifact{
		{ArtifactID: "a-1", Name: "log1", Location: "/tmp/log1"},
		{ArtifactID: "a-2", Name: "log2", Location: "/tmp/log2"},
	}

	summaryID, err := store.StoreResult(ctx, parsed)
	if err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}

	results, err := store.GetResultsBySummaryID(ctx, summaryID)
	if err != nil {
		t.Fatalf("GetResultsBySummaryID() failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("results = %d, want 1", len(results))
	}
	rid := results[0].ID

	got, err := store.GetArtifactsForResults(ctx, []int64{rid})
	if err != nil {
		t.Fatalf("GetArtifactsForResults() failed: %v", err)
	}
	if len(got[rid]) != 2 {
		t.Fatalf("artifacts for result %d = %d, want 2", rid, len(got[rid]))
	}
	names := []string{got[rid][0].Name, got[rid][1].Name}
	gotIDs := []string{got[rid][0].ArtifactID, got[rid][1].ArtifactID}
	for i := range names {
		for j := i + 1; j < len(names); j++ {
			if names[i] > names[j] {
				names[i], names[j] = names[j], names[i]
				gotIDs[i], gotIDs[j] = gotIDs[j], gotIDs[i]
			}
		}
	}
	if !reflect.DeepEqual(names, []string{"log1", "log2"}) {
		t.Errorf("artifact names = %v, want [log1 log2]", names)
	}
	if !reflect.DeepEqual(gotIDs, []string{"a-1", "a-2"}) {
		t.Errorf("artifact UUIDs = %v, want [a-1 a-2]", gotIDs)
	}
}

func TestStore_ServingLookups_TenantScoped(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	const runID = "run-tenant-scope-1"
	parsed := newTestParsedResult(runID,
		withResultPath("s3://bucket/tenant-scope/results.json"),
		withTestResults([]*parser.ParsedTest{
			{
				TestName:     "T1",
				Status:       StatusPassed,
				ArtifactPath: "artifacts/logs-t1/results.json",
				Nodes:        []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs:  []string{"a-1"},
			},
		}),
	)
	parsed.Artifacts = []*parser.ParsedArtifact{
		{ArtifactID: "a-1", Name: "log1", Location: "s3://bucket/a1"},
	}
	summaryID, err := store.StoreResult(ctx, parsed)
	if err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}

	rows, err := store.GetResultsBySummaryID(ctx, summaryID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("GetResultsBySummaryID() = %d rows, err %v", len(rows), err)
	}
	resultID := rows[0].ID
	arts, err := store.GetArtifactsForResults(ctx, []int64{resultID})
	if err != nil || len(arts[resultID]) != 1 {
		t.Fatalf("GetArtifactsForResults() = %d, err %v", len(arts[resultID]), err)
	}
	artifactPK := arts[resultID][0].ID

	// Same tenant (bare context resolves to the default tenant, which matches
	// the default-backfilled tenant_uuid on the stored rows): every serving
	// lookup succeeds.
	if p, err := store.GetArtifactPathByResultID(ctx, resultID); err != nil || p == "" {
		t.Errorf("same-tenant GetArtifactPathByResultID: path=%q err=%v", p, err)
	}
	if got, err := store.GetSummaryByID(ctx, summaryID); err != nil || got.ID != summaryID || got.ResultPath == "" {
		t.Errorf("same-tenant GetSummaryByID: summary=%+v err=%v", got, err)
	}
	if _, err := store.GetArtifactByID(ctx, artifactPK); err != nil {
		t.Errorf("same-tenant GetArtifactByID: err=%v", err)
	}
	if m, err := store.GetArtifactsForSummaries(ctx, []int64{summaryID}); err != nil || len(m[summaryID]) != 1 {
		t.Errorf("same-tenant GetArtifactsForSummaries: %d artifacts, err %v", len(m[summaryID]), err)
	}

	// A different tenant must not be able to reach any of it.
	otherTenant := tenant.NewContext(ctx, &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{uuid.MustParse("00000000-0000-0000-0000-0000000000ff")},
	})
	if _, err := store.GetArtifactPathByResultID(otherTenant, resultID); !errors.Is(err, ErrResultNotFound) {
		t.Errorf("cross-tenant GetArtifactPathByResultID: want ErrResultNotFound, got %v", err)
	}
	if _, err := store.GetSummaryByID(otherTenant, summaryID); !errors.Is(err, ErrSummaryNotFound) {
		t.Errorf("cross-tenant GetSummaryByID: want ErrSummaryNotFound, got %v", err)
	}
	if _, err := store.GetArtifactByID(otherTenant, artifactPK); !errors.Is(err, ErrArtifactNotFound) {
		t.Errorf("cross-tenant GetArtifactByID: want ErrArtifactNotFound, got %v", err)
	}
	if m, err := store.GetArtifactsForSummaries(otherTenant, []int64{summaryID}); err != nil || len(m[summaryID]) != 0 {
		t.Errorf("cross-tenant GetArtifactsForSummaries: want 0 artifacts, got %d (err %v)", len(m[summaryID]), err)
	}
	if m, err := store.GetArtifactsForResults(otherTenant, []int64{resultID}); err != nil || len(m[resultID]) != 0 {
		t.Errorf("cross-tenant GetArtifactsForResults: want 0 artifacts, got %d (err %v)", len(m[resultID]), err)
	}
}

func TestStore_CascadeDelete_ClearsArtifactLinks(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parsed := newTestParsedResult("run-cascade-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName:    "T1",
				Status:      StatusPassed,
				Nodes:       []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs: []string{"a-1"},
			},
		}),
	)
	parsed.Artifacts = []*parser.ParsedArtifact{
		{ArtifactID: "a-1", Name: "log", Location: "/tmp/log"},
	}

	summaryID, err := store.StoreResult(ctx, parsed)
	if err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}

	if _, err := pool.Exec(ctx, `DELETE FROM screentest_run_summaries WHERE id = $1`, summaryID); err != nil {
		t.Fatalf("delete summary: %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_run_artifacts WHERE summary_id = $1`, summaryID).Scan(&n); err != nil {
		t.Fatalf("count artifact rows: %v", err)
	}
	if n != 0 {
		t.Errorf("artifact rows after cascade = %d, want 0", n)
	}
}

func TestStore_StoreResult_DanglingArtifactID_Errors(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parsed := newTestParsedResult("run-bad-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName:    "T1",
				Status:      StatusPassed,
				Nodes:       []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs: []string{"missing"},
			},
		}),
	)
	parsed.Artifacts = nil

	_, err := store.StoreResult(ctx, parsed)
	if err == nil {
		t.Fatal("StoreResult() error = nil, want dangling-id error")
	}
	if !strings.Contains(err.Error(), "missing") {
		t.Errorf("StoreResult() error = %v, want error mentioning 'missing'", err)
	}
}

func TestStore_StoreResult_TooManyArtifacts_Errors(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	artifacts := make([]*parser.ParsedArtifact, MaxArtifactsPerRun+1)
	for i := range artifacts {
		id := fmt.Sprintf("a-%d", i)
		artifacts[i] = &parser.ParsedArtifact{ArtifactID: id, Name: id, Location: "/tmp/" + id}
	}

	parsed := newTestParsedResult("run-too-many-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName: "T1",
				Status:   StatusPassed,
				Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
			},
		}),
	)
	parsed.Artifacts = artifacts

	_, err := store.StoreResult(ctx, parsed)
	if err == nil {
		t.Fatal("StoreResult() error = nil, want over-limit error")
	}
	if !strings.Contains(err.Error(), "per-run limit") {
		t.Errorf("StoreResult() error = %v, want error mentioning 'per-run limit'", err)
	}
}

func TestStore_StoreResult_BeginTransaction_Errors(t *testing.T) {
	closedConnectionPool := dbtest.NewMaestroTestDB(t)
	closedConnectionPool.Close()
	resultStore := NewStore(closedConnectionPool, nil)

	returnedSummaryID, beginTransactionError := resultStore.StoreResult(t.Context(), newTestParsedResult("begin-fails"))
	if returnedSummaryID != 0 {
		t.Errorf("summary ID = %d, want 0", returnedSummaryID)
	}
	const expectedClosedPoolBeginError = "failed to begin transaction: closed pool"
	if beginTransactionError == nil {
		t.Fatalf("StoreResult() error = nil, want %q", expectedClosedPoolBeginError)
	}
	if beginTransactionError.Error() != expectedClosedPoolBeginError {
		t.Fatalf("StoreResult() error = %q, want %q", beginTransactionError.Error(), expectedClosedPoolBeginError)
	}
}

func TestStore_StoreResult_CommitTransaction_Errors(t *testing.T) {
	testContext := t.Context()
	connectionPool := dbtest.NewMaestroTestDB(t)
	resultStore := NewStore(connectionPool, nil)
	_, deferredForeignKeyError := connectionPool.Exec(testContext, `
		CREATE TABLE screentest_commit_rejection (
			run_id text PRIMARY KEY
		);
		ALTER TABLE screentest_run_summaries
		ADD CONSTRAINT reject_commit_fails_run
		FOREIGN KEY (run_id) REFERENCES screentest_commit_rejection (run_id)
		DEFERRABLE INITIALLY DEFERRED NOT VALID`)
	if deferredForeignKeyError != nil {
		t.Fatalf("defer a foreign key that rejects the stored run: %v", deferredForeignKeyError)
	}

	const rejectedRunID = "commit-fails"
	returnedSummaryID, commitTransactionError := resultStore.StoreResult(testContext, newTestParsedResult(rejectedRunID))
	if returnedSummaryID != 0 {
		t.Errorf("summary ID = %d, want 0", returnedSummaryID)
	}
	const expectedForeignKeyCommitError = `failed to commit transaction: ERROR: insert or update on table "screentest_run_summaries" violates foreign key constraint "reject_commit_fails_run" (SQLSTATE 23503)`
	if commitTransactionError == nil {
		t.Fatalf("StoreResult() error = nil, want %q", expectedForeignKeyCommitError)
	}
	if commitTransactionError.Error() != expectedForeignKeyCommitError {
		t.Fatalf("StoreResult() error = %q, want %q", commitTransactionError.Error(), expectedForeignKeyCommitError)
	}

	var storedSummaryCount int
	countSummariesError := connectionPool.QueryRow(testContext, `
		SELECT count(*) FROM screentest_run_summaries WHERE run_id = @run_id`,
		pgx.NamedArgs{"run_id": rejectedRunID},
	).Scan(&storedSummaryCount)
	if countSummariesError != nil {
		t.Fatalf("count kept summaries: %v", countSummariesError)
	}
	if storedSummaryCount != 0 {
		t.Errorf("kept summaries = %d, want 0", storedSummaryCount)
	}
}

func TestStore_StoreResult_ArtifactLinks_ReStoreReplacesLinks(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	first := newTestParsedResult("run-restore-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName:    "T1",
				Status:      StatusPassed,
				Nodes:       []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs: []string{"a-old"},
			},
		}),
	)
	first.Artifacts = []*parser.ParsedArtifact{
		{ArtifactID: "a-old", Name: "old", Location: "/tmp/old"},
	}
	summaryID, err := store.StoreResult(ctx, first)
	if err != nil {
		t.Fatalf("first StoreResult: %v", err)
	}

	// Re-store the same run with a fresh artifact set and per-test reference.
	second := newTestParsedResult("run-restore-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName:    "T1",
				Status:      StatusPassed,
				Nodes:       []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs: []string{"a-new"},
			},
		}),
	)
	second.Artifacts = []*parser.ParsedArtifact{
		{ArtifactID: "a-new", Name: "new", Location: "/tmp/new"},
	}
	if _, err = store.StoreResult(ctx, second); err != nil {
		t.Fatalf("second StoreResult: %v", err)
	}

	// No orphan rows: only the new artifact survives, the old one is gone.
	var count int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM screentest_run_artifacts WHERE summary_id = $1`, summaryID).Scan(&count); err != nil {
		t.Fatalf("count artifacts: %v", err)
	}
	if count != 1 {
		t.Errorf("artifact count after re-store = %d, want 1", count)
	}
	var artifactID string
	if err = pool.QueryRow(ctx, `SELECT artifact_id FROM screentest_run_artifacts WHERE summary_id = $1`, summaryID).Scan(&artifactID); err != nil {
		t.Fatalf("scan artifact_id: %v", err)
	}
	if artifactID != "a-new" {
		t.Errorf("surviving artifact_id = %q, want a-new", artifactID)
	}

	// The link points at the new result row.
	results, err := store.GetResultsBySummaryID(ctx, summaryID)
	if err != nil {
		t.Fatalf("GetResultsBySummaryID: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("results = %d, want 1", len(results))
	}
	got, err := store.GetArtifactsForResults(ctx, []int64{results[0].ID})
	if err != nil {
		t.Fatalf("GetArtifactsForResults: %v", err)
	}
	if len(got[results[0].ID]) != 1 || got[results[0].ID][0].Name != "new" {
		t.Errorf("linked artifacts = %+v, want one entry named 'new'", got[results[0].ID])
	}
}

func TestStore_StoreResult_ArtifactLinks_SharedAcrossTests_LinksFirstOnly(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parsed := newTestParsedResult("run-twoTests-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName:    "T1",
				Status:      StatusPassed,
				Nodes:       []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs: []string{"a-shared"},
			},
			{
				TestName:    "T2",
				Status:      StatusPassed,
				Nodes:       []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs: []string{"a-shared"},
			},
		}),
	)
	parsed.Summary.TotalTests = 2
	parsed.Summary.PassedTests = 2
	parsed.Artifacts = []*parser.ParsedArtifact{
		{ArtifactID: "a-shared", Name: "shared", Location: "/tmp/shared"},
	}

	summaryID, err := store.StoreResult(ctx, parsed)
	if err != nil {
		t.Fatalf("StoreResult: %v", err)
	}

	results, err := store.GetResultsBySummaryID(ctx, summaryID)
	if err != nil {
		t.Fatalf("GetResultsBySummaryID: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	var t1ID, t2ID int64
	for _, r := range results {
		switch r.TestName {
		case "T1":
			t1ID = r.ID
		case "T2":
			t2ID = r.ID
		}
	}

	got, err := store.GetArtifactsForResults(ctx, []int64{t1ID, t2ID})
	if err != nil {
		t.Fatalf("GetArtifactsForResults: %v", err)
	}
	if len(got[t1ID]) != 1 || got[t1ID][0].ArtifactID != "a-shared" {
		t.Errorf("T1 artifacts = %v, want one entry a-shared", got[t1ID])
	}
	if len(got[t2ID]) != 0 {
		t.Errorf("T2 artifacts = %v, want empty (first-wins on shared UUID)", got[t2ID])
	}

	var resID *int64
	if err := pool.QueryRow(ctx, `SELECT result_id FROM screentest_run_artifacts WHERE summary_id = $1`, summaryID).Scan(&resID); err != nil {
		t.Fatalf("scan result_id: %v", err)
	}
	if resID == nil || *resID != t1ID {
		t.Errorf("result_id = %v, want %d (T1)", resID, t1ID)
	}
}

func TestStore_StoreResult_RunLevelOnlyArtifact_NotReturnedForResults(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parsed := newTestParsedResult("run-runlevelonly-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName: "T1",
				Status:   StatusPassed,
				Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
				// No ArtifactIDs.
			},
		}),
	)
	parsed.Artifacts = []*parser.ParsedArtifact{
		{ArtifactID: "a-runlevel", Name: "runlevel", Location: "/tmp/rl"},
	}

	summaryID, err := store.StoreResult(ctx, parsed)
	if err != nil {
		t.Fatalf("StoreResult: %v", err)
	}

	// Run-level row exists with NULL result_id.
	var resID *int64
	if err = pool.QueryRow(ctx, `SELECT result_id FROM screentest_run_artifacts WHERE summary_id = $1`, summaryID).Scan(&resID); err != nil {
		t.Fatalf("scan result_id: %v", err)
	}
	if resID != nil {
		t.Errorf("result_id = %v, want NULL", *resID)
	}

	// GetArtifactsForSummaries still returns it; GetArtifactsForResults does not.
	results, err := store.GetResultsBySummaryID(ctx, summaryID)
	if err != nil {
		t.Fatalf("GetResultsBySummaryID: %v", err)
	}
	got, err := store.GetArtifactsForResults(ctx, []int64{results[0].ID})
	if err != nil {
		t.Fatalf("GetArtifactsForResults: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("GetArtifactsForResults = %v, want empty (artifact is run-level only)", got)
	}

	summaryArtifacts, err := store.GetArtifactsForSummaries(ctx, []int64{summaryID})
	if err != nil {
		t.Fatalf("GetArtifactsForSummaries: %v", err)
	}
	if len(summaryArtifacts[summaryID]) != 1 {
		t.Errorf("GetArtifactsForSummaries = %d, want 1 run-level artifact", len(summaryArtifacts[summaryID]))
	}
}

func TestStore_StoreResult_ArtifactLinks_SubtestLinkage(t *testing.T) {
	// The parser flattens subtests into individual ParsedTest entries each
	// with its own ArtifactIDs. Verify the SUBTEST's result row id ends up
	// as the artifact's result_id (not the parent's).
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parsed := newTestParsedResult("run-subtest-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName: "Parent",
				Status:   StatusPassed,
				Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
				// Parent has no ArtifactIDs.
			},
			{
				TestName:    "Parent/Child",
				Status:      StatusPassed,
				Nodes:       []parser.ParsedNode{{Hostname: "node-001"}},
				ArtifactIDs: []string{"a-sub"},
			},
		}),
	)
	parsed.Summary.TotalTests = 2
	parsed.Summary.PassedTests = 2
	parsed.Artifacts = []*parser.ParsedArtifact{
		{ArtifactID: "a-sub", Name: "sub", Location: "/tmp/sub"},
	}

	summaryID, err := store.StoreResult(ctx, parsed)
	if err != nil {
		t.Fatalf("StoreResult: %v", err)
	}

	results, err := store.GetResultsBySummaryID(ctx, summaryID)
	if err != nil {
		t.Fatalf("GetResultsBySummaryID: %v", err)
	}
	var parentID, childID int64
	for _, r := range results {
		switch r.TestName {
		case "Parent":
			parentID = r.ID
		case "Parent/Child":
			childID = r.ID
		}
	}
	if parentID == 0 || childID == 0 {
		t.Fatalf("missing result rows: parent=%d child=%d", parentID, childID)
	}

	got, err := store.GetArtifactsForResults(ctx, []int64{parentID, childID})
	if err != nil {
		t.Fatalf("GetArtifactsForResults: %v", err)
	}
	if len(got[parentID]) != 0 {
		t.Errorf("parent artifacts = %v, want empty", got[parentID])
	}
	if len(got[childID]) != 1 || got[childID][0].ArtifactID != "a-sub" {
		t.Errorf("child artifacts = %v, want one entry a-sub", got[childID])
	}
}

func TestStore_GetFailuresBySummaryID(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	truncate := func(t *testing.T) {
		t.Helper()
		if _, err := pool.Exec(t.Context(),
			`TRUNCATE screentest_test_failures, screentest_run_results, screentest_run_summaries, screentest_runs RESTART IDENTITY CASCADE`); err != nil {
			t.Fatalf("truncate: %v", err)
		}
	}

	t.Run("returns failures across multiple tests in the summary", func(t *testing.T) {
		truncate(t)
		step1 := "hw_drv_gpu_compute_apps"
		parsedResult := newTestParsedResult("all-failures-test",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "artifacts/.../healthcheck/results.json",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
					Failures: []parser.ParsedFailure{
						{TestName: "healthcheck", TestStep: &step1, ErrorMessage: "GPU in use"},
					},
				},
				{
					TestName: "artifacts/.../nccl/results.json",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
					Failures: []parser.ParsedFailure{
						{TestName: "nccl", TestStep: nil, ErrorMessage: "Bandwidth below threshold"},
					},
				},
			}),
		)

		summaryID, err := store.StoreResult(t.Context(), parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		failures, err := store.GetFailuresBySummaryID(t.Context(), summaryID)
		if err != nil {
			t.Fatalf("GetFailuresBySummaryID() failed: %v", err)
		}
		if len(failures) != 2 {
			t.Fatalf("Expected 2 failures across all tests, got %d", len(failures))
		}

		testNames := make(map[string]bool)
		for _, f := range failures {
			testNames[f.TestName] = true
		}
		if !testNames["healthcheck"] {
			t.Error("Expected failure from healthcheck test")
		}
		if !testNames["nccl"] {
			t.Error("Expected failure from nccl test")
		}
	})

	// An omitted error_message column historically wrote NULL,
	// and pgx.RowToAddrOfStructByName then panicked scanning NULL into the non-pointer
	// string field ParsedFailure.ErrorMessage. Migration 135 adds NOT NULL with an
	// empty-string default so the value scans cleanly.
	t.Run("scans cleanly when the error_message column was omitted on insert", func(t *testing.T) {
		truncate(t)
		// Empty Failures so this subtest fully owns the screentest_test_failures row
		// inserted manually below.
		parsedResult := newTestParsedResult("omitted-error-message",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "artifacts/.../healthcheck/results.json",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
					Failures: []parser.ParsedFailure{},
				},
			}),
		)
		summaryID, err := store.StoreResult(t.Context(), parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		var resultID int64
		err = pool.QueryRow(t.Context(),
			`SELECT id FROM screentest_run_results WHERE summary_id = @summary_id LIMIT 1`,
			pgx.NamedArgs{"summary_id": summaryID}).Scan(&resultID)
		if err != nil {
			t.Fatalf("find result id: %v", err)
		}

		_, err = pool.Exec(t.Context(),
			`INSERT INTO screentest_test_failures (tenant_uuid, result_id, test_name) VALUES (@tenant_uuid, @result_id, @test_name)`,
			pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "result_id": resultID, "test_name": "healthcheck"})
		if err != nil {
			t.Fatalf("insert failure with omitted error_message: %v", err)
		}

		failures, err := store.GetFailuresBySummaryID(t.Context(), summaryID)
		if err != nil {
			t.Fatalf("GetFailuresBySummaryID() failed: %v", err)
		}
		if len(failures) != 1 {
			t.Fatalf("expected 1 failure, got %d", len(failures))
		}
		if failures[0].ErrorMessage != "" {
			t.Errorf("ErrorMessage = %q, want %q", failures[0].ErrorMessage, "")
		}
	})
}

func TestStore_GetScreentestRunSummary(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	runIDToSummary := map[string]*parser.ParsedSummary{
		"test-run-001": {
			RunID:         "test-run-001",
			TestTimestamp: customTimestamp,
			SchemaVersion: "1.0.1",
			TestType:      TestTypeSNST,
			ResultPath:    "s3://bucket/test-run-001/combined_results1.json",
			OverallPassed: false,
			TotalTests:    1,
			PassedTests:   1,
			FailedTests:   0,
			SkippedTests:  0,
		},
		"test-run-002": {
			RunID:         "test-run-002",
			TestTimestamp: customTimestamp,
			SchemaVersion: "1.0.1",
			TestType:      TestTypeSNST,
			ResultPath:    "s3://bucket/test-run-002/combined_results2.json",
			OverallPassed: false,
			TotalTests:    1,
			PassedTests:   0,
			FailedTests:   1,
			SkippedTests:  0,
		},
	}

	// Create parsed results
	parsedResults := []*parser.ParsedResult{
		newTestParsedResult("test-run-001",
			withOverallPassed(false),
			withResultPath("s3://bucket/test-run-001/combined_results1.json"),
			withTestResults([]*parser.ParsedTest{
				{TestName: "test1", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
			}),
		),
		newTestParsedResult("test-run-002",
			withOverallPassed(false),
			withResultPath("s3://bucket/test-run-002/combined_results2.json"),
			withTestResults([]*parser.ParsedTest{
				{TestName: "test2", Status: StatusFailed, Nodes: []parser.ParsedNode{{Hostname: "node-002"}}},
			}),
		),
	}

	for _, parsedResult := range parsedResults {
		_, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}
	}

	for runID, summary := range runIDToSummary {
		getSummary, err := store.GetScreentestRunSummary(ctx, runID)
		if err != nil {
			t.Fatalf("GetScreentestRunSummary() failed: %v", err)
		}
		if getSummary.RunID != summary.RunID {
			t.Errorf("RunID = %q, want %q", getSummary.RunID, summary.RunID)
		}
		if getSummary.SchemaVersion != summary.SchemaVersion {
			t.Errorf("SchemaVersion = %q, want %q", getSummary.SchemaVersion, summary.SchemaVersion)
		}
		if !getSummary.TestTimestamp.Equal(summary.TestTimestamp) {
			t.Errorf("TestTimestamp = %v, want %v", getSummary.TestTimestamp, summary.TestTimestamp)
		}
		if getSummary.TestType != summary.TestType {
			t.Errorf("TestType = %q, want %q", getSummary.TestType, summary.TestType)
		}
		if getSummary.ResultPath != summary.ResultPath {
			t.Errorf("ResultPath = %q, want %q", getSummary.ResultPath, summary.ResultPath)
		}
		if getSummary.OverallPassed != summary.OverallPassed {
			t.Errorf("OverallPassed = %t, want %t", getSummary.OverallPassed, summary.OverallPassed)
		}
		if getSummary.TotalTests != summary.TotalTests {
			t.Errorf("TotalTests = %d, want %d", getSummary.TotalTests, summary.TotalTests)
		}
		if getSummary.PassedTests != summary.PassedTests {
			t.Errorf("PassedTests = %d, want %d", getSummary.PassedTests, summary.PassedTests)
		}
		if getSummary.FailedTests != summary.FailedTests {
			t.Errorf("FailedTests = %d, want %d", getSummary.FailedTests, summary.FailedTests)
		}
		if getSummary.SkippedTests != summary.SkippedTests {
			t.Errorf("SkippedTests = %d, want %d", getSummary.SkippedTests, summary.SkippedTests)
		}
	}
}

func TestStore_StoreResult_ExtensionsRoundTrip(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	extensions := json.RawMessage(`{"healthcheck": {"host": "node-001", "checks": [{"name": "gpu_inventory", "status": "pass"}]}}`)

	if _, err := store.StoreResult(ctx, newTestParsedResult("test-run-ext", withExtensions(extensions))); err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}
	if _, err := store.StoreResult(ctx, newTestParsedResult("test-run-no-ext")); err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}

	// jsonb normalizes key order and whitespace, so compare semantically.
	withExt, err := store.GetScreentestRunSummary(ctx, "test-run-ext")
	if err != nil {
		t.Fatalf("GetScreentestRunSummary() failed: %v", err)
	}
	var got, want any
	if unmarshalErr := json.Unmarshal(withExt.Extensions, &got); unmarshalErr != nil {
		t.Fatalf("stored Extensions is not valid JSON (%q): %v", withExt.Extensions, unmarshalErr)
	}
	if unmarshalErr := json.Unmarshal(extensions, &want); unmarshalErr != nil {
		t.Fatalf("failed to unmarshal expected extensions: %v", unmarshalErr)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Extensions = %s, want %s", withExt.Extensions, extensions)
	}

	withoutExt, err := store.GetScreentestRunSummary(ctx, "test-run-no-ext")
	if err != nil {
		t.Fatalf("GetScreentestRunSummary() failed: %v", err)
	}
	if withoutExt.Extensions != nil {
		t.Errorf("Extensions = %q, want nil for result without extensions", withoutExt.Extensions)
	}

	// Re-storing without extensions must clear the column via the upsert path.
	if _, storeErr := store.StoreResult(ctx, newTestParsedResult("test-run-ext")); storeErr != nil {
		t.Fatalf("StoreResult() upsert failed: %v", storeErr)
	}
	cleared, err := store.GetScreentestRunSummary(ctx, "test-run-ext")
	if err != nil {
		t.Fatalf("GetScreentestRunSummary() failed: %v", err)
	}
	if cleared.Extensions != nil {
		t.Errorf("Extensions = %q, want nil after re-store without extensions", cleared.Extensions)
	}
}

func TestStore_GetScreentestRunSummary_NotFound(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	getSummary, err := store.GetScreentestRunSummary(ctx, "dummy-run-id")
	if getSummary != nil {
		t.Errorf("Expected nil summary, got %v", getSummary)
	}
	if !errors.Is(err, ErrParsedSummaryNotFound) {
		t.Errorf("Expected ErrParsedSummaryNotFound, got %v", err)
	}
}

// =============================================================================
// Tests for additional query methods added for UI and reporting
// =============================================================================

func TestStore_GetFailedTestNames(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	t.Run("NoFailedTests", func(t *testing.T) {
		// Create a passing result
		parsedResult := newTestParsedResult("all-passing-run",
			withOverallPassed(true),
			withTestResults([]*parser.ParsedTest{
				{TestName: "test1", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
				{TestName: "test2", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
			}),
		)

		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		names, err := store.GetFailedTestNames(ctx, summaryID)
		if err != nil {
			t.Fatalf("GetFailedTestNames() failed: %v", err)
		}
		if len(names) != 0 {
			t.Errorf("Expected 0 failed test names, got %d", len(names))
		}
	})

	t.Run("WithFailedTests", func(t *testing.T) {
		// Create a result with some failures
		parsedResult := newTestParsedResult("mixed-results-run",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{TestName: "healthcheck", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
				{TestName: "nccl_bandwidth", Status: StatusFailed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
				{TestName: "nvsmi", Status: StatusFailed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
				{TestName: "cuda_test", Status: StatusSkipped, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
			}),
		)

		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		names, err := store.GetFailedTestNames(ctx, summaryID)
		if err != nil {
			t.Fatalf("GetFailedTestNames() failed: %v", err)
		}
		if len(names) != 2 {
			t.Fatalf("Expected 2 failed test names, got %d", len(names))
		}

		// Should be sorted alphabetically
		if names[0] != "nccl_bandwidth" || names[1] != "nvsmi" {
			t.Errorf("Unexpected test names: %v", names)
		}
	})
}

func TestStore_GetFailuresByResultID(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	t.Run("WithFailures", func(t *testing.T) {
		step := "bandwidth_test"
		parsedResult := newTestParsedResult("failures-by-result-run",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "nccl_bandwidth",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
					Failures: []parser.ParsedFailure{
						{TestName: "nccl_bandwidth", TestStep: &step, ErrorMessage: "Bandwidth too low"},
						{TestName: "nccl_bandwidth", ErrorMessage: "Timeout exceeded"},
					},
				},
			}),
		)

		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		// Get the result ID
		results, err := store.GetResultsBySummaryID(ctx, summaryID)
		if err != nil {
			t.Fatalf("GetResultsBySummaryID() failed: %v", err)
		}
		if len(results) != 1 {
			t.Fatalf("Expected 1 result, got %d", len(results))
		}

		failures, err := store.GetFailuresByResultID(ctx, results[0].ID)
		if err != nil {
			t.Fatalf("GetFailuresByResultID() failed: %v", err)
		}
		if len(failures) != 2 {
			t.Fatalf("Expected 2 failures, got %d", len(failures))
		}
	})
}

func TestStore_GetNodesByResultID(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	t.Run("WithNodes", func(t *testing.T) {
		nodeStatus := "PASSED"
		parsedResult := newTestParsedResult("nodes-by-result-run",
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "multi_node_test",
					Status:   StatusPassed,
					Nodes: []parser.ParsedNode{
						{Hostname: "node-001", HostStatus: &nodeStatus},
						{Hostname: "node-002", HostStatus: &nodeStatus},
						{Hostname: "node-003", HostStatus: &nodeStatus},
					},
				},
			}),
		)

		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		// Get the result ID
		results, err := store.GetResultsBySummaryID(ctx, summaryID)
		if err != nil {
			t.Fatalf("GetResultsBySummaryID() failed: %v", err)
		}
		if len(results) != 1 {
			t.Fatalf("Expected 1 result, got %d", len(results))
		}

		nodes, err := store.GetNodesByResultID(ctx, results[0].ID)
		if err != nil {
			t.Fatalf("GetNodesByResultID() failed: %v", err)
		}
		if len(nodes) != 3 {
			t.Fatalf("Expected 3 nodes, got %d", len(nodes))
		}

		// Verify nodes are sorted by hostname
		if nodes[0].Hostname != "node-001" || nodes[1].Hostname != "node-002" || nodes[2].Hostname != "node-003" {
			t.Errorf("Nodes not sorted by hostname: %v", nodes)
		}
	})
}

// TestStore_InputValidation tests input validation across multiple store methods
func TestStore_InputValidation(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tests := []struct {
		name    string
		call    func() error
		wantErr string
	}{
		{
			name: "GetSummariesForWorkflow empty workflow ID",
			call: func() error {
				_, _, err := store.GetSummariesForWorkflow(ctx, "", 1, 25)
				return err
			},
			wantErr: "cannot be empty",
		},
		{
			name: "GetFailedTestNames zero summaryID",
			call: func() error {
				_, err := store.GetFailedTestNames(ctx, 0)
				return err
			},
			wantErr: "must be positive",
		},
		{
			name: "GetFailedTestNames negative summaryID",
			call: func() error {
				_, err := store.GetFailedTestNames(ctx, -1)
				return err
			},
			wantErr: "must be positive",
		},
		{
			name: "GetFailuresByResultID zero resultID",
			call: func() error {
				_, err := store.GetFailuresByResultID(ctx, 0)
				return err
			},
			wantErr: "must be positive",
		},
		{
			name: "GetFailuresByResultID negative resultID",
			call: func() error {
				_, err := store.GetFailuresByResultID(ctx, -1)
				return err
			},
			wantErr: "must be positive",
		},
		{
			name: "GetNodesByResultID zero resultID",
			call: func() error {
				_, err := store.GetNodesByResultID(ctx, 0)
				return err
			},
			wantErr: "must be positive",
		},
		{
			name: "GetFailureCategorySummary zero summaryID",
			call: func() error {
				_, err := store.GetFailureCategorySummary(ctx, 0)
				return err
			},
			wantErr: "must be positive",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call()
			if err == nil {
				t.Error("Expected error, got nil")
			} else if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Expected error containing %q, got: %v", tt.wantErr, err)
			}
		})
	}

	t.Run("GetFailedTestNamesForSummaries empty input returns empty map", func(t *testing.T) {
		result, err := store.GetFailedTestNamesForSummaries(ctx, []int64{})
		if err != nil {
			t.Errorf("Expected no error for empty input, got: %v", err)
		}
		if result == nil {
			t.Error("Expected non-nil map, got nil")
		}
		if len(result) != 0 {
			t.Errorf("Expected empty map, got %d entries", len(result))
		}
	})

	t.Run("GetFailedTestNamesForSummaries all invalid IDs returns empty map", func(t *testing.T) {
		result, err := store.GetFailedTestNamesForSummaries(ctx, []int64{0, -1, -999})
		if err != nil {
			t.Errorf("Expected no error for all-invalid IDs, got: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("Expected empty map, got %d entries", len(result))
		}
	})

	t.Run("GetFailedTestNamesForSummaries large batch succeeds", func(t *testing.T) {
		// Verify no batch size limit — 201 valid-looking IDs that don't exist should return empty map, not error.
		largeSlice := make([]int64, 201)
		for i := range largeSlice {
			largeSlice[i] = int64(i + 1)
		}
		result, err := store.GetFailedTestNamesForSummaries(ctx, largeSlice)
		if err != nil {
			t.Errorf("Expected no error for large batch, got: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("Expected empty map for non-existent IDs, got %d entries", len(result))
		}
	})
}

func TestStore_GetFailureCategorySummary(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	t.Run("NoFailures", func(t *testing.T) {
		parsedResult := newTestParsedResult("no-failures-run")
		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		categories, err := store.GetFailureCategorySummary(ctx, summaryID)
		if err != nil {
			t.Fatalf("GetFailureCategorySummary() failed: %v", err)
		}
		if len(categories) != 0 {
			t.Errorf("Expected empty categories, got %v", categories)
		}
	})

	t.Run("WithCategorizedFailures", func(t *testing.T) {
		networkCategory := "network"
		gpuCategory := "gpu"

		parsedResult := newTestParsedResult("categorized-failures-run",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "nccl_test",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
					Failures: []parser.ParsedFailure{
						{TestName: "nccl_test", ErrorMessage: "Bandwidth low", FailureCategory: &networkCategory},
						{TestName: "nccl_test", ErrorMessage: "Timeout", FailureCategory: &networkCategory},
					},
				},
				{
					TestName: "gpu_test",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
					Failures: []parser.ParsedFailure{
						{TestName: "gpu_test", ErrorMessage: "GPU error", FailureCategory: &gpuCategory},
					},
				},
			}),
		)

		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		categories, err := store.GetFailureCategorySummary(ctx, summaryID)
		if err != nil {
			t.Fatalf("GetFailureCategorySummary() failed: %v", err)
		}

		// Lowercase parser input must land uppercased in storage.
		if categories["NETWORK"] != 2 {
			t.Errorf("Expected 2 NETWORK failures, got %d", categories["NETWORK"])
		}
		if categories["GPU"] != 1 {
			t.Errorf("Expected 1 GPU failure, got %d", categories["GPU"])
		}
	})

	t.Run("NullAndUnknownShareOneBucket", func(t *testing.T) {
		// A NULL category and a stored UNKNOWN both mean "no known category",
		// so they must sum into one bucket rather than shadow each other.
		unknownCategory := "unknown"
		parsedResult := newTestParsedResult("null-unknown-run",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "nccl_test",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
					Failures: []parser.ParsedFailure{
						{TestName: "nccl_test", ErrorMessage: "unattributed", FailureCategory: nil},
						{TestName: "nccl_test", ErrorMessage: "unattributed too", FailureCategory: &unknownCategory},
					},
				},
			}),
		)

		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}
		categories, err := store.GetFailureCategorySummary(ctx, summaryID)
		if err != nil {
			t.Fatalf("GetFailureCategorySummary() failed: %v", err)
		}
		if categories["UNKNOWN"] != 2 {
			t.Errorf("Expected 2 UNKNOWN failures, got %d (full map: %v)", categories["UNKNOWN"], categories)
		}
		if len(categories) != 1 {
			t.Errorf("Expected a single bucket, got %v", categories)
		}
	})
}

func TestGetScreenTestProcessStatuses(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	// Seed the screentest_node_health snapshot table
	_, err := pool.Exec(ctx, `
		INSERT INTO screentest_node_health (tenant_uuid, datacenter_node_id, is_node_healthy, occurred_at)
		VALUES ($1, 'dcn-a', true, '2026-01-15T10:00:00Z'), ($1, 'dcn-b', false, '2026-01-15T11:00:00Z')
		ON CONFLICT (tenant_uuid, datacenter_node_id) DO UPDATE SET is_node_healthy = EXCLUDED.is_node_healthy, occurred_at = EXCLUDED.occurred_at`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("failed to seed screentest_node_health: %v", err)
	}

	// Mark dcn-b as processed
	_, err = pool.Exec(ctx, `
		UPDATE screentest_node_health SET processed_at = '2026-01-15T12:00:00Z' WHERE datacenter_node_id = 'dcn-b'`)
	if err != nil {
		t.Fatalf("failed to update processed_at: %v", err)
	}

	t.Run("PassedFailedNotFound", func(t *testing.T) {
		statuses, err := store.GetScreenTestProcessStatuses(ctx, []string{"dcn-a", "dcn-b", "dcn-nonexistent"})
		if err != nil {
			t.Fatalf("GetScreenTestProcessStatuses() failed: %v", err)
		}
		if len(statuses) != 3 {
			t.Fatalf("expected 3 statuses, got %d", len(statuses))
		}

		statusMap := make(map[string]*ScreenTestProcessStatus)
		for _, s := range statuses {
			statusMap[s.DatacenterNodeID] = s
		}

		if statusMap["dcn-a"].Status != ProcessStatusPassed {
			t.Errorf("expected dcn-a status %q, got %q", ProcessStatusPassed, statusMap["dcn-a"].Status)
		}
		if statusMap["dcn-a"].OccurredAt == nil {
			t.Error("expected dcn-a occurred_at to be non-nil")
		}
		if statusMap["dcn-a"].ProcessedAt != nil {
			t.Error("expected dcn-a processed_at to be nil")
		}

		if statusMap["dcn-b"].Status != ProcessStatusFailed {
			t.Errorf("expected dcn-b status %q, got %q", ProcessStatusFailed, statusMap["dcn-b"].Status)
		}
		if statusMap["dcn-b"].ProcessedAt == nil {
			t.Error("expected dcn-b processed_at to be non-nil")
		}

		if statusMap["dcn-nonexistent"].Status != ProcessStatusNotFound {
			t.Errorf("expected dcn-nonexistent status %q, got %q", ProcessStatusNotFound, statusMap["dcn-nonexistent"].Status)
		}
		if statusMap["dcn-nonexistent"].OccurredAt != nil {
			t.Error("expected dcn-nonexistent occurred_at to be nil")
		}
		if statusMap["dcn-nonexistent"].ProcessedAt != nil {
			t.Error("expected dcn-nonexistent processed_at to be nil")
		}
	})

	t.Run("EmptyIDs", func(t *testing.T) {
		_, err := store.GetScreenTestProcessStatuses(ctx, []string{})
		if err == nil {
			t.Fatal("expected error for empty IDs")
		}
	})
}

// =============================================================================
// Tests for GetNodeHealthHistory
// =============================================================================

func TestStore_GetNodeHealthHistory(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	// Helper to insert rows directly into screentest_node_health_history
	insertRow := func(t *testing.T, nodeID, health string) int64 {
		t.Helper()
		var id int64
		err := pool.QueryRow(ctx, `
			INSERT INTO screentest_node_health_history (tenant_uuid, datacenter_node_id, health, reason)
			VALUES ($1, $2, $3, $4)
			RETURNING id`, tenant.DefaultTenantUUID, nodeID, health, "test reason").Scan(&id)
		if err != nil {
			t.Fatalf("failed to insert node health history row: %v", err)
		}
		return id
	}

	t.Run("EmptyTable", func(t *testing.T) {
		records, err := store.GetNodeHealthHistory(ctx, 0, 100)
		if err != nil {
			t.Fatalf("GetNodeHealthHistory() failed: %v", err)
		}
		if len(records) != 0 {
			t.Errorf("expected 0 records, got %d", len(records))
		}
	})

	t.Run("AfterID", func(t *testing.T) {
		id1 := insertRow(t, "node-a", "passed")
		id2 := insertRow(t, "node-b", "failed")
		id3 := insertRow(t, "node-c", "reset")

		// Query after id1 should return id2 and id3
		records, err := store.GetNodeHealthHistory(ctx, id1, 1000)
		if err != nil {
			t.Fatalf("GetNodeHealthHistory() failed: %v", err)
		}
		if len(records) < 2 {
			t.Fatalf("expected at least 2 records after id %d, got %d", id1, len(records))
		}
		// First returned should be id2
		if records[0].ID != id2 {
			t.Errorf("expected first record ID = %d, got %d", id2, records[0].ID)
		}
		if records[1].ID != id3 {
			t.Errorf("expected second record ID = %d, got %d", id3, records[1].ID)
		}
	})

	t.Run("Limit", func(t *testing.T) {
		records, err := store.GetNodeHealthHistory(ctx, 0, 1)
		if err != nil {
			t.Fatalf("GetNodeHealthHistory() failed: %v", err)
		}
		if len(records) != 1 {
			t.Errorf("expected 1 record with limit=1, got %d", len(records))
		}
	})

	t.Run("Ordering", func(t *testing.T) {
		records, err := store.GetNodeHealthHistory(ctx, 0, 1000)
		if err != nil {
			t.Fatalf("GetNodeHealthHistory() failed: %v", err)
		}
		for i := 1; i < len(records); i++ {
			if records[i].ID <= records[i-1].ID {
				t.Errorf("records not in ascending order: id %d <= %d", records[i].ID, records[i-1].ID)
			}
		}
	})
}

// =============================================================================
// Tests for GetTests - Screen Test Results Query
// =============================================================================

func TestStore_GetMaxNodeHealthHistoryID(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	seedHistory := func(t *testing.T, ids ...int64) {
		t.Helper()
		for _, id := range ids {
			if _, err := pool.Exec(ctx, `
				INSERT INTO screentest_node_health_history (tenant_uuid, id, datacenter_node_id, health)
				VALUES ($1, $2, 'seed-node', 'passed')`, tenant.DefaultTenantUUID, id); err != nil {
				t.Fatalf("failed to seed history id=%d: %v", id, err)
			}
		}
	}

	t.Run("EmptyTable", func(t *testing.T) {
		maxID, err := store.GetMaxNodeHealthHistoryID(ctx)
		if err != nil {
			t.Fatalf("GetMaxNodeHealthHistoryID() failed: %v", err)
		}
		if maxID != 0 {
			t.Errorf("expected 0 for empty table, got %d", maxID)
		}
	})

	t.Run("AfterUpsert", func(t *testing.T) {
		seedHistory(t, 42, 99)
		now := time.Now().Truncate(time.Microsecond)
		err := store.UpsertNodeHealth(ctx, []*NodeHealthHistory{
			{ID: 42, DatacenterNodeID: "node-a", Health: "passed", OccurredAt: now},
			{ID: 99, DatacenterNodeID: "node-b", Health: "failed", OccurredAt: now},
		})
		if err != nil {
			t.Fatalf("UpsertNodeHealth() failed: %v", err)
		}

		maxID, err := store.GetMaxNodeHealthHistoryID(ctx)
		if err != nil {
			t.Fatalf("GetMaxNodeHealthHistoryID() failed: %v", err)
		}
		if maxID != 99 {
			t.Errorf("expected 99, got %d", maxID)
		}
	})
}

func TestStore_UpsertNodeHealth(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	seedHistory := func(t *testing.T, ids ...int64) {
		t.Helper()
		for _, id := range ids {
			if _, err := pool.Exec(ctx, `
				INSERT INTO screentest_node_health_history (tenant_uuid, id, datacenter_node_id, health)
				VALUES ($1, $2, 'seed-node', 'passed')`, tenant.DefaultTenantUUID, id); err != nil {
				t.Fatalf("failed to seed history id=%d: %v", id, err)
			}
		}
	}

	t.Run("EmptyInput", func(t *testing.T) {
		if err := store.UpsertNodeHealth(ctx, nil); err != nil {
			t.Fatalf("expected nil error for empty input, got %v", err)
		}
	})

	t.Run("InsertNew", func(t *testing.T) {
		seedHistory(t, 10, 11)
		now := time.Now().Truncate(time.Microsecond)
		err := store.UpsertNodeHealth(ctx, []*NodeHealthHistory{
			{ID: 10, DatacenterNodeID: "insert-node-a", Health: "passed", OccurredAt: now},
			{ID: 11, DatacenterNodeID: "insert-node-b", Health: "failed", OccurredAt: now},
		})
		if err != nil {
			t.Fatalf("UpsertNodeHealth() failed: %v", err)
		}

		// Verify rows were inserted with correct values
		var nodeID string
		var historyID int64
		var isHealthy bool
		var processedAt *time.Time

		err = pool.QueryRow(ctx, `
			SELECT datacenter_node_id, screentest_node_health_history_id, is_node_healthy, processed_at
			FROM screentest_node_health WHERE datacenter_node_id = 'insert-node-a'`).Scan(&nodeID, &historyID, &isHealthy, &processedAt)
		if err != nil {
			t.Fatalf("failed to query insert-node-a: %v", err)
		}
		if historyID != 10 {
			t.Errorf("expected history_id 10, got %d", historyID)
		}
		if !isHealthy {
			t.Error("expected is_node_healthy=true for 'passed'")
		}
		if processedAt != nil {
			t.Errorf("expected processed_at=NULL, got %v", processedAt)
		}

		err = pool.QueryRow(ctx, `
			SELECT is_node_healthy FROM screentest_node_health WHERE datacenter_node_id = 'insert-node-b'`).Scan(&isHealthy)
		if err != nil {
			t.Fatalf("failed to query insert-node-b: %v", err)
		}
		if isHealthy {
			t.Error("expected is_node_healthy=false for 'failed'")
		}
	})

	t.Run("UpsertExisting", func(t *testing.T) {
		seedHistory(t, 20, 25)
		now := time.Now().Truncate(time.Microsecond)
		// Insert initial record
		err := store.UpsertNodeHealth(ctx, []*NodeHealthHistory{
			{ID: 20, DatacenterNodeID: "upsert-node", Health: "passed", OccurredAt: now},
		})
		if err != nil {
			t.Fatalf("initial UpsertNodeHealth() failed: %v", err)
		}

		// Set processed_at so the upsert can prove it resets it
		_, err = pool.Exec(ctx, `UPDATE screentest_node_health SET processed_at = NOW() WHERE datacenter_node_id = 'upsert-node'`)
		if err != nil {
			t.Fatalf("failed to set processed_at: %v", err)
		}

		// Upsert with updated values
		later := now.Add(time.Hour)
		err = store.UpsertNodeHealth(ctx, []*NodeHealthHistory{
			{ID: 25, DatacenterNodeID: "upsert-node", Health: "failed", OccurredAt: later},
		})
		if err != nil {
			t.Fatalf("second UpsertNodeHealth() failed: %v", err)
		}

		var historyID int64
		var isHealthy bool
		var occurredAt time.Time
		var processedAt *time.Time
		err = pool.QueryRow(ctx, `
			SELECT screentest_node_health_history_id, is_node_healthy, occurred_at, processed_at
			FROM screentest_node_health WHERE datacenter_node_id = 'upsert-node'`).Scan(&historyID, &isHealthy, &occurredAt, &processedAt)
		if err != nil {
			t.Fatalf("failed to query upsert-node: %v", err)
		}
		if historyID != 25 {
			t.Errorf("expected history_id 25 after upsert, got %d", historyID)
		}
		if isHealthy {
			t.Error("expected is_node_healthy=false after upsert to 'failed'")
		}
		if !occurredAt.Equal(later) {
			t.Errorf("expected occurred_at=%v, got %v", later, occurredAt)
		}
		if processedAt != nil {
			t.Errorf("expected processed_at=NULL after upsert, got %v", processedAt)
		}
	})

	t.Run("ResetDeletesRow", func(t *testing.T) {
		seedHistory(t, 30)
		now := time.Now().Truncate(time.Microsecond)
		// Insert a record first
		err := store.UpsertNodeHealth(ctx, []*NodeHealthHistory{
			{ID: 30, DatacenterNodeID: "reset-node", Health: "passed", OccurredAt: now},
		})
		if err != nil {
			t.Fatalf("initial UpsertNodeHealth() failed: %v", err)
		}

		// Reset should delete
		err = store.UpsertNodeHealth(ctx, []*NodeHealthHistory{
			{ID: 31, DatacenterNodeID: "reset-node", Health: "reset", OccurredAt: now},
		})
		if err != nil {
			t.Fatalf("reset UpsertNodeHealth() failed: %v", err)
		}

		var count int
		err = pool.QueryRow(ctx, `
			SELECT COUNT(*) FROM screentest_node_health WHERE datacenter_node_id = 'reset-node'`).Scan(&count)
		if err != nil {
			t.Fatalf("failed to count reset-node: %v", err)
		}
		if count != 0 {
			t.Errorf("expected 0 rows after reset, got %d", count)
		}
	})

	t.Run("ResetNonExistentIsNoop", func(t *testing.T) {
		now := time.Now().Truncate(time.Microsecond)
		err := store.UpsertNodeHealth(ctx, []*NodeHealthHistory{
			{ID: 40, DatacenterNodeID: "never-existed", Health: "reset", OccurredAt: now},
		})
		if err != nil {
			t.Fatalf("reset of non-existent node should not error, got: %v", err)
		}
	})
}

func TestStore_GetTests(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	store := NewStore(pool, nil)

	// Helper to set up test data
	setupTestData := func(t *testing.T) {
		t.Helper()

		// Create a screentest_runs entry (tags column has a default, so we omit it)
		_, err := pool.Exec(ctx, `
			INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (tenant_uuid, run_id) DO NOTHING`,
			tenant.DefaultTenantUUID, "recent-failures-workflow", "recent-failures-run-001", "test-script.star", "test_entrypoint",
			`{"cluster_id": "test-cluster"}`, 1, "test-user")
		if err != nil {
			t.Fatalf("Failed to insert screentest_run: %v", err)
		}

		// Create test result with failures
		failedStatus := "FAILED"
		erroredStatus := "ERRORED"
		passedStatus := "PASSED"

		parsedResult := newTestParsedResult("recent-failures-run-001",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "nccl_bandwidth",
					Status:   StatusFailed,
					Nodes: []parser.ParsedNode{
						{Hostname: "dgx-rack1-node01", HostStatus: &failedStatus},
						{Hostname: "dgx-rack1-node02", HostStatus: &failedStatus},
					},
					Failures: []parser.ParsedFailure{
						{TestName: "nccl_bandwidth", ErrorMessage: "Bandwidth below threshold"},
					},
				},
				{
					TestName: "healthcheck",
					Status:   StatusFailed,
					Nodes: []parser.ParsedNode{
						{Hostname: "dgx-rack2-node01", HostStatus: &erroredStatus},
					},
					Failures: []parser.ParsedFailure{
						{TestName: "healthcheck", ErrorMessage: "Orchestration error"},
					},
				},
				{
					TestName: "cuda_test",
					Status:   StatusPassed,
					Nodes: []parser.ParsedNode{
						{Hostname: "dgx-rack3-node01", HostStatus: &passedStatus},
					},
				},
			}),
		)

		_, err = store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}
	}

	t.Run("DefaultOptions", func(t *testing.T) {
		setupTestData(t)

		result, err := store.GetTests(ctx, GetTestsOptions{})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}

		if result == nil {
			t.Fatal("Expected non-nil result")
		}

		// Empty StatusFilter means no status filtering - all statuses returned.
		// The handler (screentest_ui_test_results.go) is responsible for applying
		// the default FAILED+ERRORED filter before calling the store.
		if len(result.Rows) == 0 {
			t.Error("Expected at least one row with default options")
		}
		if result.TotalCount < len(result.Rows) {
			t.Errorf("TotalCount (%d) should be >= len(Rows) (%d)", result.TotalCount, len(result.Rows))
		}
	})

	t.Run("HostnameFilter", func(t *testing.T) {
		setupTestData(t)

		result, err := store.GetTests(ctx, GetTestsOptions{
			HostnameFilter: "dgx-rack1",
		})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}

		// All results should match the hostname filter
		for _, row := range result.Rows {
			if row.Hostname != "dgx-rack1-node01" && row.Hostname != "dgx-rack1-node02" {
				t.Errorf("Hostname %q does not match filter 'dgx-rack1'", row.Hostname)
			}
		}
	})

	t.Run("TestNameFilter", func(t *testing.T) {
		setupTestData(t)

		result, err := store.GetTests(ctx, GetTestsOptions{
			TestNameFilter: "NCCL_band",
		})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}

		if result.TotalCount == 0 {
			t.Fatal("expected test name filter to return results")
		}
		for _, row := range result.Rows {
			if !strings.Contains(strings.ToLower(row.TestName), "nccl_band") {
				t.Errorf("TestName %q does not match filter 'NCCL_band'", row.TestName)
			}
		}
	})

	t.Run("RunIDFilter", func(t *testing.T) {
		setupTestData(t)

		result, err := store.GetTests(ctx, GetTestsOptions{
			RunIDFilter: "recent-failures",
		})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}

		if result.TotalCount == 0 {
			t.Fatal("expected results matching 'recent-failures', got 0")
		}
		for _, row := range result.Rows {
			if !strings.Contains(strings.ToLower(row.RunID), "recent-failures") {
				t.Errorf("RunID %q does not match filter 'recent-failures'", row.RunID)
			}
		}

		// No match
		noMatch, err := store.GetTests(ctx, GetTestsOptions{
			RunIDFilter: "nonexistent-run-xyz",
		})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}
		if noMatch.TotalCount != 0 {
			t.Errorf("expected 0 results for nonexistent filter, got %d", noMatch.TotalCount)
		}

		// Empty filter returns all results (regression guard)
		allResults, err := store.GetTests(ctx, GetTestsOptions{})
		if err != nil {
			t.Fatalf("GetTests() unfiltered failed: %v", err)
		}
		emptyFilter, err := store.GetTests(ctx, GetTestsOptions{
			RunIDFilter: "",
		})
		if err != nil {
			t.Fatalf("GetTests() empty filter failed: %v", err)
		}
		if emptyFilter.TotalCount != allResults.TotalCount {
			t.Errorf("empty RunIDFilter returned %d rows, unfiltered returned %d — should match", emptyFilter.TotalCount, allResults.TotalCount)
		}
	})

	t.Run("StatusFilter", func(t *testing.T) {
		setupTestData(t)

		result, err := store.GetTests(ctx, GetTestsOptions{
			StatusFilter: "FAILED",
		})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}

		// All results should be FAILED only
		for _, row := range result.Rows {
			if row.HostStatus != "FAILED" {
				t.Errorf("Expected status FAILED, got %q", row.HostStatus)
			}
		}
	})

	t.Run("NullHostStatusReturnedAsUnknown", func(t *testing.T) {
		parsedResult := newTestParsedResult("null-host-status-run",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "v1_style_test",
					Status:   StatusFailed,
					Nodes: []parser.ParsedNode{
						{Hostname: "v1-node-001", HostStatus: nil}, // 1.x has no per-node status
					},
					Failures: []parser.ParsedFailure{
						{TestName: "v1_style_test", ErrorMessage: "some failure"},
					},
				},
			}),
		)

		_, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult() failed: %v", err)
		}

		result, err := store.GetTests(ctx, GetTestsOptions{})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}

		if result == nil || len(result.Rows) == 0 {
			t.Fatal("Expected at least one row")
		}

		var found bool
		for _, row := range result.Rows {
			if row.Hostname == "v1-node-001" && row.TestName == "v1_style_test" {
				if row.HostStatus != "UNKNOWN" {
					t.Errorf("Expected HostStatus UNKNOWN for NULL host_status row, got %q", row.HostStatus)
				}
				found = true
				break
			}
		}
		if !found {
			t.Error("Expected to find row for v1-node-001 / v1_style_test with HostStatus UNKNOWN")
		}
	})

	t.Run("Pagination", func(t *testing.T) {
		setupTestData(t)

		// Get first page with 1 item
		result1, err := store.GetTests(ctx, GetTestsOptions{
			Page:     1,
			PageSize: 1,
		})
		if err != nil {
			t.Fatalf("GetTests() page 1 failed: %v", err)
		}

		// Get second page
		result2, err := store.GetTests(ctx, GetTestsOptions{
			Page:     2,
			PageSize: 1,
		})
		if err != nil {
			t.Fatalf("GetTests() page 2 failed: %v", err)
		}

		// Pages should have different results (if there are enough rows)
		if len(result1.Rows) > 0 && len(result2.Rows) > 0 {
			if result1.Rows[0].Hostname == result2.Rows[0].Hostname &&
				result1.Rows[0].TestTimestamp.Equal(result2.Rows[0].TestTimestamp) {
				t.Error("Pagination returned duplicate rows")
			}
		}

		// TotalCount should be consistent
		if result1.TotalCount != result2.TotalCount {
			t.Errorf("TotalCount inconsistent: page1=%d, page2=%d", result1.TotalCount, result2.TotalCount)
		}
	})

	t.Run("Sorting", func(t *testing.T) {
		setupTestData(t)

		// Sort by hostname ascending
		result, err := store.GetTests(ctx, GetTestsOptions{
			SortColumn: "hostname",
			SortDir:    "asc",
		})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}

		// Verify ascending order
		for i := 1; i < len(result.Rows); i++ {
			if result.Rows[i-1].Hostname > result.Rows[i].Hostname {
				t.Errorf("Not sorted ascending: %q > %q", result.Rows[i-1].Hostname, result.Rows[i].Hostname)
			}
		}
	})

	t.Run("TimeRangeFilter", func(t *testing.T) {
		setupTestData(t)

		// Query with a narrow time range in the past (should return no results)
		result, err := store.GetTests(ctx, GetTestsOptions{
			FromTime: time.Now().AddDate(-10, 0, 0), // 10 years ago
			ToTime:   time.Now().AddDate(-9, 0, 0),  // 9 years ago
		})
		if err != nil {
			t.Fatalf("GetTests() failed: %v", err)
		}

		if len(result.Rows) != 0 {
			t.Errorf("Expected 0 results for old time range, got %d", len(result.Rows))
		}
	})

	t.Run("PaginationBoundsClamp", func(t *testing.T) {
		setupTestData(t)

		_, err := store.GetTests(ctx, GetTestsOptions{
			Page:     99999,
			PageSize: 1000,
		})
		if err != nil {
			t.Fatalf("GetTests should clamp bounds, not error: %v", err)
		}

		_, err = store.GetTests(ctx, GetTestsOptions{
			Page:     -1,
			PageSize: -1,
		})
		if err != nil {
			t.Fatalf("GetTests should normalize negative values: %v", err)
		}
	})

	t.Run("MultipleFailuresCountAlignment", func(t *testing.T) {
		failedStatus := "FAILED"
		parsedResult := newTestParsedResult("count-align-run-001",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "multi_failure_test",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-count-001", HostStatus: &failedStatus}},
					Failures: []parser.ParsedFailure{
						{TestName: "multi_failure_test", ErrorMessage: "GPU memory error"},
						{TestName: "multi_failure_test", ErrorMessage: "NVLink timeout"},
						{TestName: "multi_failure_test", ErrorMessage: "PCIe bandwidth low"},
					},
				},
			}),
		)

		_, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult failed: %v", err)
		}

		_, err = pool.Exec(ctx, `
			INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
			VALUES (@tenant_uuid, @wf, @run, 'test.star', 'test', '{}'::jsonb, 1)
			ON CONFLICT (tenant_uuid, run_id) DO NOTHING`,
			pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "wf": "count-align-workflow", "run": "count-align-run-001"})
		if err != nil {
			t.Fatalf("Failed to insert run: %v", err)
		}

		result, err := store.GetTests(ctx, GetTestsOptions{
			HostnameFilter: "node-count-001",
			PageSize:       100,
		})
		if err != nil {
			t.Fatalf("GetTests failed: %v", err)
		}

		if result.TotalCount != len(result.Rows) {
			t.Errorf("Count/data mismatch: TotalCount=%d but len(Rows)=%d", result.TotalCount, len(result.Rows))
		}
	})

	t.Run("TiedTimestampsDeterministicPagination", func(t *testing.T) {
		tiedTime := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
		passedStatus := "PASSED"
		for i := 0; i < 4; i++ {
			runID := fmt.Sprintf("tied-ts-run-%03d", i)
			parsedResult := newTestParsedResult(runID,
				withTestResults([]*parser.ParsedTest{
					{
						TestName: fmt.Sprintf("test_%d", i),
						Status:   StatusPassed,
						Nodes:    []parser.ParsedNode{{Hostname: fmt.Sprintf("tied-node-%03d", i), HostStatus: &passedStatus}},
					},
				}),
			)
			parsedResult.Summary.TestTimestamp = tiedTime

			_, err := store.StoreResult(ctx, parsedResult)
			if err != nil {
				t.Fatalf("StoreResult %d failed: %v", i, err)
			}
		}

		var allResultIDs []int64
		for page := 1; page <= 2; page++ {
			result, err := store.GetTests(ctx, GetTestsOptions{
				HostnameFilter: "tied-node-",
				SortColumn:     ColTestTimestamp,
				SortDir:        "asc",
				Page:           page,
				PageSize:       2,
			})
			if err != nil {
				t.Fatalf("GetTests page %d failed: %v", page, err)
			}
			for _, row := range result.Rows {
				allResultIDs = append(allResultIDs, row.ResultID)
			}
		}

		seen := make(map[int64]bool)
		for _, id := range allResultIDs {
			if seen[id] {
				t.Errorf("Duplicate result_id %d across pages", id)
			}
			seen[id] = true
		}
		if len(seen) != 4 {
			t.Errorf("Expected 4 unique result IDs across pages, got %d", len(seen))
		}
	})

	t.Run("Retrieve PhaseName Correctly", func(t *testing.T) {
		ctx := context.Background()
		pool := dbtest.NewMaestroTestDB(t)
		store := NewStore(pool, nil)

		parentWorkflowID := "parent-workflow-id"
		parentRunID := parentWorkflowID + "-parent-run"
		childRunID := "child-run-id"
		orchestrationID := time.Now().UnixNano()
		phaseName := "SNS"

		// Insert parent run
		_, err := pool.Exec(ctx, `
			INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
			VALUES (@tenant_uuid, @workflow_id, @run_id, 'test.star', 'test_workflow', '{}'::jsonb, 1)`,
			pgx.NamedArgs{
				"tenant_uuid": tenant.DefaultTenantUUID,
				"workflow_id": parentWorkflowID,
				"run_id":      parentRunID,
			})
		if err != nil {
			t.Fatalf("Failed to insert parent run: %v", err)
		}

		// Insert orchestration and group history events
		_, err = pool.Exec(ctx, `
			INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, phase_number, phase_name, group_id, test_kind, event_type, workflow_id, run_id)
			VALUES
				(@tenant_uuid, @orchestration_id, 'orchestration', NULL, NULL, NULL, 'test', 'RUNNING', @parent_workflow_id, @parent_run_id),
				(@tenant_uuid, @orchestration_id, 'group', 1, @phase_name, 'group-1', 'test', 'RUNNING', 'child-workflow-phase', @child_run_id)`,
			pgx.NamedArgs{
				"tenant_uuid":        tenant.DefaultTenantUUID,
				"orchestration_id":   orchestrationID,
				"parent_workflow_id": parentWorkflowID,
				"parent_run_id":      parentRunID,
				"phase_name":         phaseName,
				"child_run_id":       childRunID,
			})
		if err != nil {
			t.Fatalf("Failed to insert history events: %v", err)
		}

		// Store test result with child run_id
		testName := "phase_test"
		passedStatus := StatusPassed
		parsedResult := newTestParsedResult(childRunID,
			withOverallPassed(true),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: testName,
					Status:   StatusPassed,
					Nodes: []parser.ParsedNode{
						{Hostname: "test-node-phase-001", HostStatus: &passedStatus},
					},
				},
			}),
		)
		_, err = store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("Failed to store child result: %v", err)
		}

		// Query GetTests and verify phase_name is returned
		result, err := store.GetTests(ctx, GetTestsOptions{
			HostnameFilter: "test-node-phase-001",
		})
		if err != nil {
			t.Fatalf("GetTests failed: %v", err)
		}

		if len(result.Rows) != 1 {
			t.Fatalf("Expected 1 test row, got %d", len(result.Rows))
		}

		row := result.Rows[0]

		if row.PhaseName != phaseName {
			t.Errorf("Expected phase_name=%q, got %q", phaseName, row.PhaseName)
		}
	})
}

func TestStore_GetSummariesForWorkflow(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	t.Run("NonExistentWorkflow", func(t *testing.T) {
		summaries, count, err := store.GetSummariesForWorkflow(ctx, "non-existent-workflow", 1, 25)
		if err != nil {
			t.Fatalf("Expected no error for non-existent workflow, got: %v", err)
		}
		if len(summaries) != 0 {
			t.Errorf("Expected empty slice, got %d summaries", len(summaries))
		}
		if count != 0 {
			t.Errorf("Expected count=0, got %d", count)
		}
	})

	t.Run("WithMultipleSummaries", func(t *testing.T) {
		parentWorkflowID := "test-workflow-multi"
		setup := setupTestOrchestration(t, pool, store, parentWorkflowID, withChildren(3))

		summaries, count, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 1, 25)
		if err != nil {
			t.Fatalf("GetSummariesForWorkflow failed: %v", err)
		}

		if count != 3 {
			t.Errorf("Expected count=3, got %d", count)
		}

		if len(summaries) != 3 {
			t.Fatalf("Expected 3 summaries, got %d", len(summaries))
		}

		foundRunIDs := make(map[string]bool)
		for _, summary := range summaries {
			foundRunIDs[summary.RunID] = true
		}

		for _, childRunID := range setup.ChildRunIDs {
			if !foundRunIDs[childRunID] {
				t.Errorf("Child run ID %q not found in summaries", childRunID)
			}
		}

		for i := 1; i < len(summaries); i++ {
			if summaries[i-1].TestTimestamp.After(summaries[i].TestTimestamp) {
				t.Error("Summaries not ordered by test_timestamp ASC")
			}
		}
	})

	t.Run("PaginationDefaults", func(t *testing.T) {
		parentWorkflowID := "test-workflow-defaults"
		setupTestOrchestration(t, pool, store, parentWorkflowID, withChildren(2))

		summaries, _, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 0, 25)
		if err != nil {
			t.Fatalf("GetSummariesForWorkflow failed: %v", err)
		}
		if len(summaries) != 2 {
			t.Errorf("Expected 2 summaries with page=0, got %d", len(summaries))
		}

		summaries2, _, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 1, 0)
		if err != nil {
			t.Fatalf("GetSummariesForWorkflow failed: %v", err)
		}
		if len(summaries2) != 2 {
			t.Errorf("Expected 2 summaries with pageSize=0, got %d", len(summaries2))
		}
	})

	t.Run("Pagination", func(t *testing.T) {
		parentWorkflowID := "test-workflow-pagination"
		setupTestOrchestration(t, pool, store, parentWorkflowID, withChildren(5))

		// Get first page with 2 items
		page1, count, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 1, 2)
		if err != nil {
			t.Fatalf("GetSummariesForWorkflow page 1 failed: %v", err)
		}
		if len(page1) != 2 {
			t.Errorf("Expected 2 summaries on page 1, got %d", len(page1))
		}
		if count != 5 {
			t.Errorf("Expected total count=5, got %d", count)
		}

		// Get second page
		page2, count2, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 2, 2)
		if err != nil {
			t.Fatalf("GetSummariesForWorkflow page 2 failed: %v", err)
		}
		if len(page2) != 2 {
			t.Errorf("Expected 2 summaries on page 2, got %d", len(page2))
		}
		if count2 != 5 {
			t.Errorf("Expected total count=5, got %d", count2)
		}

		if page1[0].RunID == page2[0].RunID {
			t.Error("Pages should have different summaries")
		}
	})

	t.Run("MultipleEventsPerEntity", func(t *testing.T) {
		parentWorkflowID := "test-workflow-multiple-events"
		setupTestOrchestration(t, pool, store, parentWorkflowID, withChildren(2))

		summaries, count, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 1, 25)
		if err != nil {
			t.Fatalf("GetSummariesForWorkflow failed: %v", err)
		}

		if count != 2 {
			t.Errorf("Expected count=2 (filtering out RUNNING events), got %d", count)
		}

		if len(summaries) != 2 {
			t.Fatalf("Expected 2 summaries (filtering out RUNNING events), got %d", len(summaries))
		}
	})

	t.Run("PaginationBoundsClamp", func(t *testing.T) {
		parentWorkflowID := "test-workflow-bounds"
		setupTestOrchestration(t, pool, store, parentWorkflowID, withChildren(3))

		_, _, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 99999, 1000)
		if err != nil {
			t.Fatalf("GetSummariesForWorkflow should clamp bounds, not error: %v", err)
		}

		_, _, err = store.GetSummariesForWorkflow(ctx, parentWorkflowID, -1, -1)
		if err != nil {
			t.Fatalf("GetSummariesForWorkflow should normalize negative values: %v", err)
		}
	})

	t.Run("TiedTimestampsDeterministicPagination", func(t *testing.T) {
		parentWorkflowID := "test-workflow-tied-timestamps"
		setup := setupTestOrchestration(t, pool, store, parentWorkflowID, withChildren(4))

		tiedTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		for _, childRunID := range setup.ChildRunIDs {
			_, err := pool.Exec(ctx, `
				UPDATE screentest_run_summaries SET test_timestamp = @ts WHERE run_id = @run_id`,
				pgx.NamedArgs{"ts": tiedTime, "run_id": childRunID})
			if err != nil {
				t.Fatalf("Failed to update timestamp: %v", err)
			}
		}

		page1, count, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 1, 2)
		if err != nil {
			t.Fatalf("Page 1 failed: %v", err)
		}
		if count != 4 {
			t.Fatalf("Expected count=4, got %d", count)
		}

		page2, _, err := store.GetSummariesForWorkflow(ctx, parentWorkflowID, 2, 2)
		if err != nil {
			t.Fatalf("Page 2 failed: %v", err)
		}

		if len(page1) != 2 || len(page2) != 2 {
			t.Fatalf("Expected 2 rows per page, got page1=%d page2=%d", len(page1), len(page2))
		}

		seen := make(map[int64]bool)
		for _, s := range page1 {
			seen[s.ID] = true
		}
		for _, s := range page2 {
			if seen[s.ID] {
				t.Errorf("Duplicate summary ID %d across pages", s.ID)
			}
			seen[s.ID] = true
		}
		if len(seen) != 4 {
			t.Errorf("Expected 4 unique IDs, got %d", len(seen))
		}

		if page1[0].ID > page1[1].ID {
			t.Errorf("Page 1 IDs not ascending: %d > %d", page1[0].ID, page1[1].ID)
		}
		if page2[0].ID > page2[1].ID {
			t.Errorf("Page 2 IDs not ascending: %d > %d", page2[0].ID, page2[1].ID)
		}
	})
}

func TestStore_GetResultsBySummaryIDPaginated_TiedSortColumns(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parsedResult := newTestParsedResult("tied-sort-run-001",
		withTestResults([]*parser.ParsedTest{
			{TestName: "test_a", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
			{TestName: "test_b", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
			{TestName: "test_c", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
			{TestName: "test_d", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
		}),
	)
	summaryID, err := store.StoreResult(ctx, parsedResult)
	if err != nil {
		t.Fatalf("StoreResult failed: %v", err)
	}

	t.Run("TiedStatusPagination", func(t *testing.T) {
		page1, err := store.GetResultsBySummaryIDPaginated(ctx, GetResultsBySummaryIDArgs{
			SummaryID:  summaryID,
			SortColumn: ColStatus,
			SortDir:    "asc",
			Page:       1,
			PageSize:   2,
		})
		if err != nil {
			t.Fatalf("Page 1 failed: %v", err)
		}

		page2, err := store.GetResultsBySummaryIDPaginated(ctx, GetResultsBySummaryIDArgs{
			SummaryID:  summaryID,
			SortColumn: ColStatus,
			SortDir:    "asc",
			Page:       2,
			PageSize:   2,
		})
		if err != nil {
			t.Fatalf("Page 2 failed: %v", err)
		}

		if page1.TotalCount != 4 {
			t.Errorf("Expected TotalCount=4, got %d", page1.TotalCount)
		}
		if len(page1.Rows) != 2 || len(page2.Rows) != 2 {
			t.Fatalf("Expected 2 rows per page, got page1=%d page2=%d", len(page1.Rows), len(page2.Rows))
		}

		seen := make(map[int64]bool)
		for _, r := range page1.Rows {
			seen[r.ID] = true
		}
		for _, r := range page2.Rows {
			if seen[r.ID] {
				t.Errorf("Duplicate result ID %d across pages", r.ID)
			}
			seen[r.ID] = true
		}

		if page1.Rows[0].ID > page1.Rows[1].ID {
			t.Errorf("Page 1 IDs not ascending: %d > %d", page1.Rows[0].ID, page1.Rows[1].ID)
		}
		if page2.Rows[0].ID > page2.Rows[1].ID {
			t.Errorf("Page 2 IDs not ascending: %d > %d", page2.Rows[0].ID, page2.Rows[1].ID)
		}
	})

	t.Run("DurationSortWithNullsLast", func(t *testing.T) {
		result, err := store.GetResultsBySummaryIDPaginated(ctx, GetResultsBySummaryIDArgs{
			SummaryID:  summaryID,
			SortColumn: ColDuration,
			SortDir:    "asc",
			Page:       1,
			PageSize:   10,
		})
		if err != nil {
			t.Fatalf("Duration sort failed: %v", err)
		}
		if result.TotalCount != 4 {
			t.Errorf("Expected 4 results, got %d", result.TotalCount)
		}
	})
}

func TestStore_GetFailedTestNamesForSummaries(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	t.Run("NoFailedTests", func(t *testing.T) {
		// Create a passing result
		parsedResult := newTestParsedResult("passing-run-001")
		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult failed: %v", err)
		}

		result, err := store.GetFailedTestNamesForSummaries(ctx, []int64{summaryID})
		if err != nil {
			t.Fatalf("GetFailedTestNamesForSummaries failed: %v", err)
		}

		if len(result) != 0 {
			t.Errorf("Expected empty map for passing tests, got %d entries", len(result))
		}
	})

	t.Run("MultipleSummariesWithFailures", func(t *testing.T) {
		result1 := newTestParsedResult("failed-run-001",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "healthcheck",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
				},
				{
					TestName: "nccl_test",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
				},
			}),
		)
		summaryID1, err := store.StoreResult(ctx, result1)
		if err != nil {
			t.Fatalf("StoreResult 1 failed: %v", err)
		}

		result2 := newTestParsedResult("failed-run-002",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "dcgm_diag",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-002"}},
				},
			}),
		)
		summaryID2, err := store.StoreResult(ctx, result2)
		if err != nil {
			t.Fatalf("StoreResult 2 failed: %v", err)
		}

		result3 := newTestParsedResult("passing-run-003")
		summaryID3, err := store.StoreResult(ctx, result3)
		if err != nil {
			t.Fatalf("StoreResult 3 failed: %v", err)
		}

		results, err := store.GetFailedTestNamesForSummaries(ctx, []int64{summaryID1, summaryID2, summaryID3})
		if err != nil {
			t.Fatalf("GetFailedTestNamesForSummaries failed: %v", err)
		}

		if names, ok := results[summaryID1]; !ok {
			t.Error("Summary 1 should be in results")
		} else if len(names) != 2 {
			t.Errorf("Summary 1 should have 2 failed tests, got %d", len(names))
		} else {
			if names[0] != "healthcheck" || names[1] != "nccl_test" {
				t.Errorf("Expected [healthcheck, nccl_test], got %v", names)
			}
		}

		if names, ok := results[summaryID2]; !ok {
			t.Error("Summary 2 should be in results")
		} else if len(names) != 1 {
			t.Errorf("Summary 2 should have 1 failed test, got %d", len(names))
		} else if names[0] != "dcgm_diag" {
			t.Errorf("Expected dcgm_diag, got %q", names[0])
		}

		if _, ok := results[summaryID3]; ok {
			t.Error("Summary 3 should not be in results (no failures)")
		}
	})

	t.Run("NonExistentSummaryIDs", func(t *testing.T) {
		result, err := store.GetFailedTestNamesForSummaries(ctx, []int64{999999, 999998})
		if err != nil {
			t.Fatalf("GetFailedTestNamesForSummaries failed: %v", err)
		}

		if len(result) != 0 {
			t.Errorf("Expected empty map for non-existent summaries, got %d entries", len(result))
		}
	})

	t.Run("InvalidIDsFiltered", func(t *testing.T) {
		parsedResult := newTestParsedResult("valid-run",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "failed_test",
					Status:   StatusFailed,
					Failures: []parser.ParsedFailure{
						{TestName: "failed_test", ErrorMessage: "error"},
					},
				},
			}),
		)
		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult failed: %v", err)
		}

		results, err := store.GetFailedTestNamesForSummaries(ctx, []int64{0, -1, summaryID, -999})
		if err != nil {
			t.Fatalf("GetFailedTestNamesForSummaries should filter invalid IDs: %v", err)
		}

		if len(results) != 1 {
			t.Errorf("Expected 1 result after filtering invalid IDs, got %d", len(results))
		}

		if _, ok := results[summaryID]; !ok {
			t.Error("Expected valid summary ID to be present")
		}
	})

	t.Run("DuplicateIDsDeduped", func(t *testing.T) {
		parsedResult := newTestParsedResult("dedup-run",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "failed_test",
					Status:   StatusFailed,
					Failures: []parser.ParsedFailure{
						{TestName: "failed_test", ErrorMessage: "error"},
					},
				},
			}),
		)
		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult failed: %v", err)
		}

		results, err := store.GetFailedTestNamesForSummaries(ctx, []int64{summaryID, summaryID, summaryID})
		if err != nil {
			t.Fatalf("GetFailedTestNamesForSummaries should dedupe IDs: %v", err)
		}

		if len(results) != 1 {
			t.Errorf("Expected 1 result after deduping, got %d", len(results))
		}
	})
}

func TestStore_GetTests_WithHistoryBridge(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parentWorkflowID := "parent-workflow-001"
	parentRunID := parentWorkflowID + "-parent-run"
	childRunID := "child-run-001"
	orchestrationID := time.Now().UnixNano()

	_, err := pool.Exec(ctx, `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
		VALUES (@tenant_uuid, @workflow_id, @run_id, 'test.star', 'test_workflow', '{}'::jsonb, 1)`,
		pgx.NamedArgs{
			"tenant_uuid": tenant.DefaultTenantUUID,
			"workflow_id": parentWorkflowID,
			"run_id":      parentRunID,
		})
	if err != nil {
		t.Fatalf("Failed to insert parent run: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, test_kind, event_type, workflow_id, run_id)
		VALUES (@tenant_uuid, @orchestration_id, 'orchestration', 'test', 'RUNNING', @workflow_id, @run_id)`,
		pgx.NamedArgs{
			"tenant_uuid":      tenant.DefaultTenantUUID,
			"orchestration_id": orchestrationID,
			"workflow_id":      parentWorkflowID,
			"run_id":           parentRunID,
		})
	if err != nil {
		t.Fatalf("Failed to insert orchestration history: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, phase_number, group_id, test_kind, event_type, workflow_id, run_id)
		VALUES (@tenant_uuid, @orchestration_id, 'group', 1, 'group-1', 'test', 'RUNNING', 'child-workflow-001', @run_id)`,
		pgx.NamedArgs{
			"tenant_uuid":      tenant.DefaultTenantUUID,
			"orchestration_id": orchestrationID,
			"run_id":           childRunID,
		})
	if err != nil {
		t.Fatalf("Failed to insert group history: %v", err)
	}

	failedStatus := StatusFailed
	parsedResult := newTestParsedResult(childRunID,
		withOverallPassed(false),
		withTestResults([]*parser.ParsedTest{
			{
				TestName:     "failed_test",
				Status:       StatusFailed,
				ArtifactPath: "s3://bucket/test/results.json",
				Nodes: []parser.ParsedNode{
					{Hostname: "test-node-001", HostStatus: &failedStatus},
				},
				Failures: []parser.ParsedFailure{
					{
						TestName:     "failed_test",
						ErrorMessage: "Test failed",
					},
				},
			},
		}),
	)
	_, err = store.StoreResult(ctx, parsedResult)
	if err != nil {
		t.Fatalf("Failed to store child result: %v", err)
	}

	// Query for failed tests
	result, err := store.GetTests(ctx, GetTestsOptions{
		StatusFilter: "FAILED",
	})
	if err != nil {
		t.Fatalf("GetTests failed: %v", err)
	}

	if len(result.Rows) != 1 {
		t.Fatalf("Expected 1 failed test row, got %d", len(result.Rows))
	}

	row := result.Rows[0]

	if row.WorkflowID == nil {
		t.Error("workflow_id should not be NULL for child runs")
	} else if *row.WorkflowID != parentWorkflowID {
		t.Errorf("Expected workflow_id=%q, got %q", parentWorkflowID, *row.WorkflowID)
	}

	if row.RunID != childRunID {
		t.Errorf("Expected run_id=%q, got %q", childRunID, row.RunID)
	}

	if row.Hostname != "test-node-001" {
		t.Errorf("Expected hostname=test-node-001, got %q", row.Hostname)
	}
	if row.TestName != "failed_test" {
		t.Errorf("Expected test_name=failed_test, got %q", row.TestName)
	}
	if row.HostStatus != "FAILED" {
		t.Errorf("Expected host_status=FAILED, got %q", row.HostStatus)
	}
}

func TestStore_GetTests_TagFilteringViaParentBridge(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	parentWorkflowID := "parent-workflow-tags"
	parentRunID := parentWorkflowID + "-parent-run"
	childRunID := "child-run-tags"
	orchestrationID := time.Now().UnixNano()

	_, err := pool.Exec(ctx, `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
		VALUES (@tenant_uuid, @workflow_id, @run_id, 'test.star', 'test_workflow', '{}'::jsonb, 1)`,
		pgx.NamedArgs{
			"tenant_uuid": tenant.DefaultTenantUUID,
			"workflow_id": parentWorkflowID,
			"run_id":      parentRunID,
		})
	if err != nil {
		t.Fatalf("Failed to insert parent run: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO screentest_tags (tenant_uuid, value) VALUES ($1, 'production'), ($1, 'gpu-cluster-1')
		ON CONFLICT (tenant_uuid, value) DO NOTHING`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("Failed to insert tags: %v", err)
	}

	var productionTagID, clusterTagID int64
	err = pool.QueryRow(ctx, `SELECT id FROM screentest_tags WHERE value = 'production'`).Scan(&productionTagID)
	if err != nil {
		t.Fatalf("Failed to get production tag ID: %v", err)
	}
	err = pool.QueryRow(ctx, `SELECT id FROM screentest_tags WHERE value = 'gpu-cluster-1'`).Scan(&clusterTagID)
	if err != nil {
		t.Fatalf("Failed to get cluster tag ID: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO screentest_run_tag (tenant_uuid, run_id, tag_id) VALUES (@tenant_uuid, @run_id, @tag_id1), (@tenant_uuid, @run_id, @tag_id2)`,
		pgx.NamedArgs{
			"tenant_uuid": tenant.DefaultTenantUUID,
			"run_id":      parentRunID,
			"tag_id1":     productionTagID,
			"tag_id2":     clusterTagID,
		})
	if err != nil {
		t.Fatalf("Failed to insert run tags: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, test_kind, event_type, workflow_id, run_id)
		VALUES (@tenant_uuid, @orchestration_id, 'orchestration', 'test', 'PASSED', @workflow_id, @run_id)`,
		pgx.NamedArgs{
			"tenant_uuid":      tenant.DefaultTenantUUID,
			"orchestration_id": orchestrationID,
			"workflow_id":      parentWorkflowID,
			"run_id":           parentRunID,
		})
	if err != nil {
		t.Fatalf("Failed to insert orchestration history: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, phase_number, group_id, test_kind, event_type, workflow_id, run_id)
		VALUES (@tenant_uuid, @orchestration_id, 'group', 1, 'group-1', 'test', 'PASSED', 'child-workflow-tags', @run_id)`,
		pgx.NamedArgs{
			"tenant_uuid":      tenant.DefaultTenantUUID,
			"orchestration_id": orchestrationID,
			"run_id":           childRunID,
		})
	if err != nil {
		t.Fatalf("Failed to insert group history: %v", err)
	}

	passedStatus := StatusPassed
	parsedResult := newTestParsedResult(childRunID,
		withOverallPassed(true),
		withTestResults([]*parser.ParsedTest{
			{
				TestName:     "passing_test",
				Status:       StatusPassed,
				ArtifactPath: "s3://bucket/test/results.json",
				Nodes: []parser.ParsedNode{
					{Hostname: "test-node-tag-001", HostStatus: &passedStatus},
				},
			},
		}),
	)
	_, err = store.StoreResult(ctx, parsedResult)
	if err != nil {
		t.Fatalf("Failed to store child result: %v", err)
	}

	result, err := store.GetTests(ctx, GetTestsOptions{
		TagsFilter: []string{"production"},
	})
	if err != nil {
		t.Fatalf("GetTests with tag filter failed: %v", err)
	}

	if len(result.Rows) != 1 {
		t.Fatalf("Expected 1 test row (child inherits parent tags via bridge), got %d", len(result.Rows))
	}

	row := result.Rows[0]
	if row.RunID != childRunID {
		t.Errorf("Expected run_id=%q, got %q", childRunID, row.RunID)
	}
	if row.TestName != "passing_test" {
		t.Errorf("Expected test_name=passing_test, got %q", row.TestName)
	}
	if len(row.Tags) != 2 {
		t.Errorf("Expected 2 tags (from parent), got %d", len(row.Tags))
	}

	result2, err := store.GetTests(ctx, GetTestsOptions{
		TagsFilter: []string{"gpu-cluster-1"},
	})
	if err != nil {
		t.Fatalf("GetTests with different tag filter failed: %v", err)
	}

	if len(result2.Rows) != 1 {
		t.Fatalf("Expected 1 test row for gpu-cluster-1 tag, got %d", len(result2.Rows))
	}

	result3, err := store.GetTests(ctx, GetTestsOptions{
		TagsFilter: []string{"nonexistent-tag"},
	})
	if err != nil {
		t.Fatalf("GetTests with nonexistent tag failed: %v", err)
	}

	if len(result3.Rows) != 0 {
		t.Errorf("Expected 0 rows for nonexistent tag, got %d", len(result3.Rows))
	}
}

// =============================================================================
// Tests for InsertNodeHealthHistory
// =============================================================================

func TestStore_InsertNodeHealthHistory_NilInput(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	ids, err := store.InsertNodeHealthHistory(ctx, nil)
	if err != nil {
		t.Fatalf("InsertNodeHealthHistory(ctx, nil) failed: %v", err)
	}
	if ids != nil {
		t.Errorf("InsertNodeHealthHistory(ctx, nil): ids = %v, want nil", ids)
	}
}

func TestStore_InsertNodeHealthHistory_EmptySlice(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	ids, err := store.InsertNodeHealthHistory(ctx, []*NodeHealthHistory{})
	if err != nil {
		t.Fatalf("InsertNodeHealthHistory(ctx, []*NodeHealthHistory{}) failed: %v", err)
	}
	if ids != nil {
		t.Errorf("InsertNodeHealthHistory(ctx, empty slice): ids = %v, want nil", ids)
	}
}

func TestStore_InsertNodeHealthHistory_SuccessWithReason(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	reason := "NCCL bandwidth below threshold"
	records := []*NodeHealthHistory{
		{DatacenterNodeID: "node-001", Health: NodeHealthFailed, Reason: &reason, OccurredAt: time.Now().UTC()},
	}

	ids, err := store.InsertNodeHealthHistory(ctx, records)
	if err != nil {
		t.Fatalf("InsertNodeHealthHistory() failed: %v", err)
	}
	if len(ids) != 1 {
		t.Fatalf("len(ids) = %d, want 1", len(ids))
	}
	if ids[0] == 0 {
		t.Error("ids[0] = 0, want non-zero")
	}

	var storedID int64
	var storedNodeID, storedHealth string
	var storedReason *string
	err = pool.QueryRow(ctx, `
		SELECT id, datacenter_node_id, health, reason
		FROM screentest_node_health_history
		WHERE id = $1`,
		ids[0],
	).Scan(&storedID, &storedNodeID, &storedHealth, &storedReason)
	if err != nil {
		t.Fatalf("failed to verify inserted record: %v", err)
	}
	if storedNodeID != "node-001" {
		t.Errorf("DatacenterNodeID = %q, want %q", storedNodeID, "node-001")
	}
	if storedHealth != "failed" {
		t.Errorf("Health = %q, want %q", storedHealth, "failed")
	}
	if storedReason == nil || *storedReason != reason {
		t.Errorf("Reason = %v, want %q", storedReason, reason)
	}
}

func TestStore_InsertNodeHealthHistory(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	reasonBatch := "batch test"

	type recordRecipe struct {
		DatacenterNodeID string
		Health           NodeHealth
		Reason           *string
	}

	tests := []struct {
		name        string
		recipes     []recordRecipe
		wantLen     int
		distinctIDs bool // when true, assert all returned ids are distinct
	}{
		{
			name: "single record with nil reason",
			recipes: []recordRecipe{
				{DatacenterNodeID: "node-002", Health: NodeHealthPassed, Reason: nil},
			},
			wantLen: 1,
		},
		{
			name: "reset health",
			recipes: []recordRecipe{
				{DatacenterNodeID: "node-003", Health: NodeHealthReset},
			},
			wantLen: 1,
		},
		{
			name: "multiple records",
			recipes: []recordRecipe{
				{DatacenterNodeID: "node-004", Health: NodeHealthPassed, Reason: &reasonBatch},
				{DatacenterNodeID: "node-005", Health: NodeHealthFailed, Reason: nil},
			},
			wantLen:     2,
			distinctIDs: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now().UTC()
			records := make([]*NodeHealthHistory, len(tt.recipes))
			for i, r := range tt.recipes {
				records[i] = &NodeHealthHistory{
					DatacenterNodeID: r.DatacenterNodeID,
					Health:           r.Health,
					Reason:           r.Reason,
					OccurredAt:       now,
				}
			}

			ids, err := store.InsertNodeHealthHistory(ctx, records)
			if err != nil {
				t.Fatalf("InsertNodeHealthHistory() failed: %v", err)
			}

			if len(ids) != tt.wantLen {
				t.Errorf("len(ids) = %d, want %d", len(ids), tt.wantLen)
			}
			for i := range ids {
				if ids[i] == 0 {
					t.Errorf("ids[%d] = 0, want non-zero", i)
				}
			}
			if tt.distinctIDs && tt.wantLen > 1 {
				seen := make(map[int64]struct{})
				for _, id := range ids {
					if _, ok := seen[id]; ok {
						t.Error("expected distinct IDs for multiple records")
						break
					}
					seen[id] = struct{}{}
				}
			}
		})
	}
}

// newMetricResult builds a ParsedResult with one test that has the given metrics.
func newMetricResult(runID string, metrics []parser.ParsedMetric) *parser.ParsedResult {
	return newTestParsedResult(runID, withTestResults([]*parser.ParsedTest{
		{
			TestName: "bandwidth_test",
			Status:   StatusPassed,
			Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
			Metrics:  metrics,
		},
	}))
}

func TestStore_InsertMetrics(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	hostname := "node-001"
	metricTime := time.Date(2025, 3, 15, 10, 30, 0, 0, time.UTC)
	metrics := []parser.ParsedMetric{
		{
			Hostname:      nil,
			MetricName:    "busbw",
			ValueText:     "450.5",
			ValueNumeric:  ptr(450.5),
			ValueType:     "number",
			Unit:          ptr("GB/s"),
			ExpectedValue: ptr(400.0),
			ThresholdMin:  ptr(400.0),
			Passed:        ptr(true),
			OccurredAt:    &metricTime,
		},
		{
			Hostname:     &hostname,
			MetricName:   "busbw",
			ValueText:    "430.2",
			ValueNumeric: ptr(430.2),
			ValueType:    "number",
			Unit:         ptr("GB/s"),
			ThresholdMin: ptr(400.0),
			Passed:       ptr(true),
		},
		{
			Hostname:     &hostname,
			MetricName:   "nvlink_ok",
			ValueText:    "true",
			ValueNumeric: ptr(1.0),
			ValueType:    "boolean",
			Unit:         nil,
			Passed:       nil, // no pass criteria defined
		},
		{
			Hostname:   &hostname,
			MetricName: "gpu_uuid",
			ValueText:  "GPU-abc123",
			ValueType:  "string",
			Unit:       nil,
			Passed:     nil, // no pass criteria defined
		},
	}

	summaryID, err := store.StoreResult(ctx, newMetricResult("run-metrics-001", metrics))
	if err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}

	rows, err := pool.Query(ctx, `
		SELECT id, summary_id, result_id, hostname, metric_name,
		       value_text, value_numeric, value_type, unit,
		       expected_value, threshold_min, threshold_max, value_delta, passed,
		       occurred_at, created_at
		FROM screentest_run_result_metrics
		WHERE summary_id = $1
		ORDER BY id`, summaryID)
	if err != nil {
		t.Fatalf("query metrics failed: %v", err)
	}
	stored, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[ScreentestMetric])
	if err != nil {
		t.Fatalf("collect metrics failed: %v", err)
	}

	if len(stored) != 4 {
		t.Fatalf("metric count = %d, want 4", len(stored))
	}

	testLevel := stored[0]
	if testLevel.MetricName != "busbw" {
		t.Errorf("MetricName = %q, want %q", testLevel.MetricName, "busbw")
	}
	if testLevel.Hostname != nil {
		t.Errorf("Hostname = %v, want nil", testLevel.Hostname)
	}
	if testLevel.ValueNumeric == nil || *testLevel.ValueNumeric != 450.5 {
		t.Errorf("ValueNumeric = %v, want 450.5", testLevel.ValueNumeric)
	}
	if testLevel.ExpectedValue == nil || *testLevel.ExpectedValue != 400.0 {
		t.Errorf("ExpectedValue = %v, want 400.0", testLevel.ExpectedValue)
	}
	if testLevel.Passed == nil || !*testLevel.Passed {
		t.Errorf("Passed = %v, want true (450.5 within [400, ∞))", testLevel.Passed)
	}
	if testLevel.OccurredAt == nil || !testLevel.OccurredAt.Equal(metricTime) {
		t.Errorf("OccurredAt = %v, want %v", testLevel.OccurredAt, metricTime)
	}

	perHost := stored[1]
	if perHost.Hostname == nil || *perHost.Hostname != hostname {
		t.Errorf("Hostname = %v, want %q", perHost.Hostname, hostname)
	}
	if perHost.ValueNumeric == nil || *perHost.ValueNumeric != 430.2 {
		t.Errorf("ValueNumeric = %v, want 430.2", perHost.ValueNumeric)
	}
	if perHost.OccurredAt != nil {
		t.Errorf("OccurredAt = %v, want nil", perHost.OccurredAt)
	}

	boolMetric := stored[2]
	if boolMetric.ValueType != "boolean" {
		t.Errorf("ValueType = %q, want %q", boolMetric.ValueType, "boolean")
	}
	if boolMetric.ValueNumeric == nil || *boolMetric.ValueNumeric != 1.0 {
		t.Errorf("ValueNumeric = %v, want 1.0", boolMetric.ValueNumeric)
	}
	if boolMetric.Unit != nil {
		t.Errorf("Unit = %v, want nil", boolMetric.Unit)
	}

	strMetric := stored[3]
	if strMetric.ValueType != "string" {
		t.Errorf("ValueType = %q, want %q", strMetric.ValueType, "string")
	}
	if strMetric.ValueNumeric != nil {
		t.Errorf("ValueNumeric = %v, want nil", strMetric.ValueNumeric)
	}
	if strMetric.Unit != nil {
		t.Errorf("Unit = %v, want nil", strMetric.Unit)
	}
	if strMetric.ExpectedValue != nil {
		t.Errorf("ExpectedValue = %v, want nil (no expected set)", strMetric.ExpectedValue)
	}
}

func TestStore_InsertMetrics_Idempotent(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	metrics := []parser.ParsedMetric{{
		MetricName:   "gpu_temp",
		ValueText:    "72",
		ValueNumeric: ptr(72.0),
		ValueType:    "number",
		Unit:         ptr("°C"),
		Passed:       nil, // no pass criteria defined
	}}

	result := newMetricResult("run-idem-001", metrics)
	summaryID, err := store.StoreResult(ctx, result)
	if err != nil {
		t.Fatalf("first StoreResult() failed: %v", err)
	}

	summaryID2, err := store.StoreResult(ctx, result)
	if err != nil {
		t.Fatalf("second StoreResult() failed: %v", err)
	}
	if summaryID != summaryID2 {
		t.Errorf("summaryID changed: %d → %d", summaryID, summaryID2)
	}

	var count int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM screentest_run_result_metrics WHERE summary_id = $1", summaryID).Scan(&count); err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	if count != 1 {
		t.Errorf("metric count = %d, want 1 (idempotent re-insert must not duplicate)", count)
	}
}

func TestStore_InsertMetrics_NoMetrics(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	// no metrics — insertMetrics must be a no-op for v1 results
	result := newTestParsedResult("run-no-metrics-001")
	summaryID, err := store.StoreResult(ctx, result)
	if err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}

	var count int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM screentest_run_result_metrics WHERE summary_id = $1", summaryID).Scan(&count); err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	if count != 0 {
		t.Errorf("metric count = %d, want 0", count)
	}
}

// =============================================================================
// Tests for deduplicateInt64s
// =============================================================================

func TestDeduplicateInt64s(t *testing.T) {
	t.Run("RemovesDuplicates", func(t *testing.T) {
		result, err := deduplicateInt64s([]int64{1, 2, 1, 3, 2}, 0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result) != 3 {
			t.Errorf("expected 3 unique IDs, got %d: %v", len(result), result)
		}
	})

	t.Run("FiltersNonPositive", func(t *testing.T) {
		result, err := deduplicateInt64s([]int64{0, -1, 1, -5, 2}, 0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result) != 2 {
			t.Errorf("expected 2 positive IDs, got %d: %v", len(result), result)
		}
	})

	t.Run("ZeroMaxSizeNoLimit", func(t *testing.T) {
		// maxSize=0 means no cap — 2001 IDs should succeed.
		ids := make([]int64, 2001)
		for i := range ids {
			ids[i] = int64(i + 1)
		}
		result, err := deduplicateInt64s(ids, 0)
		if err != nil {
			t.Fatalf("expected no error with maxSize=0, got: %v", err)
		}
		if len(result) != 2001 {
			t.Errorf("expected 2001 IDs, got %d", len(result))
		}
	})

	t.Run("MaxSizeEnforced", func(t *testing.T) {
		ids := []int64{1, 2, 3}
		_, err := deduplicateInt64s(ids, 2)
		if err == nil {
			t.Error("expected error when count exceeds maxSize, got nil")
		}
	})

	t.Run("EmptyInput", func(t *testing.T) {
		result, err := deduplicateInt64s([]int64{}, 0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected empty result, got %d entries", len(result))
		}
	})
}

// =============================================================================
// Tests for GetResults
// =============================================================================

func TestStore_GetResults(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	t.Run("EmptyInput", func(t *testing.T) {
		result, err := store.GetResults(ctx, []int64{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected empty map, got %d entries", len(result))
		}
	})

	t.Run("NonExistentIDs", func(t *testing.T) {
		result, err := store.GetResults(ctx, []int64{999999, 999998})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected empty map for non-existent IDs, got %d entries", len(result))
		}
	})

	t.Run("MultipleSummaries", func(t *testing.T) {
		result1 := newTestParsedResult("get-results-run-001",
			withTestResults([]*parser.ParsedTest{
				{TestName: "test_a", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
				{TestName: "test_b", Status: StatusFailed, Nodes: []parser.ParsedNode{{Hostname: "node-001"}}},
			}),
		)
		summaryID1, err := store.StoreResult(ctx, result1)
		if err != nil {
			t.Fatalf("StoreResult 1 failed: %v", err)
		}

		result2 := newTestParsedResult("get-results-run-002",
			withTestResults([]*parser.ParsedTest{
				{TestName: "test_c", Status: StatusPassed, Nodes: []parser.ParsedNode{{Hostname: "node-002"}}},
			}),
		)
		summaryID2, err := store.StoreResult(ctx, result2)
		if err != nil {
			t.Fatalf("StoreResult 2 failed: %v", err)
		}

		resultsMap, err := store.GetResults(ctx, []int64{summaryID1, summaryID2})
		if err != nil {
			t.Fatalf("GetResults failed: %v", err)
		}

		if len(resultsMap[summaryID1]) != 2 {
			t.Errorf("summary 1: expected 2 results, got %d", len(resultsMap[summaryID1]))
		}
		if len(resultsMap[summaryID2]) != 1 {
			t.Errorf("summary 2: expected 1 result, got %d", len(resultsMap[summaryID2]))
		}

		// Verify results carry correct summaryID and are not cross-contaminated.
		for _, r := range resultsMap[summaryID1] {
			if r.SummaryID != summaryID1 {
				t.Errorf("result summary_id mismatch: got %d, want %d", r.SummaryID, summaryID1)
			}
		}
		for _, r := range resultsMap[summaryID2] {
			if r.SummaryID != summaryID2 {
				t.Errorf("result summary_id mismatch: got %d, want %d", r.SummaryID, summaryID2)
			}
		}
	})

	t.Run("InvalidIDsFiltered", func(t *testing.T) {
		parsedResult := newTestParsedResult("get-results-filter-run")
		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult failed: %v", err)
		}

		// Mix of valid, zero, and negative IDs — only summaryID should match.
		result, err := store.GetResults(ctx, []int64{0, -1, summaryID})
		if err != nil {
			t.Fatalf("GetResults failed: %v", err)
		}
		if len(result[summaryID]) != 1 {
			t.Errorf("expected 1 result for valid ID, got %d", len(result[summaryID]))
		}
	})

	t.Run("LargeBatchNoError", func(t *testing.T) {
		// Verify no batch size cap — 201 non-existent IDs should return empty map.
		// Use a high offset to avoid colliding with auto-increment IDs from earlier subtests.
		ids := make([]int64, 201)
		for i := range ids {
			ids[i] = int64(i + 1000000)
		}
		result, err := store.GetResults(ctx, ids)
		if err != nil {
			t.Errorf("expected no error for large batch, got: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected empty map for non-existent IDs, got %d entries", len(result))
		}
	})
}

// =============================================================================
// Tests for GetFailures
// =============================================================================

func TestStore_GetFailures(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	t.Run("EmptyInput", func(t *testing.T) {
		result, err := store.GetFailures(ctx, []int64{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected empty map, got %d entries", len(result))
		}
	})

	t.Run("NoFailures", func(t *testing.T) {
		parsedResult := newTestParsedResult("failures-none-run")
		summaryID, err := store.StoreResult(ctx, parsedResult)
		if err != nil {
			t.Fatalf("StoreResult failed: %v", err)
		}
		result, err := store.GetFailures(ctx, []int64{summaryID})
		if err != nil {
			t.Fatalf("GetFailures failed: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected empty map for passing run, got %d entries", len(result))
		}
	})

	t.Run("MultipleSummaries", func(t *testing.T) {
		errMsg1a := "bandwidth low"
		errMsg1b := "timeout"
		errMsg2 := "GPU error"

		result1 := newTestParsedResult("failures-multi-run-001",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "nccl_test",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-001"}},
					Failures: []parser.ParsedFailure{
						{TestName: "nccl_test", ErrorMessage: errMsg1a},
						{TestName: "nccl_test", ErrorMessage: errMsg1b},
					},
				},
			}),
		)
		summaryID1, err := store.StoreResult(ctx, result1)
		if err != nil {
			t.Fatalf("StoreResult 1 failed: %v", err)
		}

		result2 := newTestParsedResult("failures-multi-run-002",
			withOverallPassed(false),
			withTestResults([]*parser.ParsedTest{
				{
					TestName: "gpu_test",
					Status:   StatusFailed,
					Nodes:    []parser.ParsedNode{{Hostname: "node-002"}},
					Failures: []parser.ParsedFailure{
						{TestName: "gpu_test", ErrorMessage: errMsg2},
					},
				},
			}),
		)
		summaryID2, err := store.StoreResult(ctx, result2)
		if err != nil {
			t.Fatalf("StoreResult 2 failed: %v", err)
		}

		failuresMap, err := store.GetFailures(ctx, []int64{summaryID1, summaryID2})
		if err != nil {
			t.Fatalf("GetFailures failed: %v", err)
		}

		if len(failuresMap[summaryID1]) != 2 {
			t.Errorf("summary 1: expected 2 failures, got %d", len(failuresMap[summaryID1]))
		}
		if len(failuresMap[summaryID2]) != 1 {
			t.Errorf("summary 2: expected 1 failure, got %d", len(failuresMap[summaryID2]))
		}

		// Verify failures are not cross-contaminated between summaries.
		for _, f := range failuresMap[summaryID1] {
			if f.ErrorMessage != errMsg1a && f.ErrorMessage != errMsg1b {
				t.Errorf("summary 1: unexpected failure message %q", f.ErrorMessage)
			}
		}
		if failuresMap[summaryID2][0].ErrorMessage != errMsg2 {
			t.Errorf("summary 2: expected %q, got %q", errMsg2, failuresMap[summaryID2][0].ErrorMessage)
		}
	})
}

func TestStore_GetScreenTestReports(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	const (
		workflowID    = "test-workflow"
		hostname      = "test-hostname"
		failedStatus  = "FAILED"
		passedStatus  = "PASSED"
		metricsPerRow = 3
	)
	runIDs := []string{"test-run-id-1", "test-run-id-2"}
	testNames := []string{"test-name-1", "test-name-2", "test-name-3", "test-name-4"}
	summaryIDs := []int64{1, 2}
	resultIDs := []int64{1, 2, 3, 4}
	// result i+1 belongs to summary: result 1,4 -> summary 1; result 2,3 -> summary 2
	resultSummaryID := []int64{1, 2, 2, 1}

	exec := func(t *testing.T, query string, args pgx.NamedArgs, msg string) {
		t.Helper()
		_, err := pool.Exec(ctx, query, args)
		if err != nil {
			t.Fatalf("%s: %v", msg, err)
		}
	}

	// screentest_runs: 2 runs for the workflow
	for _, runID := range runIDs {
		exec(t, `
			INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests, requested_by)
			VALUES (@tenant_uuid, @workflow_id, @run_id, @script_name, @entrypoint_name, @node_selection, @max_parallel_tests, @requested_by)
		`, pgx.NamedArgs{
			"tenant_uuid": tenant.DefaultTenantUUID,
			"workflow_id": workflowID, "run_id": runID,
			"script_name": "test-script.star", "entrypoint_name": "test_entrypoint",
			"node_selection": `{"cluster_id": "test-cluster"}`, "max_parallel_tests": 1, "requested_by": "test-user",
		}, "insert screentest_run")
	}

	// screentest_run_summaries: one SNST summary per run (IDs 1, 2)
	for _, runID := range runIDs {
		exec(t, `
			INSERT INTO screentest_run_summaries (tenant_uuid, run_id, test_type, test_timestamp, schema_version, result_path, overall_passed)
			VALUES (@tenant_uuid, @run_id, @test_type, @test_timestamp, @schema_version, @result_path, @overall_passed)
		`, pgx.NamedArgs{
			"tenant_uuid": tenant.DefaultTenantUUID,
			"run_id":      runID, "test_type": TestTypeSNST, "test_timestamp": time.Now(),
			"schema_version": "1.0", "result_path": "test-result-path", "overall_passed": true,
		}, fmt.Sprintf("insert screentest_run_summary for runID %s", runID))
	}

	// screentest_run_results: 4 results (IDs 1..4), all failed with failure_reason
	for i := 0; i < 4; i++ {
		exec(t, `
			INSERT INTO screentest_run_results (tenant_uuid, summary_id, test_name, artifact_path, status, failure_reason)
			VALUES (@tenant_uuid, @summary_id, @test_name, @artifact_path, @status, @failure_reason)
		`, pgx.NamedArgs{
			"tenant_uuid": tenant.DefaultTenantUUID,
			"summary_id":  summaryIDs[resultSummaryID[i]-1], "test_name": testNames[i],
			"artifact_path": "test-artifact-path", "status": failedStatus, "failure_reason": "test-failure-message",
		}, fmt.Sprintf("insert screentest_run_result %d", i+1))
	}

	// screentest_history: orchestration + one group row per run (child_runs bridge)
	historyRow := func(entityType, runID string) pgx.NamedArgs {
		return pgx.NamedArgs{
			"tenant_uuid":      tenant.DefaultTenantUUID,
			"orchestration_id": 1, "entity_type": entityType,
			"test_kind": "test-test-kind", "event_type": "PASSED", "workflow_id": workflowID,
			"run_id": runID, "phase_number": 1, "group_id": "test-group-id", "hostname": hostname,
		}
	}
	exec(t, `INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, test_kind, event_type, workflow_id, run_id, phase_number, group_id, hostname)
		VALUES (@tenant_uuid, @orchestration_id, @entity_type, @test_kind, @event_type, @workflow_id, @run_id, @phase_number, @group_id, @hostname)`,
		historyRow("orchestration", runIDs[0]), "insert screentest_history orchestration")
	for _, runID := range runIDs {
		exec(t, `INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, test_kind, event_type, workflow_id, run_id, phase_number, group_id, hostname)
			VALUES (@tenant_uuid, @orchestration_id, @entity_type, @test_kind, @event_type, @workflow_id, @run_id, @phase_number, @group_id, @hostname)`,
			historyRow("group", runID), "insert screentest_history group")
	}

	// screentest_run_results_nodes: one row per result for this hostname
	hostStatuses := []string{failedStatus, passedStatus, passedStatus, passedStatus}
	for i, resultID := range resultIDs {
		exec(t, `INSERT INTO screentest_run_results_nodes (tenant_uuid, result_id, hostname, host_status) VALUES (@tenant_uuid, @result_id, @hostname, @host_status)`,
			pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "result_id": resultID, "hostname": hostname, "host_status": hostStatuses[i]},
			fmt.Sprintf("insert screentest_run_results_nodes resultID %d", resultID))
	}

	// screentest_run_result_metrics: metricsPerRow metrics per result (hostname NULL = test-level)
	metricArgs := pgx.NamedArgs{
		"metric_name": "test-metric-name", "value_text": "test-value-text", "value_numeric": 1.0, "value_type": "number",
		"unit": "test-unit", "threshold_min": 1.0, "threshold_max": 2.0, "value_delta": 1.0,
	}
	for i := 0; i < metricsPerRow; i++ {
		for j, resultID := range resultIDs {
			args := pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "result_id": resultID, "summary_id": summaryIDs[resultSummaryID[j]-1], "passed": j < 3}
			for k, v := range metricArgs {
				args[k] = v
			}
			exec(t, `INSERT INTO screentest_run_result_metrics (tenant_uuid, result_id, summary_id, metric_name, value_text, value_numeric, value_type, unit, threshold_min, threshold_max, value_delta, passed)
				VALUES (@tenant_uuid, @result_id, @summary_id, @metric_name, @value_text, @value_numeric, @value_type, @unit, @threshold_min, @threshold_max, @value_delta, @passed)`,
				args, fmt.Sprintf("insert metric for resultID %d", resultID))
		}
	}

	// screentest_test_failures: one failure per result
	for _, resultID := range resultIDs {
		exec(t, `INSERT INTO screentest_test_failures (tenant_uuid, result_id, test_name, error_message) VALUES (@tenant_uuid, @result_id, @test_name, @error_message)`,
			pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "result_id": resultID, "test_name": "test-name", "error_message": "test-failure-message"},
			fmt.Sprintf("insert screentest_test_failures resultID %d", resultID))
	}

	testNamesSet := make(map[string]bool)
	for _, n := range testNames {
		testNamesSet[n] = true
	}

	validateReports := func(t *testing.T, reports []*ScreenTestResultReport) {
		t.Helper()
		for _, r := range reports {
			if r.Hostname != hostname {
				t.Errorf("expected hostname: got %q, want %q", r.Hostname, hostname)
			}
			if len(r.Metrics) != metricsPerRow {
				t.Errorf("expected metrics length: got %d, want %d", len(r.Metrics), metricsPerRow)
			}
			for _, m := range r.Metrics {
				if m.MetricName != "test-metric-name" {
					t.Errorf("expected metric name: got %q, want test-metric-name", m.MetricName)
				}
				if m.ValueText != "test-value-text" {
					t.Errorf("expected value text: got %q, want test-value-text", m.ValueText)
				}
			}
			if len(r.Failures) != 1 {
				t.Errorf("expected failures length: got %d, want 1", len(r.Failures))
			} else if r.Failures[0].ErrorMessage != "test-failure-message" {
				t.Errorf("expected failure message: got %q, want test-failure-message", r.Failures[0].ErrorMessage)
				if r.Failures[0].TestName != "test-name" {
					t.Errorf("expected test name: got %q, want test-name", r.Failures[0].TestName)
				}
			}
			if !testNamesSet[r.TestName] {
				t.Errorf("expected test name: got %q, want one of %v", r.TestName, testNames)
			}
			if r.Status != failedStatus {
				t.Errorf("expected status: got %q, want %q", r.Status, failedStatus)
			}
			if r.ArtifactPath != "test-artifact-path" {
				t.Errorf("expected artifact path: got %q, want test-artifact-path", r.ArtifactPath)
			}
			if r.Overridden {
				t.Error("expected overridden: got true, want false")
			}
			if r.FailureReason != "test-failure-message" {
				t.Errorf("expected failure reason: got %q, want test-failure-message", r.FailureReason)
			}
		}
	}

	// Exercise GetScreenTestReports pagination
	// Things to check:
	// - There should be 2 pages and each has 2 rows
	// - The first page should have the first 2 rows and the second page should have the last 2 rows
	// - The next cursor should be non-empty and the page count should be 2
	// - The has_more flag should be true and the next cursor should be non-empty
	// - The page count should be 2 and the has_more flag should be false
	// - The next cursor should be empty
	// - The page count should be 0
	// - The has_more flag should be false
	// - The next cursor should be empty
	firstPage, err := store.GetScreenTestReports(ctx, &GetScreenTestReportsOptions{
		Hostname: hostname, WorkflowID: workflowID, PageSize: 2, Cursor: "",
		TestType: []string{TestTypeSNST},
	})
	if err != nil {
		t.Fatalf("failed to get first page of screen test reports: %v", err)
	}
	if firstPage.PageCount != 2 {
		t.Fatalf("expected first page count: got %d, want 2", firstPage.PageCount)
	}
	if !firstPage.HasMore {
		t.Fatal("expected first page has_more: got false, want true")
	}
	if firstPage.NextCursor == "" {
		t.Fatal("expected non-empty next cursor on first page")
	}
	validateReports(t, firstPage.Reports)

	secondPage, err := store.GetScreenTestReports(ctx, &GetScreenTestReportsOptions{
		Hostname: hostname, WorkflowID: workflowID, PageSize: 2, Cursor: firstPage.NextCursor,
		TestType: []string{TestTypeSNST},
	})
	if err != nil {
		t.Fatalf("failed to get second page of screen test reports: %v", err)
	}
	if secondPage.PageCount != 2 {
		t.Fatalf("expected second page count: got %d, want 2", secondPage.PageCount)
	}
	if secondPage.HasMore {
		t.Fatal("expected second page has_more: got true, want false")
	}
	if secondPage.NextCursor != "" {
		t.Fatalf("expected empty next cursor on second page: got %q", secondPage.NextCursor)
	}
	validateReports(t, secondPage.Reports)

	firstPageNames := make(map[string]bool)
	for _, r := range firstPage.Reports {
		firstPageNames[r.TestName] = true
	}
	combinedNames := make(map[string]bool)
	for _, r := range firstPage.Reports {
		combinedNames[r.TestName] = true
	}
	for _, r := range secondPage.Reports {
		if firstPageNames[r.TestName] {
			t.Fatalf("expected no overlap between pages, found duplicate test name %q", r.TestName)
		}
		combinedNames[r.TestName] = true
	}
	if len(combinedNames) != 4 {
		t.Fatalf("expected 4 unique reports across two pages, got %d", len(combinedNames))
	}

	empty, err := store.GetScreenTestReports(ctx, &GetScreenTestReportsOptions{
		Hostname: hostname, WorkflowID: workflowID, PageSize: 2, Cursor: "",
		TestType: []string{TestTypeMNST},
	})
	if err != nil {
		t.Fatalf("GetScreenTestReports MNST-only filter: %v", err)
	}
	if empty.PageCount != 0 {
		t.Fatalf("MNST filter over SNST summaries: want 0 rows, got %d", empty.PageCount)
	}
}

func TestEncodeSingleNodeCursor(t *testing.T) {
	tests := []struct {
		name string
		c    TestReportCursor
	}{
		{
			name: "status sort",
			c: TestReportCursor{
				SortColumn: ColStatus,
				SortDir:    "asc",
				SortValue:  "FAILED",
				ID:         6,
			},
		},
		{
			name: "test name with colon and comma in value",
			c: TestReportCursor{
				SortColumn: ColTestName,
				SortDir:    "desc",
				SortValue:  "id:1,status:PASSED",
				ID:         1,
			},
		},
		{
			name: "sort value with comma and quote",
			c: TestReportCursor{
				SortColumn: ColTestName,
				SortDir:    "asc",
				SortValue:  `a,b"x"`,
				ID:         2,
			},
		},
		{
			name: "start time",
			c: TestReportCursor{
				SortColumn: ColStartTime,
				SortDir:    "desc",
				SortValue:  "2026-03-03T12:00:00.000000001Z",
				ID:         42,
			},
		},
		{
			name: "end time null sentinel",
			c: TestReportCursor{
				SortColumn: ColEndTime,
				SortDir:    "asc",
				SortValue:  nullTimestampSentinel,
				ID:         99,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := encodeTestReportCursor(tt.c)
			if err != nil {
				t.Fatalf("encodeSingleNodeCursor: %v", err)
			}
			if got == "" {
				t.Errorf("expected non-empty cursor: got %q", got)
			}
			decoded, err := decodeTestReportCursor(got)
			if err != nil {
				t.Fatalf("decodeSingleNodeCursor: %v", err)
			}
			if !reflect.DeepEqual(decoded, tt.c) {
				t.Errorf("decoded: got %+v, want %+v", decoded, tt.c)
			}
		})
	}
}

func TestTestReportCursor_scopeRoundTrip(t *testing.T) {
	c := TestReportCursor{
		WorkflowID: "wf-1",
		Hostname:   "h1",
		TestTypes:  []string{TestTypeSNST},
		Filters:    map[string]string{ColStatus: "PASSED,FAILED", ColTestName: "foo"},
		SortColumn: ColTestName,
		SortDir:    "asc",
		SortValue:  "t",
		ID:         7,
	}
	enc, err := encodeTestReportCursor(c)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	dec, err := decodeTestReportCursor(enc)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(dec, c) {
		t.Errorf("round-trip\ngot  %+v\nwant %+v", dec, c)
	}
}

func TestEncodeSingleNodeCursor_zeroValueDecodeRejects(t *testing.T) {
	encoded, err := encodeTestReportCursor(TestReportCursor{})
	if err != nil {
		t.Fatalf("encodeSingleNodeCursor: %v", err)
	}
	if encoded == "" {
		t.Fatal("expected non-empty encoding for zero struct")
	}
	_, err = decodeTestReportCursor(encoded)
	if err == nil {
		t.Fatal("expected decode error for empty sort_column")
	}
}

func TestDecodeSingleNodeCursor(t *testing.T) {
	unknownColCursor, err := encodeTestReportCursor(TestReportCursor{
		SortColumn: ColDuration,
		SortDir:    "asc",
		SortValue:  "",
		ID:         0,
	})
	if err != nil {
		t.Fatalf("encodeSingleNodeCursor: %v", err)
	}

	encoded, err := encodeTestReportCursor(TestReportCursor{
		SortColumn: ColStatus,
		SortDir:    "asc",
		SortValue:  "6",
		ID:         1,
	})
	if err != nil {
		t.Fatalf("encodeSingleNodeCursor: %v", err)
	}

	tests := []struct {
		name    string
		cursor  string
		want    TestReportCursor
		wantErr bool
	}{
		{"empty string", "", TestReportCursor{}, true},
		{
			"valid",
			encoded,
			TestReportCursor{
				SortColumn: ColStatus,
				SortDir:    "asc",
				SortValue:  "6",
				ID:         1,
			},
			false,
		},
		{"invalid base64", "!!!", TestReportCursor{}, true},
		{
			"valid base64 not JSON object",
			base64.URLEncoding.EncodeToString([]byte(`"not object"`)),
			TestReportCursor{},
			true,
		},
		{"unknown sort column", unknownColCursor, TestReportCursor{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeTestReportCursor(tt.cursor)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error: got %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

// =============================================================================
// Tenant isolation tests
// =============================================================================

func ctxWithTenantUUID(tenantUUID uuid.UUID) context.Context {
	return tenantcontext.WithTenantUUIDInContext(context.Background(), tenantUUID.String())
}

// seedTenantRun inserts a screentest_runs row. run_id is only unique per
// tenant (compound PK), so tests can seed the same run_id under two tenants.
func seedTenantRun(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, runID string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
		VALUES ($1, $2, $3, 'test.star', 'test_fn', '{}', 1)`, tenantUUID, "wf-"+runID, runID); err != nil {
		t.Fatalf("seed run %s: %v", runID, err)
	}
}

// seedTenantTag inserts a screentest_tags row with an explicit id. Tag ids
// are only unique per tenant (compound PK), so explicit ids let tests force
// the cross-tenant id collisions that BIGSERIAL would never produce on its
// own.
func seedTenantTag(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, tagID int64, value string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO screentest_tags (tenant_uuid, id, value) VALUES ($1, $2, $3)`, tenantUUID, tagID, value); err != nil {
		t.Fatalf("seed tag %s: %v", value, err)
	}
}

// tagTenantRun attaches an existing tag to an existing run.
func tagTenantRun(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, runID string, tagID int64) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO screentest_run_tag (tenant_uuid, run_id, tag_id) VALUES ($1, $2, $3)`, tenantUUID, runID, tagID); err != nil {
		t.Fatalf("tag run %s with %d: %v", runID, tagID, err)
	}
}

func TestStore_GetNodeHealthHistory_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()

	for _, tc := range []struct {
		tenant uuid.UUID
		health string
	}{
		{tenantA, "passed"},
		{tenantB, "failed"},
	} {
		if _, err := pool.Exec(context.Background(), `
			INSERT INTO screentest_node_health_history (tenant_uuid, datacenter_node_id, health)
			VALUES ($1, 'isolation-node', $2)`, tc.tenant, tc.health); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	rowsA, err := store.GetNodeHealthHistory(ctxWithTenantUUID(tenantA), 0, 100)
	if err != nil {
		t.Fatalf("tenantA: %v", err)
	}
	rowsB, err := store.GetNodeHealthHistory(ctxWithTenantUUID(tenantB), 0, 100)
	if err != nil {
		t.Fatalf("tenantB: %v", err)
	}

	if len(rowsA) != 1 || rowsA[0].Health != NodeHealthPassed {
		t.Errorf("tenantA: got %d rows with health %q, want 1 row %q", len(rowsA), func() string {
			if len(rowsA) > 0 {
				return string(rowsA[0].Health)
			}
			return ""
		}(), NodeHealthPassed)
	}
	if len(rowsB) != 1 || rowsB[0].Health != NodeHealthFailed {
		t.Errorf("tenantB: got %d rows with health %q, want 1 row %q", len(rowsB), func() string {
			if len(rowsB) > 0 {
				return string(rowsB[0].Health)
			}
			return ""
		}(), NodeHealthFailed)
	}
}

func TestStore_InsertNodeHealthHistory_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()
	reason := "isolation test"

	for _, tc := range []struct {
		tenant uuid.UUID
		health NodeHealth
	}{
		{tenantA, NodeHealthPassed},
		{tenantB, NodeHealthFailed},
	} {
		_, err := store.InsertNodeHealthHistory(ctxWithTenantUUID(tc.tenant), []*NodeHealthHistory{
			{DatacenterNodeID: "isolation-node", Health: tc.health, Reason: &reason, OccurredAt: time.Now().UTC()},
		})
		if err != nil {
			t.Fatalf("insert tenant %s: %v", tc.tenant, err)
		}
	}

	rowsA, err := store.GetNodeHealthHistory(ctxWithTenantUUID(tenantA), 0, 100)
	if err != nil {
		t.Fatalf("tenantA query: %v", err)
	}
	rowsB, err := store.GetNodeHealthHistory(ctxWithTenantUUID(tenantB), 0, 100)
	if err != nil {
		t.Fatalf("tenantB query: %v", err)
	}

	if len(rowsA) != 1 || rowsA[0].Health != NodeHealthPassed {
		t.Errorf("tenantA: got %d rows health=%q, want 1 row %q", len(rowsA), func() string {
			if len(rowsA) > 0 {
				return string(rowsA[0].Health)
			}
			return ""
		}(), NodeHealthPassed)
	}
	if len(rowsB) != 1 || rowsB[0].Health != NodeHealthFailed {
		t.Errorf("tenantB: got %d rows health=%q, want 1 row %q", len(rowsB), func() string {
			if len(rowsB) > 0 {
				return string(rowsB[0].Health)
			}
			return ""
		}(), NodeHealthFailed)
	}
}

func TestStore_GetMaxNodeHealthHistoryID_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()

	// Seed history IDs used as FK targets in screentest_node_health.
	for _, id := range []int64{1001, 1002} {
		if _, err := pool.Exec(context.Background(), `
			INSERT INTO screentest_node_health_history (tenant_uuid, id, datacenter_node_id, health)
			VALUES ($1, $2, 'maxid-node', 'passed')`, tenant.DefaultTenantUUID, id); err != nil {
			t.Fatalf("seed history id=%d: %v", id, err)
		}
	}

	now := time.Now().Truncate(time.Microsecond)
	if err := store.UpsertNodeHealth(ctxWithTenantUUID(tenantA), []*NodeHealthHistory{
		{ID: 1001, DatacenterNodeID: "maxid-node", Health: NodeHealthPassed, OccurredAt: now},
	}); err != nil {
		t.Fatalf("upsert tenantA: %v", err)
	}
	if err := store.UpsertNodeHealth(ctxWithTenantUUID(tenantB), []*NodeHealthHistory{
		{ID: 1002, DatacenterNodeID: "maxid-node", Health: NodeHealthPassed, OccurredAt: now},
	}); err != nil {
		t.Fatalf("upsert tenantB: %v", err)
	}

	maxA, err := store.GetMaxNodeHealthHistoryID(ctxWithTenantUUID(tenantA))
	if err != nil {
		t.Fatalf("tenantA: %v", err)
	}
	maxB, err := store.GetMaxNodeHealthHistoryID(ctxWithTenantUUID(tenantB))
	if err != nil {
		t.Fatalf("tenantB: %v", err)
	}

	if maxA != 1001 {
		t.Errorf("tenantA max = %d, want 1001", maxA)
	}
	if maxB != 1002 {
		t.Errorf("tenantB max = %d, want 1002", maxB)
	}
}

func TestStore_UpsertNodeHealth_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()

	for _, id := range []int64{2001, 2002} {
		if _, err := pool.Exec(context.Background(), `
			INSERT INTO screentest_node_health_history (tenant_uuid, id, datacenter_node_id, health)
			VALUES ($1, $2, 'shared-node', 'passed')`, tenant.DefaultTenantUUID, id); err != nil {
			t.Fatalf("seed history id=%d: %v", id, err)
		}
	}

	now := time.Now().Truncate(time.Microsecond)
	if err := store.UpsertNodeHealth(ctxWithTenantUUID(tenantA), []*NodeHealthHistory{
		{ID: 2001, DatacenterNodeID: "shared-node", Health: NodeHealthPassed, OccurredAt: now},
	}); err != nil {
		t.Fatalf("upsert tenantA: %v", err)
	}
	if err := store.UpsertNodeHealth(ctxWithTenantUUID(tenantB), []*NodeHealthHistory{
		{ID: 2002, DatacenterNodeID: "shared-node", Health: NodeHealthFailed, OccurredAt: now},
	}); err != nil {
		t.Fatalf("upsert tenantB: %v", err)
	}

	// Each tenant's query should see only its own row.
	var healthA, healthB string
	err := pool.QueryRow(context.Background(), `
		SELECT is_node_healthy::text FROM screentest_node_health
		WHERE tenant_uuid = $1 AND datacenter_node_id = 'shared-node'`, tenantA).Scan(&healthA)
	if err != nil {
		t.Fatalf("query tenantA: %v", err)
	}
	err = pool.QueryRow(context.Background(), `
		SELECT is_node_healthy::text FROM screentest_node_health
		WHERE tenant_uuid = $1 AND datacenter_node_id = 'shared-node'`, tenantB).Scan(&healthB)
	if err != nil {
		t.Fatalf("query tenantB: %v", err)
	}

	if healthA != "true" {
		t.Errorf("tenantA is_node_healthy = %q, want true", healthA)
	}
	if healthB != "false" {
		t.Errorf("tenantB is_node_healthy = %q, want false", healthB)
	}
}

func TestGetScreenTestProcessStatuses_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()

	for _, tc := range []struct {
		tenant    uuid.UUID
		isHealthy bool
	}{
		{tenantA, true},
		{tenantB, false},
	} {
		if _, err := pool.Exec(context.Background(), `
			INSERT INTO screentest_node_health (tenant_uuid, datacenter_node_id, is_node_healthy, occurred_at)
			VALUES ($1, 'shared-node', $2, NOW())`, tc.tenant, tc.isHealthy); err != nil {
			t.Fatalf("seed tenant %s: %v", tc.tenant, err)
		}
	}

	statusesA, err := store.GetScreenTestProcessStatuses(ctxWithTenantUUID(tenantA), []string{"shared-node"})
	if err != nil {
		t.Fatalf("tenantA: %v", err)
	}
	statusesB, err := store.GetScreenTestProcessStatuses(ctxWithTenantUUID(tenantB), []string{"shared-node"})
	if err != nil {
		t.Fatalf("tenantB: %v", err)
	}

	if len(statusesA) != 1 || statusesA[0].Status != ProcessStatusPassed {
		t.Errorf("tenantA: status = %q, want %q", func() string {
			if len(statusesA) > 0 {
				return string(statusesA[0].Status)
			}
			return "no rows"
		}(), ProcessStatusPassed)
	}
	if len(statusesB) != 1 || statusesB[0].Status != ProcessStatusFailed {
		t.Errorf("tenantB: status = %q, want %q", func() string {
			if len(statusesB) > 0 {
				return string(statusesB[0].Status)
			}
			return "no rows"
		}(), ProcessStatusFailed)
	}
}

func TestStore_GetSummariesForWorkflow_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()
	bg := context.Background()
	const wfID = "wf-iso-summaries"

	for _, tc := range []struct {
		tenant   uuid.UUID
		parentID string
		childID  string
		orchID   int64
	}{
		{tenantA, "parent-a", "child-a", 8001},
		{tenantB, "parent-b", "child-b", 8002},
	} {
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
			VALUES ($1, $2, $3, 'test.star', 'test_wf', '{}', 1)`,
			tc.tenant, wfID, tc.parentID); err != nil {
			t.Fatalf("seed runs %s: %v", tc.parentID, err)
		}
		for _, ev := range []struct{ entityType, eventType, runID string }{
			{"orchestration", "PASSED", tc.parentID},
			{"group", "PASSED", tc.childID},
		} {
			if _, err := pool.Exec(bg, `
				INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, event_type, workflow_id, run_id, test_kind)
				VALUES ($1, $2, $3, $4, $5, $6, 'SNST')`,
				tc.tenant, tc.orchID, ev.entityType, ev.eventType, wfID, ev.runID); err != nil {
				t.Fatalf("seed history: %v", err)
			}
		}
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_run_summaries (tenant_uuid, run_id, test_timestamp, schema_version, test_type, result_path, overall_passed, total_tests, passed_tests, failed_tests, skipped_tests)
			VALUES ($1, $2, NOW(), '1.0', 'SNST', 'path', true, 1, 1, 0, 0)`, tc.tenant, tc.childID); err != nil {
			t.Fatalf("seed summary %s: %v", tc.childID, err)
		}
	}

	got, _, err := store.GetSummariesForWorkflow(ctxWithTenantUUID(tenantA), wfID, 1, 100)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 1 || got[0].RunID != "child-a" {
		t.Errorf("got %d summaries (run_ids: %v), want 1 with run_id=child-a", len(got), func() []string {
			var ids []string
			for _, s := range got {
				ids = append(ids, s.RunID)
			}
			return ids
		}())
	}
}

func TestStore_GetTests_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()
	bg := context.Background()
	const wfID = "wf-iso-gettests"

	for _, tc := range []struct {
		tenant   uuid.UUID
		parentID string
		childID  string
		orchID   int64
		testName string
		hostname string
	}{
		{tenantA, "gt-parent-a", "gt-child-a", 7001, "test-a", "host-a"},
		{tenantB, "gt-parent-b", "gt-child-b", 7002, "test-b", "host-b"},
	} {
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
			VALUES ($1, $2, $3, 'test.star', 'test_wf', '{}', 1)`,
			tc.tenant, wfID, tc.parentID); err != nil {
			t.Fatalf("seed runs: %v", err)
		}
		for _, ev := range []struct{ entityType, eventType, runID string }{
			{"orchestration", "PASSED", tc.parentID},
			{"group", "PASSED", tc.childID},
		} {
			if _, err := pool.Exec(bg, `
				INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, event_type, workflow_id, run_id, test_kind)
				VALUES ($1, $2, $3, $4, $5, $6, 'SNST')`,
				tc.tenant, tc.orchID, ev.entityType, ev.eventType, wfID, ev.runID); err != nil {
				t.Fatalf("seed history: %v", err)
			}
		}
		var summaryID int64
		if err := pool.QueryRow(bg, `
			INSERT INTO screentest_run_summaries (tenant_uuid, run_id, test_timestamp, schema_version, test_type, result_path, overall_passed, total_tests, passed_tests, failed_tests, skipped_tests)
			VALUES ($1, $2, NOW(), '1.0', 'SNST', 'path', false, 1, 0, 1, 0) RETURNING id`, tc.tenant, tc.childID).Scan(&summaryID); err != nil {
			t.Fatalf("seed summary: %v", err)
		}
		var resultID int64
		if err := pool.QueryRow(bg, `
			INSERT INTO screentest_run_results (tenant_uuid, summary_id, test_name, status, artifact_path) VALUES ($1, $2, $3, 'FAILED', 'path') RETURNING id`,
			tc.tenant, summaryID, tc.testName).Scan(&resultID); err != nil {
			t.Fatalf("seed result: %v", err)
		}
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_run_results_nodes (tenant_uuid, result_id, hostname, host_status) VALUES ($1, $2, $3, 'FAILED')`,
			tc.tenant, resultID, tc.hostname); err != nil {
			t.Fatalf("seed node: %v", err)
		}
	}

	got, err := store.GetTests(ctxWithTenantUUID(tenantA), GetTestsOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got.Rows) != 1 || got.Rows[0].TestName != "test-a" {
		t.Errorf("got %d rows (test_names: %v), want 1 with test_name=test-a", len(got.Rows), func() []string {
			var names []string
			for _, r := range got.Rows {
				names = append(names, r.TestName)
			}
			return names
		}())
	}
}

// TestStore_GetTests_TagFilter_TenantIsolation pins the tenant predicates in
// the GetTests tag EXISTS clause. Parent run_ids and tag ids collide across
// tenants (legal under the compound PKs), so dropping either tenant condition
// surfaces tenant B's untagged or decoy row and fails the exact-match
// assertions below.
func TestStore_GetTests_TagFilter_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB, tenantC := uuid.New(), uuid.New(), uuid.New()
	bg := context.Background()
	const wfID = "wf-iso-gettests-tags"
	const tagVal = "filter-tag"
	const sharedParentID = "gt-tag-shared-parent"

	seedTestRow := func(tenant uuid.UUID, parentID, childID string, orchID int64, testName, hostname string) {
		t.Helper()
		for _, ev := range []struct{ entityType, runID string }{
			{"orchestration", parentID},
			{"group", childID},
		} {
			if _, err := pool.Exec(bg, `
				INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, event_type, workflow_id, run_id, test_kind)
				VALUES ($1, $2, $3, 'PASSED', $4, $5, 'SNST')`,
				tenant, orchID, ev.entityType, wfID, ev.runID); err != nil {
				t.Fatalf("seed history: %v", err)
			}
		}
		var summaryID int64
		if err := pool.QueryRow(bg, `
			INSERT INTO screentest_run_summaries (tenant_uuid, run_id, test_timestamp, schema_version, test_type, result_path, overall_passed, total_tests, passed_tests, failed_tests, skipped_tests)
			VALUES ($1, $2, NOW(), '1.0', 'SNST', 'path', false, 1, 0, 1, 0) RETURNING id`, tenant, childID).Scan(&summaryID); err != nil {
			t.Fatalf("seed summary: %v", err)
		}
		var resultID int64
		if err := pool.QueryRow(bg, `
			INSERT INTO screentest_run_results (tenant_uuid, summary_id, test_name, status, artifact_path) VALUES ($1, $2, $3, 'FAILED', 'path') RETURNING id`,
			tenant, summaryID, testName).Scan(&resultID); err != nil {
			t.Fatalf("seed result: %v", err)
		}
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_run_results_nodes (tenant_uuid, result_id, hostname, host_status) VALUES ($1, $2, $3, 'FAILED')`,
			tenant, resultID, hostname); err != nil {
			t.Fatalf("seed node: %v", err)
		}
	}

	// Tenant A: the shared parent run, tagged.
	seedTenantRun(t, pool, tenantA, sharedParentID)
	seedTenantTag(t, pool, tenantA, 9001, tagVal)
	tagTenantRun(t, pool, tenantA, sharedParentID, 9001)
	seedTestRow(tenantA, sharedParentID, "gt-tag-child-a", 8001, "test-tag-a", "host-tag-a")

	// Tenant B: same parent run_id and same tag id/value as A, but the shared
	// parent is NOT tagged under B — its row must stay hidden even though
	// tenant A tagged the colliding run_id.
	seedTenantRun(t, pool, tenantB, sharedParentID)
	seedTenantTag(t, pool, tenantB, 9001, tagVal)
	seedTestRow(tenantB, sharedParentID, "gt-tag-child-b1", 8002, "test-untagged-b", "host-untagged-b")

	// Tenant B: its own tagged parent — the only row B may see.
	seedTenantRun(t, pool, tenantB, "gt-tag-parent-b2")
	tagTenantRun(t, pool, tenantB, "gt-tag-parent-b2", 9001)
	seedTestRow(tenantB, "gt-tag-parent-b2", "gt-tag-child-b2", 8003, "test-tag-b", "host-tag-b")

	// Tenant B: a decoy parent tagged with a different value whose tag id
	// collides with tenant C's tagVal row — leaks in if the tag-value lookup
	// ignores tenant.
	seedTenantRun(t, pool, tenantB, "gt-tag-parent-b3")
	seedTenantTag(t, pool, tenantB, 9002, "decoy-b")
	tagTenantRun(t, pool, tenantB, "gt-tag-parent-b3", 9002)
	seedTestRow(tenantB, "gt-tag-parent-b3", "gt-tag-child-b3", 8004, "test-decoy-b", "host-decoy-b")
	seedTenantTag(t, pool, tenantC, 9002, tagVal)

	got, err := store.GetTests(ctxWithTenantUUID(tenantA), GetTestsOptions{TagsFilter: []string{tagVal}})
	if err != nil {
		t.Fatalf("GetTests(A): %v", err)
	}
	if len(got.Rows) != 1 || got.Rows[0].TestName != "test-tag-a" {
		t.Errorf("tenant A tag filter: got rows %+v, want 1 row test-tag-a", got.Rows)
	}

	gotB, err := store.GetTests(ctxWithTenantUUID(tenantB), GetTestsOptions{TagsFilter: []string{tagVal}})
	if err != nil {
		t.Fatalf("GetTests(B): %v", err)
	}
	if len(gotB.Rows) != 1 || gotB.Rows[0].TestName != "test-tag-b" {
		t.Errorf("tenant B tag filter: got rows %+v, want 1 row test-tag-b", gotB.Rows)
	}
}

func TestStore_GetScreenTestReports_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()
	bg := context.Background()
	const wfID = "wf-iso-reports"

	for _, tc := range []struct {
		tenant   uuid.UUID
		parentID string
		childID  string
		orchID   int64
		testName string
		hostname string
	}{
		{tenantA, "rep-parent-a", "rep-child-a", 9001, "test-a", "host-a"},
		{tenantB, "rep-parent-b", "rep-child-b", 9002, "test-b", "host-b"},
	} {
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
			VALUES ($1, $2, $3, 'test.star', 'test_wf', '{}', 1)`,
			tc.tenant, wfID, tc.parentID); err != nil {
			t.Fatalf("seed runs: %v", err)
		}
		for _, ev := range []struct{ entityType, eventType, runID string }{
			{"orchestration", "PASSED", tc.parentID},
			{"group", "PASSED", tc.childID},
		} {
			if _, err := pool.Exec(bg, `
				INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, event_type, workflow_id, run_id, test_kind)
				VALUES ($1, $2, $3, $4, $5, $6, 'SNST')`,
				tc.tenant, tc.orchID, ev.entityType, ev.eventType, wfID, ev.runID); err != nil {
				t.Fatalf("seed history: %v", err)
			}
		}
		var summaryID int64
		if err := pool.QueryRow(bg, `
			INSERT INTO screentest_run_summaries (tenant_uuid, run_id, test_timestamp, schema_version, test_type, result_path, overall_passed, total_tests, passed_tests, failed_tests, skipped_tests)
			VALUES ($1, $2, NOW(), '1.0', 'SNST', 'path', true, 1, 1, 0, 0) RETURNING id`, tc.tenant, tc.childID).Scan(&summaryID); err != nil {
			t.Fatalf("seed summary: %v", err)
		}
		var resultID int64
		if err := pool.QueryRow(bg, `
			INSERT INTO screentest_run_results (tenant_uuid, summary_id, test_name, status, artifact_path) VALUES ($1, $2, $3, 'PASSED', 'path') RETURNING id`,
			tc.tenant, summaryID, tc.testName).Scan(&resultID); err != nil {
			t.Fatalf("seed result: %v", err)
		}
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_run_results_nodes (tenant_uuid, result_id, hostname, host_status) VALUES ($1, $2, $3, 'PASSED')`,
			tc.tenant, resultID, tc.hostname); err != nil {
			t.Fatalf("seed node: %v", err)
		}
	}

	got, err := store.GetScreenTestReports(ctxWithTenantUUID(tenantA), &GetScreenTestReportsOptions{WorkflowID: wfID})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got.Reports) != 1 || got.Reports[0].TestName != "test-a" {
		t.Errorf("got %d reports (test_names: %v), want 1 with test_name=test-a", len(got.Reports), func() []string {
			var names []string
			for _, r := range got.Reports {
				names = append(names, r.TestName)
			}
			return names
		}())
	}
}

func TestStore_GetSummaryGroupContext_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()
	bg := context.Background()
	const sharedRunID = "sgc-shared-run"

	// Both tenants have a group-level history row for the same run_id.
	// tenantA → group-a / phase-a; tenantB → group-b / phase-b.
	for _, tc := range []struct {
		tenant    uuid.UUID
		orchID    int64
		groupID   string
		phaseName string
	}{
		{tenantA, 10001, "group-a", "phase-a"},
		{tenantB, 10002, "group-b", "phase-b"},
	} {
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_history (tenant_uuid, orchestration_id, entity_type, event_type, workflow_id, run_id, test_kind, group_id, phase_name, phase_number)
			VALUES ($1, $2, 'group', 'PASSED', 'wf-sgc', $3, 'SNST', $4, $5, 1)`,
			tc.tenant, tc.orchID, sharedRunID, tc.groupID, tc.phaseName); err != nil {
			t.Fatalf("seed history tenant %v: %v", tc.tenant, err)
		}
	}

	got, err := store.GetSummaryGroupContext(ctxWithTenantUUID(tenantA), []string{sharedRunID})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	gc, ok := got[sharedRunID]
	if !ok {
		t.Fatalf("run_id %q missing from result", sharedRunID)
	}
	if gc.GroupID != "group-a" {
		t.Errorf("got group_id=%q, want group-a (tenantB group-b leaked)", gc.GroupID)
	}
}

func TestStore_GetScreenTestRunOutputReportsByRunID_TenantIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	tenantA, tenantB := uuid.New(), uuid.New()
	bg := context.Background()
	const sharedRunID = "sgco-shared-run"

	// Both tenants seed a summary, result, and node under the same run_id.
	// tenantA → test-a / host-a; tenantB → test-b / host-b.
	for _, tc := range []struct {
		tenant   uuid.UUID
		testName string
		hostname string
	}{
		{tenantA, "test-a", "host-a"},
		{tenantB, "test-b", "host-b"},
	} {
		var summaryID int64
		if err := pool.QueryRow(bg, `
			INSERT INTO screentest_run_summaries (tenant_uuid, run_id, test_timestamp, schema_version, test_type, result_path, overall_passed, total_tests, passed_tests, failed_tests, skipped_tests)
			VALUES ($1, $2, NOW(), '1.0', 'SNST', 'path', true, 1, 1, 0, 0) RETURNING id`,
			tc.tenant, sharedRunID).Scan(&summaryID); err != nil {
			t.Fatalf("seed summary tenant %v: %v", tc.tenant, err)
		}
		var resultID int64
		if err := pool.QueryRow(bg, `
			INSERT INTO screentest_run_results (tenant_uuid, summary_id, test_name, status, artifact_path)
			VALUES ($1, $2, $3, 'PASSED', 'path') RETURNING id`,
			tc.tenant, summaryID, tc.testName).Scan(&resultID); err != nil {
			t.Fatalf("seed result tenant %v: %v", tc.tenant, err)
		}
		if _, err := pool.Exec(bg, `
			INSERT INTO screentest_run_results_nodes (tenant_uuid, result_id, hostname, host_status)
			VALUES ($1, $2, $3, 'PASSED')`,
			tc.tenant, resultID, tc.hostname); err != nil {
			t.Fatalf("seed node tenant %v: %v", tc.tenant, err)
		}
	}

	got, err := store.GetScreenTestRunOutputReportsByRunID(ctxWithTenantUUID(tenantA), &GetScreenTestRunOutputReportsByRunIDOptions{RunID: sharedRunID})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 1 || got[0].TestName != "test-a" {
		t.Errorf("got %d reports (test_names: %v), want 1 with test_name=test-a", len(got), func() []string {
			var names []string
			for _, r := range got {
				names = append(names, r.TestName)
			}
			return names
		}())
	}
	if len(got) > 0 && got[0].Hostname == "host-b" {
		t.Errorf("host-b from tenantB leaked into tenantA result")
	}
}

// TestStore_GetScreenTestRunOutputReportsByRunID_FoldsTheHostnameFilter pins the
// read side of the fold. The one production caller resolves its hostname from a
// screentest_history row, which stores whatever the producer supplied, while the
// node column is folded on write — so an unfolded filter would match nothing.
func TestStore_GetScreenTestRunOutputReportsByRunID_FoldsTheHostnameFilter(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)
	bg := context.Background()
	tenantID := uuid.New()
	const runID = "sgco-fold-run"

	var summaryID int64
	if err := pool.QueryRow(bg, `
		INSERT INTO screentest_run_summaries (tenant_uuid, run_id, test_timestamp, schema_version, test_type, result_path, overall_passed, total_tests, passed_tests, failed_tests, skipped_tests)
		VALUES ($1, $2, NOW(), '1.0', 'SNST', 'path', true, 1, 1, 0, 0) RETURNING id`,
		tenantID, runID).Scan(&summaryID); err != nil {
		t.Fatalf("seed summary: %v", err)
	}
	var resultID int64
	if err := pool.QueryRow(bg, `
		INSERT INTO screentest_run_results (tenant_uuid, summary_id, test_name, status, artifact_path)
		VALUES ($1, $2, 'nccl', 'PASSED', 'path') RETURNING id`,
		tenantID, summaryID).Scan(&resultID); err != nil {
		t.Fatalf("seed result: %v", err)
	}
	if _, err := pool.Exec(bg, `
		INSERT INTO screentest_run_results_nodes (tenant_uuid, result_id, hostname, host_status)
		VALUES ($1, $2, 'node-001', 'PASSED')`, tenantID, resultID); err != nil {
		t.Fatalf("seed node: %v", err)
	}

	for _, filter := range []string{"node-001", "node-001.example-cluster-1"} {
		got, err := store.GetScreenTestRunOutputReportsByRunID(ctxWithTenantUUID(tenantID),
			&GetScreenTestRunOutputReportsByRunIDOptions{RunID: runID, Hostname: filter})
		if err != nil {
			t.Fatalf("filter %q: %v", filter, err)
		}
		if len(got) != 1 {
			t.Fatalf("filter %q: got %d reports, want 1", filter, len(got))
		}
	}

	// The empty filter still means "every host", so folding must not turn it
	// into a hostname nothing matches.
	got, err := store.GetScreenTestRunOutputReportsByRunID(ctxWithTenantUUID(tenantID),
		&GetScreenTestRunOutputReportsByRunIDOptions{RunID: runID})
	if err != nil {
		t.Fatalf("unfiltered: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("unfiltered: got %d reports, want 1", len(got))
	}
}

// TestStore_StoreResult_FoldsQualifiedHostnames pins the write-side fold:
// producers name a host either way and every later read compares stored names
// exactly, so the spelling a result arrives with must not reach the column.
func TestStore_StoreResult_FoldsQualifiedHostnames(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewStore(pool, nil)

	qualified := "node-001.example-cluster-1"
	qualifiedPair := "node-001.example-cluster-1 \u2192 node-002.example-cluster-1"
	parsed := newTestParsedResult("run-fold-1",
		withTestResults([]*parser.ParsedTest{
			{
				TestName: "T1",
				Status:   StatusPassed,
				Nodes: []parser.ParsedNode{
					{Hostname: qualified},
					{Hostname: "node-002"},
				},
				// Both tables are read against a single caller-supplied host
				// list, so a metric row must fold the way its node row does.
				// The pair key must not: the throughput matrix splits it on the
				// arrow, and a folded pair reads as a per-host row.
				Metrics: []parser.ParsedMetric{
					{Hostname: &qualified, MetricName: "bw", ValueType: "number"},
					{Hostname: nil, MetricName: "total", ValueType: "number"},
					{Hostname: &qualifiedPair, MetricName: "rx_bits_per_second", ValueType: "number"},
				},
			},
		}),
	)

	summaryID, err := store.StoreResult(ctx, parsed)
	if err != nil {
		t.Fatalf("StoreResult() failed: %v", err)
	}

	queryHostKeys := func(label, query string) []string {
		t.Helper()
		rows, qErr := pool.Query(ctx, query, pgx.NamedArgs{"summary_id": summaryID})
		if qErr != nil {
			t.Fatalf("query %s: %v", label, qErr)
		}
		out, cErr := pgx.CollectRows(rows, pgx.RowTo[string])
		if cErr != nil {
			t.Fatalf("collect %s: %v", label, cErr)
		}
		return out
	}

	got := queryHostKeys("stored hostnames", `
		SELECT n.hostname
		  FROM screentest_run_results_nodes n
		  JOIN screentest_run_results r ON r.id = n.result_id AND r.tenant_uuid = n.tenant_uuid
		 WHERE r.summary_id = @summary_id
		 ORDER BY n.hostname`)
	if want := []string{"node-001", "node-002"}; !slices.Equal(got, want) {
		t.Errorf("stored hostnames = %v, want %v; a qualified name must be folded and a short one left alone", got, want)
	}

	gotMetrics := queryHostKeys("stored metric host keys", `
		SELECT COALESCE(hostname, '<test-level>')
		  FROM screentest_run_result_metrics
		 WHERE summary_id = @summary_id
		 ORDER BY 1`)
	if want := []string{"<test-level>", "node-001", qualifiedPair}; !slices.Equal(gotMetrics, want) {
		t.Errorf("stored metric host keys = %v, want %v; a per-host metric folds, a test-level one stays NULL, and a pair key survives whole", gotMetrics, want)
	}
}
