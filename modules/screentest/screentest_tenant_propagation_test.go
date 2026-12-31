// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
)

// Activity-boundary tenant propagation.
//
// Propagation is already correct end-to-end: the tenantcontext.Propagator carries
// tenant_uuid workflow->activity->child, and every store query is tenant-scoped and
// unit-tested at the store layer. These tests guard the activity boundary itself —
// that a wrapper forwards its ctx rather than silently reading the default tenant.
//
// No screentest activity is tenant-exempt: each either touches a tenant-scoped
// screentest table or delegates to a tenant-scoped provider. So before assuming a
// new activity needs no coverage, grep its implementation rather than trusting a
// label (e.g. sendCompletionNotificationV2 reads through tenant-scoped queries
// despite looking like "just Slack").

// TestActivities_TenantPropagation_RunSummary proves the results read wrapper
// forwards ctx: a summary stored under tenant A is not returned to tenant B.
func TestActivities_TenantPropagation_RunSummary(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	sta := &screentestActivities{module: &Module{
		pool:         pool,
		logger:       slogt.New(t),
		resultsStore: results.NewStore(pool, nil),
	}}

	tenantA, tenantB := uuid.New(), uuid.New()
	const runID = "prop-summary-run"
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO screentest_run_summaries
		  (tenant_uuid, run_id, test_timestamp, schema_version, test_type, result_path, overall_passed)
		VALUES ($1, $2, now(), '1.0.1', 'SNST', 's3://x', true)`,
		tenantA, runID); err != nil {
		t.Fatalf("seed summary: %v", err)
	}

	gotA, err := sta.GetScreentestRunSummary(ctxForTenant(t, tenantA), GetScreentestRunSummaryArgs{RunID: runID})
	if err != nil {
		t.Fatalf("GetScreentestRunSummary(A): %v", err)
	}
	if gotA.Summary == nil || gotA.Summary.RunID != runID {
		t.Errorf("tenant A: got %+v, want summary for %s", gotA.Summary, runID)
	}

	_, err = sta.GetScreentestRunSummary(ctxForTenant(t, tenantB), GetScreentestRunSummaryArgs{RunID: runID})
	if err == nil {
		t.Errorf("tenant B read tenant A's summary for %s; want not-found error", runID)
	}
}

// TestActivities_TenantPropagation_MarkNodeProcessed proves the one activity
// that resolves the tenant inline (not just via a store) is tenant-scoped:
// tenant B cannot mark tenant A's node-health row processed.
func TestActivities_TenantPropagation_MarkNodeProcessed(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	sta := &screentestActivities{module: &Module{
		pool:         pool,
		logger:       slogt.New(t),
		resultsStore: results.NewStore(pool, nil),
	}}

	tenantA, tenantB := uuid.New(), uuid.New()
	const dcnID = "prop-dcn-1"
	occurredAt := time.Now().UTC().Truncate(time.Microsecond)

	if _, err := pool.Exec(context.Background(), `
		INSERT INTO screentest_node_health (tenant_uuid, datacenter_node_id, is_node_healthy, occurred_at)
		VALUES ($1, $2, true, $3)`, tenantA, dcnID, occurredAt); err != nil {
		t.Fatalf("seed node_health: %v", err)
	}

	entries := []MarkNodeProcessedEntry{{DatacenterNodeID: dcnID, OccurredAt: occurredAt}}

	// Tenant B cannot see the row: validation resolves it as not-found and the
	// activity errors before any UPDATE, so A's row must be untouched.
	if _, err := sta.MarkNodeProcessed(ctxForTenant(t, tenantB), MarkNodeProcessedArgs{Entries: entries}); err == nil {
		t.Errorf("MarkNodeProcessed(B) on tenant A's node: got nil error, want validation failure (row not visible to B)")
	}
	if processedAt := readProcessedAt(t, pool, tenantA, dcnID); processedAt != nil {
		t.Fatalf("tenant B marked tenant A's node processed (processed_at=%v), want untouched", processedAt)
	}

	// Tenant A marks its own row.
	if _, err := sta.MarkNodeProcessed(ctxForTenant(t, tenantA), MarkNodeProcessedArgs{Entries: entries}); err != nil {
		t.Fatalf("MarkNodeProcessed(A): %v", err)
	}
	if processedAt := readProcessedAt(t, pool, tenantA, dcnID); processedAt == nil {
		t.Error("tenant A: processed_at still NULL after MarkNodeProcessed, want set")
	}
}

func readProcessedAt(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, dcnID string) *time.Time {
	t.Helper()
	var processedAt *time.Time
	if err := pool.QueryRow(context.Background(),
		`SELECT processed_at FROM screentest_node_health WHERE tenant_uuid = $1 AND datacenter_node_id = $2`,
		tenantUUID, dcnID).Scan(&processedAt); err != nil {
		t.Fatalf("read processed_at: %v", err)
	}
	return processedAt
}
