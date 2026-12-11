// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestAgentCompletionUsagePreservesUnknownAndTenantIsolation(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	mod := &Module{indexStore: store, logger: slogt.New(t)}
	ctxA := tenantcontext.WithTenantUUIDInContext(t.Context(), "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	ctxB := tenantcontext.WithTenantUUIDInContext(t.Context(), "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	for _, ctx := range []context.Context{ctxA, ctxB} {
		if err := store.InsertRun(ctx, AgentRunRow{WorkflowID: "usage", RunID: "run", AgentLabel: "usage", InitialPrompt: "test", Choices: []byte("{}"), Tools: []byte("[]"), Status: "RUNNING", StartedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	for _, payload := range []string{
		`{"workflow_id":"usage","run_id":"run","status":"COMPLETED","model":"test-model","tokens_input":1240,"tokens_output":287}`,
		`{"workflow_id":"usage","run_id":"run","status":"COMPLETED","model":"test-model","tokens_input":1240,"tokens_output":287}`,
		`{"workflow_id":"usage","run_id":"run","status":"COMPLETED"}`,
	} {
		var args indexCompleteArgs
		if err := json.Unmarshal([]byte(payload), &args); err != nil {
			t.Fatal(err)
		}
		args.CompletedAt = time.Now()
		if _, err := mod.indexCompleteActivity(ctxA, args); err != nil {
			t.Fatal(err)
		}
	}
	var model *string
	var input, output *int64
	read := func(ctx context.Context) {
		t.Helper()
		run, _, err := store.GetRunWithMessages(ctx, "usage", "run")
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Pool().QueryRow(ctx, "SELECT model, tokens_input, tokens_output FROM agent_runs WHERE id = $1", run.ID).Scan(&model, &input, &output); err != nil {
			t.Fatal(err)
		}
	}
	read(ctxA)
	if model == nil || *model != "test-model" || input == nil || *input != 1240 || output == nil || *output != 287 {
		t.Fatalf("usage not preserved: %v %v %v", model, input, output)
	}
	read(ctxB)
	if model != nil || input != nil || output != nil {
		t.Fatal("usage leaked across tenants")
	}
	var zero indexCompleteArgs
	if err := json.Unmarshal([]byte(`{"workflow_id":"usage","run_id":"run","status":"ERROR","tokens_input":0,"tokens_output":0}`), &zero); err != nil {
		t.Fatal(err)
	}
	zero.CompletedAt = time.Now()
	if _, err := mod.indexCompleteActivity(ctxA, zero); err != nil {
		t.Fatal(err)
	}
	read(ctxA)
	if input == nil || *input != 0 || output == nil || *output != 0 || model == nil || *model != "test-model" {
		t.Fatal("explicit zero did not replace counts or unknown model erased known model")
	}
}

func TestAgentIndexStoreDefaultsMissingTenantAndUpserts(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	startedAt := time.Now().UTC()
	rec := AgentRunRow{
		WorkflowID:       "default-tenant-workflow",
		RunID:            "default-tenant-run",
		AgentLabel:       "test-agent",
		InitialPrompt:    "test prompt",
		Choices:          []byte("{}"),
		Tools:            []byte("[]"),
		Status:           "RUNNING",
		StartedAt:        startedAt,
		IndexedByVersion: AgentIndexerVersion,
	}
	if err := store.InsertRun(t.Context(), rec); err != nil {
		t.Fatalf("InsertRun: %v", err)
	}
	parentHost := "default-parent"
	rec.ParentHost = &parentHost
	if err := store.InsertRun(t.Context(), rec); err != nil {
		t.Fatalf("upsert Agent run: %v", err)
	}

	var tenantUUID uuid.UUID
	var gotParentHost string
	if err := store.Pool().QueryRow(t.Context(), `
SELECT tenant_uuid, parent_host
FROM agent_runs
WHERE workflow_id = 'default-tenant-workflow'
  AND run_id = 'default-tenant-run'`).Scan(&tenantUUID, &gotParentHost); err != nil {
		t.Fatalf("query Agent run tenant: %v", err)
	}
	if tenantUUID != tenant.DefaultTenantUUID {
		t.Fatalf("tenant_uuid = %s, want %s", tenantUUID, tenant.DefaultTenantUUID)
	}
	if gotParentHost != parentHost {
		t.Fatalf("parent_host = %q, want %q", gotParentHost, parentHost)
	}
}

func TestAgentIndexStoreTenantScopedInsert(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantB.String())
	startedAt := time.Now().UTC()
	rec := AgentRunRow{
		WorkflowID:       "shared-insert-workflow",
		RunID:            "shared-insert-run",
		AgentLabel:       "test-agent",
		InitialPrompt:    "test prompt",
		Choices:          []byte("{}"),
		Tools:            []byte("[]"),
		Status:           "RUNNING",
		StartedAt:        startedAt,
		IndexedByVersion: AgentIndexerVersion,
	}

	for _, ctx := range []context.Context{ctxA, ctxB} {
		if err := store.InsertRun(ctx, rec); err != nil {
			t.Fatalf("InsertRun: %v", err)
		}
	}

	hostA := "tenant-a-parent"
	rec.ParentHost = &hostA
	if err := store.InsertRun(ctxA, rec); err != nil {
		t.Fatalf("enrich tenant A Agent run: %v", err)
	}
	hostB := "tenant-b-parent"
	rec.ParentHost = &hostB
	if err := store.InsertRun(ctxB, rec); err != nil {
		t.Fatalf("enrich tenant B Agent run: %v", err)
	}

	rows, err := store.Pool().Query(t.Context(), `
SELECT tenant_uuid, parent_host
FROM agent_runs
WHERE workflow_id = @workflow_id AND run_id = @run_id
ORDER BY tenant_uuid`, pgx.NamedArgs{
		"workflow_id": rec.WorkflowID,
		"run_id":      rec.RunID,
	})
	if err != nil {
		t.Fatalf("query Agent runs: %v", err)
	}
	defer rows.Close()

	type tenantRun struct {
		tenantUUID uuid.UUID
		parentHost string
	}
	var runs []tenantRun
	for rows.Next() {
		var run tenantRun
		if err := rows.Scan(&run.tenantUUID, &run.parentHost); err != nil {
			t.Fatalf("scan Agent run: %v", err)
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate Agent runs: %v", err)
	}
	if len(runs) != 2 {
		t.Fatalf("Agent runs = %+v, want two tenant-owned rows", runs)
	}
	if runs[0] != (tenantRun{tenantUUID: tenantA, parentHost: hostA}) {
		t.Fatalf("tenant A Agent run = %+v, want tenant_uuid %s and parent_host %q", runs[0], tenantA, hostA)
	}
	if runs[1] != (tenantRun{tenantUUID: tenantB, parentHost: hostB}) {
		t.Fatalf("tenant B Agent run = %+v, want tenant_uuid %s and parent_host %q", runs[1], tenantB, hostB)
	}
}

func TestAgentIndexStoreTenantScopedMutations(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	pool := store.Pool()
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	tenantC := uuid.MustParse("cccccccc-cccc-cccc-cccc-cccccccccccc")
	ctxA := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantB.String())
	ctxC := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantC.String())
	const (
		workflowID = "shared-mutation-workflow"
		runID      = "shared-mutation-run"
	)
	startedAt := time.Now().UTC().Add(-time.Minute)
	for _, tenantUUID := range []uuid.UUID{tenantA, tenantB} {
		insertAgentRun(t, pool, tenantUUID, AgentRunRow{
			WorkflowID:       workflowID,
			RunID:            runID,
			AgentLabel:       "test-agent",
			InitialPrompt:    "test prompt",
			Choices:          []byte("{}"),
			Tools:            []byte("[]"),
			Status:           "RUNNING",
			StartedAt:        startedAt,
			IndexedByVersion: AgentIndexerVersion,
			CreatedAt:        startedAt,
		})
	}

	lastError := "tenant A error"
	if err := store.UpdateRunState(ctxA, workflowID, runID, 3, true, &lastError); err != nil {
		t.Fatalf("UpdateRunState for tenant A: %v", err)
	}
	completedAt := time.Now().UTC()
	elapsedSeconds := int64(60)
	finalChoice := "PASS"
	finalDescription := "tenant A completed"
	totalErrors := 2
	if err := store.UpdateRunCompletion(ctxA, workflowID, runID, "COMPLETED", completedAt, &elapsedSeconds, &finalChoice, &finalDescription, &totalErrors, AgentRunUsage{}); err != nil {
		t.Fatalf("UpdateRunCompletion for tenant A: %v", err)
	}
	if err := store.UpdateRunState(ctxC, workflowID, runID, 9, true, nil); err != nil {
		t.Fatalf("unmatched UpdateRunState: %v", err)
	}
	if err := store.UpdateRunCompletion(ctxC, workflowID, runID, "FAILED", completedAt, nil, nil, nil, nil, AgentRunUsage{}); err != nil {
		t.Fatalf("unmatched UpdateRunCompletion: %v", err)
	}

	type agentRunState struct {
		status           string
		iteration        int
		waiting          bool
		lastError        *string
		finalChoice      *string
		finalDescription *string
		totalErrors      *int
		elapsedSeconds   *int64
	}
	for _, tc := range []struct {
		name       string
		tenantUUID uuid.UUID
		want       agentRunState
	}{
		{
			name:       "tenant A",
			tenantUUID: tenantA,
			want: agentRunState{
				status:           "COMPLETED",
				iteration:        3,
				waiting:          true,
				lastError:        &lastError,
				finalChoice:      &finalChoice,
				finalDescription: &finalDescription,
				totalErrors:      &totalErrors,
				elapsedSeconds:   &elapsedSeconds,
			},
		},
		{
			name:       "tenant B",
			tenantUUID: tenantB,
			want:       agentRunState{status: "RUNNING"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got agentRunState
			if err := pool.QueryRow(t.Context(), `
SELECT status, current_iteration, waiting_for_approval, last_error,
       final_choice, final_description, total_errors, elapsed_seconds
FROM agent_runs
WHERE tenant_uuid = @tenant_uuid
  AND workflow_id = @workflow_id
  AND run_id = @run_id`, pgx.NamedArgs{
				"tenant_uuid": tc.tenantUUID,
				"workflow_id": workflowID,
				"run_id":      runID,
			}).Scan(
				&got.status,
				&got.iteration,
				&got.waiting,
				&got.lastError,
				&got.finalChoice,
				&got.finalDescription,
				&got.totalErrors,
				&got.elapsedSeconds,
			); err != nil {
				t.Fatalf("query Agent run: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Agent run state = %+v, want %+v", got, tc.want)
			}
		})
	}

	toolInputA := "tenant A input"
	toolOutputA := "tenant A output"
	toolInputB := "tenant B input"
	toolOutputB := "tenant B output"
	if err := store.InsertMessage(ctxA, workflowID, runID, 1, 1, "assistant", "tenant A message"); err != nil {
		t.Fatalf("InsertMessage for tenant A: %v", err)
	}
	if err := store.InsertMessage(ctxB, workflowID, runID, 1, 1, "assistant", "tenant B message"); err != nil {
		t.Fatalf("InsertMessage for tenant B: %v", err)
	}
	if err := store.InsertToolCall(ctxA, workflowID, runID, 1, 1, "tenant_a_tool", &toolInputA, &toolOutputA, nil, nil); err != nil {
		t.Fatalf("InsertToolCall for tenant A: %v", err)
	}
	if err := store.InsertToolCall(ctxB, workflowID, runID, 1, 1, "tenant_b_tool", &toolInputB, &toolOutputB, nil, nil); err != nil {
		t.Fatalf("InsertToolCall for tenant B: %v", err)
	}

	for _, tc := range []struct {
		name        string
		tenantUUID  uuid.UUID
		wantMessage string
		wantTool    string
	}{
		{name: "tenant A", tenantUUID: tenantA, wantMessage: "tenant A message", wantTool: "tenant_a_tool"},
		{name: "tenant B", tenantUUID: tenantB, wantMessage: "tenant B message", wantTool: "tenant_b_tool"},
	} {
		t.Run(tc.name+" children", func(t *testing.T) {
			var message, toolName string
			if err := pool.QueryRow(t.Context(), `
SELECT m.content, tc.tool_name
FROM agent_runs r
JOIN agent_messages m ON m.agent_run_id = r.id
JOIN agent_tool_calls tc ON tc.agent_run_id = r.id
WHERE r.tenant_uuid = @tenant_uuid
  AND r.workflow_id = @workflow_id
  AND r.run_id = @run_id`, pgx.NamedArgs{
				"tenant_uuid": tc.tenantUUID,
				"workflow_id": workflowID,
				"run_id":      runID,
			}).Scan(&message, &toolName); err != nil {
				t.Fatalf("query Agent child rows: %v", err)
			}
			if message != tc.wantMessage || toolName != tc.wantTool {
				t.Fatalf("Agent child rows = (%q, %q), want (%q, %q)", message, toolName, tc.wantMessage, tc.wantTool)
			}
		})
	}
}

func TestAgentIndexStoreTenantScopedListAndDetailQueries(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewAgentIndexStore(pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	now := time.Now().UTC()

	fixtures := []struct {
		tenantUUID uuid.UUID
		workflowID string
		runID      string
		message    string
		startedAt  time.Time
	}{
		{
			tenantUUID: tenant.DefaultTenantUUID,
			workflowID: "default-workflow",
			runID:      "default-run",
			message:    "default message",
			startedAt:  now.Add(-4 * time.Hour),
		},
		{
			tenantUUID: tenantA,
			workflowID: "shared-workflow",
			runID:      "tenant-a-old",
			message:    "tenant A old message",
			startedAt:  now.Add(-3 * time.Hour),
		},
		{
			tenantUUID: tenantA,
			workflowID: "shared-workflow",
			runID:      "tenant-a-new",
			message:    "tenant A new message",
			startedAt:  now.Add(-2 * time.Hour),
		},
		{
			tenantUUID: tenantA,
			workflowID: "other-workflow",
			runID:      "tenant-a-other-workflow",
			message:    "tenant A other workflow message",
			startedAt:  now.Add(-30 * time.Minute),
		},
		{
			tenantUUID: tenantB,
			workflowID: "shared-workflow",
			runID:      "tenant-b-newest",
			message:    "tenant B message",
			startedAt:  now.Add(-time.Hour),
		},
	}

	for _, fixture := range fixtures {
		agentRunID := insertAgentRun(t, pool, fixture.tenantUUID, AgentRunRow{
			WorkflowID:       fixture.workflowID,
			RunID:            fixture.runID,
			AgentLabel:       "test-agent",
			InitialPrompt:    "test prompt",
			Choices:          []byte("{}"),
			Tools:            []byte("[]"),
			Status:           "COMPLETED",
			StartedAt:        fixture.startedAt,
			IndexedByVersion: AgentIndexerVersion,
			CreatedAt:        fixture.startedAt,
		})

		if _, err := pool.Exec(t.Context(), `
INSERT INTO agent_messages (agent_run_id, sequence_id, iteration, role, content)
VALUES (@agent_run_id, 1, 1, 'assistant', @content)`, pgx.NamedArgs{
			"agent_run_id": agentRunID,
			"content":      fixture.message,
		}); err != nil {
			t.Fatalf("insert Agent message for %q: %v", fixture.runID, err)
		}
	}

	ctxA := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
	ctxB := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})

	assertList := func(t *testing.T, ctx context.Context, wantRunIDs ...string) {
		t.Helper()
		result, err := store.ListRunsWithPagination(ctx, ListRunsOptions{Page: 1, PageSize: 25})
		if err != nil {
			t.Fatalf("ListRunsWithPagination: %v", err)
		}
		if result.TotalCount != len(wantRunIDs) {
			t.Fatalf("TotalCount = %d, want %d", result.TotalCount, len(wantRunIDs))
		}
		if len(result.Runs) != len(wantRunIDs) {
			t.Fatalf("len(Runs) = %d, want %d", len(result.Runs), len(wantRunIDs))
		}
		for i, wantRunID := range wantRunIDs {
			if got := result.Runs[i].RunID; got != wantRunID {
				t.Fatalf("Runs[%d].RunID = %q, want %q", i, got, wantRunID)
			}
		}
	}

	t.Run("lists only the selected tenant", func(t *testing.T) {
		assertList(t, ctxA, "tenant-a-other-workflow", "tenant-a-new", "tenant-a-old")
		assertList(t, ctxB, "tenant-b-newest")
	})

	t.Run("missing tenant context lists only the default tenant", func(t *testing.T) {
		assertList(t, t.Context(), "default-run")
	})

	assertDetail := func(t *testing.T, ctx context.Context, workflowID, runID, wantRunID, wantMessage string) {
		t.Helper()
		run, messages, err := store.GetRunWithMessages(ctx, workflowID, runID)
		if err != nil {
			t.Fatalf("GetRunWithMessages(%q, %q): %v", workflowID, runID, err)
		}
		if run.RunID != wantRunID {
			t.Fatalf("RunID = %q, want %q", run.RunID, wantRunID)
		}
		if len(messages) != 1 || messages[0].Content != wantMessage {
			t.Fatalf("messages = %+v, want one message %q", messages, wantMessage)
		}
	}

	t.Run("loads an exact selected-tenant run", func(t *testing.T) {
		assertDetail(t, ctxA, "shared-workflow", "tenant-a-old", "tenant-a-old", "tenant A old message")
	})

	for _, test := range []struct {
		name       string
		workflowID string
		runID      string
	}{
		{
			name:       "rejects an exact run owned by another tenant",
			workflowID: "shared-workflow",
			runID:      "tenant-b-newest",
		},
		{
			name:       "rejects an exact workflow and run mismatch",
			workflowID: "other-workflow",
			runID:      "tenant-a-old",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := store.GetRunWithMessages(ctxA, test.workflowID, test.runID)
			if !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("GetRunWithMessages error = %v, want pgx.ErrNoRows", err)
			}
		})
	}

	t.Run("loads the latest run within the selected tenant", func(t *testing.T) {
		assertDetail(t, ctxA, "shared-workflow", "", "tenant-a-new", "tenant A new message")
	})

	t.Run("missing tenant context loads a default-tenant run", func(t *testing.T) {
		assertDetail(t, t.Context(), "default-workflow", "default-run", "default-run", "default message")
	})
}

func TestAgentIndexStoreTenantScopedReconciliation(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	pool := store.Pool()

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	const (
		workflowID             = "shared-reconciliation-workflow"
		runID                  = "shared-reconciliation-run"
		defaultStaleWorkflowID = "default-stale-workflow"
		defaultStaleRunID      = "default-stale-run"
		tenantAStaleWorkflowID = "tenant-a-stale-workflow"
		tenantAStaleRunID      = "tenant-a-stale-run"
	)
	now := time.Now().UTC()
	for _, run := range []struct {
		tenantUUID uuid.UUID
		workflowID string
		runID      string
		startedAt  time.Time
	}{
		{tenantUUID: tenant.DefaultTenantUUID, workflowID: workflowID, runID: runID, startedAt: now},
		{tenantUUID: tenantA, workflowID: workflowID, runID: runID, startedAt: now},
		{tenantUUID: tenantB, workflowID: workflowID, runID: runID, startedAt: now},
		{tenantUUID: tenant.DefaultTenantUUID, workflowID: defaultStaleWorkflowID, runID: defaultStaleRunID, startedAt: now.Add(-2 * time.Hour)},
		{tenantUUID: tenantA, workflowID: tenantAStaleWorkflowID, runID: tenantAStaleRunID, startedAt: now.Add(-2 * time.Hour)},
	} {
		insertAgentRun(t, pool, run.tenantUUID, AgentRunRow{
			WorkflowID:       run.workflowID,
			RunID:            run.runID,
			AgentLabel:       "test-agent",
			InitialPrompt:    "test prompt",
			Choices:          []byte("{}"),
			Tools:            []byte("[]"),
			Status:           "RUNNING",
			StartedAt:        run.startedAt,
			IndexedByVersion: AgentIndexerVersion,
			CreatedAt:        run.startedAt,
		})
	}

	assertStaleRun := func(t *testing.T, ctx context.Context, wantWorkflowID, wantRunID string) {
		t.Helper()
		staleRuns, err := store.GetStaleRunningRuns(ctx, time.Hour)
		if err != nil {
			t.Fatalf("GetStaleRunningRuns: %v", err)
		}
		if len(staleRuns) != 1 {
			t.Errorf("stale runs = %+v, want one run", staleRuns)
			return
		}
		if staleRuns[0].WorkflowID != wantWorkflowID || staleRuns[0].RunID != wantRunID {
			t.Errorf("stale run = %+v, want %s/%s", staleRuns[0], wantWorkflowID, wantRunID)
		}
	}

	ctxA := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantA.String())
	assertStaleRun(t, ctxA, tenantAStaleWorkflowID, tenantAStaleRunID)
	assertStaleRun(t, t.Context(), defaultStaleWorkflowID, defaultStaleRunID)

	if err := store.CorrectStatus(ctxA, workflowID, runID, "FAILED", "ERROR"); err != nil {
		t.Fatalf("CorrectStatus for tenant A: %v", err)
	}
	for _, tc := range []struct {
		name       string
		tenantUUID uuid.UUID
		wantStatus string
	}{
		{name: "default tenant", tenantUUID: tenant.DefaultTenantUUID, wantStatus: "RUNNING"},
		{name: "tenant A", tenantUUID: tenantA, wantStatus: "FAILED"},
		{name: "tenant B", tenantUUID: tenantB, wantStatus: "RUNNING"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var status string
			if err := pool.QueryRow(t.Context(), `
SELECT status
FROM agent_runs
WHERE tenant_uuid = @tenant_uuid
  AND workflow_id = @workflow_id
  AND run_id = @run_id`, pgx.NamedArgs{
				"tenant_uuid": tc.tenantUUID,
				"workflow_id": workflowID,
				"run_id":      runID,
			}).Scan(&status); err != nil {
				t.Fatalf("query Agent run status: %v", err)
			}
			if status != tc.wantStatus {
				t.Fatalf("status = %q, want %q", status, tc.wantStatus)
			}
		})
	}
}

func TestAgentIndexStoreTenantScopedDashboardQueries(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewAgentIndexStore(pool)

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	startedAt := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	fixtures := []struct {
		name            string
		ctx             context.Context
		tenantUUID      uuid.UUID
		workflowID      string
		runID           string
		choice          string
		description     string
		toolPath        string
		durationMinutes float64
	}{
		{
			name:            "missing tenant context uses the default tenant",
			ctx:             t.Context(),
			tenantUUID:      tenant.DefaultTenantUUID,
			workflowID:      "default-dashboard-workflow",
			runID:           "default-dashboard-run",
			choice:          "DEFAULT",
			description:     "default dashboard description",
			toolPath:        "default_tool",
			durationMinutes: 10,
		},
		{
			name:            "tenant A",
			ctx:             tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}}),
			tenantUUID:      tenantA,
			workflowID:      "tenant-a-dashboard-workflow",
			runID:           "tenant-a-dashboard-run",
			choice:          "TENANT_A",
			description:     "tenant A dashboard description",
			toolPath:        "tenant_a_tool",
			durationMinutes: 20,
		},
		{
			name:            "tenant B",
			ctx:             tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}}),
			tenantUUID:      tenantB,
			workflowID:      "tenant-b-dashboard-workflow",
			runID:           "tenant-b-dashboard-run",
			choice:          "TENANT_B",
			description:     "tenant B dashboard description",
			toolPath:        "tenant_b_tool",
			durationMinutes: 30,
		},
	}

	for _, fixture := range fixtures {
		completedAt := startedAt.Add(time.Duration(fixture.durationMinutes) * time.Minute)
		choice := fixture.choice
		description := fixture.description
		agentRunID := insertAgentRun(t, pool, fixture.tenantUUID, AgentRunRow{
			WorkflowID:       fixture.workflowID,
			RunID:            fixture.runID,
			AgentLabel:       "dashboard-test",
			InitialPrompt:    "prompt",
			Choices:          []byte(fmt.Sprintf(`{"%s":%q}`, choice, description)),
			Tools:            []byte(fmt.Sprintf(`[{"name":%q,"description":%q}]`, fixture.toolPath, description)),
			Status:           "COMPLETED",
			StartedAt:        startedAt,
			CompletedAt:      &completedAt,
			FinalChoice:      &choice,
			IndexedByVersion: AgentIndexerVersion,
			CreatedAt:        startedAt,
		})
		if _, err := pool.Exec(t.Context(), `
INSERT INTO agent_tool_calls (
    agent_run_id, sequence_id, iteration, tool_name, tool_input, tool_output, duration_ms
) VALUES (
    @agent_run_id, 1, 1, @tool_path, 'input', 'output', 10
)`, pgx.NamedArgs{
			"agent_run_id": agentRunID,
			"tool_path":    fixture.toolPath,
		}); err != nil {
			t.Fatalf("seed Agent dashboard analytics for %s: %v", fixture.name, err)
		}
	}

	for _, viewName := range []string{
		"agent_tool_path_stats",
		"agent_run_duration_stats_hourly",
		"agent_choice_stats_hourly",
	} {
		if _, err := pool.Exec(t.Context(), "REFRESH MATERIALIZED VIEW "+pgx.Identifier{viewName}.Sanitize()); err != nil {
			t.Fatalf("refresh %s: %v", viewName, err)
		}
	}

	start := startedAt.Add(-24 * time.Hour)
	end := startedAt.Add(24 * time.Hour)
	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			toolPathStats, err := store.GetToolPathStats(fixture.ctx, ToolPathStatsOptions{
				Page:      1,
				PageSize:  25,
				StartDate: &start,
				EndDate:   &end,
			})
			if err != nil {
				t.Fatalf("GetToolPathStats: %v", err)
			}
			if toolPathStats.TotalCount != 1 || len(toolPathStats.Stats) != 1 {
				t.Fatalf("tool path stats = %+v, want one row", toolPathStats)
			}
			toolPath := toolPathStats.Stats[0]
			if toolPath.ToolPath != fixture.toolPath || toolPath.TotalCount != 1 || toolPath.ChoiceCounts[fixture.choice] != 1 || toolPath.ToolDescriptions[fixture.toolPath] != fixture.description {
				t.Fatalf("tool path stats row = %+v, want path %q, choice %q, and description %q", toolPath, fixture.toolPath, fixture.choice, fixture.description)
			}

			choices, err := store.GetDistinctChoices(fixture.ctx)
			if err != nil {
				t.Fatalf("GetDistinctChoices: %v", err)
			}
			if len(choices) != 1 || choices[0] != fixture.choice {
				t.Fatalf("choices = %v, want [%s]", choices, fixture.choice)
			}

			durationStats, err := store.GetDurationStats(fixture.ctx, start, end, "hour")
			if err != nil {
				t.Fatalf("GetDurationStats: %v", err)
			}
			if len(durationStats) != 1 {
				t.Fatalf("duration stats = %+v, want one row", durationStats)
			}
			duration := durationStats[0]
			if !duration.Bucket.Equal(startedAt) || duration.RunCount != 1 || duration.MeanMinutes != fixture.durationMinutes || duration.P50Minutes != fixture.durationMinutes || duration.P90Minutes != fixture.durationMinutes || duration.P95Minutes != fixture.durationMinutes {
				t.Fatalf("duration stats row = %+v, want one %.0f-minute run at %s", duration, fixture.durationMinutes, startedAt)
			}

			overallDuration, err := store.GetOverallDurationStats(fixture.ctx, start, end)
			if err != nil {
				t.Fatalf("GetOverallDurationStats: %v", err)
			}
			if overallDuration.TotalRuns != 1 || overallDuration.MeanMinutes != fixture.durationMinutes || overallDuration.P50Minutes != fixture.durationMinutes || overallDuration.P90Minutes != fixture.durationMinutes || overallDuration.P95Minutes != fixture.durationMinutes {
				t.Fatalf("overall duration stats = %+v, want one %.0f-minute run", overallDuration, fixture.durationMinutes)
			}

			choiceStats, err := store.GetChoiceStats(fixture.ctx, start, end)
			if err != nil {
				t.Fatalf("GetChoiceStats: %v", err)
			}
			if len(choiceStats) != 1 || choiceStats[0].Choice != fixture.choice || choiceStats[0].TotalCount != 1 || choiceStats[0].Description == nil || *choiceStats[0].Description != fixture.description {
				t.Fatalf("choice stats = %+v, want choice %q with description %q", choiceStats, fixture.choice, fixture.description)
			}

			choiceOverTime, err := store.GetChoiceOverTimeStats(fixture.ctx, start, end, "hour")
			if err != nil {
				t.Fatalf("GetChoiceOverTimeStats: %v", err)
			}
			if len(choiceOverTime) != 1 || !choiceOverTime[0].Bucket.Equal(startedAt) || choiceOverTime[0].FinalChoice != fixture.choice || choiceOverTime[0].Count != 1 {
				t.Fatalf("choice over time stats = %+v, want one %q choice at %s", choiceOverTime, fixture.choice, startedAt)
			}
		})
	}
}

func TestAgentIndexStoreGetRunsByFailureIDAndSummaryID(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	base := time.Now().UTC().Add(-time.Hour)

	// Pins that message reads don't inherit the list query's 500-char truncation.
	longMessage := strings.Repeat("m", 600)

	newRun := func(runID string, offset time.Duration, meta string) AgentRunRow {
		var debugMetadata json.RawMessage
		if meta != "" {
			debugMetadata = json.RawMessage(meta)
		}
		return AgentRunRow{
			WorkflowID:       "classification-failure-workflow",
			RunID:            runID,
			AgentLabel:       "classification-agent",
			InitialPrompt:    "prompt",
			Choices:          []byte("{}"),
			Tools:            []byte("[]"),
			DebugMetadata:    debugMetadata,
			Status:           "COMPLETED",
			StartedAt:        base.Add(offset),
			CreatedAt:        base.Add(offset),
			IndexedByVersion: AgentIndexerVersion,
		}
	}

	newest := insertAgentRun(t, store.Pool(), tenant.DefaultTenantUUID,
		newRun("failure-42-newest", 2*time.Minute, `{"failure_id": 42, "mode": "production"}`))
	oldest := insertAgentRun(t, store.Pool(), tenant.DefaultTenantUUID,
		newRun("failure-42-oldest", 0, `{"failure_id": 42, "mode": "shadow"}`))
	insertAgentRun(t, store.Pool(), tenant.DefaultTenantUUID,
		newRun("failure-43", time.Minute, `{"failure_id": 43}`))
	insertAgentRun(t, store.Pool(), tenant.DefaultTenantUUID,
		newRun("summary-42", time.Minute, `{"summary_id": 42}`))
	insertAgentRun(t, store.Pool(), tenant.DefaultTenantUUID,
		newRun("untagged", time.Minute, ""))

	if _, err := store.Pool().Exec(t.Context(), `
INSERT INTO agent_messages (agent_run_id, sequence_id, iteration, role, content)
VALUES (@agent_run_id, 1, 1, 'assistant', @content)`, pgx.NamedArgs{
		"agent_run_id": oldest,
		"content":      longMessage,
	}); err != nil {
		t.Fatalf("insert Agent message: %v", err)
	}

	t.Run("hit returns matching runs oldest first", func(t *testing.T) {
		runs, err := store.GetRunsByFailureID(t.Context(), 42)
		if err != nil {
			t.Fatalf("GetRunsByFailureID: %v", err)
		}
		gotIDs := []int64{}
		for _, r := range runs {
			gotIDs = append(gotIDs, r.ID)
		}
		if !reflect.DeepEqual(gotIDs, []int64{oldest, newest}) {
			t.Fatalf("run ids = %v, want %v", gotIDs, []int64{oldest, newest})
		}
	})

	t.Run("summary_id is a separate keyspace", func(t *testing.T) {
		runs, err := store.GetRunsBySummaryID(t.Context(), 42)
		if err != nil {
			t.Fatalf("GetRunsBySummaryID: %v", err)
		}
		if len(runs) != 1 || runs[0].RunID != "summary-42" {
			t.Fatalf("summary_id=42 returned %d runs, want 1 (summary-42)", len(runs))
		}
	})

	t.Run("miss returns no runs and no error", func(t *testing.T) {
		runs, err := store.GetRunsByFailureID(t.Context(), 999)
		if err != nil {
			t.Fatalf("GetRunsByFailureID: %v", err)
		}
		if len(runs) != 0 {
			t.Fatalf("run count = %d, want 0", len(runs))
		}
	})

	t.Run("messages come back untruncated", func(t *testing.T) {
		messages, err := store.GetMessagesForRun(t.Context(), oldest)
		if err != nil {
			t.Fatalf("GetMessagesForRun: %v", err)
		}
		if len(messages) != 1 {
			t.Fatalf("message count = %d, want 1", len(messages))
		}
		if len(messages[0].Content) != 600 {
			t.Fatalf("content length = %d, want 600 (untruncated)", len(messages[0].Content))
		}
	})
}

// The run-detail reads take a bare agent_run_id, so the tenant join is the only
// thing standing between a caller with a foreign id and another tenant's data.
func TestAgentIndexStoreRunDetailReadsAreTenantScoped(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	startedAt := time.Now().UTC()

	runB := insertAgentRun(t, store.Pool(), tenantB, AgentRunRow{
		WorkflowID:       "tenant-b-workflow",
		RunID:            "tenant-b-run",
		AgentLabel:       "classification-agent",
		InitialPrompt:    "prompt",
		Choices:          []byte("{}"),
		Tools:            []byte("[]"),
		Status:           "COMPLETED",
		StartedAt:        startedAt,
		CreatedAt:        startedAt,
		IndexedByVersion: AgentIndexerVersion,
	})

	if _, err := store.Pool().Exec(t.Context(), `
INSERT INTO agent_messages (agent_run_id, sequence_id, iteration, role, content)
VALUES (@agent_run_id, 1, 1, 'assistant', 'tenant B message')`, pgx.NamedArgs{
		"agent_run_id": runB,
	}); err != nil {
		t.Fatalf("insert tenant B message: %v", err)
	}
	if _, err := store.Pool().Exec(t.Context(), `
INSERT INTO agent_tool_calls (agent_run_id, sequence_id, iteration, tool_name, tool_output)
VALUES (@agent_run_id, 1, 1, 'ssh', 'tenant B tool output')`, pgx.NamedArgs{
		"agent_run_id": runB,
	}); err != nil {
		t.Fatalf("insert tenant B tool call: %v", err)
	}

	ctxA := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantB.String())

	messagesB, err := store.GetMessagesForRun(ctxB, runB)
	if err != nil {
		t.Fatalf("GetMessagesForRun for owning tenant: %v", err)
	}
	if len(messagesB) != 1 {
		t.Fatalf("owning tenant message count = %d, want 1", len(messagesB))
	}
	toolCallsB, err := store.GetToolCalls(ctxB, runB)
	if err != nil {
		t.Fatalf("GetToolCalls for owning tenant: %v", err)
	}
	if len(toolCallsB) != 1 {
		t.Fatalf("owning tenant tool call count = %d, want 1", len(toolCallsB))
	}

	messagesA, err := store.GetMessagesForRun(ctxA, runB)
	if err != nil {
		t.Fatalf("GetMessagesForRun for foreign tenant: %v", err)
	}
	if len(messagesA) != 0 {
		t.Fatalf("foreign tenant read %d messages, want 0", len(messagesA))
	}
	toolCallsA, err := store.GetToolCalls(ctxA, runB)
	if err != nil {
		t.Fatalf("GetToolCalls for foreign tenant: %v", err)
	}
	if len(toolCallsA) != 0 {
		t.Fatalf("foreign tenant read %d tool calls, want 0", len(toolCallsA))
	}
}

func TestAgentIndexStoreDebugMetadataReadsUsePartialIndex(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))

	for _, tc := range []struct {
		name      string
		key       string
		wantIndex string
	}{
		{"failure_id", debugMetadataKeyFailureID, "idx_agent_runs_debug_metadata_failure_id"},
		{"summary_id", debugMetadataKeySummaryID, "idx_agent_runs_debug_metadata_summary_id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// SET LOCAL keeps the planner knob inside this transaction so it
			// can't ride a pooled connection into another test.
			tx, err := store.Pool().Begin(t.Context())
			if err != nil {
				t.Fatalf("begin tx: %v", err)
			}
			defer tx.Rollback(t.Context())

			// The fixture table is too small for the planner to prefer an index
			// on cost; this asserts eligibility, not choice. ORDER BY is omitted
			// so the sort can't be served by idx_agent_runs_started_at instead.
			if _, seqScanErr := tx.Exec(t.Context(), "SET LOCAL enable_seqscan = off"); seqScanErr != nil {
				t.Fatalf("disable seqscan: %v", seqScanErr)
			}

			query := fmt.Sprintf(
				"EXPLAIN SELECT id FROM agent_runs WHERE tenant_uuid = @tenant_uuid AND %s",
				debugMetadataPredicate(tc.key),
			)
			rows, err := tx.Query(t.Context(), query, pgx.NamedArgs{
				"tenant_uuid": tenant.DefaultTenantUUID,
				"id":          "42",
			})
			if err != nil {
				t.Fatalf("EXPLAIN: %v", err)
			}
			plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				t.Fatalf("collect plan: %v", err)
			}
			joined := strings.Join(plan, "\n")
			if !strings.Contains(joined, tc.wantIndex) {
				t.Fatalf("plan does not use %s:\n%s", tc.wantIndex, joined)
			}
		})
	}
}

func TestAgentIndexStoreGetRunsByFailureIDIsTenantScoped(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	startedAt := time.Now().UTC()

	for _, tc := range []struct {
		tenantUUID uuid.UUID
		runID      string
	}{
		{tenantA, "tenant-a-failure-42"},
		{tenantB, "tenant-b-failure-42"},
	} {
		insertAgentRun(t, store.Pool(), tc.tenantUUID, AgentRunRow{
			WorkflowID:       "classification-failure-workflow",
			RunID:            tc.runID,
			AgentLabel:       "classification-agent",
			InitialPrompt:    "prompt",
			Choices:          []byte("{}"),
			Tools:            []byte("[]"),
			DebugMetadata:    json.RawMessage(`{"failure_id": 42}`),
			Status:           "COMPLETED",
			StartedAt:        startedAt,
			CreatedAt:        startedAt,
			IndexedByVersion: AgentIndexerVersion,
		})
	}

	for _, tc := range []struct {
		tenantUUID uuid.UUID
		wantRunID  string
	}{
		{tenantA, "tenant-a-failure-42"},
		{tenantB, "tenant-b-failure-42"},
	} {
		ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tc.tenantUUID.String())
		runs, err := store.GetRunsByFailureID(ctx, 42)
		if err != nil {
			t.Fatalf("GetRunsByFailureID for %s: %v", tc.tenantUUID, err)
		}
		if len(runs) != 1 || runs[0].RunID != tc.wantRunID {
			gotRunIDs := []string{}
			for _, r := range runs {
				gotRunIDs = append(gotRunIDs, r.RunID)
			}
			t.Fatalf("tenant %s got runs %v, want exactly [%s]", tc.tenantUUID, gotRunIDs, tc.wantRunID)
		}
	}
}

func TestAgentIndexStoreGetRunsBySummaryIDIsTenantScoped(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	startedAt := time.Now().UTC()

	for _, tc := range []struct {
		tenantUUID uuid.UUID
		runID      string
	}{
		{tenantA, "tenant-a-summary-42"},
		{tenantB, "tenant-b-summary-42"},
	} {
		insertAgentRun(t, store.Pool(), tc.tenantUUID, AgentRunRow{
			WorkflowID:       "classification-summary-workflow",
			RunID:            tc.runID,
			AgentLabel:       "recommendation-agent",
			InitialPrompt:    "prompt",
			Choices:          []byte("{}"),
			Tools:            []byte("[]"),
			DebugMetadata:    json.RawMessage(`{"summary_id": 42}`),
			Status:           "COMPLETED",
			StartedAt:        startedAt,
			CreatedAt:        startedAt,
			IndexedByVersion: AgentIndexerVersion,
		})
	}

	for _, tc := range []struct {
		tenantUUID uuid.UUID
		wantRunID  string
	}{
		{tenantA, "tenant-a-summary-42"},
		{tenantB, "tenant-b-summary-42"},
	} {
		ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tc.tenantUUID.String())
		runs, err := store.GetRunsBySummaryID(ctx, 42)
		if err != nil {
			t.Fatalf("GetRunsBySummaryID for %s: %v", tc.tenantUUID, err)
		}
		if len(runs) != 1 || runs[0].RunID != tc.wantRunID {
			gotRunIDs := []string{}
			for _, r := range runs {
				gotRunIDs = append(gotRunIDs, r.RunID)
			}
			t.Fatalf("tenant %s got runs %v, want exactly [%s]", tc.tenantUUID, gotRunIDs, tc.wantRunID)
		}
	}
}

func TestAgentIndexStoreDebugMetadataIDMatching(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
	startedAt := time.Now().UTC()

	// The comparison is textual, so a JSON string id matches the same number.
	// 42.5 and 42.0 do not: ->> renders the stored numeric, which preserves
	// scale (4.2e1 would match, since it renders as 42).
	for i, meta := range []string{
		`{"failure_id": 42}`,
		`{"failure_id": "42"}`,
		`{"failure_id": "not-a-number"}`,
		`{"failure_id": 42.5}`,
		`{"failure_id": 42.0}`,
		`{"failure_id": {"nested": 1}}`,
		`{"summary_id": "also-not-a-number"}`,
	} {
		insertAgentRun(t, store.Pool(), tenant.DefaultTenantUUID, AgentRunRow{
			WorkflowID:       "classification-failure-workflow",
			RunID:            fmt.Sprintf("value-%d", i),
			AgentLabel:       "classification-agent",
			InitialPrompt:    "prompt",
			Choices:          []byte("{}"),
			Tools:            []byte("[]"),
			DebugMetadata:    json.RawMessage(meta),
			Status:           "COMPLETED",
			StartedAt:        startedAt,
			CreatedAt:        startedAt,
			IndexedByVersion: AgentIndexerVersion,
		})
	}

	runs, err := store.GetRunsByFailureID(t.Context(), 42)
	if err != nil {
		t.Fatalf("GetRunsByFailureID: %v", err)
	}
	gotRunIDs := []string{}
	for _, r := range runs {
		gotRunIDs = append(gotRunIDs, r.RunID)
	}
	wantRunIDs := []string{"value-0", "value-1"}
	if !reflect.DeepEqual(gotRunIDs, wantRunIDs) {
		t.Fatalf("run ids = %v, want %v", gotRunIDs, wantRunIDs)
	}
}

func TestAgentIndexStoreRejectsUnindexedDebugMetadataKey(t *testing.T) {
	store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))

	for _, key := range []string{"mode", "", "FAILURE_ID", "failure_id'"} {
		runs, err := store.runsByDebugMetadata(t.Context(), key, 42)
		if err == nil {
			t.Fatalf("key %q returned no error, want rejection", key)
		}
		if want := fmt.Sprintf("no debug_metadata index for key %q", key); err.Error() != want {
			t.Fatalf("key %q error = %q, want %q", key, err, want)
		}
		if runs != nil {
			t.Fatalf("key %q returned %d runs, want nil", key, len(runs))
		}
	}
}
