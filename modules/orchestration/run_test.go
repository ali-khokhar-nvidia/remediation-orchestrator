// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package orchestration

import (
	"errors"
	"log"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestMain(m *testing.M) {
	code := m.Run()
	if err := dbtest.CleanupTestProcess(); err != nil {
		log.Printf("dbtest cleanup failed: %v", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

func newTestRun() Run {
	now := time.Now().UTC().Truncate(time.Microsecond)
	return Run{
		OrchestrationType: "breakfix", ScriptID: uuid.New(), ScriptName: "repair.star",
		CallbackName: "on_unhealthy", WorkflowName: "repair_node",
		Source: "inventory", Fact: "node_health", SystemKey: "node-001/health",
		FactObservedAt: now, WorkflowID: uuid.NewString(), IngestionDeadline: now.Add(10 * time.Minute),
	}
}

func TestRunStoreListPending(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewRunStore(pool)
	tenantID := uuid.New()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantID.String())
	if _, err := store.ListPending(t.Context(), "breakfix"); err == nil {
		t.Fatal("ListPending accepted missing tenant context")
	}
	empty, err := store.ListPending(ctx, "breakfix")
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty ListPending() = %v, error = %v", empty, err)
	}

	expected := make(map[uuid.UUID]bool)
	createdAt := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	for _, scope := range []struct {
		tenant uuid.UUID
		module string
	}{
		{tenantID, "breakfix"},
		{uuid.New(), "breakfix"},
		{tenantID, "screentest"},
	} {
		scopeCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), scope.tenant.String())
		for i, tc := range []struct {
			state     IngestionState
			confirmed bool
			pending   bool
			attempted bool
		}{
			{Ingesting, false, true, false},
			{Blocked, false, false, false},
			{Ingesting, true, true, false},
			{Accepted, false, true, false},
			{Accepted, true, false, false},
			{Skipped, false, false, false},
			{Skipped, true, false, false},
			{IngestionFailed, false, false, false},
			{IngestionFailed, true, false, false},
			{IngestionTimeout, false, true, true},
			{IngestionTimeout, false, false, false},
			{IngestionTimeout, true, false, false},
		} {
			input := newTestRun()
			input.OrchestrationType = scope.module
			run, _, insertErr := store.Insert(scopeCtx, input)
			if insertErr != nil {
				t.Fatal(insertErr)
			}
			if tc.attempted {
				if _, attemptErr := store.MarkLaunchAttempted(scopeCtx, scope.module, run.WorkflowID); attemptErr != nil {
					t.Fatal(attemptErr)
				}
			}
			if tc.confirmed {
				if _, confirmErr := store.SetTemporalRunID(scopeCtx, scope.module, run.WorkflowID, "confirmed"); confirmErr != nil {
					t.Fatal(confirmErr)
				}
			}
			if tc.state == Blocked {
				if _, blockErr := store.MarkBlocked(scopeCtx, run, "capacity"); blockErr != nil {
					t.Fatal(blockErr)
				}
			} else if tc.state != Ingesting {
				if _, _, transitionErr := store.TransitionIngestion(scopeCtx, scope.module, run.WorkflowID, tc.state, "admission decision"); transitionErr != nil {
					t.Fatal(transitionErr)
				}
			}
			// Equal timestamps exercise the ID tie-breaker; reverse timestamps
			// ensure ordering does not depend on insertion order.
			if _, updateErr := pool.Exec(scopeCtx, `UPDATE orchestration_runs SET created_at = @created_at WHERE id = @id`,
				pgx.NamedArgs{"id": run.ID, "created_at": createdAt.Add(-time.Duration(i/2) * time.Minute)}); updateErr != nil {
				t.Fatal(updateErr)
			}
			if scope.tenant == tenantID && scope.module == "breakfix" && tc.pending {
				expected[run.ID] = true
			}
		}
	}
	runs, err := store.ListPending(ctx, "breakfix")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != len(expected) {
		t.Fatalf("ListPending returned %d runs, want %d", len(runs), len(expected))
	}
	for i, run := range runs {
		if !expected[run.ID] || run.TenantUUID != tenantID || run.OrchestrationType != "breakfix" {
			t.Fatalf("unexpected pending run: %+v", run)
		}
		delete(expected, run.ID)
		if i > 0 {
			previous := runs[i-1]
			if previous.CreatedAt.After(run.CreatedAt) || previous.CreatedAt.Equal(run.CreatedAt) && strings.Compare(previous.ID.String(), run.ID.String()) >= 0 {
				t.Fatalf("pending runs are not ordered by creation time and ID: %+v, %+v", previous, run)
			}
		}
	}
}

func TestRunStoreMarkLaunchAttempted(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewRunStore(pool)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
	input := newTestRun()
	if _, _, err := store.Insert(ctx, input); err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkLaunchAttempted(t.Context(), input.OrchestrationType, input.WorkflowID); err == nil {
		t.Fatal("attempt accepted without tenant context")
	}
	otherCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
	if _, err := store.MarkLaunchAttempted(otherCtx, input.OrchestrationType, input.WorkflowID); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("cross-tenant attempt error=%v", err)
	}
	results := make(chan error, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, err := store.MarkLaunchAttempted(ctx, input.OrchestrationType, input.WorkflowID)
			results <- err
		})
	}
	wg.Wait()
	close(results)
	winners := 0
	for err := range results {
		if err == nil {
			winners++
		} else if !errors.Is(err, ErrRunConflict) {
			t.Fatal(err)
		}
	}
	run, err := store.Get(ctx, input.OrchestrationType, input.WorkflowID)
	if err != nil || winners != 1 || run.LaunchAttemptedAt == nil {
		t.Fatalf("attempt claim winners=%d run=%+v error=%v", winners, run, err)
	}
	for _, scenario := range []string{"expired", "decided", "confirmed"} {
		t.Run(scenario, func(t *testing.T) {
			candidate := newTestRun()
			if scenario == "expired" {
				candidate.IngestionDeadline = time.Now().Add(-time.Minute)
			}
			if _, _, err := store.Insert(ctx, candidate); err != nil {
				t.Fatal(err)
			}
			if scenario == "decided" {
				if _, _, err := store.TransitionIngestion(ctx, candidate.OrchestrationType, candidate.WorkflowID, Skipped, "no longer eligible"); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "confirmed" {
				if _, err := store.SetTemporalRunID(ctx, candidate.OrchestrationType, candidate.WorkflowID, "existing-run"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := store.MarkLaunchAttempted(ctx, candidate.OrchestrationType, candidate.WorkflowID); !errors.Is(err, ErrRunConflict) {
				t.Fatalf("%s attempt error=%v", scenario, err)
			}
		})
	}
}

func TestRunStoreMarkBlocked(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewRunStore(pool)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
	for _, tt := range []struct {
		state     IngestionState
		confirmed bool
		canBlock  bool
	}{
		{Ingesting, false, true},
		{IngestionTimeout, false, true},
		{Accepted, false, false},
		{Skipped, false, false},
		{IngestionFailed, false, false},
		{Ingesting, true, false},
		{IngestionTimeout, true, false},
	} {
		name := string(tt.state)
		if tt.confirmed {
			name += "/confirmed"
		}
		t.Run(name, func(t *testing.T) {
			input := newTestRun()
			run, _, err := store.Insert(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = store.MarkLaunchAttempted(ctx, input.OrchestrationType, input.WorkflowID); err != nil {
				t.Fatal(err)
			}
			if tt.confirmed {
				if _, err = store.SetTemporalRunID(ctx, input.OrchestrationType, input.WorkflowID, "confirmed"); err != nil {
					t.Fatal(err)
				}
			}
			if tt.state != Ingesting {
				if _, _, err = store.TransitionIngestion(ctx, input.OrchestrationType, input.WorkflowID, tt.state, "decision"); err != nil {
					t.Fatal(err)
				}
			}
			blocked, err := store.MarkBlocked(ctx, run, "capacity")
			stored, getErr := store.Get(ctx, input.OrchestrationType, input.WorkflowID)
			if getErr != nil {
				t.Fatal(getErr)
			}
			if tt.canBlock {
				if err != nil || blocked.IngestionState != Blocked || blocked.ID != run.ID || blocked.LaunchAttemptedAt != nil || blocked.IngestionCompletedAt != nil || blocked.IngestionReason != "capacity" {
					t.Fatalf("invalid blocked run: %+v error=%v", blocked, err)
				}
				if _, err = store.SetTemporalRunID(ctx, input.OrchestrationType, input.WorkflowID, "unexpected"); !errors.Is(err, ErrRunConflict) {
					t.Fatalf("blocked run accepted a confirmation: %v", err)
				}
			} else if !errors.Is(err, ErrRunConflict) || stored.ID != run.ID || stored.IngestionState != tt.state {
				t.Fatalf("protected run changed: %+v error=%v", stored, err)
			}
		})
	}
}

func TestRunStoreClaimBlocked(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewRunStore(pool)
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
	input := newTestRun()
	original, _, err := store.Insert(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	blocked, err := store.MarkBlocked(ctx, original, "maintenance")
	if err != nil {
		t.Fatal(err)
	}
	retry := input
	retry.ID, retry.UpdatedAt = blocked.ID, blocked.UpdatedAt
	retry.IngestionDeadline = blocked.IngestionDeadline.Add(time.Minute)
	retry.ScriptID, retry.WorkflowName = uuid.New(), "repair_retry"
	sameDeadline := retry
	sameDeadline.IngestionDeadline = blocked.IngestionDeadline
	if _, claimed, claimErr := store.ClaimBlocked(ctx, sameDeadline); claimErr != nil || claimed {
		t.Fatalf("retry reused its attempt deadline: claimed=%v error=%v", claimed, claimErr)
	}
	if _, _, err = store.ClaimBlocked(t.Context(), retry); err == nil {
		t.Fatal("claim accepted without a tenant")
	}
	otherCtx := tenantcontext.WithTenantUUIDInContext(ctx, uuid.NewString())
	if _, claimed, claimErr := store.ClaimBlocked(otherCtx, retry); claimErr != nil || claimed {
		t.Fatalf("cross-tenant claim=%v error=%v", claimed, claimErr)
	}
	type claimResult struct {
		claimed bool
		err     error
	}
	results := make(chan claimResult, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, claimed, claimErr := store.ClaimBlocked(ctx, retry)
			results <- claimResult{claimed, claimErr}
		})
	}
	wg.Wait()
	close(results)
	winners := 0
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.claimed {
			winners++
		}
	}
	claimed, err := store.Get(ctx, input.OrchestrationType, input.WorkflowID)
	if err != nil || winners != 1 || claimed.ID != original.ID || claimed.IngestionState != Ingesting || claimed.IngestionReason != "" || claimed.ScriptID != retry.ScriptID || claimed.WorkflowName != retry.WorkflowName || !claimed.IngestionDeadline.Equal(retry.IngestionDeadline) {
		t.Fatalf("retry claim winners=%d run=%+v error=%v", winners, claimed, err)
	}
	if _, err = store.MarkBlocked(ctx, original, "stale rejection"); !errors.Is(err, ErrRunConflict) {
		t.Fatalf("stale launch changed retry: %v", err)
	}
	if _, err = store.MarkLaunchAttempted(ctx, input.OrchestrationType, input.WorkflowID); err != nil {
		t.Fatal(err)
	}
	if _, err = store.MarkBlocked(ctx, claimed, "capacity"); err != nil {
		t.Fatal(err)
	}
	if _, won, claimErr := store.ClaimBlocked(ctx, retry); claimErr != nil || won {
		t.Fatalf("stale blocked snapshot claimed a newer retry: won=%v error=%v", won, claimErr)
	}
}

func TestRunStore(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewRunStore(pool)
	tenantID := uuid.New()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantID.String())

	t.Run("transaction row locking", func(t *testing.T) {
		input := newTestRun()
		run, _, err := store.Insert(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = store.GetForUpdate(ctx, input.OrchestrationType, input.WorkflowID); err == nil {
			t.Fatal("pool-backed store accepted transaction row locking")
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		lockedStore := NewRunStore(tx)
		otherCtx := tenantcontext.WithTenantUUIDInContext(ctx, uuid.NewString())
		if _, err = lockedStore.GetForUpdate(otherCtx, input.OrchestrationType, input.WorkflowID); !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("cross-tenant lock error = %v", err)
		}
		locked, err := lockedStore.GetForUpdate(ctx, input.OrchestrationType, input.WorkflowID)
		if err != nil {
			t.Fatal(err)
		}
		if locked.ID != run.ID {
			t.Fatalf("locked run ID = %s, want %s", locked.ID, run.ID)
		}
		contender, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer contender.Rollback(ctx)
		_, err = contender.Exec(ctx, "SELECT id FROM orchestration_runs WHERE id = @id FOR UPDATE NOWAIT", pgx.NamedArgs{"id": run.ID})
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
			t.Fatalf("competing transaction error = %v, want lock_not_available", err)
		}
	})

	t.Run("insert and duplicate observation", func(t *testing.T) {
		input := newTestRun()
		run, inserted, err := store.Insert(ctx, input)
		if err != nil || !inserted {
			t.Fatalf("Insert() inserted=%v error=%v", inserted, err)
		}
		if run.ID == uuid.Nil || run.TenantUUID != tenantID || run.CreatedAt.IsZero() || run.UpdatedAt.IsZero() || run.IngestionState != Ingesting || run.TemporalRunID != nil || run.LaunchAttemptedAt != nil || run.IngestionCompletedAt != nil {
			t.Fatalf("unexpected generated fields: %+v", run)
		}
		loaded, err := store.Get(ctx, input.OrchestrationType, input.WorkflowID)
		if err != nil {
			t.Fatal(err)
		}
		if loaded.ID != run.ID || loaded.ScriptID != input.ScriptID || loaded.ScriptName != input.ScriptName || loaded.CallbackName != input.CallbackName || loaded.WorkflowName != input.WorkflowName || loaded.Source != input.Source || loaded.Fact != input.Fact || loaded.SystemKey != input.SystemKey || !loaded.FactObservedAt.Equal(input.FactObservedAt) || !loaded.IngestionDeadline.Equal(input.IngestionDeadline) {
			t.Fatalf("run did not round-trip: %+v", loaded)
		}
		input.IngestionDeadline = input.IngestionDeadline.Add(time.Hour)
		input.ScriptName = "different.star"
		duplicate, inserted, err := store.Insert(ctx, input)
		if err != nil || inserted || duplicate.ID != run.ID || duplicate.ScriptName != run.ScriptName || !duplicate.IngestionDeadline.Equal(run.IngestionDeadline) || !duplicate.UpdatedAt.Equal(run.UpdatedAt) {
			t.Fatalf("duplicate changed run: %+v inserted=%v error=%v", duplicate, inserted, err)
		}
		input.OrchestrationType = "screentest"
		other, inserted, err := store.Insert(ctx, input)
		if err != nil || !inserted || other.ID == run.ID {
			t.Fatalf("independent module collided: %+v inserted=%v error=%v", other, inserted, err)
		}
	})

	t.Run("tenant isolation", func(t *testing.T) {
		input := newTestRun()
		run, _, err := store.Insert(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		otherCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
		if _, err = store.Get(otherCtx, input.OrchestrationType, input.WorkflowID); !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("cross-tenant Get() error=%v", err)
		}
		if _, err = store.SetTemporalRunID(otherCtx, input.OrchestrationType, input.WorkflowID, "other"); !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("cross-tenant update error=%v", err)
		}
		if _, _, err = store.TransitionIngestion(otherCtx, input.OrchestrationType, input.WorkflowID, Skipped, "other"); !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("cross-tenant transition error=%v", err)
		}
		other, inserted, err := store.Insert(otherCtx, input)
		if err != nil || !inserted || other.ID == run.ID {
			t.Fatalf("tenant identity collided: %+v inserted=%v error=%v", other, inserted, err)
		}
		input.TenantUUID = uuid.New()
		if _, _, err := store.Insert(ctx, input); err == nil {
			t.Fatal("accepted an explicit tenant that differs from context")
		}
		if _, _, err := store.Insert(t.Context(), newTestRun()); err == nil {
			t.Fatal("insert accepted missing tenant context")
		}
		if _, err := store.Get(t.Context(), input.OrchestrationType, input.WorkflowID); err == nil {
			t.Fatal("read accepted missing tenant context")
		}
		if _, err := store.SetTemporalRunID(t.Context(), input.OrchestrationType, input.WorkflowID, "run"); err == nil {
			t.Fatal("update accepted missing tenant context")
		}
		if _, _, err := store.TransitionIngestion(t.Context(), input.OrchestrationType, input.WorkflowID, Accepted, ""); err == nil {
			t.Fatal("transition accepted missing tenant context")
		}
	})

	t.Run("confirmed Temporal identity", func(t *testing.T) {
		input := newTestRun()
		if _, _, err := store.Insert(ctx, input); err != nil {
			t.Fatal(err)
		}
		confirmed, err := store.SetTemporalRunID(ctx, input.OrchestrationType, input.WorkflowID, "temporal-run-001")
		if err != nil {
			t.Fatal(err)
		}
		repeated, err := store.SetTemporalRunID(ctx, input.OrchestrationType, input.WorkflowID, "temporal-run-001")
		if err != nil || repeated.TemporalRunID == nil || *repeated.TemporalRunID != "temporal-run-001" || !repeated.UpdatedAt.Equal(confirmed.UpdatedAt) {
			t.Fatalf("repeated confirmation: %+v error=%v", repeated, err)
		}
		if _, err := store.SetTemporalRunID(ctx, input.OrchestrationType, input.WorkflowID, "temporal-run-002"); !errors.Is(err, ErrRunConflict) {
			t.Fatalf("replaced authoritative run ID: %v", err)
		}
	})

	t.Run("terminal decisions", func(t *testing.T) {
		for _, state := range []IngestionState{Accepted, Skipped, IngestionFailed, IngestionTimeout} {
			t.Run(string(state), func(t *testing.T) {
				input := newTestRun()
				if _, _, err := store.Insert(ctx, input); err != nil {
					t.Fatal(err)
				}
				reason := strings.Repeat("explanation ", 1000)
				run, changed, err := store.TransitionIngestion(ctx, input.OrchestrationType, input.WorkflowID, state, reason)
				if err != nil || !changed || run.IngestionState != state || run.IngestionReason != reason || run.IngestionCompletedAt == nil {
					t.Fatalf("transition: %+v changed=%v error=%v", run, changed, err)
				}
				repeated, changed, err := store.TransitionIngestion(ctx, input.OrchestrationType, input.WorkflowID, state, reason)
				if err != nil || changed || !repeated.IngestionCompletedAt.Equal(*run.IngestionCompletedAt) || !repeated.UpdatedAt.Equal(run.UpdatedAt) {
					t.Fatalf("repeated transition: %+v changed=%v error=%v", repeated, changed, err)
				}
				if _, _, err = store.TransitionIngestion(ctx, input.OrchestrationType, input.WorkflowID, state, "different reason"); !errors.Is(err, ErrRunConflict) {
					t.Fatalf("terminal reason was replaced: %v", err)
				}
				late, err := store.SetTemporalRunID(ctx, input.OrchestrationType, input.WorkflowID, "late-confirmation")
				if err != nil || late.IngestionState != state {
					t.Fatalf("late start confirmation: %+v error=%v", late, err)
				}
			})
		}
	})

	t.Run("invalid writes", func(t *testing.T) {
		for _, change := range []func(*Run){
			func(r *Run) { r.ScriptID = uuid.Nil },
			func(r *Run) { r.SystemKey = "" },
			func(r *Run) { r.SystemKey = " " },
			func(r *Run) { r.FactObservedAt = time.Time{} },
			func(r *Run) { r.IngestionDeadline = time.Time{} },
			func(r *Run) { r.IngestionState = Accepted },
			func(r *Run) { now := time.Now(); r.LaunchAttemptedAt = &now },
		} {
			input := newTestRun()
			change(&input)
			if _, _, err := store.Insert(ctx, input); err == nil {
				t.Fatalf("accepted invalid run %+v", input)
			}
		}
		input := newTestRun()
		if _, _, err := store.Insert(ctx, input); err != nil {
			t.Fatal(err)
		}
		if _, _, err := store.TransitionIngestion(ctx, input.OrchestrationType, input.WorkflowID, Ingesting, ""); err == nil {
			t.Fatal("accepted a nonterminal target")
		}
		if _, _, err := store.TransitionIngestion(ctx, input.OrchestrationType, input.WorkflowID, Skipped, " "); err == nil {
			t.Fatal("accepted an empty skip reason")
		}
		if _, err := store.SetTemporalRunID(ctx, input.OrchestrationType, input.WorkflowID, " "); err == nil {
			t.Fatal("accepted an empty Temporal ID")
		}
	})

	t.Run("concurrent duplicate insert and competing decisions", func(t *testing.T) {
		input := newTestRun()
		var wg sync.WaitGroup
		results := make(chan bool, 8)
		errs := make(chan error, 8)
		for range 8 {
			wg.Go(func() {
				_, inserted, err := store.Insert(ctx, input)
				results <- inserted
				errs <- err
			})
		}
		wg.Wait()
		close(results)
		close(errs)
		count := 0
		for inserted := range results {
			if inserted {
				count++
			}
		}
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		if count != 1 {
			t.Fatalf("created %d rows for one identity", count)
		}
		errs = make(chan error, 2)
		for _, state := range []IngestionState{Accepted, Skipped} {
			wg.Go(func() {
				_, _, err := store.TransitionIngestion(ctx, input.OrchestrationType, input.WorkflowID, state, string(state))
				errs <- err
			})
		}
		wg.Wait()
		close(errs)
		succeeded, conflicted := 0, 0
		for err := range errs {
			if err == nil {
				succeeded++
			} else if errors.Is(err, ErrRunConflict) {
				conflicted++
			} else {
				t.Fatal(err)
			}
		}
		if succeeded != 1 || conflicted != 1 {
			t.Fatalf("competing decisions: successes=%d conflicts=%d", succeeded, conflicted)
		}
	})

	t.Run("transaction rollback and commit", func(t *testing.T) {
		input := newTestRun()
		run, _, err := store.Insert(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `CREATE TABLE test_module_records (run_id UUID PRIMARY KEY REFERENCES orchestration_runs(id))`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := pool.Exec(ctx, `DROP TABLE test_module_records`); err != nil {
				t.Error(err)
			}
		})
		for _, commit := range []bool{false, true} {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = NewRunStore(tx).TransitionIngestion(ctx, input.OrchestrationType, input.WorkflowID, Accepted, "eligible"); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatal(err)
			}
			if _, err = tx.Exec(ctx, `INSERT INTO test_module_records (run_id) VALUES (@run_id)`, pgx.NamedArgs{"run_id": run.ID}); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatal(err)
			}
			if commit {
				err = tx.Commit(ctx)
			} else {
				err = tx.Rollback(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			loaded, err := store.Get(ctx, input.OrchestrationType, input.WorkflowID)
			if err != nil {
				t.Fatal(err)
			}
			var records int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM test_module_records`).Scan(&records); err != nil {
				t.Fatal(err)
			}
			if commit && (loaded.IngestionState != Accepted || records != 1) || !commit && (loaded.IngestionState != Ingesting || records != 0) {
				t.Fatalf("commit=%v state=%s module records=%d", commit, loaded.IngestionState, records)
			}
		}
	})

	t.Run("migration rollback and reapply", func(t *testing.T) {
		if err := schema.MigrateTo(ctx, slogt.New(t), pool.Config().ConnString(), 270); err != nil {
			t.Fatal(err)
		}
		var absent bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass('orchestration_runs') IS NULL`).Scan(&absent); err != nil || !absent {
			t.Fatalf("table remains after rollback: absent=%v error=%v", absent, err)
		}
		if err := schema.MigrateTo(ctx, slogt.New(t), pool.Config().ConnString(), 272); err != nil {
			t.Fatal(err)
		}

		if _, inserted, err := store.Insert(ctx, newTestRun()); err != nil || !inserted {
			t.Fatalf("reapplied schema: inserted=%v error=%v", inserted, err)
		}
	})
}
