// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package orchestration

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

type failingRunDB struct {
	runDB
	queryContains string
	err           error
}

func (db *failingRunDB) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	if strings.Contains(query, db.queryContains) {
		return nil, db.err
	}
	return db.runDB.Query(ctx, query, args...)
}

func TestControllerReconciliationRequiresContextClient(t *testing.T) {
	f := newControllerFixture(t, "")
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
	if err := f.controller.reconcileRun(ctx, &Run{LaunchAttemptedAt: &f.fact.ValidFrom}); err == nil || !strings.Contains(err.Error(), "Temporal client in context") {
		t.Fatalf("reconciliation without context client error = %v", err)
	}
}

func TestControllerReconcilesDeadlinesAndTerminalExecutions(t *testing.T) {
	for _, status := range []enums.WorkflowExecutionStatus{enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, enums.WORKFLOW_EXECUTION_STATUS_FAILED, enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT} {
		t.Run(status.String(), func(t *testing.T) {
			f := newControllerFixture(t, "")
			if _, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact); err != nil {
				t.Fatal(err)
			}
			run := f.loadRun(t)
			f.client.confirm(run.WorkflowID, *run.TemporalRunID, status)
			if status == enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
				if _, err := f.pool.Exec(f.ctx, `UPDATE orchestration_runs SET ingestion_deadline = now() - interval '1 minute' WHERE id = @id`, pgx.NamedArgs{"id": run.ID}); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.controller.ReconcileFactTriggers(f.ctx); err != nil {
				t.Fatal(err)
			}
			updated := f.loadRun(t)
			want := IngestionFailed
			if status == enums.WORKFLOW_EXECUTION_STATUS_RUNNING || status == enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT {
				want = IngestionTimeout
			}
			if updated.IngestionState != want || updated.IngestionCompletedAt == nil || f.starts != 1 {
				t.Fatalf("run=%+v starts=%d", updated, f.starts)
			}
		})
	}
}

func TestControllerLateConfirmationPreservesTimeout(t *testing.T) {
	f := newControllerFixture(t, "")
	// A context timeout leaves the Temporal start outcome unknown.
	f.executeErr = context.DeadlineExceeded
	if _, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact); err == nil {
		t.Fatal("expected start error")
	}
	run := f.loadRun(t)
	if _, err := f.pool.Exec(f.ctx, `UPDATE orchestration_runs SET ingestion_deadline = now() - interval '1 minute' WHERE id = @id`, pgx.NamedArgs{"id": run.ID}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.controller.ReconcileFactTriggers(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if run = f.loadRun(t); run.IngestionState != IngestionTimeout {
		t.Fatalf("lost pending launch: %+v", run)
	}
	f.client.confirm(run.WorkflowID, uuid.NewString(), enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
	if err := f.controller.ReconcileFactTriggers(f.ctx); err != nil {
		t.Fatal(err)
	}
	run = f.loadRun(t)
	if run.IngestionState != IngestionTimeout || run.TemporalRunID == nil || f.starts != 1 {
		t.Fatalf("late confirmation changed outcome or relaunched: %+v starts=%d", run, f.starts)
	}
}

func TestControllerAcceptedRunPreservesAdmission(t *testing.T) {
	f := newControllerFixture(t, "")
	if _, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact); err != nil {
		t.Fatal(err)
	}
	run := f.loadRun(t)
	if _, _, err := f.runs.TransitionIngestion(f.ctx, run.OrchestrationType, run.WorkflowID, Accepted, "admitted"); err != nil {
		t.Fatal(err)
	}
	f.client.confirm(run.WorkflowID, *run.TemporalRunID, enums.WORKFLOW_EXECUTION_STATUS_FAILED)
	if err := f.controller.ReconcileFactTriggers(f.ctx); err != nil {
		t.Fatal(err)
	}
	run = f.loadRun(t)
	if run.IngestionState != Accepted || f.starts != 1 {
		t.Fatalf("accepted decision changed: %+v", run)
	}
}

func TestControllerUnlaunchedTimeoutsDoNotQueryTemporal(t *testing.T) {
	for _, scenario := range []string{"preparation timeout", "interrupted preparation"} {
		t.Run(scenario, func(t *testing.T) {
			f := newControllerFixture(t, "")
			f.client.describeFn = func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
				t.Fatal("unattempted launch queried Temporal")
				return nil, nil
			}
			if scenario == "preparation timeout" {
				f.controller.config.IngestionTimeout = time.Nanosecond
				started, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact)
				if err != nil || started || f.starts != 0 {
					t.Fatalf("preparation timeout started=%v error=%v", started, err)
				}
			} else {
				input := newTestRun()
				input.IngestionDeadline = time.Now().Add(-time.Minute)
				if _, _, err := f.runs.Insert(f.ctx, input); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				if err := f.controller.reconcileRuns(f.ctx); err != nil {
					t.Fatal(err)
				}
			}
			pending, err := f.runs.ListPending(f.ctx, "breakfix")
			if err != nil || len(pending) != 0 {
				t.Fatalf("known-unlaunched timeout remains pending: %+v error=%v", pending, err)
			}
			var timedOut int
			if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM orchestration_runs
				WHERE tenant_uuid = @tenant_uuid AND ingestion_state = 'INGESTION_TIMEOUT'
				AND launch_attempted_at IS NULL AND ingestion_completed_at IS NOT NULL`,
				pgx.NamedArgs{"tenant_uuid": f.fact.TenantUUID}).Scan(&timedOut); err != nil || timedOut != 1 {
				t.Fatalf("timeout not retained: count=%d error=%v", timedOut, err)
			}
		})
	}
}

func TestControllerDoesNotLaunchWithoutAttemptRecord(t *testing.T) {
	f := newControllerFixture(t, "")
	storeErr := errors.New("attempt tracking unavailable")
	f.controller.config.Runtime.Runs = NewRunStore(&failingRunDB{
		runDB: f.pool, queryContains: "SET launch_attempted_at =", err: storeErr,
	})
	started, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact)
	if started || !errors.Is(err, storeErr) || f.starts != 0 || f.loadRun(t).LaunchAttemptedAt != nil {
		t.Fatalf("unrecorded launch started=%v calls=%d error=%v", started, f.starts, err)
	}
}

func TestControllerRecoversFailedLaunchConfirmation(t *testing.T) {
	f := newControllerFixture(t, "")
	storeErr := errors.New("confirmation unavailable")
	f.controller.config.Runtime.Runs = NewRunStore(&failingRunDB{runDB: f.pool, queryContains: "SET temporal_run_id =", err: storeErr})
	started, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact)
	if !started || !errors.Is(err, storeErr) {
		t.Fatalf("launch started=%v error=%v", started, err)
	}
	if run := f.loadRun(t); run.TemporalRunID != nil || run.IngestionState != Ingesting {
		t.Fatalf("unexpected unconfirmed run: %+v", run)
	}
	// A fresh controller has no in-memory launch context to rely on for recovery.
	config := f.controller.config
	runtime := *config.Runtime
	runtime.Runs = NewRunStore(f.pool)
	config.Runtime = &runtime
	restarted, err := NewController("breakfix", f.hooks, workertest.NewRecordingWorker(), config)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := restarted.ReconcileFactTriggers(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if run := f.loadRun(t); run.TemporalRunID == nil || f.starts != 1 || f.hooks.prepares.Load() != 1 {
		t.Fatalf("recovery did not preserve the launch: run=%+v starts=%d prepares=%d", run, f.starts, f.hooks.prepares.Load())
	}
}

func TestReconcileQueryContext(t *testing.T) {
	started := time.Now()
	queryCtx, cancel := queryContext(t.Context())
	completed := time.Now()
	deadline, ok := queryCtx.Deadline()
	if !ok || deadline.Before(started.Add(15*time.Second)) || deadline.After(completed.Add(15*time.Second)) {
		t.Fatalf("query deadline = %s, want the internal timeout", deadline)
	}
	cancel()
	if queryCtx.Err() != context.Canceled || t.Context().Err() != nil {
		t.Fatal("query cancellation must stay local to its child context")
	}

	// The internal timeout must still leave time under a shorter caller deadline.
	parentDeadline := time.Now().Add(10 * time.Second)
	parentCtx, parentCancel := context.WithDeadline(t.Context(), parentDeadline)
	defer parentCancel()
	limitedCtx, limitedCancel := queryContext(parentCtx)
	defer limitedCancel()
	limitedDeadline, ok := limitedCtx.Deadline()
	if !ok || limitedDeadline.After(parentDeadline.Add(-4*time.Second)) {
		t.Fatalf("query consumed the caller's bookkeeping budget: deadline=%s", limitedDeadline)
	}
	parentCancel()
	if limitedCtx.Err() != context.Canceled {
		t.Fatal("query did not inherit parent cancellation")
	}
}

func TestControllerDescribeTimeoutPreservesExpiryAndLaterRuns(t *testing.T) {
	f := newControllerFixture(t, "")
	ctx, cancel := context.WithTimeout(f.ctx, 4*time.Second)
	defer cancel()
	var runs []*Run
	for range 2 {
		input := newTestRun()
		run, _, insertErr := f.runs.Insert(ctx, input)
		if insertErr != nil {
			t.Fatal(insertErr)
		}
		if _, attemptErr := f.runs.MarkLaunchAttempted(ctx, input.OrchestrationType, input.WorkflowID); attemptErr != nil {
			t.Fatal(attemptErr)
		}
		if _, expireErr := f.pool.Exec(ctx, `UPDATE orchestration_runs SET ingestion_deadline = now() - interval '1 minute' WHERE id = @id`, pgx.NamedArgs{"id": run.ID}); expireErr != nil {
			t.Fatal(expireErr)
		}
		runs = append(runs, run)
	}
	calls := 0
	f.client.describeFn = func(queryCtx context.Context, _, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		calls++
		queryDeadline, ok := queryCtx.Deadline()
		if !ok || !queryDeadline.Before(time.Now().Add(3*time.Second)) {
			t.Fatal("Describe did not reserve time under the parent deadline")
		}
		if calls == 1 {
			<-queryCtx.Done()
			return nil, queryCtx.Err()
		}
		return nil, serviceerror.NewNotFound("not started")
	}
	if err := f.controller.reconcileRuns(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("reconcile error = %v, want the joined Describe timeout", err)
	}
	if ctx.Err() != nil || calls != 2 {
		t.Fatalf("lookup blocked later runs or canceled the parent: calls=%d error=%v", calls, ctx.Err())
	}
	for _, run := range runs {
		stored, getErr := f.runs.Get(ctx, run.OrchestrationType, run.WorkflowID)
		if getErr != nil {
			t.Fatal(getErr)
		}
		if stored.IngestionState != IngestionTimeout || stored.IngestionCompletedAt == nil {
			t.Fatalf("expiry was not committed after lookup failure: %+v", stored)
		}
	}
}
