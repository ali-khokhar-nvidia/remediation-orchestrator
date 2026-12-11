// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package orchestration

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func newAdmission(t *testing.T) (*Controller, *pgxpool.Pool, context.Context, *Run) {
	t.Helper()
	pool := dbtest.NewMaestroTestDB(t)
	m := &Controller{orchestrationType: "qualification", config: ControllerConfig{Runtime: &ControllerRuntime{Runs: NewRunStore(pool)}}}
	ctx := tenantcontext.WithTenantIDInContext(tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString()), "repair-tenant")
	run, _, err := NewRunStore(pool).Insert(ctx, Run{
		OrchestrationType: "qualification", ScriptID: uuid.New(), ScriptName: "repair.star", CallbackName: "repair_candidate", WorkflowName: "repair_asset",
		Source: "inventory", Fact: "asset_health", SystemKey: "health-001",
		FactObservedAt: time.Now().UTC(), WorkflowID: uuid.NewString(), IngestionDeadline: time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	return m, pool, ctx, run
}

func TestAdmissionDecisions(t *testing.T) {
	for _, state := range []IngestionState{Accepted, Skipped} {
		t.Run(string(state), func(t *testing.T) {
			m, pool, ctx, run := newAdmission(t)
			args := ingestionDecisionArgs{WorkflowID: run.WorkflowID, RunID: uuid.NewString(), State: state, Reason: "local admission policy"}
			first, err := m.activitySetIngestionDecision(ctx, args)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = pool.Exec(ctx, "UPDATE orchestration_runs SET ingestion_deadline = now() - interval '1 minute' WHERE id = @id", pgx.NamedArgs{"id": run.ID}); err != nil {
				t.Fatal(err)
			}
			retry, err := m.activitySetIngestionDecision(ctx, args)
			if err != nil {
				t.Fatal(err)
			}
			if first.IngestionState != state || first.ID != retry.ID || first.TemporalRunID == nil || *first.TemporalRunID != args.RunID || !first.IngestionCompletedAt.Equal(*retry.IngestionCompletedAt) {
				t.Fatalf("non-idempotent decision: first=%+v retry=%+v", first, retry)
			}
			args.State = Accepted
			if state == Accepted {
				args.State = Skipped
			}
			if _, err := m.activitySetIngestionDecision(ctx, args); !errors.Is(err, ErrRunConflict) {
				t.Fatalf("conflicting decision error=%v", err)
			}
		})
	}
}

func TestSetIngestionDecisionWorkflow(t *testing.T) {
	f := newControllerFixture(t, "")
	run, _, err := f.runs.Insert(f.ctx, Run{
		OrchestrationType: "breakfix", ScriptID: uuid.New(), ScriptName: "admission.star", CallbackName: "candidate", WorkflowName: "admit",
		Source: "inventory", Fact: "asset_health", SystemKey: "health-001",
		FactObservedAt: time.Now().UTC(), WorkflowID: uuid.NewString(), IngestionDeadline: time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	for name, fn := range f.worker.Activities {
		env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
	}
	env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: f.ctx})
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: run.WorkflowID})
	env.ExecuteWorkflow(func(ctx workflow.Context) (*Run, error) {
		return f.controller.SetIngestionDecision(ctx, Accepted, "eligible")
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var decision Run
	if err := env.GetWorkflowResult(&decision); err != nil {
		t.Fatal(err)
	}
	if decision.ID != run.ID || decision.WorkflowID != run.WorkflowID || decision.TemporalRunID == nil || *decision.TemporalRunID == "" || decision.IngestionState != Accepted {
		t.Fatalf("workflow decision = %+v", decision)
	}
}

func TestAcceptanceRollbackAndTenantIsolation(t *testing.T) {
	m, pool, ctx, run := newAdmission(t)
	args := ingestionDecisionArgs{WorkflowID: run.WorkflowID, RunID: uuid.NewString(), State: Accepted, Reason: "eligible"}
	otherCtx := tenantcontext.WithTenantUUIDInContext(ctx, uuid.NewString())
	if _, err := m.activitySetIngestionDecision(otherCtx, args); err == nil {
		t.Fatal("other tenant accepted repair")
	}
	if _, err := m.activitySetIngestionDecision(t.Context(), args); err == nil {
		t.Fatal("missing tenant accepted repair")
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE orchestration_runs ADD CONSTRAINT reject_test_acceptance CHECK (ingestion_state <> 'ACCEPTED') NOT VALID"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.activitySetIngestionDecision(ctx, args); err == nil {
		t.Fatal("expected admission transition failure")
	}
	stored, err := NewRunStore(pool).Get(ctx, "qualification", run.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.IngestionState != Ingesting || stored.TemporalRunID != nil {
		t.Fatalf("acceptance escaped rollback: %+v", stored)
	}
}

func TestAdmissionDeadlineAndConcurrentRetries(t *testing.T) {
	t.Run("deadline", func(t *testing.T) {
		m, pool, ctx, run := newAdmission(t)
		if _, err := pool.Exec(ctx, "UPDATE orchestration_runs SET ingestion_deadline = now() - interval '1 minute' WHERE id = @id", pgx.NamedArgs{"id": run.ID}); err != nil {
			t.Fatal(err)
		}
		if _, err := m.activitySetIngestionDecision(ctx, ingestionDecisionArgs{WorkflowID: run.WorkflowID, RunID: uuid.NewString(), State: Accepted, Reason: "late"}); err == nil {
			t.Fatal("accepted after deadline")
		}
	})
	t.Run("concurrent retries", func(t *testing.T) {
		m, _, ctx, run := newAdmission(t)
		args := ingestionDecisionArgs{WorkflowID: run.WorkflowID, RunID: uuid.NewString(), State: Accepted, Reason: "eligible"}
		var wg sync.WaitGroup
		results := make(chan *Run, 4)
		errs := make(chan error, 4)
		for range 4 {
			wg.Go(func() { r, err := m.activitySetIngestionDecision(ctx, args); results <- r; errs <- err })
		}
		wg.Wait()
		close(results)
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		var completedAt *time.Time
		for r := range results {
			if r.ID != run.ID || r.IngestionState != Accepted || r.IngestionReason != args.Reason || r.TemporalRunID == nil || *r.TemporalRunID != args.RunID || r.IngestionCompletedAt == nil {
				t.Fatalf("unexpected concurrent admission result: %+v", r)
			}
			if completedAt != nil && !completedAt.Equal(*r.IngestionCompletedAt) {
				t.Fatal("retries changed the admission completion time")
			}
			completedAt = r.IngestionCompletedAt
		}
	})
}

func TestAdmissionScopeAndValidation(t *testing.T) {
	t.Run("missing run", func(t *testing.T) {
		c, _, ctx, _ := newAdmission(t)
		for _, state := range []IngestionState{Accepted, Skipped} {
			_, err := c.activitySetIngestionDecision(ctx, ingestionDecisionArgs{
				WorkflowID: uuid.NewString(), RunID: uuid.NewString(), State: state, Reason: "eligible",
			})
			var applicationErr *temporal.ApplicationError
			if !errors.Is(err, ErrRunNotFound) || !errors.As(err, &applicationErr) || !applicationErr.NonRetryable() || applicationErr.Type() != "orchestration_run_not_found" {
				t.Fatalf("missing run decision %s error = %v, want non-retryable not-found error", state, err)
			}
		}
	})
	t.Run("orchestration type", func(t *testing.T) {
		c, _, ctx, run := newAdmission(t)
		other := *c
		other.orchestrationType = "other"
		if _, err := other.activitySetIngestionDecision(ctx, ingestionDecisionArgs{
			WorkflowID: run.WorkflowID, RunID: uuid.NewString(), State: Accepted, Reason: "eligible",
		}); !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("other orchestration type admission error = %v", err)
		}
	})
	t.Run("execution identity", func(t *testing.T) {
		c, _, ctx, run := newAdmission(t)
		if _, err := c.config.Runtime.Runs.SetTemporalRunID(ctx, c.orchestrationType, run.WorkflowID, "confirmed-run"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.activitySetIngestionDecision(ctx, ingestionDecisionArgs{
			WorkflowID: run.WorkflowID, RunID: "different-run", State: Accepted, Reason: "eligible",
		}); !errors.Is(err, ErrRunConflict) {
			t.Fatalf("different execution admission error = %v", err)
		}
		stored, err := c.config.Runtime.Runs.Get(ctx, c.orchestrationType, run.WorkflowID)
		if err != nil {
			t.Fatal(err)
		}
		if stored.IngestionState != Ingesting || stored.TemporalRunID == nil || *stored.TemporalRunID != "confirmed-run" {
			t.Fatalf("conflicting execution changed admission: %+v", stored)
		}
	})
	t.Run("invalid decisions", func(t *testing.T) {
		c, _, ctx, run := newAdmission(t)
		for _, args := range []ingestionDecisionArgs{
			{WorkflowID: run.WorkflowID, RunID: uuid.NewString(), State: IngestionFailed, Reason: "failed"},
			{WorkflowID: run.WorkflowID, RunID: uuid.NewString(), State: Accepted, Reason: " "},
		} {
			_, err := c.activitySetIngestionDecision(ctx, args)
			var applicationErr *temporal.ApplicationError
			if !errors.As(err, &applicationErr) || !applicationErr.NonRetryable() {
				t.Fatalf("invalid decision error = %v, want non-retryable application error", err)
			}
		}
		stored, err := c.config.Runtime.Runs.Get(ctx, c.orchestrationType, run.WorkflowID)
		if err != nil {
			t.Fatal(err)
		}
		if stored.IngestionState != Ingesting || stored.TemporalRunID != nil {
			t.Fatalf("invalid decisions changed admission: %+v", stored)
		}
	})
}
