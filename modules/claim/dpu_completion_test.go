// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package claim

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dpurecovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestDpuCompletionOnlyReleasesVerifiedOwnerIncident(t *testing.T) {
	for _, tt := range []struct {
		name         string
		modify       func(*dpurecovery.Result)
		wantComplete bool
	}{
		{"verified owner", func(*dpurecovery.Result) {}, true},
		{"different run", func(e *dpurecovery.Result) { e.RunID = "foreign-run" }, false},
		{"different incident", func(e *dpurecovery.Result) { e.IncidentKey = "foreign-incident" }, false},
		{"different site", func(e *dpurecovery.Result) { e.SiteID = "foreign-site" }, false},
		{"failed recovery", func(e *dpurecovery.Result) { e.Recovered = false }, false},
		{"expired recovery", func(e *dpurecovery.Result) { e.ValidUntil = time.Now().Add(-time.Second) }, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pool := dbtest.NewMaestroTestDB(t)
			m := &Module{pool: pool, config: &ModuleConfig{EnableDurableClaims: true}}
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			env.RegisterActivityWithOptions(func(ctx context.Context) (*completeDpuRecoveryResult, error) {
				info := activity.GetInfo(ctx)
				owner := claimOwner{WorkflowID: info.WorkflowExecution.ID, RunID: info.WorkflowExecution.RunID}
				claim := durableClaimArgs{Pool: "nico-host/host-1", Identity: "hall/site", IncidentKey: "incident", Policy: claimPolicy{MaxAttempts: 2, AttemptWindow: time.Hour, Cooldown: time.Minute}}
				if _, err := (&claimStore{pool: pool}).tryAcquire(ctx, upToArgs{Limit: 1, Pool: claim.Pool, Durable: &claim}, owner); err != nil {
					return nil, err
				}
				now := time.Now()
				e := &dpurecovery.Result{Recovered: true, Reason: "stable_health", Action: "restart", DataHall: "hall", SiteID: "site", HostMachineID: "host-1", DpuMachineIDs: []string{"dpu-1"}, IncidentKey: "incident", WorkflowID: owner.WorkflowID, RunID: owner.RunID, StartedAt: now.Add(-time.Minute), VerifiedAt: now.Add(-time.Second), ValidUntil: now.Add(time.Minute)}
				tt.modify(e)
				result, err := m.completeDpuRecoveryActivity(ctx, completeDpuRecoveryArgs{Evidence: e})
				if err == nil {
					_, err = m.completeDpuRecoveryActivity(ctx, completeDpuRecoveryArgs{Evidence: e})
				}
				return result, err
			}, activity.RegisterOptions{Name: "test_complete_verified"})
			value, err := env.ExecuteActivity("test_complete_verified")
			if (err == nil) != tt.wantComplete {
				t.Fatalf("completion error=%v wantComplete=%v", err, tt.wantComplete)
			}
			if tt.wantComplete {
				var result completeDpuRecoveryResult
				if err = value.Get(&result); err != nil {
					t.Fatal(err)
				}
				if !result.Completed {
					t.Fatal("verified owner not completed")
				}
			}
			rows, err := pool.Query(t.Context(), `SELECT workflow_id = '' AND cooldown_until > clock_timestamp() FROM durable_claims WHERE pool_name = @pool`, pgx.NamedArgs{"pool": "nico-host/host-1"})
			if err != nil {
				t.Fatal(err)
			}
			completed, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[bool])
			if err != nil {
				t.Fatal(err)
			}
			if completed != tt.wantComplete {
				t.Fatalf("claim completed=%v want=%v", completed, tt.wantComplete)
			}
		})
	}
}

func TestDpuCompletionRejectsDictionaryEvidence(t *testing.T) {
	m, err := New(&ModuleConfig{}, worker.NewMockWorker(), nil, slogt.New(t))
	if err != nil {
		t.Fatal(err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	calls := 0
	env.RegisterActivityWithOptions(func(context.Context, completeDpuRecoveryArgs) (*completeDpuRecoveryResult, error) {
		calls++
		return &completeDpuRecoveryResult{Completed: true}, nil
	}, activity.RegisterOptions{Name: "claim/complete_dpu_recovery"})
	rt, err := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("claim", m)))
	if err != nil {
		t.Fatal(err)
	}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
		_, _, err := repl.Execute(`claim.complete_dpu_recovery({"recovered": True})`)
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "dpurecovery.Result") {
		t.Fatalf("forged dictionary error=%v", err)
	}
	if calls != 0 {
		t.Fatalf("forged evidence dispatched %d completion calls", calls)
	}
}
