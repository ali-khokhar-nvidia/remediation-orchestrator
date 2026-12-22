// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/dynamicconfig"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/claim"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// Exercise real Temporal Continue-As-New and worker replay with a real durable
// claim. NICo actions are counted fixtures; this test never reaches hardware.
func TestDpuRecoveryCheckpointServiceKeepsClaimAcrossWorkerRestart(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"restart", "firmware"} {
		action := action
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
			defer cancel()
			server, err := temporaltest.StartServer(ctx, slogt.New(t), temporaltest.WithFastScheduling(), func(d dynamicconfig.StaticClient) {
				d[dynamicconfig.HistoryCountSuggestContinueAsNew.Key()] = 20
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(server.Shutdown)
			tc := server.GetClient()
			pool := dbtest.NewMaestroTestDB(t)
			cfg := validConfig()
			registered := workertest.NewRecordingWorker()
			m, err := NewModule(&cfg, registered, WithTenantWorkflowExecutor(workflowexec.NewTenantExecutor(workflowexec.ModeSingle)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			claimWorker := workertest.NewRecordingWorker()
			claims, err := claim.New(&claim.ModuleConfig{EnableDurableClaims: true}, claimWorker, pool, slogt.New(t))
			if err != nil {
				t.Fatal(err)
			}
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", m), scriptrt.WithModule("claim", claims)))
			var actions, reads atomic.Int32
			observed := make(chan struct{}, 1)
			parent := func(ctx workflow.Context) error {
				repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
				_, _, executeErr := repl.Execute(`
def main():
    claim.up_to(1, pool="nico-host/host-1", retain_on_failure=True, identity="dh1/site-1", incident_key="incident-1", max_attempts=2, attempt_window="1h", cooldown="10m")
    receipt = None
    versions = {}
    if "` + action + `" == "restart":
        nico.dpu_power("dh1", "host-1", "dpu-1", site_id="site-1")
    else:
        receipt = nico.dpu_reprovision_set("dh1", "host-1", "dpu-1", site_id="site-1", incident_key="incident-1")
        versions = {"nic":"approved-version"}
    policy = nico.dpu_recovery_policy("simulator-contract", ["Ready"], ["Ready"], "dpu-health", ["network-ready"], "50s", "1s", "4s", "5s", dpu_down_states=["Down"])
    recovery = nico.wait_for_dpu_recovery("dh1", "site-1", "host-1", ["dpu-1"], "incident-1", "` + action + `", policy, expected_versions=versions, firmware_request=receipt)
    if not recovery.recovered:
        fail(recovery.reason)
    claim.complete_dpu_recovery(recovery)
main()
`)
				return executeErr
			}
			newWorker := func() sdkworker.Worker {
				w := sdkworker.New(tc, "checkpoint-tests", sdkworker.Options{})
				w.RegisterWorkflow(parent)
				w.RegisterWorkflowWithOptions(m.dpuRecoveryObserver, workflow.RegisterOptions{Name: dpuRecoveryObserverName})
				for name, fn := range claimWorker.Activities {
					w.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
				}
				w.RegisterActivityWithOptions(func(context.Context, DpuPowerArgs) (*DpuPowerResult, error) {
					actions.Add(1)
					return &DpuPowerResult{Accepted: true}, nil
				}, activity.RegisterOptions{Name: "nico/dpu_power"})
				w.RegisterActivityWithOptions(func(_ context.Context, args DpuReprovisionArgs) (*DpuReprovisionResult, error) {
					actions.Add(1)
					now := time.Now().UTC()
					return &DpuReprovisionResult{Cluster: args.DataHall, SiteID: args.SiteID, HostMachineID: args.HostMachineID, DpuMachineID: args.DpuMachineID, Mode: args.Mode, SubmittedAt: now.Add(-time.Millisecond), AcceptedAt: now}, nil
				}, activity.RegisterOptions{Name: "nico/dpu_reprovision"})
				w.RegisterActivityWithOptions(func(_ context.Context, args DpuRecoveryArgs) (*DpuRecoverySample, error) {
					n := reads.Add(1)
					sample := recoveryTestSample(time.Now().UTC())
					if n == 1 {
						if action == "restart" {
							sample.Dpus[0].State = "Down"
						} else {
							sample.Dpus[0].Pending = true
							sample.Dpus[0].PendingFirmware = true
							sample.Dpus[0].PendingRequestedAt = args.FirmwareRequest.AcceptedAt
						}
						observed <- struct{}{}
					}
					return sample, nil
				}, activity.RegisterOptions{Name: "nico/read_dpu_recovery"})
				return w
			}
			w := newWorker()
			if err = w.Start(); err != nil {
				t.Fatal(err)
			}
			stopped := false
			t.Cleanup(func() {
				if !stopped {
					w.Stop()
				}
			})
			run, err := tc.ExecuteWorkflow(ctx, temporalclient.StartWorkflowOptions{ID: "incident-owner", TaskQueue: "checkpoint-tests", WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE}, parent)
			if err != nil {
				t.Fatal(err)
			}
			finished := make(chan error, 1)
			go func() { finished <- run.Get(ctx, nil) }()
			select {
			case earlyErr := <-finished:
				t.Fatalf("incident finished before its first observation: %v", earlyErr)
			case <-observed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// A duplicate incident cannot create another parent or spend an attempt.
			_, err = tc.ExecuteWorkflow(ctx, temporalclient.StartWorkflowOptions{ID: run.GetID(), TaskQueue: "checkpoint-tests", WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowExecutionErrorWhenAlreadyStarted: true}, parent)
			var duplicate *serviceerror.WorkflowExecutionAlreadyStarted
			if !errors.As(err, &duplicate) {
				t.Fatalf("duplicate incident error=%v", err)
			}
			// Wait for the first observation to be committed before shutting down
			// its worker; a response lost before commit cannot prove a down state.
			ph := tc.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			observedChildID, observedChildRun := "", ""
			for ph.HasNext() {
				e, historyErr := ph.Next()
				if historyErr != nil {
					t.Fatal(historyErr)
				}
				if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
					observedChildID, observedChildRun = a.GetWorkflowExecution().GetWorkflowId(), a.GetWorkflowExecution().GetRunId()
				}
			}
			if observedChildID == "" {
				t.Fatal("missing observer child")
			}
			committed := false
			ticker := time.NewTicker(50 * time.Millisecond)
			defer ticker.Stop()
			for !committed {
				history := tc.GetWorkflowHistory(ctx, observedChildID, observedChildRun, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				for history.HasNext() {
					e, historyErr := history.Next()
					if historyErr != nil {
						t.Fatal(historyErr)
					}
					if e.GetActivityTaskCompletedEventAttributes() != nil {
						committed = true
					}
				}
				if committed {
					break
				}
				select {
				case <-ticker.C:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			w.Stop()
			stopped = true
			w = newWorker()
			if err = w.Start(); err != nil {
				t.Fatal(err)
			}
			stopped = false
			if err = run.Get(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if actions.Load() != 1 {
				t.Fatalf("external actions=%d; want 1 across restart and rollover", actions.Load())
			}
			var attempts int
			var completedRun, owner string
			err = pool.QueryRow(ctx, "SELECT attempts,last_completed_run_id,workflow_id FROM durable_claims WHERE pool_name=@pool", pgx.NamedArgs{"pool": "nico-host/host-1"}).Scan(&attempts, &completedRun, &owner)
			if err != nil {
				t.Fatal(err)
			}
			if attempts != 1 || completedRun != run.GetRunID() || owner != "" {
				t.Fatalf("attempts=%d completed owner=%s active owner=%s", attempts, completedRun, owner)
			}
			// Inspect each real child run, not just the parent's final status.
			parentHistory := tc.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			childID, childRun := "", ""
			for parentHistory.HasNext() {
				e, historyErr := parentHistory.Next()
				if historyErr != nil {
					t.Fatal(historyErr)
				}
				if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
					childID = a.GetWorkflowExecution().GetWorkflowId()
					childRun = a.GetWorkflowExecution().GetRunId()
				}
			}
			continuations := 0
			for childRun != "" {
				history := tc.GetWorkflowHistory(ctx, childID, childRun, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				nextRun := ""
				events := 0
				for history.HasNext() {
					e, historyErr := history.Next()
					if historyErr != nil {
						t.Fatal(historyErr)
					}
					events++
					if a := e.GetWorkflowExecutionContinuedAsNewEventAttributes(); a != nil {
						nextRun = a.GetNewExecutionRunId()
						continuations++
					}
				}
				if events > 70 {
					t.Fatalf("observer run grew beyond suggested budget and headroom: %d", events)
				}
				childRun = nextRun
			}
			if continuations < 2 {
				t.Fatalf("continuations=%d; want multiple real child runs", continuations)
			}
		})
	}
}
