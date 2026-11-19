// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
)

func TestDpuContractActionsAndFailures(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"restart", "firmware"} {
		action := action
		faults := []string{"", "disabled", "assigned", "stale", "ambiguous", "outage", "lost_protection"}
		if action == "restart" {
			faults = append(faults, "never_down")
		} else {
			faults = append(faults, "wrong_version", "missing_inventory", "stuck_pending", "old_request")
		}
		for _, fault := range faults {
			fault := fault
			t.Run(action+"/"+fault, func(t *testing.T) {
				t.Parallel()
				env, _, sim := newDpuContractEnvironment(t, action, fault)
				defer env.Cleanup()
				run := env.RunWorkflow("integration_dpu.star", "remediate", map[string]any{
					"machine_id": "dpu-1", "host_machine_id": "host-1", "machine_incident_key": "test-incident",
				})
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				err := run.GetWithOptions(ctx, nil, client.WorkflowRunGetOptions{DisableFollowingRuns: true})
				success := fault == "" || fault == "stale"
				if (err == nil) != success {
					t.Fatalf("workflow error=%v; success=%v", err, success)
				}
				if err != nil && (ctx.Err() != nil) {
					t.Fatalf("workflow did not finish within test deadline: %v", err)
				}
				reasons := map[string]string{"disabled": "disabled", "assigned": "attached instance", "ambiguous": "", "outage": "read_failure", "never_down": "down_transition_not_observed", "wrong_version": "version_mismatch", "missing_inventory": "version_mismatch", "stuck_pending": "reprovision_pending", "old_request": "unmatched_reprovision_request", "lost_protection": "allocation exclusion"}
				if wantReason := reasons[fault]; !success && wantReason != "" && !strings.Contains(err.Error(), wantReason) {
					t.Fatalf("error=%v; want reason %q", err, wantReason)
				}
				powers, sets, reads := sim.counts()
				wantActions := 1
				if fault == "disabled" || fault == "assigned" || fault == "stale" {
					wantActions = 0
				}
				if powers+sets != wantActions || (action == "restart" && sets != 0) || (action == "firmware" && powers != 0) {
					t.Fatalf("power=%d reprovision=%d; want one %s branch with %d actions", powers, sets, action, wantActions)
				}
				if fault == "outage" && reads != 2 {
					t.Fatalf("monitor read-failure budget was not enforced: reads=%d; want 2", reads)
				}
				if fault == "ambiguous" && reads != 0 {
					t.Fatalf("ambiguous submission unexpectedly entered normal recovery: reads=%d", reads)
				}
				if fault == "" && reads < 4 {
					t.Fatalf("acceptance completed without fresh stable observations: reads=%d", reads)
				}
				assertDpuClaim(t, ctx, env, run.GetID(), fault == "", fault == "disabled" || fault == "assigned" || fault == "stale")
				if success {
					var result map[string]any
					if err := env.QueryWorkflow(run.GetID(), run.GetRunID(), "remediate", &result); err != nil {
						t.Fatal(err)
					}
					want := "recovered"
					if fault == "stale" {
						want = "suppressed"
					}
					if result["outcome"] != want {
						t.Fatalf("result=%v", result)
					}
				}
			})
		}
	}
}

func TestDpuContractMQTTDuplicates(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"restart", "firmware"} {
		action := action
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			env, broker, sim := newDpuContractEnvironment(t, action, "")
			defer env.Cleanup()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			waitForDpuSubscription(t, ctx, broker)
			failedAt := time.Now().UTC()
			publish := func(timestamp time.Time) {
				payload := dpuFailurePayload(t, failedAt, timestamp)
				if err := broker.Publish(dpuTestTopic, payload); err != nil {
					t.Fatal(err)
				}
			}
			publish(failedAt)
			// Republishing with newer and older envelope timestamps must retain
			// the nested failure's incident identity and deterministic execution.
			for i := 0; i < 10; i++ {
				publish(failedAt.Add(time.Duration(i-5) * time.Second))
			}
			executions := waitForDpuExecutions(t, ctx, env, 1)
			execution := executions[0]
			run := env.TemporalService.GetClient().GetWorkflow(ctx, execution[0], execution[1])
			if err := run.GetWithOptions(ctx, nil, client.WorkflowRunGetOptions{DisableFollowingRuns: true}); err != nil {
				t.Fatal(err)
			}
			var result map[string]any
			if err := env.QueryWorkflow(execution[0], execution[1], "remediate", &result); err != nil {
				t.Fatal(err)
			}
			if result["incident"] != "nico-machine-state/host-1/dpu-1/"+failedAt.Format(time.RFC3339Nano) {
				t.Fatalf("incorrect incident identity: %v", result)
			}
			if result["host"] != "host-1" || result["dpu"] != "dpu-1" || result["action"] != action || result["outcome"] != "recovered" {
				t.Fatalf("event context/result=%v", result)
			}
			sim.mu.Lock()
			sim.fault = "stale"
			sim.mu.Unlock()
			publish(failedAt.Add(time.Minute))
			// A distinct old failure behind the duplicate supplies a dispatch
			// barrier and must be suppressed by the current Ready inventory.
			failedAt = failedAt.Add(-time.Hour)
			publish(time.Now().UTC())
			executions = waitForDpuExecutions(t, ctx, env, 2)
			if len(executions) != 2 {
				t.Fatalf("duplicate or stale event created %d workflows; want 2 incidents", len(executions))
			}
			for _, staleExecution := range executions {
				if staleExecution[0] == execution[0] {
					continue
				}
				if err := env.TemporalService.GetClient().GetWorkflow(ctx, staleExecution[0], staleExecution[1]).GetWithOptions(ctx, nil, client.WorkflowRunGetOptions{DisableFollowingRuns: true}); err != nil {
					t.Fatal(err)
				}
				var staleResult map[string]any
				if err := env.QueryWorkflow(staleExecution[0], staleExecution[1], "remediate", &staleResult); err != nil {
					t.Fatal(err)
				}
				if staleResult["outcome"] != "suppressed" {
					t.Fatalf("stale failure result=%v", staleResult)
				}
			}
			powers, sets, _ := sim.counts()
			if powers+sets != 1 {
				t.Fatalf("duplicate dispatched power=%d firmware=%d", powers, sets)
			}
			assertDpuClaim(t, ctx, env, execution[0], true, false)
		})
	}
}

func TestDpuContractHostClaimSerializesActions(t *testing.T) {
	t.Parallel()
	env, _, sim := newDpuContractEnvironment(t, "firmware", "stuck_pending")
	defer env.Cleanup()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	first := env.RunWorkflow("integration_dpu.star", "remediate", map[string]any{
		"machine_id": "dpu-1", "host_machine_id": "host-1", "machine_incident_key": "first-incident",
	})
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, sets, _ := sim.counts()
		if sets == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("first workflow never submitted firmware")
		case <-ticker.C:
		}
	}
	second := env.RunWorkflow("integration_dpu.star", "competing_restart", map[string]any{
		"machine_id": "dpu-1", "host_machine_id": "host-1", "machine_incident_key": "second-incident",
	})
	if err := second.GetWithOptions(ctx, nil, client.WorkflowRunGetOptions{DisableFollowingRuns: true}); err == nil || !strings.Contains(err.Error(), "busy") {
		t.Fatalf("competing restart error=%v; want busy host claim", err)
	}
	if err := first.GetWithOptions(ctx, nil, client.WorkflowRunGetOptions{DisableFollowingRuns: true}); err == nil || !strings.Contains(err.Error(), "timeout") {
		t.Fatalf("stuck firmware error=%v", err)
	}
	powers, sets, _ := sim.counts()
	if powers != 0 || sets != 1 {
		t.Fatalf("overlapping actions submitted: power=%d firmware=%d", powers, sets)
	}
	assertDpuClaim(t, ctx, env, first.GetID(), false, false)
	// A new incident after workflow failure still cannot bypass retained ownership.
	third := env.RunWorkflow("integration_dpu.star", "competing_restart", map[string]any{
		"machine_id": "dpu-1", "host_machine_id": "host-1", "machine_incident_key": "third-incident",
	})
	if err := third.GetWithOptions(ctx, nil, client.WorkflowRunGetOptions{DisableFollowingRuns: true}); err == nil || !strings.Contains(err.Error(), "busy") {
		t.Fatalf("post-failure restart error=%v; want retained claim", err)
	}
	powers, sets, _ = sim.counts()
	if powers != 0 || sets != 1 {
		t.Fatalf("retained claim allowed another action: power=%d firmware=%d", powers, sets)
	}
}

func TestDpuContractMQTTRetainedDelivery(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"restart", "firmware"} {
		action := action
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			env, _, sim := newDpuContractEnvironment(t, action, "retained")
			defer env.Cleanup()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			executions := waitForDpuExecutions(t, ctx, env, 1)
			if len(executions) != 1 {
				t.Fatalf("retained event created %d executions", len(executions))
			}
			execution := executions[0]
			if err := env.TemporalService.GetClient().GetWorkflow(ctx, execution[0], execution[1]).GetWithOptions(ctx, nil, client.WorkflowRunGetOptions{DisableFollowingRuns: true}); err != nil {
				t.Fatal(err)
			}
			powers, sets, _ := sim.counts()
			if powers+sets != 1 || (action == "restart" && sets != 0) || (action == "firmware" && powers != 0) {
				t.Fatalf("retained event actions: power=%d firmware=%d", powers, sets)
			}
			assertDpuClaim(t, ctx, env, execution[0], true, false)
		})
	}
}
