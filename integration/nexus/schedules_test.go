// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestTenantSchedulesRetirementOptOutAndReenable(t *testing.T) {
	env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("testing", ""))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	tc := env.TemporalService.GetClient()
	a, b, plain := env.CreateTestTenant("scheduled-a"), env.CreateTestTenant("scheduled-b"), env.CreateTestTenant("plain")
	env.upsertTestTenantWithConfig(a, "scheduled-a", "[modules.nexus]\n")
	env.upsertTestTenantWithConfig(b, "scheduled-b", "[modules.nexus]\nservices=[]\n")

	scheduleID := func(id uuid.UUID, name string) string {
		t.Helper()
		selected := tenantcontext.WithTenantUUIDInContext(ctx, id.String())
		selected = tenantcontext.WithTenantIDInContext(selected, name)
		physical, err := env.TenantWorkflowExecutor.ResolveID(selected, workflowexec.LogicalID(nexuslifecycle.ScheduleID))
		if err != nil {
			t.Fatal(err)
		}
		return physical
	}
	aID, bID, plainID := scheduleID(a, "scheduled-a"), scheduleID(b, "scheduled-b"), scheduleID(plain, "plain")
	waitSchedule := func(id string, exists bool) {
		t.Helper()
		for {
			_, err := tc.ScheduleClient().GetHandle(ctx, id).Describe(ctx)
			var missing *serviceerror.NotFound
			if err == nil && exists || errors.As(err, &missing) && !exists {
				return
			}
			if err != nil && !errors.As(err, &missing) {
				t.Fatal(err)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("schedule %s exists=%t: %v", id, exists, ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	syncSchedules := func() {
		t.Helper()
		if err := tc.ScheduleClient().GetHandle(ctx, moduleloader.SyncModuleSchedulesScheduleID).Trigger(ctx, client.ScheduleTriggerOptions{Overlap: enums.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE}); err != nil {
			t.Fatal(err)
		}
	}
	syncSchedules()
	waitSchedule(aID, true)
	waitSchedule(bID, true)
	waitSchedule(plainID, false)
	// Freeze periodic ticks while constructing a deterministic retirement. Explicit
	// triggers below still exercise the actual scheduled workflow and tenant dispatch.
	for _, id := range []string{aID, bID} {
		if err := tc.ScheduleClient().GetHandle(ctx, id).Pause(ctx, client.SchedulePauseOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	store := nexuslifecycle.Store{Pool: env.Pool}
	service := nexuslifecycle.Service{Endpoint: "retirement", Name: "inventory"}
	catalog := nexuslifecycle.Catalog{Revision: 1, Description: "initial", Services: []nexuslifecycle.Service{service}}
	if _, err := store.Apply(ctx, catalog, ""); err != nil {
		t.Fatal(err)
	}
	runs := map[uuid.UUID]client.WorkflowRun{}
	for _, id := range []uuid.UUID{a, b, plain} {
		const script = "scheduled-retirement.star"
		if err := env.AddScriptWithTenant(script, "def wait():\n    sleep(\"1h\")\nregister_workflow(wait)\n", id.String()); err != nil {
			t.Fatal(err)
		}
		run := env.RunWorkflow(script, "wait", nil, WithTenantUUID(id.String()))
		runs[id] = run
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.GetID(), run.GetRunID(), "test cleanup") })
		waitNexusEvent(t, ctx, env, run, func(event *history.HistoryEvent) bool {
			started := event.GetTimerStartedEventAttributes()
			return started != nil && started.GetStartToFireTimeout().AsDuration() == time.Hour
		})
		if err := store.Acquire(ctx, id.String(), service, nexuslifecycle.Execution{Namespace: env.TemporalService.GetNamespace(), WorkflowID: run.GetID(), RunID: run.GetRunID()}); err != nil {
			t.Fatal(err)
		}
	}
	env.upsertTestTenantWithConfig(a, "scheduled-a", "")
	catalog.Revision++
	catalog.Services = nil
	plan, planErr := store.Plan(ctx, catalog)
	if planErr != nil {
		t.Fatal(planErr)
	}
	if _, err := store.Apply(ctx, catalog, plan.Acceptance); err != nil {
		t.Fatal(err)
	}
	if count, err := store.Outstanding(ctx, catalog.Revision); err != nil || count != 1 {
		t.Fatalf("wait includes opted-out/plain tenants: %d %v", count, err)
	}
	syncSchedules()
	waitSchedule(aID, false)
	if err := tc.ScheduleClient().GetHandle(ctx, bID).Trigger(ctx, client.ScheduleTriggerOptions{}); err != nil {
		t.Fatal(err)
	}
	waitNexusEvent(t, ctx, env, runs[b], func(event *history.HistoryEvent) bool {
		return event.GetWorkflowExecutionTerminatedEventAttributes() != nil
	})
	// Termination history can arrive before the activity settles its SQL row.
	waitRetirement := func() {
		t.Helper()
		for {
			count, countErr := store.Outstanding(ctx, catalog.Revision)
			if countErr != nil {
				t.Fatal(countErr)
			}
			if count == 0 {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("wait did not complete: %d %v", count, ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	waitRetirement()
	for _, id := range []uuid.UUID{a, plain} {
		run := runs[id]
		described, err := tc.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		if err != nil || described.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Fatalf("another tenant was reconciled: %v %v", described, err)
		}
	}
	var pending int
	if err := env.Pool.QueryRow(ctx, "SELECT count(*) FROM nexus_dependencies WHERE namespace=$1 AND NOT settled", env.TemporalService.GetNamespace()).Scan(&pending); err != nil || pending != 2 {
		t.Fatalf("excluded records were settled: pending=%d err=%v", pending, err)
	}
	env.upsertTestTenantWithConfig(a, "scheduled-a", "[modules.nexus]\n")
	syncSchedules()
	waitSchedule(aID, true)
	waitNexusEvent(t, ctx, env, runs[a], func(event *history.HistoryEvent) bool {
		return event.GetWorkflowExecutionTerminatedEventAttributes() != nil
	})
	waitRetirement()
	waitSchedule(plainID, false)
}
