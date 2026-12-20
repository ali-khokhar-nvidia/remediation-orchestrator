// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	sdktemporal "go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/temporal"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundleapi"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	moduleScheduleSyncWorkflowName = "moduleloader/sync_module_schedules"
	legacyTemporalSyncScheduleID   = "temporal_module_sync_schedules"
)

func TestTemporalModuleSchedule(t *testing.T) {
	t.Parallel()

	scriptName := "schedule_test.star"
	otherScriptName := "other_schedule_test.star"
	scheduleName := "print_args"

	script := `
def main_fn(arg1, arg2):
	"""Prints args.

	Args:
		arg1: string, just an arg
		arg2: string, just an arg
	"""
	print(arg1)
	print(arg2)

wf = register_workflow(main_fn)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithScript(otherScriptName, script),
		WithMockDB(),
	)

	scheduleStr := `
%s = temporal.schedule("%s", wf, ["%s"], args={"arg1": "ARG1", "arg2": "ARG2"})
print(%s.url)
`

	// add script with schedule
	scriptWithSchedule := script + fmt.Sprintf(scheduleStr, "sch", scheduleName, "0 8 * * *", "sch")
	// 1 entrypoint schedule from the script + 1 featureflags module schedule
	addScriptAndTriggerSync(t, env, scriptName, scriptWithSchedule, 2, 0)
	sch := assertScriptScheduleExists(t, env, scriptName, scheduleName)
	assertScheduleTenantMemo(t, sch, tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID)

	// trigger run
	scheduleID := temporal.GetScheduleID(tenant.DefaultTenantID, scriptName, scheduleName)
	wfRun := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("couldn't get workflow run: %v", err)
	}

	// Existence of a bad script in the store should not prevent other schedules from being created or updated.
	badScript := script + `temporal.schedule("bad_cron", wf, ["bad_cron_spec"])`
	if err := env.AddScript("bad_fn.star", badScript); err != nil {
		t.Fatalf("couldn't add bad script: %v", err)
	}

	// pause schedule
	if err := temporalutil.PauseSchedule(t.Context(), env.TemporalService.GetClient(), scheduleID); err != nil {
		t.Fatalf("couldn't pause schedule: %v", err)
	}

	// update schedule
	updatedScriptWithSchedule := script + fmt.Sprintf(scheduleStr, "sch", scheduleName, "0 9 * * *", "sch")
	addScriptAndTriggerSync(t, env, scriptName, updatedScriptWithSchedule, 3, 0)
	latest := assertScriptScheduleExists(t, env, scriptName, scheduleName)

	// compare schedules
	if len(sch.Spec.Calendars) != 1 {
		t.Fatalf("unexpected calendars: %v", sch.Spec.Calendars)
	}
	if len(latest.Spec.Calendars) != 1 {
		t.Fatalf("unexpected calendars: %v", latest.Spec.Calendars)
	}
	// Spec.CronExpressions seems to always be empty even if the schedule was created or updated
	// using cron expressions, so we compare the calendars instead, which _do_ change with cron
	// expression updates.
	if reflect.DeepEqual(sch.Spec.Calendars[0], latest.Spec.Calendars[0]) {
		t.Fatalf("expected updated calendar to be different from: %v", sch.Spec.Calendars[0])
	}

	// add different script, same schedule spec
	addScriptAndTriggerSync(t, env, otherScriptName, scriptWithSchedule, 4, 0)
	assertScriptScheduleExists(t, env, otherScriptName, scheduleName)

	// check first script schedule still exists
	assertScriptScheduleExists(t, env, scriptName, scheduleName)

	// check schedule still paused
	h, err := temporalutil.GetSchedule(t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err != nil {
		t.Fatalf("couldn't get schedule: %v", err)
	}
	desc, _ := h.Describe(t.Context())
	if !desc.Schedule.State.Paused {
		t.Fatalf("expected schedule %s to be paused", scheduleID)
	}

	// Reconciliation must skip stale cleanup while any declared schedule is
	// invalid. Remove the invalid declaration before testing stale deletion.
	if err := env.DeleteScript("bad_fn.star"); err != nil {
		t.Fatalf("failed to delete bad script: %v", err)
	}

	// delete first script schedule
	addScriptAndTriggerSync(t, env, scriptName, script+"# some comment", 2, 1)
	assertScriptScheduleDoesNotExist(t, env, scriptName, scheduleName)

	// check other script schedule still exists
	assertScriptScheduleExists(t, env, otherScriptName, scheduleName)

	// add another schedule to the other script
	anotherScheduleName := "another_schedule"
	anotherSchedule := scriptWithSchedule + fmt.Sprintf(scheduleStr, "another_sch", anotherScheduleName, "0 10 * * *", "another_sch")
	addScriptAndTriggerSync(t, env, otherScriptName, anotherSchedule, 3, 0)
	assertScriptScheduleExists(t, env, otherScriptName, anotherScheduleName)

	// check schedules
	assertScriptScheduleDoesNotExist(t, env, scriptName, scheduleName)
	assertScriptScheduleExists(t, env, otherScriptName, scheduleName)
	assertScriptScheduleExists(t, env, otherScriptName, anotherScheduleName)
}

func TestTemporalModuleScheduleSkipIndexing(t *testing.T) {
	t.Parallel()

	scriptName := "schedule_skip_indexing_test.star"
	scheduleName := "noisy_internal_sync"

	script := `
def main_fn():
	"""Internal sync that does not need indexed run history."""
	pass

wf = register_workflow(main_fn)
temporal.schedule("` + scheduleName + `", wf, ["0 8 * * *"], skip_indexing=True)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
	)

	addScriptAndTriggerSync(t, env, scriptName, script, 2, 0)
	assertScriptScheduleExists(t, env, scriptName, scheduleName)

	scheduleID := temporal.GetScheduleID(tenant.DefaultTenantID, scriptName, scheduleName)
	wfRun := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("couldn't get scheduled workflow run: %v", err)
	}

	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.DefaultTenantUUID.String())
	run, err := env.Store.GetWorkflowRun(ctx, wfRun.GetID(), wfRun.GetRunID())
	if err != nil {
		t.Fatalf("couldn't get workflow run from store: %v", err)
	}
	if !run.SkipIndexing {
		t.Fatalf("expected SkipIndexing=true on run started by skip_indexing schedule, got false")
	}
	if run.Status != "INDEXING_SKIPPED" {
		t.Fatalf("expected status INDEXING_SKIPPED, got %q", run.Status)
	}
}

func TestTemporalModuleScheduleFromWorkflow(t *testing.T) {
	t.Parallel()

	scriptName := "other_test.star"

	script := `
def some_fn():
	pass

some_wf = register_workflow(some_fn)

def call_schedule():
	temporal.schedule("call schedule in workflow", some_wf, ["0 8 * * *"])

wf = register_workflow(call_schedule)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
	)

	wfRun := env.RunWorkflow(scriptName, "call_schedule", nil)

	err := wfRun.Get(t.Context(), nil)
	if err == nil {
		t.Fatal("expected workflow to fail")
	}
	if !strings.Contains(err.Error(), "cannot call schedule") {
		t.Fatalf("got error: %v, expected cannot call schedule error", err)
	}
}

func TestTemporalModuleSchedulePrint(t *testing.T) {
	t.Parallel()

	scriptName := "schedule_print_test.star"
	scheduleName := "print_schedule_id"
	expectedID := temporal.GetScheduleID(tenant.DefaultTenantID, scriptName, scheduleName)

	script := fmt.Sprintf(`
def main_fn():
	id = sch.id
	print(id)

	expected = "%s"
	testing.assert(id, expected)

wf = register_workflow(main_fn)
sch = temporal.schedule("%s", wf, ["0 8 * * *"])
`, expectedID, scheduleName)

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("testing", ""),
	)

	wfRun := env.RunWorkflow(scriptName, "main_fn", nil)

	err := wfRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("couldn't get workflow run: %v", err)
	}
}

func TestTemporalModuleDeleteScriptDeletesSchedules(t *testing.T) {
	t.Parallel()

	scriptName := "delete_schedule_test.star"
	scheduleName := "my_schedule_to_delete"

	script := `
def main_fn():
	print("hello from schedule")

wf = register_workflow(main_fn)
temporal.schedule("my_schedule_to_delete", wf, ["0 1 * * *"])
`

	env := NewTestEnvironment(t,
		// We don't initially add the script via WithScript because AddScriptAndTriggerSync will do it.
		WithMockDB(),
	)

	addScriptAndTriggerSync(t, env, scriptName, script, 2, 0)

	assertScriptScheduleExists(t, env, scriptName, scheduleName)

	if err := env.DeleteScript(scriptName); err != nil {
		t.Fatalf("Failed to delete script %s: %v", scriptName, err)
	}

	// After deleting the script: 0 entrypoint schedules, 1 featureflags module
	// schedule, and 1 deleted (the entrypoint schedule for the removed script).
	triggerSync(t, env, 1, 1)

	assertScriptScheduleDoesNotExist(t, env, scriptName, scheduleName)
}

// reportSchedules runs a native workflow for each registered script function.
type reportSchedules struct{}

func (reportSchedules) Doc() string { return "Report schedules" }
func (reportSchedules) ToStarDict(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
	return nil
}

func (reportSchedules) ScheduleEntrypointType() scriptrt.EntrypointType {
	return scriptrt.EntrypointTypeHTTP
}

func (reportSchedules) ScheduleForEntrypoint(queue string, ep *scriptrt.Entrypoint) (workflowexec.TenantScheduleRequest, error) {
	interval := time.Hour
	if ep.ScriptName() == "daily.star" {
		interval = 24 * time.Hour
	}
	return workflowexec.TenantScheduleRequest{
		ID:       workflowexec.LogicalID(ep.Name() + "_schedule"),
		ActionID: workflowexec.LogicalID(ep.Name()),
		Options: client.ScheduleOptions{
			Spec: client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: interval}}},
			Action: &client.ScheduleWorkflowAction{
				Workflow: "reports/run", TaskQueue: queue, Args: []any{ep.Name()},
			},
		},
	}, nil
}

func withReportSchedules() TestOption {
	return WithSetupEnvBeforeWorkerStartHook(func(env *TestEnvironment) error {
		scriptrt.WithModule("reports", reportSchedules{})(env.LoadedModules)
		env.TemporalWorker.RegisterWorkflow("legacyCleanup", func(ctx workflow.Context, _ any) error {
			ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
			return workflow.ExecuteActivity(ctx, "moduleloader/delete_stale_schedules", map[string]any{
				"tenant_id": tenant.DefaultTenantID, "tenant_uuid": tenant.DefaultTenantUUID.String(),
				"latest_schedule_ids": []string{},
			}).Get(ctx, nil)
		})
		return nil
	})
}

func syncReports(t *testing.T, env *TestEnvironment) {
	t.Helper()
	if res := triggerModuleScheduleSync(t, env); len(res.Errors) != 0 {
		t.Fatalf("sync schedules: %v", res.Errors)
	}
}

const (
	reportScript = "def report():\n    pass\nregister_workflow(report)\n"
	totalsScript = "def totals():\n    pass\nregister_workflow(totals)\n"
)

func TestModuleEntrypointSchedules(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t, withReportSchedules())
	bundle := func(method, path, name, contents, etag string, want int) string {
		t.Helper()
		body, err := json.Marshal(scriptbundle.ScriptBundlePayload{
			SchemaVersion: scriptbundle.PayloadSchemaVersion,
			Manifest:      scriptbundle.ScriptBundleManifest{SchemaVersion: scriptbundle.ManifestSchemaVersion, Scripts: scriptbundle.ScriptSelection{Root: "scripts"}},
			Files:         []scriptbundle.ScriptBundleFile{{Path: "scripts/" + name, Content: contents}},
		})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(method, "/api/v1/tenant/default/"+path, bytes.NewReader(body))
		req.Header.Set("Content-Type", scriptbundleapi.MediaType)
		req.Header.Set("If-Match", etag)
		resp := httptest.NewRecorder()
		env.MaestroMux.ServeHTTP(resp, req)
		if resp.Code != want {
			t.Fatalf("%s %s: %d, want %d: %s", method, path, resp.Code, want, resp.Body)
		}
		return resp.Header().Get("ETag")
	}
	tag := scriptbundleapi.GenerationETag(0)
	bundle(http.MethodPost, "bundle/plan", "hourly.star", reportScript, tag, http.StatusOK)
	syncReports(t, env)
	assertScheduleIDDoesNotExist(t, env, "report_schedule")
	tag = bundle(http.MethodPut, "edit/bundle", "hourly.star", reportScript+totalsScript, tag, http.StatusOK)
	assertScheduleIDDoesNotExist(t, env, "report_schedule")
	syncReports(t, env)
	schedule := assertScheduleIDExists(t, env, "report_schedule")
	action := schedule.Action.(*client.ScheduleWorkflowAction)
	if action.ID != "report" || action.Workflow != "reports/run" || action.TaskQueue != env.TemporalWorker.TaskQueue() || schedule.Spec.Intervals[0].Every != time.Hour {
		t.Fatalf("unexpected action or interval: %+v, %+v", action, schedule.Spec)
	}
	assertScheduleIDExists(t, env, "totals_schedule")
	if err := temporalutil.PauseSchedule(t.Context(), env.TemporalService.GetClient(), "report_schedule"); err != nil {
		t.Fatal(err)
	}
	bundle(http.MethodPut, "edit/bundle", "daily.star", "bad syntax", tag, http.StatusUnprocessableEntity)
	syncReports(t, env)
	assertScheduleIDExists(t, env, "totals_schedule")
	tag = bundle(http.MethodPut, "edit/bundle", "daily.star", reportScript, tag, http.StatusOK)
	syncReports(t, env)
	schedule = assertScheduleIDExists(t, env, "report_schedule")
	if !schedule.State.Paused || schedule.Spec.Intervals[0].Every != 24*time.Hour {
		t.Fatalf("expected a paused daily schedule, got %+v", schedule)
	}
	assertScheduleIDDoesNotExist(t, env, "totals_schedule")
	bundle(http.MethodPut, "edit/bundle", "daily.star", "value = 1\n", tag, http.StatusOK)
	syncReports(t, env)
	assertScheduleIDDoesNotExist(t, env, "report_schedule")
}

func TestModuleEntrypointSchedulesSurviveIncompleteReads(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t, withReportSchedules())
	if err := env.AddScript("hourly.star", reportScript+totalsScript); err != nil {
		t.Fatal(err)
	}
	syncReports(t, env)
	// A worker processing a pre-upgrade cleanup request has no provider scopes.
	if err := env.RunGlobalNativeWorkflow("legacyCleanup", nil).Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	assertScheduleIDExists(t, env, "report_schedule")
	// Stop a single-script upload after the new version becomes visible but
	// before its entrypoint markers have been written.
	ctx := env.Context()
	next, err := env.Store.AddNewScript(ctx, "hourly.star", reportScript, "test")
	if err != nil {
		t.Fatal(err)
	}
	checkDeferred := func() {
		t.Helper()
		if res := triggerModuleScheduleSync(t, env); len(res.Errors) == 0 {
			t.Fatal("expected an incomplete read to defer deletion")
		}
		assertScheduleIDExists(t, env, "report_schedule")
		assertScheduleIDExists(t, env, "totals_schedule")
	}
	checkDeferred()
	session, err := env.Runtime.LoadScript(next)
	if err != nil {
		t.Fatal(err)
	}
	if err = core.PersistEntrypoints(ctx, env.Store, session); err != nil {
		t.Fatal(err)
	}
	bad, err := env.Store.AddNewScript(ctx, "bad.star", "invalid syntax", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err = env.Store.AddOrUpdateEntrypoint(ctx, scriptrt.NewTestEntrypoint("bad", scriptrt.EntrypointTypeHTTP, bad.ID, bad.Name)); err != nil {
		t.Fatal(err)
	}
	checkDeferred()
	if err = env.DeleteScript("bad.star"); err != nil {
		t.Fatal(err)
	}
	syncReports(t, env)
	assertScheduleIDExists(t, env, "report_schedule")
	assertScheduleIDDoesNotExist(t, env, "totals_schedule")
}

func TestModuleEntrypointSchedulesOwnership(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t, WithMockDB(), WithTenantWorkflowMode(workflowexec.ModeMulti), withReportSchedules())
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.DefaultTenantUUID.String())
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenant.DefaultTenantID)
	tc := env.TemporalService.GetClient()
	seed := func(ctx context.Context, name, workflowName, owner string) string {
		t.Helper()
		var attrs sdktemporal.SearchAttributes
		if owner != "" {
			attrs = sdktemporal.NewSearchAttributes(sdktemporal.NewSearchAttributeKeyKeyword(core.SearchAttributeCreatedBy).ValueSet(owner))
		}
		id, err := env.TenantWorkflowExecutor.CreateOrUpdateSchedule(ctx, tc, workflowexec.TenantScheduleRequest{
			ID:       workflowexec.LogicalID(name + "_schedule"),
			ActionID: workflowexec.LogicalID(name),
			Options: client.ScheduleOptions{
				TypedSearchAttributes: attrs,
				Spec:                  client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: 2 * time.Hour}}},
				Action:                &client.ScheduleWorkflowAction{Workflow: workflowName, TaskQueue: env.TemporalWorker.TaskQueue()},
				Paused:                true,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	owned := seed(ctx, "report", "reports/run", "")
	foreign := seed(ctx, "totals", "other/run", "")
	otherProvider := seed(ctx, "weekly", "reports/run", "moduleloader.entrypoint.other")
	otherCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
	otherCtx = tenantcontext.WithTenantIDInContext(otherCtx, "other")
	otherTenant := seed(otherCtx, "report", "reports/run", "moduleloader.entrypoint.reports")
	if err := env.AddScript("hourly.star", reportScript); err != nil {
		t.Fatal(err)
	}
	syncReports(t, env)
	if s := assertScheduleIDExists(t, env, owned); !s.State.Paused || s.Spec.Intervals[0].Every != time.Hour {
		t.Fatalf("matching schedule was not adopted in place: %+v", s)
	}
	assertScheduleIDExists(t, env, foreign)

	// The same logical ID in two scripts must not pick a winner by iteration order.
	if err := env.AddScript("daily.star", reportScript); err != nil {
		t.Fatal(err)
	}
	if res := triggerModuleScheduleSync(t, env); len(res.Errors) == 0 {
		t.Fatal("expected conflicting declarations to be reported")
	}
	if s := assertScheduleIDExists(t, env, owned); s.Spec.Intervals[0].Every != time.Hour {
		t.Fatal("conflicting declaration changed the existing interval")
	}
	if err := env.DeleteScript("daily.star"); err != nil {
		t.Fatal(err)
	}
	if err := env.AddScript("hourly.star", totalsScript); err != nil {
		t.Fatal(err)
	}
	if res := triggerModuleScheduleSync(t, env); len(res.Errors) == 0 {
		t.Fatal("expected the update to reject an unrelated workflow")
	}
	assertScheduleIDExists(t, env, owned)
	if s := assertScheduleIDExists(t, env, foreign); s.Action.(*client.ScheduleWorkflowAction).Workflow != "other/run" {
		t.Fatal("overwrote unrelated workflow")
	}
	if err := env.DeleteScript("hourly.star"); err != nil {
		t.Fatal(err)
	}
	syncReports(t, env)
	assertScheduleIDDoesNotExist(t, env, owned)
	assertScheduleIDExists(t, env, foreign)
	assertScheduleIDExists(t, env, otherProvider)
	assertScheduleIDExists(t, env, otherTenant)
}

func TestModuleScheduleSyncWorkflowSyncsEntrypointSchedules(t *testing.T) {
	t.Parallel()

	scriptName := "module_schedule_sync_test.star"
	scheduleName := "module_schedule_sync"
	script := `
def main_fn():
	print("hello from reconciler")

wf = register_workflow(main_fn)
temporal.schedule("module_schedule_sync", wf, ["0 1 * * *"])
`

	env := NewTestEnvironment(t,
		WithMockDB(),
	)

	if err := seedLegacyBootstrapSchedule(t, env); err != nil {
		t.Fatalf("couldn't seed legacy bootstrap schedule: %v", err)
	}

	assertScheduleIDExists(t, env, legacyTemporalSyncScheduleID)
	assertScheduleIDExists(t, env, moduleloader.SyncModuleSchedulesScheduleID)

	if err := temporalutil.DeleteSchedule(t.Context(), env.TemporalService.GetClient(), legacyTemporalSyncScheduleID); err != nil {
		t.Fatalf("couldn't delete legacy bootstrap schedule: %v", err)
	}
	assertScheduleIDDoesNotExist(t, env, legacyTemporalSyncScheduleID)
	assertScheduleIDExists(t, env, moduleloader.SyncModuleSchedulesScheduleID)

	if err := env.AddScript(scriptName, script); err != nil {
		t.Fatalf("couldn't add script %s: %v", scriptName, err)
	}

	triggerModuleScheduleSync(t, env)
	sch := assertScriptScheduleExists(t, env, scriptName, scheduleName)
	assertScheduleTenantMemo(t, sch, tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID)

	if err := env.DeleteScript(scriptName); err != nil {
		t.Fatalf("failed to delete script %s: %v", scriptName, err)
	}

	deleteRes := triggerModuleScheduleSync(t, env)
	if deleteRes.NumDeletedSchedules != 1 {
		t.Fatalf("expected 1 deleted schedule after deleting script, got %d", deleteRes.NumDeletedSchedules)
	}
	if len(deleteRes.Errors) != 0 {
		t.Fatalf("expected no sync errors on delete, got %v", deleteRes.Errors)
	}

	scheduleID := temporal.GetScheduleID(tenant.DefaultTenantID, scriptName, scheduleName)
	if !slices.Contains(deleteRes.DeletedScheduleIDs, scheduleID) {
		t.Fatalf("expected deleted schedule IDs %v to contain %s", deleteRes.DeletedScheduleIDs, scheduleID)
	}

	assertScriptScheduleDoesNotExist(t, env, scriptName, scheduleName)
}

func TestModuleScheduleSyncTenantSearchAttribute(t *testing.T) {
	t.Parallel()

	scheduleName := "tenant_filter_schedule"
	script := `
def main_fn():
	print("hello from tenant schedule")

wf = register_workflow(main_fn)
temporal.schedule("tenant_filter_schedule", wf, ["0 1 * * *"])
`

	env := NewTestEnvironment(t, WithMockDB(), WithDynamicModuleLoading())
	tenantA := env.CreateTestTenant("schedule-tenant-a")
	tenantB := env.CreateTestTenant("schedule-tenant-b")
	scriptA := "tenant_a_schedule.star"
	scriptB := "tenant_b_schedule.star"

	if err := env.AddScriptWithTenant(scriptA, script, tenantA.String()); err != nil {
		t.Fatalf("couldn't add tenant A script: %v", err)
	}
	if err := env.AddScriptWithTenant(scriptB, script, tenantB.String()); err != nil {
		t.Fatalf("couldn't add tenant B script: %v", err)
	}

	syncResult := triggerModuleScheduleSync(t, env)
	if len(syncResult.Errors) != 0 {
		t.Fatalf("expected no sync errors, got %v", syncResult.Errors)
	}

	scheduleA := temporal.GetTenantScheduleID(tenantA.String(), "schedule-tenant-a", scriptA, scheduleName)
	scheduleB := temporal.GetTenantScheduleID(tenantB.String(), "schedule-tenant-b", scriptB, scheduleName)
	assertScheduleTenantMemo(t, assertScheduleIDExists(t, env, scheduleA), tenantA.String(), "schedule-tenant-a")
	assertScheduleTenantMemo(t, assertScheduleIDExists(t, env, scheduleB), tenantB.String(), "schedule-tenant-b")

	query := fmt.Sprintf("`%s`=%q", core.SearchAttributeTenantUUID, tenantA.String())
	iter, err := env.TemporalService.GetClient().ScheduleClient().List(t.Context(), client.ScheduleListOptions{Query: query})
	if err != nil {
		t.Fatalf("couldn't list schedules with query %q: %v", query, err)
	}
	var gotIDs []string
	for iter.HasNext() {
		schedule, err := iter.Next()
		if err != nil {
			t.Fatalf("couldn't get schedule from query %q: %v", query, err)
		}
		gotIDs = append(gotIDs, schedule.ID)
	}
	if !slices.Contains(gotIDs, scheduleA) {
		t.Fatalf("TenantUUID query returned %v, want %s", gotIDs, scheduleA)
	}
	if slices.Contains(gotIDs, scheduleB) {
		t.Fatalf("TenantUUID query returned tenant B schedule %s in %v", scheduleB, gotIDs)
	}
}

func TestModuleScheduleSyncWorkflowIdempotent(t *testing.T) {
	t.Parallel()

	scriptName := "module_schedule_idempotent.star"
	scheduleName := "module_schedule_idempotent"
	script := `
def main_fn():
	print("hello from idempotent reconciler")

wf = register_workflow(main_fn)
temporal.schedule("module_schedule_idempotent", wf, ["0 1 * * *"])
`

	env := NewTestEnvironment(
		t,
		WithMockDB(),
	)

	if err := env.AddScript(scriptName, script); err != nil {
		t.Fatalf("couldn't add script %s: %v", scriptName, err)
	}

	firstRes := triggerModuleScheduleSync(t, env)
	if len(firstRes.Errors) != 0 {
		t.Fatalf("expected no sync errors on first run, got %v", firstRes.Errors)
	}
	sch := assertScriptScheduleExists(t, env, scriptName, scheduleName)
	assertScheduleTenantMemo(t, sch, tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID)

	secondRes := triggerModuleScheduleSync(t, env)
	if len(secondRes.Errors) != 0 {
		t.Fatalf("expected no sync errors on second run, got %v", secondRes.Errors)
	}
	if secondRes.NumDeletedSchedules != 0 {
		t.Fatalf("expected no deleted schedules on second run, got %d", secondRes.NumDeletedSchedules)
	}
	if secondRes.NumSchedules != firstRes.NumSchedules {
		t.Fatalf("expected schedule count to stay stable across reruns, got %d then %d", firstRes.NumSchedules, secondRes.NumSchedules)
	}

	assertScriptScheduleExists(t, env, scriptName, scheduleName)
}

func TestModuleScheduleSyncWorkflowLegacyCleanupSafety(t *testing.T) {
	t.Parallel()

	scriptName := "module_schedule_legacy_safety.star"
	scheduleName := "module_schedule_legacy_safety"
	script := `
def main_fn():
	print("hello from coexistence test")

wf = register_workflow(main_fn)
temporal.schedule("module_schedule_legacy_safety", wf, ["0 1 * * *"])
`

	env := NewTestEnvironment(
		t,
		WithMockDB(),
	)

	if err := seedLegacyBootstrapSchedule(t, env); err != nil {
		t.Fatalf("couldn't seed legacy bootstrap schedule: %v", err)
	}

	assertScheduleIDExists(t, env, legacyTemporalSyncScheduleID)
	assertScheduleIDExists(t, env, moduleloader.SyncModuleSchedulesScheduleID)

	if err := env.AddScript(scriptName, script); err != nil {
		t.Fatalf("couldn't add script %s: %v", scriptName, err)
	}

	legacyRes := TriggerBootstrapScheduleSync(t, env, legacyTemporalSyncScheduleID)
	if len(legacyRes.Errors) != 0 {
		t.Fatalf("expected no sync errors from legacy bootstrap, got %v", legacyRes.Errors)
	}
	newRes := triggerModuleScheduleSync(t, env)
	if len(newRes.Errors) != 0 {
		t.Fatalf("expected no sync errors from new bootstrap, got %v", newRes.Errors)
	}

	sch := assertScriptScheduleExists(t, env, scriptName, scheduleName)
	assertScheduleTenantMemo(t, sch, tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID)

	if err := temporalutil.DeleteSchedule(t.Context(), env.TemporalService.GetClient(), legacyTemporalSyncScheduleID); err != nil {
		t.Fatalf("couldn't delete legacy bootstrap schedule: %v", err)
	}
	assertScheduleIDDoesNotExist(t, env, legacyTemporalSyncScheduleID)
	assertScheduleIDExists(t, env, moduleloader.SyncModuleSchedulesScheduleID)

	if err := env.DeleteScript(scriptName); err != nil {
		t.Fatalf("failed to delete script %s: %v", scriptName, err)
	}

	deleteRes := triggerModuleScheduleSync(t, env)
	if deleteRes.NumDeletedSchedules != 1 {
		t.Fatalf("expected 1 deleted schedule after legacy cleanup and script deletion, got %d", deleteRes.NumDeletedSchedules)
	}
	if len(deleteRes.Errors) != 0 {
		t.Fatalf("expected no sync errors after legacy cleanup, got %v", deleteRes.Errors)
	}

	assertScriptScheduleDoesNotExist(t, env, scriptName, scheduleName)
}

func addScriptAndTriggerSync(t *testing.T, env *TestEnvironment, scriptName, script string, expectedUpdated, expectedDeleted int) {
	if err := env.AddScript(scriptName, script); err != nil {
		t.Fatalf("couldn't add script %s: %v", scriptName, err)
	}
	triggerSync(t, env, expectedUpdated, expectedDeleted)
}

func triggerSync(t *testing.T, env *TestEnvironment, expectedSchedules, expectedDeleted int) {
	wfRun := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), moduleloader.SyncModuleSchedulesScheduleID)
	var res moduleloader.SyncModuleSchedulesResults
	if err := wfRun.Get(t.Context(), &res); err != nil {
		t.Fatalf("couldn't get sync schedules workflow run: %v", err)
	}

	if res.NumSchedules != expectedSchedules {
		t.Fatalf("expected %d schedules, got %d", expectedSchedules, res.NumSchedules)
	}
	if res.NumDeletedSchedules != expectedDeleted {
		t.Fatalf("expected %d deleted schedules, got %d", expectedDeleted, res.NumDeletedSchedules)
	}
}

func triggerModuleScheduleSync(t *testing.T, env *TestEnvironment) *moduleloader.SyncModuleSchedulesResults {
	t.Helper()

	wfRun := env.RunGlobalNativeWorkflow(moduleScheduleSyncWorkflowName, nil)
	var res moduleloader.SyncModuleSchedulesResults
	if err := wfRun.Get(t.Context(), &res); err != nil {
		t.Fatalf("couldn't get module schedule sync workflow run: %v", err)
	}

	return &res
}

func assertScriptScheduleExists(t *testing.T, env *TestEnvironment, scriptName, scheduleName string) client.Schedule {
	scheduleID := temporal.GetScheduleID(tenant.DefaultTenantID, scriptName, scheduleName)
	return assertScheduleIDExists(t, env, scheduleID)
}

func assertScheduleTenantMemo(t *testing.T, schedule client.Schedule, wantTenantUUID, wantTenantID string) {
	t.Helper()

	action, isWorkflowAction := schedule.Action.(*client.ScheduleWorkflowAction)
	if !isWorkflowAction {
		t.Fatalf("expected ScheduleWorkflowAction, got %T", schedule.Action)
	}

	for _, expected := range []struct {
		key  string
		want string
	}{
		{key: tenantcontext.WorkflowMemoKeyTenantUUID, want: wantTenantUUID},
		{key: tenantcontext.WorkflowMemoKeyTenantID, want: wantTenantID},
	} {
		rawMemo, found := action.Memo[expected.key]
		if !found {
			t.Fatalf("expected memo key %q to be set", expected.key)
		}

		payload, isPayload := rawMemo.(*commonpb.Payload)
		if !isPayload {
			t.Fatalf("expected memo value for %q to be payload, got %T", expected.key, rawMemo)
		}

		var got string
		if err := converter.GetDefaultDataConverter().FromPayload(payload, &got); err != nil {
			t.Fatalf("failed to decode %q memo payload: %v", expected.key, err)
		}
		if got != expected.want {
			t.Fatalf("%s memo = %q, want %q", expected.key, got, expected.want)
		}
	}

	if len(action.Args) != 1 {
		t.Fatalf("expected one workflow arg payload, got %d", len(action.Args))
	}
	argPayload, isPayload := action.Args[0].(*commonpb.Payload)
	if !isPayload {
		t.Fatalf("expected workflow arg to be payload, got %T", action.Args[0])
	}
	var args core.ScriptWorkflowArgs
	if err := converter.GetDefaultDataConverter().FromPayload(argPayload, &args); err != nil {
		t.Fatalf("failed to decode workflow args payload: %v", err)
	}
}

func assertScriptScheduleDoesNotExist(t *testing.T, env *TestEnvironment, scriptName, scheduleName string) {
	scheduleID := temporal.GetScheduleID(tenant.DefaultTenantID, scriptName, scheduleName)
	assertScheduleIDDoesNotExist(t, env, scheduleID)
}

func seedLegacyBootstrapSchedule(t *testing.T, env *TestEnvironment) error {
	t.Helper()

	return workflowexec.Global().CreateOrUpdateSchedule(
		t.Context(),
		env.TemporalService.GetClient(),
		workflowexec.GlobalScheduleRequest{
			ID:       legacyTemporalSyncScheduleID,
			ActionID: legacyTemporalSyncScheduleID,
			Options: client.ScheduleOptions{
				Spec: client.ScheduleSpec{
					Intervals: []client.ScheduleIntervalSpec{{Every: time.Hour}},
				},
				Action: &client.ScheduleWorkflowAction{
					Workflow:  moduleScheduleSyncWorkflowName,
					TaskQueue: env.TemporalWorker.TaskQueue(),
				},
			},
		},
	)
}
