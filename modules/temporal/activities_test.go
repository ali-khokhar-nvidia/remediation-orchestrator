// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporal

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	testScheduleTenantUUID = "11111111-1111-1111-1111-111111111111"
	testScheduleTenantID   = "pdx-prod"
)

func testScheduleTenantContext() context.Context {
	return identity.WithIdentity(context.Background(), identity.Identity{TenantIdentity: identity.TenantIdentity{
		TenantUUID: testScheduleTenantUUID,
		TenantID:   testScheduleTenantID,
	}})
}

func TestScheduleRegistersDuringMetadataValidation(t *testing.T) {
	temporalModule, err := NewModule("", "", worker.NewMockWorker())
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("temporal", temporalModule),
	))
	session, err := rt.LoadScript(&scriptrt.Script{
		ID:   uuid.New(),
		Name: "schedule.star",
		Contents: `
def scheduled():
    """Run scheduled work."""
    pass

wf = register_workflow(scheduled)
type(wf) == "workflows.Workflow" or fail(type(wf))
wf.name == "scheduled" or fail(wf.name)
wf.script == "schedule.star" or fail(wf.script)
temporal.schedule("hourly", wf, ["0 * * * *"])
`,
	}, scriptrt.WithMetadataValidationSession())
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	schedule, err := session.GetEntrypoint(scriptrt.EntrypointTypeSchedule, "hourly")
	if err != nil {
		t.Fatal(err)
	}
	http, err := session.GetEntrypoint(scriptrt.EntrypointTypeHTTP, "scheduled")
	if err != nil {
		t.Fatal(err)
	}
	value, err := session.GetGlobal("wf")
	if err != nil {
		t.Fatal(err)
	}
	wf, err := scriptrt.FromStarValue(value)
	if err != nil {
		t.Fatal(err)
	}
	if wf != schedule.Workflow() || wf != http.Workflow() {
		t.Errorf("register_workflow returned %T %p, schedule has %p and HTTP has %p", wf, wf, schedule.Workflow(), http.Workflow())
	}
}

func TestCreateOrUpdateEntrypointScheduleReturnsPhysicalIDOnArgsFailure(t *testing.T) {
	temporalModule, err := NewModule("", "", worker.NewMockWorker())
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("temporal", temporalModule),
	))
	session, err := rt.LoadScript(&scriptrt.Script{
		ID:   uuid.New(),
		Name: "schedule.star",
		Contents: `
def scheduled(required):
    """Run scheduled work.

    Args:
        required: string, required input
    """
    pass

wf = register_workflow(scheduled)
temporal.schedule("hourly", wf, ["0 * * * *"])
`,
	})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	entrypoint, err := session.GetEntrypoint(scriptrt.EntrypointTypeSchedule, "hourly")
	if err != nil {
		t.Fatalf("GetEntrypoint() error = %v", err)
	}

	gotID, err := createOrUpdateEntrypointSchedule(
		testScheduleTenantContext(),
		rt,
		workflowexec.NewTenantExecutor(workflowexec.ModeMulti),
		"test-task-queue",
		entrypoint,
	)
	wantID := testScheduleTenantID + ":" + testScheduleTenantUUID + ":schedule_schedule-hourly"
	if gotID != wantID {
		t.Fatalf("schedule ID = %q, want %q", gotID, wantID)
	}
	if err == nil || !strings.Contains(err.Error(), "missing required positional argument: required") {
		t.Fatalf("error = %v, want missing required argument", err)
	}
}

func TestCreateOrUpdateEntrypointScheduleReturnsPhysicalIDOnCronFailure(t *testing.T) {
	rt := scriptrt.NewRuntime(slogt.New(t))
	entrypoint := scriptrt.NewTestEntrypoint(
		"hourly",
		scriptrt.EntrypointTypeSchedule,
		uuid.New(),
		"schedule.star",
	)

	gotID, err := createOrUpdateEntrypointSchedule(
		testScheduleTenantContext(),
		rt,
		workflowexec.NewTenantExecutor(workflowexec.ModeMulti),
		"test-task-queue",
		entrypoint,
	)
	wantID := testScheduleTenantID + ":" + testScheduleTenantUUID + ":schedule_schedule-hourly"
	if gotID != wantID {
		t.Fatalf("schedule ID = %q, want %q", gotID, wantID)
	}
	if err == nil || !strings.Contains(err.Error(), "couldn't find opt with key crons") {
		t.Fatalf("error = %v, want missing crons", err)
	}
}

func TestScheduleRegistersExplicitPollingPolicy(t *testing.T) {
	temporalModule, err := NewModule("", "", worker.NewMockWorker())
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("temporal", temporalModule),
	))
	session, err := rt.LoadScript(&scriptrt.Script{
		ID:   uuid.New(),
		Name: "poller.star",
		Contents: `
def poll():
    pass

wf = register_workflow(poll)
temporal.schedule("poll", wf, ["* * * * *"], overlap = "skip", catchup_window = "30s")
`,
	})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	entrypoint, err := session.GetEntrypoint(scriptrt.EntrypointTypeSchedule, "poll")
	if err != nil {
		t.Fatalf("GetEntrypoint() error = %v", err)
	}
	overlap, err := scriptrt.GetEntrypointOpt[string](entrypoint, ScheduleOptKeyOverlap)
	if err != nil || *overlap != "skip" {
		t.Fatalf("overlap = %v, error = %v, want skip", overlap, err)
	}
	catchup, err := scriptrt.GetEntrypointOpt[string](entrypoint, ScheduleOptKeyCatchup)
	if err != nil || *catchup != "30s" {
		t.Fatalf("catchup_window = %v, error = %v, want 30s", catchup, err)
	}
}

func TestScheduleRejectsUnsafePollingPolicy(t *testing.T) {
	temporalModule, err := NewModule("", "", worker.NewMockWorker())
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("temporal", temporalModule),
	))
	_, err = rt.LoadScript(&scriptrt.Script{
		ID:   uuid.New(),
		Name: "poller.star",
		Contents: `
def poll():
    pass

wf = register_workflow(poll)
temporal.schedule("poll", wf, ["* * * * *"], overlap = "allow_all")
`,
	})
	if err == nil || !strings.Contains(err.Error(), "overlap must be empty or") {
		t.Fatalf("LoadScript() error = %v, want overlap validation error", err)
	}
}
