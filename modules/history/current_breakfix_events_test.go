// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestCurrentBreakfixEventsLifecycle(t *testing.T) {
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	insert := func(eventType string, minute int, tags map[string]string) {
		t.Helper()
		if err := mod.Insert(ctx, &NodeHistory{
			Hostname: "node-001", EventType: eventType, OccurredAt: base.Add(time.Duration(minute) * time.Minute),
			WorkflowID: "repair-workflow", RunID: "repair-run", Tags: tags,
		}); err != nil {
			t.Fatal(err)
		}
	}
	read := func(want int) []*NodeHistory {
		t.Helper()
		events, err := mod.CurrentBreakfixEvents(ctx, "node-001")
		if err != nil {
			t.Fatal(err)
		}
		if len(events) != want {
			t.Fatalf("got %d events, want %d: %+v", len(events), want, events)
		}
		return events
	}
	read(0)
	insert(SEEN, 0, nil)
	insert(REPAIR, 1, map[string]string{"status": "START"})
	read(0) // A receipt without an entry event does not open a record.
	insert(ENTERED_BREAKFIX, 2, map[string]string{"machine_id": "machine-a"})
	firstID := read(1)[0].BreakfixID
	insert(REPAIR, 2, map[string]string{"action": "restart", "status": "START", "machine_id": "machine-a"})
	read(2)
	insert(EXITED_BREAKFIX, 3, nil)
	read(0)
	insert(ENTERED_BREAKFIX, 4, map[string]string{"machine_id": "machine-b"})
	insert(REPAIR, 6, map[string]string{"action": "restart", "status": "START", "machine_id": "machine-b"})
	insert(REPAIR, 6, map[string]string{"action": "restart", "status": "START", "machine_id": "machine-b"})
	insert(DIAGNOSED, 5, nil) // Occurrence order differs from insertion order.
	insert(REPAIR, 7, map[string]string{"action": "restart", "status": "FAIL", "machine_id": "machine-b"})
	insert(REPAIR, 7, map[string]string{"action": "restart", "status": "PASS", "machine_id": "machine-b"})
	insert(REPAIR, 8, map[string]string{"action": "restart", "status": "START", "machine_id": "machine-c"})
	insert(SEEN, 9, nil) // Events outside breakfix must not be included.
	events := read(7)
	if events[0].BreakfixID == firstID {
		t.Fatal("reopened record reused the closed record")
	}
	wantTypes := []string{ENTERED_BREAKFIX, DIAGNOSED, REPAIR, REPAIR, REPAIR, REPAIR, REPAIR}
	wantStatuses := []string{"", "", "START", "START", "FAIL", "PASS", "START"}
	for i, event := range events {
		if event.EventType != wantTypes[i] || event.Tags["status"] != wantStatuses[i] {
			t.Fatalf("event %d = %+v, want %s/%s", i, event, wantTypes[i], wantStatuses[i])
		}
		if event.BreakfixID != events[0].BreakfixID || event.Hostname != "node-001" || event.WorkflowID != "repair-workflow" || event.RunID != "repair-run" {
			t.Fatalf("unexpected event identity: %+v", event)
		}
		if i > 0 && (events[i-1].OccurredAt.After(event.OccurredAt) ||
			(events[i-1].OccurredAt.Equal(event.OccurredAt) && events[i-1].ID >= event.ID)) {
			t.Fatalf("events are out of order at %d", i)
		}
	}
	if events[2].Tags["machine_id"] != "machine-b" || events[6].Tags["machine_id"] != "machine-c" {
		t.Fatal("Machine IDs were lost or used to remove events within one record")
	}
	insert(EXITED_BREAKFIX, 10, nil)
	insert(REPAIR, 11, map[string]string{"status": "START"})
	read(0) // A late receipt cannot reopen a closed record.

	// A closed current record must not expose an older record left open.
	insert(ENTERED_BREAKFIX, 12, nil)
	insert(ENTERED_BREAKFIX, 13, nil)
	insert(EXITED_BREAKFIX, 14, nil)
	read(0)
}

func TestCurrentBreakfixEventsTenantScope(t *testing.T) {
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatal(err)
	}
	tenantA, tenantB := uuid.New(), uuid.New()
	// A shared record ID exercises tenant checks in both the result and exit queries.
	for _, row := range []struct {
		tenant     uuid.UUID
		hostname   string
		breakfixID int
		eventType  string
	}{
		{tenantA, "node-001", 10, ENTERED_BREAKFIX},
		{tenantA, "node-001", 10, REPAIR},
		{tenantA, "node-002", 20, ENTERED_BREAKFIX},
		{tenantB, "node-001", 10, EXITED_BREAKFIX},
		{tenantB, "node-001", 30, ENTERED_BREAKFIX},
		{tenantB, "node-001", 30, REPAIR},
		{tenantB, "node-001", 30, EXITED_BREAKFIX},
	} {
		_, err := mod.pool.Exec(t.Context(), `INSERT INTO node_history
			(tenant_uuid, hostname, breakfix_id, event_type, workflow_id, run_id, tags)
			VALUES (@tenant, @hostname, @breakfix_id, @event_type, 'workflow', 'run', '{}')`, pgx.NamedArgs{
			"tenant": row.tenant, "hostname": row.hostname, "breakfix_id": row.breakfixID, "event_type": row.eventType,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name   string
		tenant uuid.UUID
		want   int
	}{
		{"open tenant", tenantA, 2},
		{"closed tenant", tenantB, 0},
		{"empty tenant", uuid.New(), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := mod.activityCurrentBreakfixEvents(tenantScopedContext(t.Context(), tc.tenant), activityCurrentBreakfixEventsInputArgs{Hostname: "node-001"})
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Events) != tc.want {
				t.Fatalf("got %+v, want %d events", result.Events, tc.want)
			}
			for _, event := range result.Events {
				if event.BreakfixID != 10 || event.Hostname != "node-001" || event.EventType == EXITED_BREAKFIX {
					t.Fatalf("event escaped tenant or hostname scope: %+v", event)
				}
			}
		})
	}
	if _, err := mod.CurrentBreakfixEvents(t.Context(), ""); err == nil {
		t.Fatal("empty hostname must fail")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := mod.CurrentBreakfixEvents(ctx, "node-001"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context cancellation", err)
	}
}

func TestCurrentBreakfixEventsStarlark(t *testing.T) {
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatal(err)
	}
	if insertErr := mod.Insert(t.Context(), &NodeHistory{Hostname: "node-001", EventType: ENTERED_BREAKFIX, Tags: map[string]string{"machine_id": "machine-a"}}); insertErr != nil {
		t.Fatal(insertErr)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("history", mod)))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "current_breakfix.star", Contents: `
def main():
    if history.current_breakfix_events("missing-node") != []:
        fail("expected an empty list")
    events = history.current_breakfix_events(hostname = "node-001")
    if type(events) != "list" or len(events) != 1:
        fail("expected one event")
    event = events[0]
    if event.event_type != history.ENTERED_BREAKFIX or event.tags["machine_id"] != "machine-a":
        fail("event fields were lost")
    if event.id <= 0 or event.breakfix_id <= 0 or event.hostname != "node-001":
        fail("event identity was lost")
`})
	if err != nil {
		t.Fatal(err)
	}
	main, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(mod.activityCurrentBreakfixEvents, activity.RegisterOptions{Name: "history/current_breakfix_events"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Execute(main, &scriptrt.Args{}); err == nil {
		t.Fatal("a call outside a Temporal workflow must fail")
	}
}

// Without a cluster ID, last_event asks for the cluster of the run.
func TestLastEventStarlark(t *testing.T) {
	mod, err := NewModule(&ModuleConfig{}, "http://localhost:4444/", nil, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatal(err)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("history", mod)))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "last_event.star", Contents: `
def main():
    history.last_event("", "node-001", tags = {"action": "restart"})
    history.last_event("other-cluster", "node-001")
    if history.last_event("", "missing-node") != None:
        fail("expected None")
`})
	if err != nil {
		t.Fatal(err)
	}
	main, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}
	var asked []string
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(_ context.Context, args activityLastEventInputArgs) (*activityLastEventOutputArgs, error) {
		asked = append(asked, args.ClusterID+" "+args.Hostname+" "+args.Tags["action"])
		return &activityLastEventOutputArgs{}, nil
	}, activity.RegisterOptions{Name: "history/last_event"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, &scriptrt.ThreadLocalStorage{ClusterID: "run-cluster"})
		_, err := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"run-cluster node-001 restart", "other-cluster node-001 ", "run-cluster missing-node "}; !slices.Equal(asked, want) {
		t.Fatalf("asked for %q, want %q", asked, want)
	}
}
