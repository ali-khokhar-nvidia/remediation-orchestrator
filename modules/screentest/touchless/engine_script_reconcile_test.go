// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// interruptedHandoffScript tolerates reconcile effect failures the way the
// production engine would: it collects them and still flushes, so the smoke
// can walk a failed completion into the next tick's retry
const interruptedHandoffScript = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "r-screening", "breakfix": "r-breakfix", "healthy": "r-healthy"},
        "role_intake_policy": {"breakfix": "none", "healthy": "none"},
        "notification_channel": "#pipeline-alerts",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3600}},
    "suites": {"snst": {"script_name": "st", "workflow_name": "snst"}, "mnst": {"script_name": "st", "workflow_name": "mnst"}},
    "phases": [{
        "name": "SNST", "role": "screening", "suites": ["snst"],
        "grouping": {"unit": "domain"}, "launch": {"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
        "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
        "on_pass": {"to": "MNST", "via": "history"},
    }, {
        "name": "MNST", "role": "screening", "suites": ["mnst"],
        "grouping": {"unit": "domain"}, "launch": {"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
        "on_pass": {"to_role": "healthy"},
    }],
}

def tick():
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    conditions = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        conditions.extend([dconds, sconds, rconds, oconds])
    touchless.flush_notifications(tick, conditions)

def tick_one():
    tick()

def tick_two():
    tick()
`

// a handoff interrupted mid-delivery self-heals across ticks: the stranded
// node gets its move replanned, an injected effect failure posts move_failed
// on the reconcile label, and the next tick completes the delivery; the
// raise's key stands after the recovered tick, since only an operator's
// dismissal closes it
func TestEngineScriptInterruptedHandoffCompletes(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2").withRole("breakfix", "n9")
	for _, hostname := range []string{"n1", "n2", "n9"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
	}
	cluster.groups = map[string]string{"n1": "dom1", "n2": "dom1", "n9": "dom1"}
	// n9's SNST attempts are spent; its routing move already swapped it into
	// breakfix but stopped before the resume, so the transient marker stands
	cluster.withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.engineQuiesced = []string{"n9"}
	cluster.engineQuiescedTo = map[string]string{"n9": "breakfix"}
	cluster.moveErr = scriptFailure("add to resv_screening failed")
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))

	// tick one: the completion is planned and the injected failure stops it.
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_one")
	if len(cluster.moved) != 0 {
		t.Fatalf("moved = %+v, want the completion stopped by the injected failure", cluster.moved)
	}
	if countConditionSends(cluster.sentConditions, conditionMoveFailed, reconcileBatchLabel, false) != 1 ||
		countConditionSends(cluster.sentConditions, conditionActionFailed, reconcileBatchLabel, false) != 0 {
		t.Fatalf("conditions = %+v, want the failed move posted once as move_failed on the reconcile label", cluster.sentConditions)
	}

	moveFailedStanding := func() bool {
		return slices.ContainsFunc(cluster.notifyStore.raisedNotifications, func(row pipeline.RaisedPipelineNotification) bool {
			return strings.HasPrefix(row.NotificationKey, string(conditionMoveFailed)+"/")
		})
	}
	if !moveFailedStanding() {
		t.Fatalf("raised = %+v, want the move_failed key standing after the failure", cluster.notifyStore.raisedNotifications)
	}

	// tick two: the platform recovers; the same stateless read replans the
	// move and the delivery completes
	cluster.moveErr = nil
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_two")
	completed := false
	for _, move := range cluster.moved {
		if move.Role == "breakfix" {
			completed = true
		}
	}
	if !completed {
		t.Fatalf("moved = %+v, want the stranded delivery completed into breakfix", cluster.moved)
	}
	// the stranded nodes were invisible to this tick, so it cannot tell the
	// failure resolved; the notice stands for an operator to dismiss
	for _, condition := range cluster.sentConditions {
		if condition.Kind == conditionMoveFailed && condition.Clearing() {
			t.Errorf("conditions = %+v, want no engine clear of move_failed", cluster.sentConditions)
		}
	}
	if !moveFailedStanding() {
		t.Errorf("raised = %+v, want the move_failed key still standing after the recovered tick", cluster.notifyStore.raisedNotifications)
	}
}

// strandedHandoffRun stands the interrupted-handoff fixture up with a move
// the platform cannot start: n9's delivery is replanned each tick
func strandedHandoffRun(t *testing.T, moveErr error) (*fakeCluster, *scriptrt.Runtime) {
	t.Helper()
	cluster := newFakeCluster().withRole("screening", "n1", "n2").withRole("breakfix", "n9")
	for _, hostname := range []string{"n1", "n2", "n9"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
	}
	cluster.groups = map[string]string{"n1": "dom1", "n2": "dom1", "n9": "dom1"}
	cluster.withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.engineQuiesced = []string{"n9"}
	cluster.engineQuiescedTo = map[string]string{"n9": "breakfix"}
	cluster.moveErr = moveErr
	module := New(cluster.deps())
	return cluster, scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))
}

func standingKinds(cluster *fakeCluster, kind notificationConditionKind) int {
	count := 0
	for _, row := range cluster.notifyStore.raisedNotifications {
		if strings.HasPrefix(row.NotificationKey, string(kind)+"/") {
			count++
		}
	}
	return count
}

func TestEngineScriptMoveThatCannotStartRaisesMovesBlocked(t *testing.T) {
	t.Parallel()
	cluster, rt := strandedHandoffRun(t, fmt.Errorf("%w: no scontrol host", errMoveNotStarted))

	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_one")
	if countConditionSends(cluster.sentConditions, conditionMovesBlocked, movesBlockedLabel, false) != 1 {
		t.Fatalf("conditions = %+v, want one moves_blocked on the pipeline label", cluster.sentConditions)
	}
	for _, condition := range cluster.sentConditions {
		if condition.Kind == conditionMoveFailed || condition.Kind == conditionActionFailed {
			t.Errorf("conditions = %+v, want no %s: the script never ran", cluster.sentConditions, condition.Kind)
		}
	}
	// a second blocked tick re-reports the same key, so the pipeline has one standing notice
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_two")
	if got := standingKinds(cluster, conditionMovesBlocked); got != 1 {
		t.Errorf("standing moves_blocked notices = %d, want 1 per pipeline: %+v", got, cluster.notifyStore.raisedNotifications)
	}
}

func TestEngineScriptMovesBlockedClearsWhenAMoveGetsPastTheHostLookup(t *testing.T) {
	t.Parallel()
	cluster, rt := strandedHandoffRun(t, fmt.Errorf("%w: no scontrol host", errMoveNotStarted))
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_one")
	if standingKinds(cluster, conditionMovesBlocked) != 1 {
		t.Fatalf("raised = %+v, want moves_blocked standing", cluster.notifyStore.raisedNotifications)
	}

	cluster.moveErr = nil
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_two")
	if len(cluster.moved) == 0 {
		t.Fatalf("moved = %+v, want the replanned move performed", cluster.moved)
	}
	if standingKinds(cluster, conditionMovesBlocked) != 0 || countConditionSends(cluster.sentConditions, conditionMovesBlocked, movesBlockedLabel, true) != 1 {
		t.Errorf("conditions = %+v, raised = %+v, want moves_blocked cleared once", cluster.sentConditions, cluster.notifyStore.raisedNotifications)
	}
}

func TestEngineScriptMovesBlockedClearsOnARealMoveFailure(t *testing.T) {
	t.Parallel()
	cluster, rt := strandedHandoffRun(t, fmt.Errorf("%w: no scontrol host", errMoveNotStarted))
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_one")

	cluster.moveErr = scriptFailure("add to resv_screening failed")
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_two")
	if standingKinds(cluster, conditionMovesBlocked) != 0 || standingKinds(cluster, conditionMoveFailed) != 1 {
		t.Errorf("raised = %+v, want moves_blocked cleared and move_failed raised: the script ran", cluster.notifyStore.raisedNotifications)
	}
}

func TestEngineScriptMovesBlockedStandsThroughATickWithNoMoves(t *testing.T) {
	t.Parallel()
	cluster, rt := strandedHandoffRun(t, fmt.Errorf("%w: no scontrol host", errMoveNotStarted))
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_one")

	// the stranded node left, so nothing is planned to move
	cluster.engineQuiesced = nil
	cluster.engineQuiescedTo = nil
	cluster.moveErr = nil
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_two")
	if len(cluster.moved) != 0 {
		t.Fatalf("moved = %+v, want no move this tick", cluster.moved)
	}
	if standingKinds(cluster, conditionMovesBlocked) != 1 || countConditionSends(cluster.sentConditions, conditionMovesBlocked, movesBlockedLabel, true) != 0 {
		t.Errorf("conditions = %+v, raised = %+v, want moves_blocked left standing with no evidence either way", cluster.sentConditions, cluster.notifyStore.raisedNotifications)
	}
}

func TestEngineScriptScriptFailureStillRaisesMoveFailed(t *testing.T) {
	t.Parallel()
	cluster, rt := strandedHandoffRun(t, scriptFailure("add to resv_screening failed"))
	runSmokeEntrypoint(t, rt, interruptedHandoffScript, "tick_one")
	if countConditionSends(cluster.sentConditions, conditionMoveFailed, reconcileBatchLabel, false) != 1 ||
		countConditionSends(cluster.sentConditions, conditionMovesBlocked, movesBlockedLabel, false) != 0 {
		t.Errorf("conditions = %+v, want move_failed and no moves_blocked", cluster.sentConditions)
	}
}
