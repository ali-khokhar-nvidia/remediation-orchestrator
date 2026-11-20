// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// nvl72FullScript is the whole production process as one spec literal — four
// phases including the pair-mode MRST — driven by a tick that is pure data
// plumbing
const nvl72FullScript = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "r-screening", "breakfix": "r-breakfix", "multirack": "r-multirack", "healthy": "r-healthy"},
        "role_intake_policy": {"breakfix": "quiesced", "healthy": "none"},
        "notification_channel": "#pipeline-alerts",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3600}},
    "suites": {
        "snst": {"script_name": "st", "workflow_name": "snst"},
        "mnst": {"script_name": "st", "workflow_name": "mnst"},
        "mnst_advisory": {"script_name": "st", "workflow_name": "mnst_advisory", "advisory_on_failure": True},
        "mrst": {"script_name": "st", "workflow_name": "mrst"},
        "wlst": {"script_name": "st", "workflow_name": "wlst"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suites": ["snst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain"},
            "min_nodes": 2,
            "max_test_runs": 2,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suites": ["mnst", "mnst_advisory"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain"},
            "min_nodes": 2,
            "max_test_runs": 3,
            "on_pass": {"to": "MRST", "via": "move"},
        },
        {
            "name": "MRST",
            "role": "multirack",
            "suites": ["mrst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "combine": 2},
            "min_nodes": 2,
            "max_test_runs": 3,
            "on_pass": {"to": "WLST", "via": "history"},
        },
        {
            "name": "WLST",
            "role": "multirack",
            "suites": ["wlst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain"},
            "min_nodes": 2,
            "max_test_runs": 3,
            "on_pass": {"to_role": "healthy"},
        },
    ],
}

def tick(dry):
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec, dry_run = dry)
    conditions = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        conditions.extend([dconds, sconds, rconds, oconds])
        # effect failures come back as outcome data, never a raised error;
        # these smokes' worlds are healthy, so they tolerate none
        if len(reconciled.errors) > 0 or len(outcome.errors) > 0:
            fail("phase %s reported effect failures: %s %s" % (phase, reconciled.errors, outcome.errors))
    # a dry tick flushes too; the module no-ops the sends, so the script
    # flushes unconditionally like a real script would
    flushed = touchless.flush_notifications(tick, conditions)
    if len(flushed.errors) > 0:
        fail("notification sends failed: %s" % flushed.errors)

def tick_dry():
    tick(True)
` + fullProcessEntrypoints

const fullProcessEntrypoints = `
def tick_1():
    tick(False)

def tick_2():
    tick(False)

def tick_3():
    tick(False)

def tick_4():
    tick(False)

def tick_5():
    tick(False)

def tick_6():
    tick(False)

def tick_7():
    tick(False)

def tick_8():
    tick(False)

def tick_9():
    tick(False)
`

// countSkipsWithReason distinguishes the PHASE_SKIPPED flavors — a gate wait,
// a pair wait, a refusal receipt — which share a transition and differ only
// in what they say
func countSkipsWithReason(recorded []PlannedAction, datacenterNodeID, reasonPart string) int {
	count := 0
	for _, action := range recorded {
		if action.Kind != ActionRecord || action.TransitionType != pipeline.NodeTransitionPhaseSkipped ||
			!strings.Contains(action.Reason, reasonPart) {
			continue
		}
		for _, node := range action.Nodes {
			if node.DatacenterNodeID == datacenterNodeID {
				count++
			}
		}
	}
	return count
}

func countConditionSends(sent []NotificationCondition, kind notificationConditionKind, group string, clearing bool) int {
	count := 0
	for _, condition := range sent {
		if condition.Kind == kind && condition.Group == group && condition.Clearing() == clearing {
			count++
		}
	}
	return count
}

// The full NVL72 process, four phases with the pair-mode MRST, over nine
// live ticks: a cap failure, a threshold override consumed on the pass it
// admitted, an unrun-advisory graduation, pair composition, a refused
// launch, a displacement reconciled back, and the terminal exits
func TestEngineScriptNVL72FullProcess(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().withRole("screening", "n1", "n2", "n3", "n4", "n5", "n6")
	for _, hostname := range []string{"n1", "n2", "n3", "n4", "n5", "n6"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
	}
	cluster.groups = map[string]string{
		"n1": "dom1", "n2": "dom1", "n3": "dom2", "n4": "dom2", "n5": "dom3", "n6": "dom3",
	}
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))
	run := func(entry string) {
		t.Helper()
		runSmokeEntrypoint(t, rt, nvl72FullScript, entry)
	}

	// tick dry: the whole four-phase tick plans and nothing touches the world
	run("tick_dry")
	if len(cluster.calls) != 0 || len(cluster.recorded) != 0 || len(cluster.moved) != 0 {
		t.Fatalf("dry run mutated the world: calls=%v recorded=%d moved=%v", cluster.calls, len(cluster.recorded), cluster.moved)
	}

	// tick 1: all three domains launch SNST; every later phase waits on it
	run("tick_1")
	for _, want := range []string{"launch:n1,n2:st/snst", "launch:n3,n4:st/snst", "launch:n5,n6:st/snst"} {
		if !hasCall(cluster.calls, want) {
			t.Fatalf("calls = %v, want %s on tick 1", cluster.calls, want)
		}
	}

	// results: dom1 and n3 pass; n4 fails at its cap; dom3 stays mid-run for
	// the whole scenario, so it can never be borrowed into a pair
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n4", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n5", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n6", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})

	// tick 2: SNST settles — n4 routed and moved to breakfix; MNST opens on
	// dom1 the same tick (history graduation); dom2 waits below quorum
	run("tick_2")
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseFailed, "d-n4") != 1 ||
		countRecords(cluster.recorded, pipeline.NodeTransitionRoutedToBreakfix, "d-n4") != 1 {
		t.Fatalf("recorded = %+v, want n4's failure and routing recorded once each", cluster.recorded)
	}
	if !hasCall(cluster.calls, "move:n4>breakfix") {
		t.Fatalf("calls = %v, want n4 moved to breakfix", cluster.calls)
	}
	if !hasCall(cluster.calls, "launch:n1,n2:st/mnst") || !hasCall(cluster.calls, "launch:n1,n2:st/mnst_advisory") {
		t.Fatalf("calls = %v, want MNST and its advisory test launched on dom1", cluster.calls)
	}

	// n4 stays in breakfix, so dom2 sits short of quorum with no hold at
	// all — a threshold override can only lower the bar, so this is the
	// shape it admits. MNST results land for dom1 with n2's advisory test
	// never run
	cluster.withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst_advisory", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})

	// tick 3: dom1 graduates MNST through one coalesced move, n2 flagged for
	// its unrun advisory test; MRST finds dom1 alone at the pairing table and
	// records the wait; dom2 waits short of quorum with n4 gone
	run("tick_3")
	if !hasCall(cluster.calls, "move:n1,n2>multirack") {
		t.Fatalf("calls = %v, want dom1's graduation coalesced into one move", cluster.calls)
	}
	if countSkipsWithReason(cluster.recorded, "d-n1", "too few partner groups ready") != 1 ||
		countSkipsWithReason(cluster.recorded, "d-n2", "too few partner groups ready") != 1 {
		t.Fatalf("recorded = %+v, want dom1's pair wait recorded", cluster.recorded)
	}
	if countSkipsWithReason(cluster.recorded, "d-n3", "1 launchable member(s) of quorum 2") != 1 {
		t.Fatalf("recorded = %+v, want dom2's wait naming its shortfall", cluster.recorded)
	}
	// advisory_unrun is data-only: it stays tick data the flush never sends
	if countConditionSends(cluster.sentConditions, conditionAdvisoryUnrun, "dom1", false) != 0 {
		t.Fatalf("conditions = %+v, want dom1's unrun-advisory raise kept out of the notifier", cluster.sentConditions)
	}

	// an operator reviews dom2 and approves it at one node for MNST
	cluster.thresholdOverridesByPhase = map[pipeline.PhaseType]map[string]thresholdOverride{
		"MNST": {"dom2": {ID: 71, MinNodes: 1}},
	}

	// tick 4: the threshold override lowers the bar to dom2's actual count;
	// the thinned dom2 launches MNST and dom1's pair wait does not re-record
	run("tick_4")
	if !hasCall(cluster.calls, "launch:n3:st/mnst") {
		t.Fatalf("calls = %v, want the approved thinned dom2 launched on MNST", cluster.calls)
	}
	if countSkipsWithReason(cluster.recorded, "d-n1", "too few partner groups ready") != 1 {
		t.Fatalf("recorded = %+v, want the pair wait not re-recorded", cluster.recorded)
	}
	if len(cluster.consumed) != 0 {
		t.Fatalf("consumed = %v, want the threshold override unconsumed until the pass it admitted", cluster.consumed)
	}

	// dom2's survivor passes MNST; the operator has approved dom2 for MRST
	// too; one tick of platform refusals exercises the launch gate
	cluster.withTestStatus("st/mnst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst_advisory", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.thresholdOverridesByPhase["MRST"] = map[string]thresholdOverride{"dom2": {ID: 72, MinNodes: 1}}
	cluster.refuseLaunches = true

	// tick 5: dom2 graduates MNST (consuming threshold override 71 after its records
	// performed); MRST pairs dom1 with dom2 but the platform refuses the
	// launch. launch_refused is data-only, so touchless_launches_refused is
	// the standing signal, not the notifier
	run("tick_5")
	if !hasCall(cluster.calls, "move:n3>multirack") {
		t.Fatalf("calls = %v, want dom2's graduate moved to multirack", cluster.calls)
	}
	if len(cluster.consumed) != 1 || len(cluster.consumed[0]) != 1 || cluster.consumed[0][0] != 71 {
		t.Fatalf("consumed = %v, want threshold override 71 consumed on the pass it admitted", cluster.consumed)
	}
	if countConditionSends(cluster.sentConditions, conditionLaunchRefused, "dom1", false) != 0 ||
		countConditionSends(cluster.sentConditions, conditionLaunchRefused, "dom2", false) != 0 {
		t.Fatalf("conditions = %+v, want the pair's refusal kept out of the notifier", cluster.sentConditions)
	}
	cluster.refuseLaunches = false

	// tick 6: the pair launches whole — one flat combined cohort, its floor
	// both groups' bars together
	run("tick_6")
	if !hasCall(cluster.calls, "launch:n1,n2,n3:st/mrst") {
		t.Fatalf("calls = %v, want the pair launched as one flat cohort", cluster.calls)
	}
	if floor := cluster.launchFloors[len(cluster.launchFloors)-1]; floor != 3 {
		t.Fatalf("floor = %d, want the pair floor to demand the whole combined cohort", floor)
	}

	// the pair passes MRST; the operator approves dom2's lone node for WLST
	cluster.withTestStatus("st/mrst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mrst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mrst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.thresholdOverridesByPhase["WLST"] = map[string]thresholdOverride{"dom2": {ID: 73, MinNodes: 1}}

	// tick 7: MRST settles for the pair, consuming threshold override 72; WLST opens on
	// both domains the same tick (history graduation, same role)
	run("tick_7")
	if len(cluster.consumed) != 2 || cluster.consumed[1][0] != 72 {
		t.Fatalf("consumed = %v, want threshold override 72 consumed at MRST's pass", cluster.consumed)
	}
	if !hasCall(cluster.calls, "launch:n1,n2:st/wlst") || !hasCall(cluster.calls, "launch:n3:st/wlst") {
		t.Fatalf("calls = %v, want WLST launched per domain", cluster.calls)
	}

	// results land; then the world drifts: something outside the pipeline
	// drops n1 back into screening, and n2 is left holding a stale drain the
	// pipeline itself set
	cluster.withTestStatus("st/wlst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/wlst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/wlst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	displaced := make([]string, 0)
	for _, member := range cluster.roleMembers["multirack"] {
		if member != "n1" {
			displaced = append(displaced, member)
		}
	}
	cluster.roleMembers["multirack"] = displaced
	cluster.roleMembers["screening"] = append(cluster.roleMembers["screening"], "n1")
	cluster.engineQuiesced = append(cluster.engineQuiesced, "n2")
	cluster.engineQuiescedTo = map[string]string{"n2": "screening"}

	// tick 8: reconciliation moves the stray back and lifts the stale drain;
	// dom1 waits for its returned member while dom2's lone survivor exits to
	// healthy, consuming threshold override 73
	run("tick_8")
	if !hasCall(cluster.calls, "move:n1>multirack") {
		t.Fatalf("calls = %v, want the displaced n1 reconciled back", cluster.calls)
	}
	if countRecords(cluster.recorded, pipeline.NodeTransitionMovedToNextPhaseReservation, "d-n1") == 0 {
		t.Fatalf("recorded = %+v, want the reconcile move on the record", cluster.recorded)
	}
	if !hasCall(cluster.calls, "resume:n2") {
		t.Fatalf("calls = %v, want n2's stale owned drain lifted", cluster.calls)
	}
	if !hasCall(cluster.calls, "move:n3>healthy") {
		t.Fatalf("calls = %v, want dom2's survivor exited to healthy", cluster.calls)
	}
	if len(cluster.consumed) != 3 || cluster.consumed[2][0] != 73 {
		t.Fatalf("consumed = %v, want threshold override 73 consumed at WLST's pass", cluster.consumed)
	}
	cluster.engineQuiesced = nil

	// tick 9: dom1 whole again — the terminal exit coalesces into one move
	run("tick_9")
	if !hasCall(cluster.calls, "move:n1,n2>healthy") {
		t.Fatalf("calls = %v, want dom1's terminal exit coalesced", cluster.calls)
	}

	// the final world: graduates in healthy, the cap failure in breakfix
	if got := cluster.roleMembers["healthy"]; !slices.Contains(got, "n1") || !slices.Contains(got, "n2") || !slices.Contains(got, "n3") {
		t.Fatalf("healthy = %v, want every graduate", got)
	}
	if got := cluster.roleMembers["breakfix"]; !slices.Contains(got, "n4") {
		t.Fatalf("breakfix = %v, want the cap failure", got)
	}

	// the record log stays ping-pong-free across all nine ticks: one row per
	// fact per node, however many ticks re-derived it
	for _, id := range []string{"d-n1", "d-n2", "d-n3"} {
		if got := countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, id); got != 4 {
			t.Errorf("%s pass records = %d, want exactly one per phase", id, got)
		}
		if got := countRecords(cluster.recorded, pipeline.NodeTransitionMovedToHealthy, id); got != 1 {
			t.Errorf("%s healthy records = %d, want exactly one", id, got)
		}
	}
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseFailed, "d-n4") != 1 {
		t.Errorf("n4 failure records = %d, want the one from tick 2", countRecords(cluster.recorded, pipeline.NodeTransitionPhaseFailed, "d-n4"))
	}
	if countConditionSends(cluster.sentConditions, conditionActionFailed, "dom1", false) != 0 {
		t.Errorf("conditions = %+v, want no effect-failure raises anywhere in a clean run", cluster.sentConditions)
	}
	if countConditionSends(cluster.sentConditions, conditionParticipantOverdue, "dom2", false) != 0 {
		t.Errorf("conditions = %+v, want the in-wait repair never reported overdue", cluster.sentConditions)
	}
}

// batchFailureScript drives the tick past a failing group deliberately: it
// collects the outcome's errors instead of failing on them, so the smoke can
// prove what a batch failure must not stop
const batchFailureScript = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "r-screening", "breakfix": "r-breakfix"},
        "role_intake_policy": {"breakfix": "none"},
        "notification_channel": "#pipeline-alerts",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3600}},
    "suites": {
        "snst": {"script_name": "st", "workflow_name": "snst"},
        "mnst": {"script_name": "st", "workflow_name": "mnst"},
    },
    "phases": [
        {
            "name": "SNST", "role": "screening", "suites": ["snst"],
            "grouping": {"unit": "domain"}, "launch": {"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST", "role": "screening", "suites": ["mnst"],
            "grouping": {"unit": "domain"}, "launch": {"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
            "on_pass": {"to_role": "screening"},
        },
    ],
}

def tick_one():
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    conditions = []
    failures = []
    phases_run = 0
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        conditions.extend([dconds, sconds, rconds, oconds])
        failures.extend(outcome.errors)
        phases_run += 1
    if phases_run != 2:
        fail("later phases must still run past a batch failure")
    if len(failures) == 0:
        fail("the injected batch failure never surfaced in the outcome")
    touchless.flush_notifications(tick, conditions)
`

// one group's batch failure is data, not a dead tick: the failed group
// quarantines, the healthy group still launches, the later phase still
// runs, and the flush still happens — the failed move posts move_failed, and
// no data-only action_failed reaches the notifier
func TestEngineScriptSmokeBatchFailure(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().withRole("screening", "n1", "n3", "n4")
	for _, hostname := range []string{"n1", "n3", "n4"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
	}
	cluster.groups = map[string]string{"n1": "dom1", "n3": "dom2", "n4": "dom2"}
	// dom1's lone member exhausted its SNST attempts: judging it plans the
	// breakfix move this injected platform failure then stops
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.moveErr = scriptFailure("add to resv_screening failed")
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))

	runSmokeEntrypoint(t, rt, batchFailureScript, "tick_one")
	if !hasCall(cluster.calls, "launch:n3,n4:st/snst") {
		t.Fatalf("calls = %v, want the healthy group launched past the failed batch", cluster.calls)
	}
	// the script's own fail() already asserts the batch failure surfaced in
	// outcome.errors; the flush must post it as move_failed
	if countConditionSends(cluster.sentConditions, conditionMoveFailed, moveBatchLabel, false) != 1 ||
		countConditionSends(cluster.sentConditions, conditionActionFailed, "dom1", false) != 0 {
		t.Fatalf("conditions = %+v, want dom1's failed move posted once as the phase-level move_failed", cluster.sentConditions)
	}
}

// a peer an outside mover put into breakfix mid-run still owes SNST, so
// MNST holds its passers' graduation, and MRST's stray reconcile reads the
// same answer instead of moving them ahead of their group
func TestEngineScriptStrayDeferralAgreesWithTheJudge(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().withRole("screening", "n1", "n2").withRole("breakfix", "n3")
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
	}
	cluster.groups = map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1"}
	cluster.seedParticipant("n3", "dom1", time.Now())
	passed := nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}
	cluster.withTestStatus("st/snst", "d-n1", passed).withTestStatus("st/snst", "d-n2", passed).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", passed).withTestStatus("st/mnst", "d-n2", passed)
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))
	runSmokeEntrypoint(t, rt, nvl72FullScript, "tick_1")
	if len(cluster.moved) != 0 {
		t.Fatalf("moved = %+v, want n1 and n2 held at MNST while n3 still owes SNST", cluster.moved)
	}
	for _, id := range []string{"d-n1", "d-n2"} {
		if countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, id) == 0 {
			t.Fatalf("recorded = %+v, want %s's pass on the record", cluster.recorded, id)
		}
	}
}
