// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// specReconGcpScript is the GCP shape: SNST and MNST share
// one reservation and chain on history, only an SNST failure routes to
// breakfix, and MNST's terminal edge hands graduates to the debug role
const specReconGcpScript = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "r-screening", "breakfix": "r-breakfix", "debug": "r-debug"},
        "role_intake_policy": {"breakfix": "quiesced", "debug": "none"},
        "notification_channel": "#pipeline-alerts",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "st", "workflow_name": "snst"},
        "mnst": {"script_name": "st", "workflow_name": "mnst"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suites": ["snst"],
            "grouping": {"unit": "node"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 1,
            "max_test_runs": 1,
            "stagger_seconds": 180,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suites": ["mnst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": 12,
            "max_test_runs": 3,
            "stagger_seconds": 180,
            "on_pass": {"to_role": "debug"},
        },
    ],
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
        if len(reconciled.errors) > 0 or len(outcome.errors) > 0:
            fail("phase %s reported effect failures: %s %s" % (phase, reconciled.errors, outcome.errors))
    flushed = touchless.flush_notifications(tick, conditions)
    if len(flushed.errors) > 0:
        fail("notification sends failed: %s" % flushed.errors)

def tick_one():
    tick()

def tick_two():
    tick()

def tick_three():
    tick()

def tick_four():
    tick()
`

// smokeDomains places count nodes per domain in role screening, named
// n01 onward across the domains in order, and returns each domain's hosts
func smokeDomains(cluster *fakeCluster, counts ...int) [][]string {
	domains := make([][]string, 0, len(counts))
	next := 1
	for i, count := range counts {
		hosts := make([]string, 0, count)
		for range count {
			host := fmt.Sprintf("n%02d", next)
			next++
			hosts = append(hosts, host)
			cluster.nodeIDs[host] = "d-" + host
			cluster.groups[host] = fmt.Sprintf("dom%d", i+1)
		}
		cluster.withRole("screening", hosts...)
		domains = append(domains, hosts)
	}
	return domains
}

// withPhaseStatus lands one status for every given host on a test
func withPhaseStatus(cluster *fakeCluster, test string, hosts []string, status nodeTestStatus) {
	for _, host := range hosts {
		cluster.withTestStatus(test, "d-"+host, status)
	}
}

// the GCP shape: each domain dispatches SNST whole and judges it per node; a
// cap failure routes to breakfix, and its domain's MNST waits silently while
// the failed node is under repair, so only the whole domain launches MNST and
// graduates to the debug role
func TestEngineScriptGCPShapeSmoke(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.groups = map[string]string{}
	domains := smokeDomains(cluster, 12, 13)
	dom1, dom2 := domains[0], domains[1]
	for hostname, group := range cluster.groups {
		cluster.seedParticipant(hostname, group, time.Now())
	}
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))
	launch := func(hosts []string, test string) string {
		return "launch:" + strings.Join(hosts, ",") + ":" + test
	}

	// tick one: each domain dispatches SNST as one run
	runSmokeEntrypoint(t, rt, specReconGcpScript, "tick_one")
	if !hasCall(cluster.calls, launch(dom1, "st/snst")) || !hasCall(cluster.calls, launch(dom2, "st/snst")) {
		t.Fatalf("calls = %v, want each domain launched whole on SNST", cluster.calls)
	}

	// dom1 passes whole; dom2's n13 fails at its one-run cap, the rest pass
	passed := nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}
	withPhaseStatus(cluster, "st/snst", dom1, passed)
	withPhaseStatus(cluster, "st/snst", dom2[1:], passed)
	withPhaseStatus(cluster, "st/snst", dom2[:1], nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})

	// tick two: SNST settles per node — n13 is recorded failed and routed to
	// breakfix, every pass is recorded where it settles, and MNST opens on
	// dom1 the same tick; dom2 meets its quorum of twelve but waits for the
	// routed n13, so it launches nothing and posts nothing
	runSmokeEntrypoint(t, rt, specReconGcpScript, "tick_two")
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseFailed, "d-n13") != 1 ||
		countRecords(cluster.recorded, pipeline.NodeTransitionRoutedToBreakfix, "d-n13") != 1 {
		t.Fatalf("recorded = %+v, want n13's failure and its routing recorded once each", cluster.recorded)
	}
	if !hasCall(cluster.calls, "move:n13>breakfix") {
		t.Fatalf("calls = %v, want n13 moved to breakfix", cluster.calls)
	}
	for _, host := range slices.Concat(dom1, dom2[1:]) {
		if countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-"+host) != 1 {
			t.Fatalf("recorded = %+v, want %s's SNST pass recorded once", cluster.recorded, host)
		}
	}
	if !hasCall(cluster.calls, launch(dom1, "st/mnst")) {
		t.Fatalf("calls = %v, want MNST launched on dom1 the same tick SNST settled", cluster.calls)
	}
	if len(launchedFor(cluster.calls, "st/mnst")) != len(dom1) {
		t.Fatalf("calls = %v, want dom2 waiting on its routed member", cluster.calls)
	}
	if len(cluster.sentConditions) != 0 {
		t.Fatalf("sent = %+v, want nothing posted while the routed member is under repair", cluster.sentConditions)
	}

	// dom1's MNST results land
	withPhaseStatus(cluster, "st/mnst", dom1, passed)

	// tick three: dom1 graduates MNST to the debug role — a real move, since
	// the terminal to_role names a role other than MNST's own — and the
	// terminal exit records the pass, then the completion, next step none
	runSmokeEntrypoint(t, rt, specReconGcpScript, "tick_three")
	if !hasCall(cluster.calls, "move:"+strings.Join(dom1, ",")+">debug") {
		t.Fatalf("calls = %v, want dom1's terminal exit moved to debug", cluster.calls)
	}
	for _, host := range dom1 {
		if countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-"+host) != 2 {
			t.Fatalf("recorded = %+v, want %s's SNST and MNST passes recorded once each", cluster.recorded, host)
		}
		if countRecords(cluster.recorded, pipeline.NodeTransitionMovedToHealthy, "d-"+host) != 1 {
			t.Fatalf("recorded = %+v, want %s's completion recorded once", cluster.recorded, host)
		}
	}
	var terminalPass *PlannedAction
	for i, action := range cluster.recorded {
		if action.Kind == ActionRecord && action.TransitionType == pipeline.NodeTransitionPhasePassed && action.Phase == "MNST" {
			terminalPass = &cluster.recorded[i]
		}
	}
	if terminalPass == nil || terminalPass.NextPhase != pipeline.PhaseNone {
		t.Fatalf("terminal pass = %+v, want the terminal exit's next step to be none", terminalPass)
	}

	// tick four: dom2 still waits inside n13's repair window — no launches, no moves
	before := worldMutations(cluster.calls)
	runSmokeEntrypoint(t, rt, specReconGcpScript, "tick_four")
	if worldMutations(cluster.calls) != before {
		t.Fatalf("calls = %v, want tick four quiet", cluster.calls)
	}
}

// worldMutations counts the calls that changed the world (launches, moves,
// quiesces, resumes), as opposed to housekeeping calls like metrics and
// notifications a tick still performs when it has nothing new to act on
func worldMutations(calls []string) int {
	count := 0
	for _, call := range calls {
		if strings.HasPrefix(call, "launch:") || strings.HasPrefix(call, "move:") ||
			strings.HasPrefix(call, "quiesce:") || strings.HasPrefix(call, "resume:") {
			count++
		}
	}
	return count
}

// specSingleResScript is the production single-reservation shape with the
// NVL72 knobs: all four phases run in role screening and chain on
// history, MRST and WLST launch domain pairs, and the terminal edge names its
// own role, so no move ever fires
const specSingleResScript = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "r-screening", "breakfix": "r-breakfix"},
        "role_intake_policy": {"breakfix": "quiesced"},
        "notification_channel": "#pipeline-alerts",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "st", "workflow_name": "snst"},
        "mnst": {"script_name": "st", "workflow_name": "mnst"},
        "mrst": {"script_name": "st", "workflow_name": "mrst"},
        "wlst": {"script_name": "st", "workflow_name": "wlst"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suites": ["snst"],
            "grouping": {"unit": "node"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 1,
            "max_test_runs": 1,
            "stagger_seconds": 180,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suites": ["mnst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": 12,
            "max_test_runs": 3,
            "stagger_seconds": 180,
            "on_pass": {"to": "MRST", "via": "history"},
        },
        {
            "name": "MRST",
            "role": "screening",
            "suites": ["mrst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
            "min_nodes": 12,
            "max_test_runs": 3,
            "stagger_seconds": 180,
            "on_pass": {"to": "WLST", "via": "history"},
        },
        {
            "name": "WLST",
            "role": "screening",
            "suites": ["wlst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
            "min_nodes": 12,
            "max_test_runs": 1,
            "stagger_seconds": 180,
            "on_pass": {"to_role": "screening"},
        },
    ],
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
        if len(reconciled.errors) > 0 or len(outcome.errors) > 0:
            fail("phase %s reported effect failures: %s %s" % (phase, reconciled.errors, outcome.errors))
    flushed = touchless.flush_notifications(tick, conditions)
    if len(flushed.errors) > 0:
        fail("notification sends failed: %s" % flushed.errors)

def tick_one():
    tick()

def tick_two():
    tick()

def tick_three():
    tick()

def tick_four():
    tick()

def tick_five():
    tick()

def tick_six():
    tick()

def tick_seven():
    tick()
`

// the production single-reservation shape: two full domains chain SNST
// through MNST on history, stagger into MRST's pairing table (one domain
// waits for the other before the pair launches whole), finish WLST, and exit
// in place at the terminal, with no move, quiesce or resume anywhere
func TestEngineScriptSingleReservationSmoke(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.groups = map[string]string{}
	domains := smokeDomains(cluster, 12, 12)
	dom1, dom2 := domains[0], domains[1]
	both := slices.Concat(dom1, dom2)
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))
	run := func(entry string) {
		t.Helper()
		runSmokeEntrypoint(t, rt, specSingleResScript, entry)
	}
	launch := func(hosts []string, test string) string {
		return "launch:" + strings.Join(hosts, ",") + ":" + test
	}
	passed := nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}

	// tick one: each domain dispatches SNST as one run
	run("tick_one")
	if !hasCall(cluster.calls, launch(dom1, "st/snst")) || !hasCall(cluster.calls, launch(dom2, "st/snst")) {
		t.Fatalf("calls = %v, want each domain launched whole on SNST", cluster.calls)
	}

	// dom1 settles this round; dom2 stays mid-run, so the domains stagger
	withPhaseStatus(cluster, "st/snst", dom1, passed)
	withPhaseStatus(cluster, "st/snst", dom2, nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})

	// tick two: dom1's SNST settles and MNST opens on it the same tick —
	// history graduation needs no move; dom2 is still running, so it is quiet
	run("tick_two")
	for _, host := range dom1 {
		if countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-"+host) != 1 {
			t.Fatalf("recorded = %+v, want %s's SNST pass recorded once", cluster.recorded, host)
		}
	}
	if !hasCall(cluster.calls, launch(dom1, "st/mnst")) {
		t.Fatalf("calls = %v, want MNST launched on dom1 the same tick SNST settled", cluster.calls)
	}
	if hasCall(cluster.calls, launch(dom2, "st/mnst")) {
		t.Fatalf("calls = %v, want dom2 still mid-run on SNST", cluster.calls)
	}

	// dom2's SNST finally settles; dom1's MNST results land too
	withPhaseStatus(cluster, "st/snst", dom2, passed)
	withPhaseStatus(cluster, "st/mnst", dom1, passed)

	// tick three: dom2's SNST settles and MNST opens on it the same tick;
	// dom1's MNST settles the same tick and reaches MRST's pairing table
	// alone — dom2 has not arrived yet, so dom1 records the partner wait
	run("tick_three")
	if !hasCall(cluster.calls, launch(dom2, "st/mnst")) {
		t.Fatalf("calls = %v, want MNST launched on dom2 the same tick its SNST settled", cluster.calls)
	}
	if countSkipsWithReason(cluster.recorded, "d-n01", "too few partner groups ready") != 1 {
		t.Fatalf("recorded = %+v, want dom1's pair wait recorded", cluster.recorded)
	}
	if len(launchedFor(cluster.calls, "st/mrst")) != 0 {
		t.Fatalf("calls = %v, want no MRST launch while dom1 waits alone", cluster.calls)
	}

	// dom2's MNST results land
	withPhaseStatus(cluster, "st/mnst", dom2, passed)

	// tick four: dom2's MNST settles and it arrives at MRST's pairing table;
	// with both domains present the pair launches whole, one flat cohort
	run("tick_four")
	hosts := launchedFor(cluster.calls, "st/mrst")
	slices.Sort(hosts)
	if !slices.Equal(hosts, both) {
		t.Fatalf("mrst launch hosts = %v, want the whole pair launched as one combined cohort", hosts)
	}

	// the pair passes MRST
	withPhaseStatus(cluster, "st/mrst", both, passed)

	// tick five: MRST settles both domains via history; WLST opens the same
	// tick and, launching in domain pairs, dispatches the pair whole
	run("tick_five")
	if !hasCall(cluster.calls, launch(both, "st/wlst")) {
		t.Fatalf("calls = %v, want WLST launched as one domain pair the same tick MRST settled", cluster.calls)
	}

	// WLST results land
	withPhaseStatus(cluster, "st/wlst", both, passed)

	// tick six: WLST settles at the terminal — finish in place, so the
	// completion records but placement never changes
	run("tick_six")
	for _, host := range both {
		if got := countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-"+host); got != 4 {
			t.Fatalf("%s pass records = %d, want exactly one per phase", host, got)
		}
		if countRecords(cluster.recorded, pipeline.NodeTransitionMovedToHealthy, "d-"+host) != 1 {
			t.Fatalf("recorded = %+v, want %s's completion recorded once", cluster.recorded, host)
		}
	}
	if got := cluster.roleMembers["screening"]; len(got) != len(both) {
		t.Fatalf("screening = %v, want every node still placed there", got)
	}

	// tick seven: nothing left to do
	before := worldMutations(cluster.calls)
	run("tick_seven")
	if worldMutations(cluster.calls) != before {
		t.Fatalf("calls = %v, want tick seven quiet", cluster.calls)
	}

	// across the whole run, this shape never moves, quiesces, or resumes a
	// node: every phase shares role screening and every edge is history
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "move:") || strings.HasPrefix(call, "quiesce:") || strings.HasPrefix(call, "resume:") {
			t.Fatalf("calls = %v, want no move, quiesce, or resume actions in the single-reservation shape", cluster.calls)
		}
	}
}

// movedTo lists, sorted, every hostname a move call sent to role
func movedTo(cluster *fakeCluster, role string) []string {
	var out []string
	for _, move := range cluster.moved {
		if move.Role == role {
			out = append(out, move.Hostnames...)
		}
	}
	slices.Sort(out)
	return out
}

// launchedFor lists the hostnames dispatched by launch calls matching the
// given script/workflow suffix
func launchedFor(calls []string, suffix string) []string {
	out := make([]string, 0)
	for _, call := range calls {
		if !strings.HasPrefix(call, "launch:") || !strings.HasSuffix(call, ":"+suffix) {
			continue
		}
		parts := strings.SplitN(call, ":", 3)
		out = append(out, strings.Split(parts[1], ",")...)
	}
	return out
}

// specRackShapeScript is the node -> rack -> domain process: FAST_IN_RACK judges per
// rack inside a domain, so its quorum is the rack's own member count, and
// every phase shares one role so every edge is history
const specRackShapeScript = `
SPEC = {
    "name": "e2e_touchless_spec_pipeline",
    "bindings": {
        "role_bindings": {"screening": "r-screening", "breakfix": "r-breakfix"},
        "role_intake_policy": {"breakfix": "none"},
        "notification_channel": "#pipeline-alerts",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "st", "workflow_name": "snst"},
        "fast_in_rack": {"script_name": "st", "workflow_name": "fast_in_rack"},
        "mnst": {"script_name": "st", "workflow_name": "mnst"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suites": ["snst"],
            "grouping": {"unit": "node"},
            "launch": {"unit": "node", "mode": "available"},
            "min_nodes": 1,
            "max_test_runs": 1,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "FAST_IN_RACK", "via": "history"},
        },
        {
            "name": "FAST_IN_RACK",
            "role": "screening",
            "suites": ["fast_in_rack"],
            "grouping": {"unit": "rack"},
            "launch": {"unit": "rack", "mode": "available"},
            "min_nodes": 2,
            "max_test_runs": 3,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suites": ["mnst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 4,
            "max_test_runs": 3,
            "on_pass": {"to_role": "screening"},
        },
    ],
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
        if len(reconciled.errors) > 0 or len(outcome.errors) > 0:
            fail("phase %s reported effect failures: %s %s" % (phase, reconciled.errors, outcome.errors))
    flushed = touchless.flush_notifications(tick, conditions)
    if len(flushed.errors) > 0:
        fail("notification sends failed: %s" % flushed.errors)

def tick_one():
    tick()

def tick_two():
    tick()
`

// two racks share a domain: FAST_IN_RACK opens on both racks the tick SNST settles,
// and when it settles a rack member's exhausted failure routes alone to
// breakfix while its rack peer and the other rack's pair graduate toward MNST
func TestEngineScriptRackShapeSmoke(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().withRole("screening", "n1", "n2", "n3", "n4")
	hosts := []string{"n1", "n2", "n3", "n4"}
	for i, host := range hosts {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
		cluster.racks[host] = fmt.Sprintf("rack%d", i/2+1)
		cluster.seedParticipant(host, cluster.racks[host], time.Now())
	}
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))
	passed := nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}
	withPhaseStatus(cluster, "st/snst", hosts, passed)

	runSmokeEntrypointUnder(t, rt, specRackShapeScript, "tick_one", pipeline.TouchlessPipelineSpecScope())
	if !hasCall(cluster.calls, "launch:n1,n2:st/fast_in_rack") || !hasCall(cluster.calls, "launch:n3,n4:st/fast_in_rack") {
		t.Fatalf("calls = %v, want both racks launched on FAST_IN_RACK", cluster.calls)
	}

	withPhaseStatus(cluster, "st/fast_in_rack", []string{"n1", "n3", "n4"}, passed)
	withPhaseStatus(cluster, "st/fast_in_rack", []string{"n2"}, nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 3})

	runSmokeEntrypointUnder(t, rt, specRackShapeScript, "tick_two", pipeline.TouchlessPipelineSpecScope())
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseFailed, "d-n2") != 1 ||
		countRecords(cluster.recorded, pipeline.NodeTransitionRoutedToBreakfix, "d-n2") != 1 {
		t.Fatalf("recorded = %+v, want n2's failure and its routing recorded once each", cluster.recorded)
	}
	if !hasCall(cluster.calls, "move:n2>breakfix") || hasCall(cluster.calls, "move:n1>breakfix") {
		t.Fatalf("calls = %v, want only n2 moved to breakfix", cluster.calls)
	}
	for _, host := range []string{"n1", "n3", "n4"} {
		if countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-"+host) != 2 {
			t.Fatalf("recorded = %+v, want %s's SNST and FAST_IN_RACK passes recorded once each", cluster.recorded, host)
		}
	}
}
