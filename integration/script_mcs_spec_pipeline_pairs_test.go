// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MRST/WLST combined-launch and canceled-run scenarios over the shared
// harness in spec_pipeline_sim.go. Two ready domains are seated together by
// launch.combine, so these scenarios pin which domains pair, who waits for a
// partner, and how a settled or canceled member holds its group. The
// screentest module and its store are real; the platform half runs against
// MCS cluster state.

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

const specPairsEngineScript = "e2e_spec_pipeline_pairs_engine.star"

// specPairsEngineStarlark is the spec-driven engine tick over the four-phase
// NVL72-shaped spec, with MRST and WLST combining domains in twos. Pair
// composition rotates on the pipeline run id, and every tick_expect dispatch mints a fresh
// pipeline run (rows are unique by script workflow run), so successive ticks
// in one scenario walk successive rotation rounds: tick one is round 1, tick
// two round 2, and so on
const specPairsEngineStarlark = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "screening_reservation", "breakfix": "breakfix_reservation", "multirack": "multirack_reservation", "healthy": "healthy_reservation"},
        "role_intake_policy": {"breakfix": "quiesced", "healthy": "none"},
        "notification_channel": "#screentest-spec-harness",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
        "mrst": {"script_name": "group_suite.star", "workflow_name": "multi_rack_screen_test"},
        "wlst": {"script_name": "group_suite.star", "workflow_name": "workload_screen_test_nemo_only"},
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
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suites": ["mnst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": 4,
            "max_test_runs": 3,
            "on_pass": {"to": "MRST", "via": "move"},
        },
        {
            "name": "MRST",
            "role": "multirack",
            "suites": ["mrst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
            "min_nodes": 4,
            "max_test_runs": 3,
            "on_pass": {"to": "WLST", "via": "history"},
        },
        {
            "name": "WLST",
            "role": "multirack",
            "suites": ["wlst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
            "min_nodes": 4,
            "max_test_runs": 1,
            "on_pass": {"to_role": "healthy"},
        },
    ],
}

def run_tick():
    """
    Run one spec-driven engine tick over every phase.

    Returns:
        dict: launched hostnames, withheld phase:group labels, and the tick's
        netted raised condition keys for the harness to assert on.
    """
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    condition_sets = []
    launched = []
    errors = []
    withheld = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        condition_sets.extend([dconds, sconds, rconds, oconds])
        launched.extend(outcome.launched)
        errors.extend(outcome.errors)
        for group in selected.withheld_groups:
            withheld.append(phase + ":" + group)

    # raised keys are netted from the primitives' condition sets (last word
    # per key wins, mirroring the flush) rather than from the flush result:
    # the harness runs no chat sender, so raise sends fail while the
    # condition data itself stays exact
    last_word = {}
    for conds in condition_sets:
        for key in conds.raised:
            last_word[key] = True
        for key in conds.clearing:
            last_word[key] = False
    raised = []
    for key in last_word:
        if last_word[key]:
            raised.append(key)
    touchless.flush_notifications(tick, condition_sets)
    return {"launched": launched, "withheld": withheld, "raised": raised, "errors": errors}

def tick_expect(expected_launched, expected_withheld, expected_raised):
    """
    Run one live tick under a fresh pipeline run and assert its summary.

    Asserted in-script because a script workflow's return value never reaches
    the test; durable effects are asserted Go-side against the store.

    Args:
        expected_launched: list[string], hostnames the tick must have launched a test for.
        expected_withheld: list[string], phase:group labels the readiness gates must have withheld.
        expected_raised: list[string], condition keys the tick must have raised after netting.
    """
    summary = run_tick()
    testing.assert(sorted(expected_launched), sorted(summary["launched"]))
    testing.assert(sorted(expected_withheld), sorted(summary["withheld"]))
    testing.assert(sorted(expected_raised), sorted(summary["raised"]))
    testing.assert([], summary["errors"])

def tick_loose():
    """
    Run one live tick without asserting its summary.

    Used for delta-rule follow-up ticks whose in-flight test completions make
    the summary racy; the exactly-once assertions read the store Go-side.
    """
    run_tick()

register_workflow(tick_expect)
register_workflow(tick_loose)
`

// specPairsGroupSuiteStarlark registers the MRST/WLST validators under the
// group suite script. MRST deliberately FAILS with every group
// member named known-bad: the rotation scenarios need every launched pair to
// come back FAILED under the cap of 3 so successive ticks keep the same
// candidates seated at the pairing table (a group failure without named
// nodes records UNKNOWN instead). WLST passes, so terminal launches resolve
// cleanly
const specPairsGroupSuiteStarlark = `
def multi_rack_screen_test(node_group):
    """
    Validate a group of nodes for the MRST phase; always fails under the cap.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    bad = {}
    for node in node_group.nodes:
        bad[node] = "synthetic failure keeping pair candidates due"
    return {
        "result": False,
        "failure_reason": "synthetic failure keeping pair candidates due",
        "failed_test": "mrst_synthetic",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": bad,
    }

def workload_screen_test_nemo_only(node_group):
    """
    Validate a group of nodes for the WLST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

screentest.validator(register_workflow(multi_rack_screen_test))
screentest.validator(register_workflow(workload_screen_test_nemo_only))
`

// specPairsUnionEngineStarlark is the pair engine with MRST running two
// suites: the union scenario needs partners due different MRST tests
var specPairsUnionEngineStarlark = strings.NewReplacer(
	`"mrst": {"script_name": "group_suite.star", "workflow_name": "multi_rack_screen_test"},`,
	`"mrst": {"script_name": "group_suite.star", "workflow_name": "multi_rack_screen_test"},
        "mrst_stress": {"script_name": "group_suite.star", "workflow_name": "multi_rack_stress_test"},`,
	`"suites": ["mrst"],`,
	`"suites": ["mrst", "mrst_stress"],`,
).Replace(specPairsEngineStarlark)

// specPairsUnionGroupSuiteExtra adds the second MRST validator beside the
// stubs above; it fails under the cap like its sibling so the launched
// evidence never races the scenario's post-tick assertions
const specPairsUnionGroupSuiteExtra = `
def multi_rack_stress_test(node_group):
    """
    Validate a group of nodes for the MRST stress lane; always fails under the cap.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    bad = {}
    for node in node_group.nodes:
        bad[node] = "synthetic failure keeping pair candidates due"
    return {
        "result": False,
        "failure_reason": "synthetic failure keeping pair candidates due",
        "failed_test": "mrst_stress_synthetic",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": bad,
    }

screentest.validator(register_workflow(multi_rack_stress_test))
`

func specPairsUnion(sets ...[]string) []string {
	out := make([]string, 0)
	for _, set := range sets {
		out = append(out, set...)
	}
	slices.Sort(out)
	return out
}

// every scenario binds all four roles, so a move can land in any of them
func newSpecPairsSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix, specSimResHealthy)
}

// the rotation scenarios need MRST to fail every launch, which the core
// group suite never does
func setupSpecPairsEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: specPairsEngineScript, source: specPairsEngineStarlark},
			{name: specSimNodeSuiteScript, source: specSimNodeSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specPairsGroupSuiteStarlark},
		},
	})
}

func specPairsRunTick(t *testing.T, env *TestEnvironment, launched, withheld, raised []string) {
	t.Helper()
	if launched == nil {
		launched = []string{}
	}
	if withheld == nil {
		withheld = []string{}
	}
	if raised == nil {
		raised = []string{}
	}
	run := runSpecSimEntry(env, "tick_expect", map[string]any{
		"expected_launched": launched,
		"expected_withheld": withheld,
		"expected_raised":   raised,
	})
	if run == nil {
		t.Fatal("tick_expect run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_expect: %v", err)
	}
}

func specPairsRunLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

// specPairsNewDispatchSets reads one tick's dispatch node sets (the pairing composition the
// scenarios assert), excluding this file's seeded evidence runs
func specPairsNewDispatchSets(t *testing.T, env *TestEnvironment, test specSimTest, seen map[string]bool) [][]string {
	t.Helper()
	return specSimDispatchSets(specSimNewDispatches(t, env, test, specSeedRunPrefix, seen))
}

// requireSpecPairsDispatchSets asserts one tick's dispatch compositions as an
// unordered set of node sets
func requireSpecPairsDispatchSets(t *testing.T, got, want [][]string) {
	t.Helper()
	render := func(sets [][]string) []string {
		out := make([]string, 0, len(sets))
		for _, set := range sets {
			sorted := slices.Clone(set)
			slices.Sort(sorted)
			out = append(out, strings.Join(sorted, ","))
		}
		slices.Sort(out)
		return out
	}
	if gotRendered, wantRendered := render(got), render(want); !slices.Equal(gotRendered, wantRendered) {
		t.Errorf("dispatch node sets = %v, want %v", gotRendered, wantRendered)
	}
}

// TestMCSSpecPipelinePairsLoneDomainWaitsForPartner pins the lone-domain
// wait: a single MRST-ready domain has no partner to pair with, launches
// nothing, and the wait is visible as PHASE_SKIPPED on its members naming the
// missing partner, recorded once across ticks.
func TestMCSSpecPipelinePairsLoneDomainWaitsForPartner(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
	env := setupSpecPairsEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := time.Now().Add(-time.Hour)
	for _, node := range nodes {
		seedSpecPassedThrough(t, env, []string{node}, "nvl72rack1", passedAt, specSimSNST, specSimMNST)
	}

	// WLST waits silently on the domain's own due MRST work: a partnerless
	// wait asks no human decision
	withheld := []string{"WLST:nvl72rack1"}
	specPairsRunTick(t, env, nil, withheld, nil)
	specPairsRunLooseTick(t, env)

	if sets := specPairsNewDispatchSets(t, env, specSimMRST, map[string]bool{}); len(sets) != 0 {
		t.Errorf("lone domain dispatched MRST: %v, want none", sets)
	}
	for _, node := range nodes {
		expectSpecSimSkippedOnce(t, env, node, "MRST", "partner")
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, "MRST"); got != 0 {
			t.Errorf("lone domain node %s: MRST PHASE_STARTED rows = %d, want 0", node, got)
		}
	}
}

// TestMCSSpecPipelinePairsUnderCapRerunUsesWholeDomainPair pins the
// mixed-result pair rerun (relaunch granularity is the grouping unit):
// under-cap UNKNOWN and FAILED members make both domains due, the pair launches whole in ONE dispatch that includes the
// passed peers, nobody moves reservations, and WLST stays withheld while the
// rerun is in flight.
func TestMCSSpecPipelinePairsUnderCapRerunUsesWholeDomainPair(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes+2)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	all := specPairsUnion(domain1, domain2)
	env := setupSpecPairsEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := time.Now().Add(-time.Hour)
	rerunNodes := domain1[len(domain1)-2:]
	for _, node := range all {
		seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST)
		if node == rerunNodes[0] || node == rerunNodes[1] || node == domain2[0] {
			continue
		}
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{node}, specSimDomainOf(node), screentesthistory.EventTypePassed, passedAt, 1)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{rerunNodes[0]}, "nvl72rack1", screentesthistory.EventTypeUnknown, passedAt, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{rerunNodes[1]}, "nvl72rack1", screentesthistory.EventTypeFailed, passedAt, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{domain2[0]}, "nvl72rack2", screentesthistory.EventTypeFailed, passedAt, 1)

	// a WLST shortfall that is its own members' MRST dispatch this tick is
	// pending work and raises nothing
	withheld := []string{"WLST:nvl72rack1", "WLST:nvl72rack2"}
	specPairsRunTick(t, env, all, withheld, nil)

	// one dispatch, both domains whole: passed peers rejoin the rerun because
	// a multi-node test certifies the set, not the member
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, map[string]bool{}), [][]string{all})
	for _, node := range all {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, "WLST"); got != 0 {
			t.Errorf("node %s advanced to WLST while the MRST rerun was in flight: %d rows", node, got)
		}
	}
}

// TestMCSSpecPipelinePairsRoundRobinByPipelineRun pins the candidate
// round-robin: pair composition rotates on the pipeline run id (circle method,
// one fixed seat and the rest rotate). Tick one runs at round 1 and pairs
// (rack1,rack3)/(rack4,rack2); tick two at round 2 pairs adjacently
// (rack1,rack2)/(rack3,rack4), so successive ticks pair different partners.
//
// Round 0 is unreachable through a live tick, because the engine refuses a
// pipeline run id below 1 and the store mints ids from 1, so the touchless
// package's unit tests pin it; this scenario pins rounds 1 and 2.
func TestMCSSpecPipelinePairsRoundRobinByPipelineRun(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	domain3 := addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)
	domain4 := addSpecSimDomain(t, sim, "nvl72rack4", specSimResMultirack, specSimMinNodes)
	all := specPairsUnion(domain1, domain2, domain3, domain4)
	env := setupSpecPairsEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := time.Now().Add(-time.Hour)
	for _, node := range all {
		seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST)
	}

	withheld := []string{"WLST:nvl72rack1", "WLST:nvl72rack2", "WLST:nvl72rack3", "WLST:nvl72rack4"}
	seen := map[string]bool{}

	// tick 1 = round 1: rotation pairs (rack1,rack3) and (rack4,rack2).
	// Every WLST shortfall is its own members' MRST dispatch this tick:
	// pending work raises nothing
	specPairsRunTick(t, env, all, withheld, nil)
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, seen), [][]string{
		specPairsUnion(domain1, domain3),
		specPairsUnion(domain2, domain4),
	})
	awaitSpecSimVerdicts(t, env, specSimMRST, all, screentesthistory.EventTypeFailed)

	// tick 2 = round 2: everyone is due again (the MRST validator fails under
	// the cap) and the rotation now pairs adjacently — different partners
	// than round 1 for every group; nothing is raised over the rerun
	specPairsRunTick(t, env, all, withheld, nil)
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, seen), [][]string{
		specPairsUnion(domain1, domain2),
		specPairsUnion(domain3, domain4),
	})
}

// TestMCSSpecPipelinePairsOddLeftoverWaitRotates pins that with an odd
// candidate count the empty seat takes the fixed chair, so the unpaired wait
// rotates through every real group. Fixing the first-sorted domain in a seat
// that never waits would skew its test history to about twice its peers'.
// Three ticks walk rounds 1..3; the waiter is rack2, then rack1, then rack3,
// and each wait is recorded once as a waiting-for-partner PHASE_SKIPPED.
func TestMCSSpecPipelinePairsOddLeftoverWaitRotates(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	domain3 := addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)
	all := specPairsUnion(domain1, domain2, domain3)
	env := setupSpecPairsEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := time.Now().Add(-time.Hour)
	for _, node := range all {
		seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST)
	}

	withheld := []string{"WLST:nvl72rack1", "WLST:nvl72rack2", "WLST:nvl72rack3"}
	seen := map[string]bool{}

	// round 1: (rack1,rack3) launch, rack2 waits. Nothing is raised: every
	// rack's WLST shortfall is its own due or dispatched MRST work
	specPairsRunTick(t, env, specPairsUnion(domain1, domain3), withheld,
		nil)
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, seen),
		[][]string{specPairsUnion(domain1, domain3)})
	awaitSpecSimVerdicts(t, env, specSimMRST, specPairsUnion(domain1, domain3), screentesthistory.EventTypeFailed)

	// round 2: (rack2,rack3) launch, rack1 waits. Nothing is raised: the
	// waiter's MRST is an under-cap failure due a rerun, pending work like the
	// launched pairs' own dispatches
	specPairsRunTick(t, env, specPairsUnion(domain2, domain3), withheld, nil)
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, seen),
		[][]string{specPairsUnion(domain2, domain3)})
	awaitSpecSimVerdicts(t, env, specSimMRST, specPairsUnion(domain2, domain3), screentesthistory.EventTypeFailed)

	// round 3: (rack1,rack2) launch, rack3 waits — every group has now
	// waited exactly once
	specPairsRunTick(t, env, specPairsUnion(domain1, domain2), withheld, nil)
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, seen),
		[][]string{specPairsUnion(domain1, domain2)})

	for _, node := range all {
		expectSpecSimSkippedOnce(t, env, node, "MRST", "partner")
	}
}

// TestMCSSpecPipelinePairsPassedDomainNeverBorrowed pins the borrow refusal:
// a lone rerun candidate waits rather than pulling a
// domain whose MRST work is finished into a pair. The passed domains advance
// to WLST untouched; the candidate's due member records the partner wait,
// and its passed peers keep their pass as their last word.
func TestMCSSpecPipelinePairsPassedDomainNeverBorrowed(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	passed1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
	passed2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	candidate := addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)
	all := specPairsUnion(passed1, passed2, candidate)
	env := setupSpecPairsEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := time.Now().Add(-time.Hour)
	target := candidate[0]
	for _, node := range all {
		seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST)
		if node == target {
			continue
		}
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{node}, specSimDomainOf(node), screentesthistory.EventTypePassed, passedAt, 1)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{target}, "nvl72rack3", screentesthistory.EventTypeFailed, passedAt, 1)

	// the passed domains launch WLST this tick (their MRST is settled); the
	// candidate's WLST stays withheld behind its unsettled MRST, silently: an
	// under-cap failure due a rerun is pending work, and the pipeline's own
	// retries raise nothing
	launched := specPairsUnion(passed1, passed2)
	withheld := []string{"WLST:nvl72rack3"}
	specPairsRunTick(t, env, launched, withheld, nil)

	if sets := specPairsNewDispatchSets(t, env, specSimMRST, map[string]bool{}); len(sets) != 0 {
		t.Errorf("MRST dispatched despite only one candidate domain: %v, want none", sets)
	}
	expectSpecSimSkippedOnce(t, env, target, "MRST", "partner")
	for _, node := range candidate[1:] {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseSkipped, "MRST"); got != 0 {
			t.Errorf("passed candidate peer %s: PHASE_SKIPPED rows at MRST = %d, want 0", node, got)
		}
	}
	for _, node := range specPairsUnion(passed1, passed2) {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, "MRST"); got != 0 {
			t.Errorf("passed-domain node %s was borrowed into an MRST launch: %d PHASE_STARTED rows", node, got)
		}
	}
}

// TestMCSSpecPipelinePairsExhaustedPeerBlocksPair pins the exhausted-peer
// pair block: MRST evidence at the cap with no verdict settles
// the member, which parks its domain even though the remaining cohort meets
// quorum, and nothing launches — the ready partner waits partnerless. UNKNOWN is also the
// readback shape of a hard-canceled run, so the hard-cancel variant travels
// this blocking path rather than the canceled park.
//
// The settled member records PHASE_FAILED naming the no-verdict settlement
// (deliberate spelling: exhausted evidence without a verdict is not the
// pipeline choosing to skip), exactly once across ticks. The
// escalation surfaces once: MRST raises because the exhaustion is unrouted
// (the spec chose to hold on it, so the group stops here whole), and the
// successor gate it blocks stays silent while that review stands.
func TestMCSSpecPipelinePairsExhaustedPeerBlocksPair(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name        string
		event       screentesthistory.EventType
		domain1Size int
	}{
		// domain1 is one above the minimum in both rows, so losing the
		// exhausted member still leaves it at quorum: isolates the
		// hold-on-exhaustion fact from a quorum shortfall.
		// Rule pinned: a parked member holds its group at any count
		{name: "prior UNKNOWN at cap (hard-cancel readback)", event: screentesthistory.EventTypeUnknown, domain1Size: specSimMinNodes + 1},
		{name: "prior SKIPPED at cap", event: screentesthistory.EventTypeSkipped, domain1Size: specSimMinNodes + 1},
	}

	for _, testCase := range testCases {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			sim := newSpecPairsSim(t)
			domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, testCase.domain1Size)
			domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
			all := specPairsUnion(domain1, domain2)
			env := setupSpecPairsEnv(t, sim)
			SeedRegistryNodes(t, env, all...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			passedAt := time.Now().Add(-time.Hour)
			target := domain1[0]
			for _, node := range all {
				seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST)
			}
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{target}, "nvl72rack1", testCase.event, passedAt.Add(-time.Duration(3-1)*time.Minute), 3)

			// an exhausted member blocks its whole pair even when the
			// remainder meets quorum, since a parked member holds its group
			// at any count
			//
			// the exhausted member leaves MRST's launch cohort, so the gate
			// withholds the blocked domain there visibly; a peer parked for
			// review raises only group_needs_review for its group, never
			// insufficient_nodes. Both WLST gates withhold silently: the
			// blocked domain's on MRST's review, the partner domain's on its
			// own members' MRST work, which is the pipeline's
			withheld := []string{"MRST:nvl72rack1", "WLST:nvl72rack1", "WLST:nvl72rack2"}
			raised := []string{
				"group_needs_review/MRST/nvl72rack1",
			}
			specPairsRunTick(t, env, nil, withheld, raised)
			specPairsRunLooseTick(t, env)

			if sets := specPairsNewDispatchSets(t, env, specSimMRST, map[string]bool{}); len(sets) != 0 {
				t.Errorf("MRST dispatched despite an exhausted pair member: %v, want none", sets)
			}
			failed := specSimTransitionReasons(t, env, target, pipeline.NodeTransitionPhaseFailed, "MRST")
			if len(failed) != 1 {
				t.Errorf("target %s: PHASE_FAILED rows at MRST = %d (%q), want exactly 1", target, len(failed), failed)
			} else if !strings.Contains(failed[0], "exhausted MRST attempts without a verdict") {
				t.Errorf("target %s: PHASE_FAILED reason %q, want the no-verdict settlement spelled out", target, failed[0])
			}
			for _, node := range all {
				if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, "MRST"); got != 0 {
					t.Errorf("node %s launched MRST beside an exhausted pair member: %d rows", node, got)
				}
			}
			// the ready partner's wait is visible: due but partnerless
			for _, node := range domain2 {
				expectSpecSimSkippedOnce(t, env, node, "MRST", "partner")
			}
		})
	}
}

// TestMCSSpecPipelinePairsRerunPolicyAsymmetry pins the rerun-policy
// asymmetry between phases, which the spec carries as data: MRST's cap of 3 makes one
// prior UNKNOWN/FAILED/SKIPPED run a due rerun over the whole domain pair,
// while WLST's cap of 1 settles the same shapes at one attempt — never a
// rerun — and the rest of the domain is judged around the settled member.
func TestMCSSpecPipelinePairsRerunPolicyAsymmetry(t *testing.T) {
	t.Parallel()

	events := []screentesthistory.EventType{
		screentesthistory.EventTypeUnknown,
		screentesthistory.EventTypeFailed,
		screentesthistory.EventTypeSkipped,
	}

	for _, event := range events {
		event := event
		t.Run(fmt.Sprintf("MRST prior %s under cap reruns the whole pair", event), func(t *testing.T) {
			t.Parallel()
			sim := newSpecPairsSim(t)
			domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
			domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
			all := specPairsUnion(domain1, domain2)
			env := setupSpecPairsEnv(t, sim)
			SeedRegistryNodes(t, env, all...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			passedAt := time.Now().Add(-time.Hour)
			targets := map[string]bool{domain1[0]: true, domain2[0]: true}
			for _, node := range all {
				seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST)
				if targets[node] {
					seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{node}, specSimDomainOf(node), event, passedAt, 1)
					continue
				}
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{node}, specSimDomainOf(node), screentesthistory.EventTypePassed, passedAt, 1)
			}

			// both WLST shortfalls are their own members' MRST rerun this
			// tick: pending work, so nothing is raised
			withheld := []string{"WLST:nvl72rack1", "WLST:nvl72rack2"}
			specPairsRunTick(t, env, all, withheld, nil)

			// one dispatch, both domains whole, passed peers included
			requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, map[string]bool{}), [][]string{all})
		})
	}

	for _, event := range events {
		event := event
		t.Run(fmt.Sprintf("WLST prior %s never reruns at cap 1", event), func(t *testing.T) {
			t.Parallel()
			sim := newSpecPairsSim(t)
			domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
			domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
			all := specPairsUnion(domain1, domain2)
			env := setupSpecPairsEnv(t, sim)
			SeedRegistryNodes(t, env, all...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			passedAt := time.Now().Add(-time.Hour)
			target := domain1[0]
			for _, node := range all {
				seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST, specSimMRST)
			}
			// domain1's other members already passed WLST, so the domain's
			// only open question is the target's settled evidence
			for _, node := range domain1[1:] {
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimWLST, []string{node}, "nvl72rack1", screentesthistory.EventTypePassed, passedAt, 1)
			}
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimWLST, []string{target}, "nvl72rack1", event, passedAt, 1)

			// WLST pairs by domain (launch.combine 2, all_or_nothing): the parked target holds domain1,
			// so it offers no partner. domain2 is due with no ready partner,
			// a lone waiter — nothing launches in either domain. WLST is terminal, so domain2's lone
			// wait has no downstream entry to report in withheld; its
			// per-node PHASE_SKIPPED record is the trace. The unrouted
			// settlement raises WLST's review for the parked target and
			// holds its passed peers with it
			specPairsRunTick(t, env, nil, []string{"WLST:nvl72rack1"}, []string{"group_needs_review/WLST/nvl72rack1"})
			for _, node := range domain2 {
				expectSpecSimSkippedOnce(t, env, node, "WLST", "partner")
			}

			// only the target discriminates here: domain1[1:] are seeded WLST
			// PASSED above and have nothing due, so a PHASE_STARTED==0 check on
			// them would pass whether or not the park worked
			if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseStarted, "WLST"); got != 0 {
				t.Errorf("target %s relaunched WLST despite the settled cap-1 evidence: %d rows", target, got)
			}
			// the target settles where it stands; its story names the
			// settlement rather than promising a retry
			sim.requireOnlyReservation(t, target, specSimResMultirack)
			wantTransition := pipeline.NodeTransitionPhaseFailed
			if got := specSimTransitionCount(t, env, target, wantTransition, "WLST"); got != 1 {
				t.Errorf("target %s: %s rows at WLST = %d, want exactly 1", target, wantTransition, got)
			}
			// the settled member's passed peers defer with the park: nobody
			// leaves the terminal phase while the review stands
			for _, node := range domain1[1:] {
				sim.requireOnlyReservation(t, node, specSimResMultirack)
				// the store forces MOVED_TO_HEALTHY to phase NONE
				// (pipeline/store.go), so counting it at "WLST" could never be
				// non-zero regardless of what the engine did
				if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone); got != 0 {
					t.Errorf("peer %s completed the pipeline past the parked member: %d rows, want 0", node, got)
				}
			}
		})
	}

	// with the peers' WLST still owed, the unrun peers are held beside the
	// settled member. domain1 is min+1, so its remainder is at
	// quorum without the target — only the park can hold it (parked holds
	// its group even above quorum); domain2 is WLST-ready and partnerless
	for _, event := range events {
		event := event
		t.Run(fmt.Sprintf("WLST prior %s at cap 1 holds its unrun peers at quorum", event), func(t *testing.T) {
			t.Parallel()
			sim := newSpecPairsSim(t)
			domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes+1)
			domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
			all := specPairsUnion(domain1, domain2)
			env := setupSpecPairsEnv(t, sim)
			SeedRegistryNodes(t, env, all...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			passedAt := time.Now().Add(-time.Hour)
			target := domain1[0]
			for _, node := range all {
				seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST, specSimMRST)
			}
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimWLST, []string{target}, "nvl72rack1", event, passedAt, 1)

			specPairsRunLooseTick(t, env)

			if sets := specPairsNewDispatchSets(t, env, specSimWLST, map[string]bool{}); len(sets) != 0 {
				t.Errorf("WLST dispatched beside the parked member: %v, want none", sets)
			}
			for _, node := range domain1[1:] {
				expectSpecSimSkippedOnce(t, env, node, "WLST", target)
			}
		})
	}
}

// TestMCSSpecPipelinePairsCanceledFamily pins that a required test's cancel
// is an intervention the engine will not act around: the node parks
// immediately for operator review, the park is recorded exactly once, and nothing about the node is excluded
// or moved. Group effects follow from where the evidence sits: a canceled
// prerequisite withholds the successor for the whole domain while unrelated
// domains pair and advance.
func TestMCSSpecPipelinePairsCanceledFamily(t *testing.T) {
	t.Parallel()

	t.Run("SNST canceled parks the node and blocks MNST", func(t *testing.T) {
		t.Parallel()
		sim := newSpecPairsSim(t)
		nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
		target := nodes[0]
		env := setupSpecPairsEnv(t, sim)
		SeedRegistryNodes(t, env, nodes...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		passedAt := time.Now().Add(-time.Hour)
		for _, node := range nodes[1:] {
			seedSpecPassedThrough(t, env, []string{node}, "nvl72rack1", passedAt, specSimSNST)
		}
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{target}, "nvl72rack1", screentesthistory.EventTypeCanceled, passedAt, 1)

		// SNST judges each node alone, so the park holds the target's own group
		withheld := []string{"SNST:" + target, "MNST:nvl72rack1", "MRST:nvl72rack1"}
		// the cancel park raises at its own phase and group only; MNST,
		// blocked by it, stays silent while that review stands. MRST stays
		// silent too: its waiting members' owed MNST work is the pipeline's
		// own
		raised := []string{
			"group_needs_review/SNST/nvl72rack1",
		}
		specPairsRunTick(t, env, nil, withheld, raised)
		specPairsRunLooseTick(t, env)

		// the park record fires once and promises no retry
		parked := specSimTransitionReasons(t, env, target, pipeline.NodeTransitionPhaseCanceled, "SNST")
		if len(parked) != 1 {
			t.Errorf("target %s: PHASE_CANCELED rows at SNST = %d (%q), want exactly 1", target, len(parked), parked)
		} else if !strings.Contains(parked[0], "canceled") || !strings.Contains(parked[0], "review") {
			t.Errorf("target %s: park reason %q, want it to name the cancel and the review", target, parked[0])
		}
		// parked in place: no exclusion, no move
		sim.requireOnlyReservation(t, target, specSimResScreening)
		// at SNST and at MNST, where the blocked phase would write it
		for _, phase := range []pipeline.PhaseType{pipeline.PhaseSNST, pipeline.PhaseMNST} {
			if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionExcluded, phase); got != 0 {
				t.Errorf("target %s: EXCLUDED rows at %s = %d, want 0 (a cancel parks, never excludes)", target, phase, got)
			}
		}
		for _, node := range nodes {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, "MNST"); got != 0 {
				t.Errorf("node %s launched MNST beside a canceled SNST peer: %d rows", node, got)
			}
		}
		// the waiting siblings' hold names the canceled peer, once
		for _, node := range nodes[1:] {
			expectSpecSimSkippedOnce(t, env, node, "MNST", target, "canceled")
		}
	})

	t.Run("MNST canceled in the multirack reservation blocks its domain while the other pair advances", func(t *testing.T) {
		t.Parallel()
		sim := newSpecPairsSim(t)
		domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes+1)
		domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
		domain3 := addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)
		all := specPairsUnion(domain1, domain2, domain3)
		target := domain1[0]
		env := setupSpecPairsEnv(t, sim)
		SeedRegistryNodes(t, env, all...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		passedAt := time.Now().Add(-time.Hour)
		for _, node := range all {
			seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST)
			if node == target {
				continue
			}
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, specSimDomainOf(node), screentesthistory.EventTypePassed, passedAt, 1)
		}
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{target}, "nvl72rack1", screentesthistory.EventTypeCanceled, passedAt, 1)

		launched := specPairsUnion(domain2, domain3)
		withheld := []string{"MNST:nvl72rack1", "MRST:nvl72rack1", "WLST:nvl72rack1", "WLST:nvl72rack2", "WLST:nvl72rack3"}
		// the canceled park away from MNST's role is named by its group's
		// review alone, never a second stray-label raise. MNST's shortfall is
		// its settled-past siblings plus the parked member, so the group parks
		// under group_needs_review instead of raising insufficient_nodes. MRST,
		// blocked by the park, stays silent while MNST's review stands, and
		// every WLST gate stays silent — the members' owed work is the
		// pipeline's own
		raised := []string{"group_needs_review/MNST/nvl72rack1"}
		specPairsRunTick(t, env, launched, withheld, raised)

		// the unblocked domains pair and launch whole; read before the loose
		// tick, whose rerun of the settled pair is not this scenario's subject
		requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, map[string]bool{}),
			[][]string{specPairsUnion(domain2, domain3)})
		awaitSpecSimVerdicts(t, env, specSimMRST, specPairsUnion(domain2, domain3), screentesthistory.EventTypeFailed)
		specPairsRunLooseTick(t, env)
		// the canceled node is parked where it sits, observed once by MNST's
		// reconciliation (it sits outside MNST's role), never excluded -- the
		// same terminal PHASE_CANCELED record every cancel site writes, not
		// the PHASE_SKIPPED a hold uses
		parked := specSimTransitionReasons(t, env, target, pipeline.NodeTransitionPhaseCanceled, "MNST")
		if len(parked) != 1 {
			t.Errorf("target %s: PHASE_CANCELED rows at MNST = %d (%q), want exactly 1", target, len(parked), parked)
		} else if !strings.Contains(parked[0], "parked after a canceled run") || !strings.Contains(parked[0], "review") {
			t.Errorf("target %s: park reason %q, want it to name the cancel and the review", target, parked[0])
		}
		sim.requireOnlyReservation(t, target, specSimResMultirack)
		if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionExcluded, "MNST"); got != 0 {
			t.Errorf("target %s: EXCLUDED rows at MNST = %d, want 0 (a cancel parks, never excludes)", target, got)
		}
		for _, node := range domain1 {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, "MRST"); got != 0 {
				t.Errorf("held domain node %s launched MRST beside a canceled MNST peer: %d rows", node, got)
			}
		}
		// the held domain's waiting members name the canceled peer, once
		for _, node := range domain1[1:] {
			expectSpecSimSkippedOnce(t, env, node, "MRST", target, "canceled")
		}
	})

	t.Run("MNST canceled in the screening reservation holds its domain at quorum", func(t *testing.T) {
		t.Parallel()
		// at min+1 the parked member holds its group even though the
		// remainder meets quorum, so no passed peer graduates past it. The
		// park keeps its phase (next_step MNST) and is never an exclusion
		sim := newSpecPairsSim(t)
		domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
		target := domain1[0]
		peers := domain1[1:]
		env := setupSpecPairsEnv(t, sim)
		SeedRegistryNodes(t, env, domain1...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		passedAt := time.Now().Add(-time.Hour)
		for _, node := range domain1 {
			seedSpecPassedThrough(t, env, []string{node}, "nvl72rack1", passedAt, specSimSNST)
		}
		for _, node := range peers {
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, "nvl72rack1", screentesthistory.EventTypePassed, passedAt, 1)
		}
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{target}, "nvl72rack1", screentesthistory.EventTypeCanceled, passedAt, 1)

		specPairsRunLooseTick(t, env)
		specPairsRunLooseTick(t, env)

		if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseCanceled, pipeline.PhaseMNST); got != 1 {
			t.Errorf("target %s: PHASE_CANCELED rows at MNST = %d, want exactly 1", target, got)
		}
		if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionExcluded, pipeline.PhaseMNST); got != 0 {
			t.Errorf("target %s: EXCLUDED rows at MNST = %d, want 0 (a cancel parks, never excludes)", target, got)
		}
		for _, node := range domain1 {
			sim.requireOnlyReservation(t, node, specSimResScreening)
		}
		for _, node := range peers {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
				t.Errorf("peer %s graduated past the parked member: %d MOVED_TO_NEXT_PHASE_RESERVATION rows, want 0", node, got)
			}
		}
		// a canceled park keeps its phase as next_step, like an exhausted
		// park with no route
		if state := specSimNodeState(t, env, target); state.CurrentPhase != pipeline.PhaseMNST || state.NextStep != pipeline.PhaseMNST {
			t.Errorf("target %s: node_state = {phase=%s status=%s next=%s}, want phase and next_step MNST",
				target, state.CurrentPhase, state.CurrentPhaseStatus, state.NextStep)
		}
	})

	t.Run("WLST canceled holds its domain even at quorum while another pair advances", func(t *testing.T) {
		t.Parallel()
		// a canceled WLST member holds its whole domain even when the
		// remainder meets quorum, since a parked member holds its group at
		// any count; a second pair
		// (domain2+domain3) advances instead. domain3 gives domain1's
		// remainder a real partner, so a launch of it anywhere would show
		// the hold failing
		sim := newSpecPairsSim(t)
		domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes+1)
		domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
		domain3 := addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)
		all := specPairsUnion(domain1, domain2, domain3)
		target := domain1[0]
		env := setupSpecPairsEnv(t, sim)
		SeedRegistryNodes(t, env, all...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		passedAt := time.Now().Add(-time.Hour)
		for _, node := range all {
			seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST, specSimMRST)
		}
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimWLST, []string{target}, "nvl72rack1", screentesthistory.EventTypeCanceled, passedAt, 1)

		specPairsRunTick(t, env, specPairsUnion(domain2, domain3), []string{"WLST:nvl72rack1"}, []string{"group_needs_review/WLST/nvl72rack1"})
		specPairsRunLooseTick(t, env)

		parked := specSimTransitionReasons(t, env, target, pipeline.NodeTransitionPhaseCanceled, "WLST")
		if len(parked) != 1 {
			t.Errorf("target %s: PHASE_CANCELED rows at WLST = %d (%q), want exactly 1", target, len(parked), parked)
		}
		sim.requireOnlyReservation(t, target, specSimResMultirack)
		for _, node := range domain1 {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, "WLST"); got != 0 {
				t.Errorf("held domain node %s launched WLST beside a canceled peer: %d rows", node, got)
			}
		}
	})
}

// TestMCSSpecPipelinePairsExhaustedFailureStaysFailedUnderRerunPressure pins
// that an MRST failure at the cap stays FAILED while everything around it
// presses for reruns: the peers' due first launches never pull the exhausted
// member back in, and re-observation never re-mints its record. No exclusion
// is recorded for hitting the cap (the engine has no failure-cap exclusion
// class at all): the settled row and MRST's review, raised because the
// unrouted exhaustion holds the group whole, are the whole story; the
// successor gate it blocks stays silent.
func TestMCSSpecPipelinePairsExhaustedFailureStaysFailedUnderRerunPressure(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	all := specPairsUnion(domain1, domain2)
	target := domain1[0]
	env := setupSpecPairsEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := time.Now().Add(-time.Hour)
	for _, node := range all {
		seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{target}, "nvl72rack1", screentesthistory.EventTypeFailed, passedAt.Add(-time.Duration(3-1)*time.Minute), 3)

	// the exhausted member leaves MRST's launch cohort, so the gate withholds
	// the blocked domain there visibly; a peer parked for review raises only
	// group_needs_review for its group, never insufficient_nodes. Both WLST
	// gates withhold silently: the blocked domain's on MRST's review, the
	// partner domain's because its members' MRST work is the pipeline's own
	withheld := []string{"MRST:nvl72rack1", "WLST:nvl72rack1", "WLST:nvl72rack2"}
	raised := []string{
		"group_needs_review/MRST/nvl72rack1",
	}
	specPairsRunTick(t, env, nil, withheld, raised)
	specPairsRunLooseTick(t, env)

	failed := specSimTransitionReasons(t, env, target, pipeline.NodeTransitionPhaseFailed, "MRST")
	if len(failed) != 1 {
		t.Errorf("target %s: PHASE_FAILED rows at MRST = %d (%q), want exactly 1", target, len(failed), failed)
	} else if !strings.Contains(failed[0], "failed MRST") {
		t.Errorf("target %s: PHASE_FAILED reason %q, want the phase failure named", target, failed[0])
	}
	if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseStarted, "MRST"); got != 0 {
		t.Errorf("exhausted target relaunched MRST: %d PHASE_STARTED rows, want 0", got)
	}
	if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionExcluded, "MRST"); got != 0 {
		t.Errorf("target %s: EXCLUDED rows at MRST = %d, want 0 (no failure-cap exclusion class)", target, got)
	}
	if sets := specPairsNewDispatchSets(t, env, specSimMRST, map[string]bool{}); len(sets) != 0 {
		t.Errorf("MRST dispatched under rerun pressure beside the exhausted member: %v, want none", sets)
	}
	// the ready partner's rerun pressure resolves into a visible wait
	for _, node := range domain2 {
		expectSpecSimSkippedOnce(t, env, node, "MRST", "partner")
	}
	sim.requireOnlyReservation(t, target, specSimResMultirack)
	// the settled failure keeps its phase — MRST/FAILED with next_step MRST —
	// and its record carries no exclusion code
	state := specSimNodeState(t, env, target)
	if state.CurrentPhase != pipeline.PhaseMRST || state.CurrentPhaseStatus != pipeline.PhaseStatusFailed || state.NextStep != pipeline.PhaseMRST {
		t.Errorf("target %s: node_state = {phase=%s status=%s next=%s}, want MRST/FAILED/MRST", target, state.CurrentPhase, state.CurrentPhaseStatus, state.NextStep)
	}
	if records := specSimTransitionRecords(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMRST); len(records) == 1 && records[0].ReasonCode != pipeline.ReasonCodeNone {
		t.Errorf("target %s: PHASE_FAILED reason_code = %s, want NONE", target, records[0].ReasonCode)
	}
}

// TestMCSSpecPipelinePairsWlstWaitsWhilePeerRunsMrst covers three domains
// that passed through MRST, and one of nvl72rack1's members is back in
// MRST, RUNNING on an ALLOCATED node. That run is our work in flight, so
// the member is coming and its group waits at WLST while the other two
// domains pair and launch WLST together
func TestMCSSpecPipelinePairsWlstWaitsWhilePeerRunsMrst(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes+1)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	domain3 := addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)
	all := specPairsUnion(domain1, domain2, domain3)
	running := domain1[0]
	env := setupSpecPairsEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := time.Now().Add(-time.Hour)
	for _, node := range all {
		seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST, specSimMRST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{running}, "nvl72rack1", screentesthistory.EventTypeRunning, passedAt.Add(time.Minute), 1)
	sim.setSlurmState(t, running, "ALLOCATED")

	// MRST also withholds nvl72rack1: its member is mid-run there
	pair := specPairsUnion(domain2, domain3)
	specPairsRunTick(t, env, pair, []string{"MRST:nvl72rack1", "WLST:nvl72rack1"}, nil)

	// the dispatch row lands asynchronously with the tick, so wait for the
	// launched pair's run to settle before reading it
	awaitSpecSimVerdicts(t, env, specSimWLST, pair, screentesthistory.EventTypePassed)
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimWLST, map[string]bool{}), [][]string{pair})
	for _, node := range domain1 {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseWLST); got != 0 {
			t.Errorf("node %s launched WLST while its peer runs MRST: %d PHASE_STARTED rows", node, got)
		}
	}
	for _, node := range domain1[1:] {
		expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseWLST, running)
	}
}

// TestMCSSpecPipelinePairsExhaustedMrstPeerBlocksWlst pins that an exhausted
// MRST peer blocks WLST: unlike a fixture that seeds MRST unrun everywhere and so cannot distinguish
// "WLST is withheld because the exhausted peer parks the group" from "WLST
// is withheld because MRST itself never ran", here domain1's other members
// and all of domain2 already carry a passed MRST. domain1 is sized one above
// the minimum, so losing the exhausted member still leaves it at quorum —
// isolating the hold-on-exhaustion fact from a quorum shortfall. domain2 is
// a real WLST partner: a launch there is no longer explainable by "MRST
// never ran".
func TestMCSSpecPipelinePairsExhaustedMrstPeerBlocksWlst(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes+1)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	all := specPairsUnion(domain1, domain2)
	target := domain1[0]
	env := setupSpecPairsEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := time.Now().Add(-time.Hour)
	for _, node := range domain1[1:] {
		seedSpecPassedThrough(t, env, []string{node}, "nvl72rack1", passedAt, specSimSNST, specSimMNST, specSimMRST)
	}
	for _, node := range domain2 {
		seedSpecPassedThrough(t, env, []string{node}, "nvl72rack2", passedAt, specSimSNST, specSimMNST, specSimMRST)
	}
	seedSpecPassedThrough(t, env, []string{target}, "nvl72rack1", passedAt, specSimSNST, specSimMNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{target}, "nvl72rack1", screentesthistory.EventTypeFailed, passedAt.Add(-time.Duration(3-1)*time.Minute), 3)

	// domain1 is above quorum without the exhausted target (min+1 size), so
	// the hold comes from the park, not quorum arithmetic: a parked member
	// holds its group at any count, at MRST and at WLST behind its review.
	// domain2, WLST-ready, is a partnerless waiter at the terminal phase,
	// which has no downstream entry to withhold; its PHASE_SKIPPED record
	// is the trace
	withheld := []string{"MRST:nvl72rack1", "WLST:nvl72rack1"}
	raised := []string{
		"group_needs_review/MRST/nvl72rack1",
	}
	specPairsRunTick(t, env, nil, withheld, raised)
	specPairsRunLooseTick(t, env)

	for _, node := range domain1[1:] {
		expectSpecSimSkippedOnce(t, env, node, "WLST", target, "exhausted MRST")
	}
	for _, node := range domain2 {
		expectSpecSimSkippedOnce(t, env, node, "WLST", "partner")
	}
}

// TestMCSSpecPipelinePairsSuiteUnionLaunchesBothTests pins that pairing is
// per phase: two domains due different MRST suites seat one pair and the pair
// runs the due union, so both tests dispatch, each over the combined cohort.
// Pairing per suite would instead leave each domain a partnerless waiter at
// its own test.
func TestMCSSpecPipelinePairsSuiteUnionLaunchesBothTests(t *testing.T) {
	t.Parallel()

	sim := newSpecPairsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	all := specPairsUnion(domain1, domain2)
	env := setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: specPairsEngineScript, source: specPairsUnionEngineStarlark},
			{name: specSimNodeSuiteScript, source: specSimNodeSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specPairsGroupSuiteStarlark + specPairsUnionGroupSuiteExtra},
		},
	})
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	stress := specSimTest{script: specSimGroupSuiteScript, workflow: "multi_rack_stress_test"}
	passedAt := time.Now().Add(-time.Hour)
	for _, node := range all {
		seedSpecPassedThrough(t, env, []string{node}, specSimDomainOf(node), passedAt, specSimSNST, specSimMNST)
	}
	// partners due different suites: rack1 owes the screen test only,
	// rack2 owes the stress test only — both under the cap
	for _, node := range domain1 {
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{node}, "nvl72rack1", screentesthistory.EventTypeFailed, passedAt, 1)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, stress, []string{node}, "nvl72rack1", screentesthistory.EventTypePassed, passedAt, 1)
	}
	for _, node := range domain2 {
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{node}, "nvl72rack2", screentesthistory.EventTypePassed, passedAt, 1)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, stress, []string{node}, "nvl72rack2", screentesthistory.EventTypeFailed, passedAt, 1)
	}

	// one pair, both tests: every node launches once per dispatched test.
	// The WLST shortfalls are that very dispatch — pending work, silent
	withheld := []string{"WLST:nvl72rack1", "WLST:nvl72rack2"}
	specPairsRunTick(t, env, specPairsUnion(all, all), withheld, nil)
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, specSimMRST, map[string]bool{}), [][]string{all})
	requireSpecPairsDispatchSets(t, specPairsNewDispatchSets(t, env, stress, map[string]bool{}), [][]string{all})
}
