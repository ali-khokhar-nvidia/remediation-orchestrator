// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// SNST as a domain-grouped entry phase with an explicit quorum of one, the
// uniform-wave shape single-node screening is moving to. Domain grouping makes
// the whole domain one launch wave; min_nodes 1 says quorum guards nothing but
// exclusion thinning, because togetherness is meant to come from member holds,
// not from the launch bar. The scenarios pin the wave grammar that shape
// produces: one run per domain wave, entry-phase launches that wait on members
// under repair, retry composition, and the mid-run wait. Behavior the intended
// design did not anticipate is pinned as found.

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
)

const specSnstDomainEngineScript = "e2e_spec_pipeline_snstdomain_engine.star"

// specSnstDomainEngineTemplate is the spec-driven engine tick with the SPEC
// dict as the insert point. stagger_seconds is deliberately omitted (default
// 1): no wave scenario measures pacing
const specSnstDomainEngineTemplate = `
SPEC = %s

def run_tick():
    """
    Run one spec-driven engine tick over every phase.

    Returns:
        dict: launched hostnames and the tick's netted raised condition keys
        for the harness to assert on.
    """
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    condition_sets = []
    launched = []
    errors = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        condition_sets.extend([dconds, sconds, rconds, oconds])
        launched.extend(outcome.launched)
        errors.extend(outcome.errors)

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
    return {"launched": launched, "raised": raised, "errors": errors}

def tick_expect(expected_launched, expected_raised):
    """
    Run one live tick under a fresh pipeline run and assert its summary.

    Asserted in-script because a script workflow's return value never reaches
    the test; durable effects are asserted Go-side against the store.

    Args:
        expected_launched: list[string], hostnames the tick must have launched a test for.
        expected_raised: list[string], the exact condition keys the tick must have raised.
    """
    summary = run_tick()
    testing.assert(sorted(expected_launched), sorted(summary["launched"]))
    testing.assert(sorted(expected_raised), sorted(summary["raised"]))
    testing.assert([], summary["errors"])

register_workflow(tick_expect)

`

// specSnstDomainSpec chains SNST domain-grouped with the explicit quorum of
// one and a retry budget (the wave scenarios need failures under the cap),
// routing exhausted failures to the breakfix role; MNST keeps a domain quorum
// of four and finishes in place, so no other failure destination is needed. Domain grouping refuses an implied minimum — min_nodes 1
// is the authored declaration, not a default
const specSnstDomainSpec = `{
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "screening_reservation", "breakfix": "breakfix_reservation"},
        "role_intake_policy": {"breakfix": "quiesced"},
        "notification_channel": "#screentest-spec-harness",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suites": ["snst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 1,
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
}`

// newSpecSnstDomainSim declares the screening role's reservation and the
// breakfix reservation the SNST failure route names
func newSpecSnstDomainSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResBreakfix)
}

func setupSpecSnstDomainEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix"),
		scripts: []specSimScript{
			{name: specSnstDomainEngineScript, source: fmt.Sprintf(specSnstDomainEngineTemplate, specSnstDomainSpec)},
			{name: specSimNodeSuiteScript, source: specSimNodeSuiteStarlark},
		},
	})
}

// runSpecSnstDomainTick runs one engine tick as a registered workflow
// (minting a pipeline run requires the recorded script workflow run row only
// real workflow dispatch creates) and asserts its launches and raised keys
// exactly
func runSpecSnstDomainTick(t *testing.T, env *TestEnvironment, launched, raised []string) {
	t.Helper()
	if launched == nil {
		launched = []string{}
	}
	if raised == nil {
		raised = []string{}
	}
	run := runSpecSimEntry(env, "tick_expect", map[string]any{
		"expected_launched": launched,
		"expected_raised":   raised,
	})
	if run == nil {
		t.Fatal("tick_expect run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_expect: %v", err)
	}
}

// settleSpecSnstDomainRun appends a newer event per seeded orchestration —
// the durable shape of an in-flight run finishing: the compact status read
// (latest event per orchestration, orchestrations counted as runs) flips to
// the settled event without minting an extra attempt
func settleSpecSnstDomainRun(t *testing.T, env *TestEnvironment, test specSimTest, seeded specSeededRun,
	hostnames []string, domain string, event screentesthistory.EventType, at time.Time,
) {
	t.Helper()
	ctx := specSimTenantContext(t)
	entrypoint := testnames.NormalizeTestWorkflowName(test.workflow)
	phaseNumber := 1
	for _, orchestrationID := range seeded.orchestrationIDs {
		for _, hostname := range hostnames {
			host := hostname
			nodeID := hostname
			group := domain
			if err := screentesthistory.Insert(ctx, env.Pool, &screentesthistory.ScreenTestHistory{
				OccurredAt:       at,
				OrchestrationID:  orchestrationID,
				PhaseNumber:      &phaseNumber,
				GroupID:          &group,
				Hostname:         &host,
				DatacenterNodeID: &nodeID,
				TestKind:         entrypoint,
				EventType:        event,
				WorkflowID:       seeded.runID,
				RunID:            seeded.runID,
			}); err != nil {
				t.Fatalf("seed settle row for %s: %v", hostname, err)
			}
		}
	}
}

// specSnstDomainNewDispatchSets reads one tick's dispatch node sets (the wave
// composition the scenarios assert), excluding this file's seeded evidence runs
func specSnstDomainNewDispatchSets(t *testing.T, env *TestEnvironment, test specSimTest, seen map[string]bool) [][]string {
	t.Helper()
	return specSimDispatchSets(specSimNewDispatches(t, env, test, specSeedRunPrefix, seen))
}

func requireSpecSnstDomainSingleDispatch(t *testing.T, env *TestEnvironment, test specSimTest, seen map[string]bool, want []string) {
	t.Helper()
	sets := specSnstDomainNewDispatchSets(t, env, test, seen)
	if len(sets) != 1 {
		t.Fatalf("%s dispatch sets = %v, want exactly one run", test.workflow, sets)
	}
	sorted := slices.Clone(want)
	slices.Sort(sorted)
	if !slices.Equal(sets[0], sorted) {
		t.Errorf("%s dispatch set = %v, want %v", test.workflow, sets[0], sorted)
	}
}

// TestMCSSpecPipelineSnstDomainUniformFirstWave pins the entry phase's wait
// on a member in the breakfix reservation: a domain whose members owe their
// first SNST wave, beside a member under repair inside its grace window, holds
// the wave for it rather than launching without it. The entry phase owns that
// wait like any later phase does; the hold is silent while the repair is
// in window, and each waiting member records it exactly once.
func TestMCSSpecPipelineSnstDomainUniformFirstWave(t *testing.T) {
	t.Parallel()

	sim := newSpecSnstDomainSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	repairing := "nvl72rack1-repairing"
	sim.addNode(t, repairing, "nvl72rack1", specSimResBreakfix)
	env := setupSpecSnstDomainEnv(t, sim)
	SeedRegistryNodes(t, env, append(slices.Clone(nodes), repairing)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	// the breakfix occupant exhausted SNST (its story is the failure route's),
	// and its last run activity sits well inside the 3h grace
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{repairing}, "nvl72rack1",
		screentesthistory.EventTypeFailed, specSimEvidenceBase(), 3)

	// the in-window repair is pending work the pipeline owns, so the held wave
	// raises nothing
	runSpecSnstDomainTick(t, env, nil, nil)

	if sets := specSnstDomainNewDispatchSets(t, env, specSimSNST, map[string]bool{}); len(sets) != 0 {
		t.Errorf("SNST dispatch sets = %v, want none while the repair member is in window", sets)
	}
	for _, node := range nodes {
		expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseSNST, repairing, "under repair")
	}
	// the breakfix member is left to its own settled story: unmoved, and no
	// record minted on it by the entry phase's wait
	sim.requireOnlyReservation(t, repairing, specSimResBreakfix)
	if got := specSimAllTransitionCount(t, env, repairing); got != 0 {
		t.Errorf("breakfix member accrued %d transition rows on the entry wave, want 0", got)
	}
}

// TestMCSSpecPipelineSnstDomainRetriesCompose pins retry composition:
// two members failed under the cap in the same wave, and the next
// tick reruns them together as one run — retries ride one wave rather than
// fragmenting into per-node dispatches. min_nodes 1 also legitimizes the
// two-node domain the fixture uses.
func TestMCSSpecPipelineSnstDomainRetriesCompose(t *testing.T) {
	t.Parallel()

	sim := newSpecSnstDomainSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, 2)
	env := setupSpecSnstDomainEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes, "nvl72rack1",
		screentesthistory.EventTypeFailed, specSimEvidenceBase(), 1)

	// MNST waits silently: its members' SNST rerun is this very tick's
	// dispatch, so the wait needs no human decision
	runSpecSnstDomainTick(t, env, nodes, nil)

	requireSpecSnstDomainSingleDispatch(t, env, specSimSNST, map[string]bool{}, nodes)
	for _, node := range nodes {
		// the under-cap failure is observed exactly once, and the rerun's
		// receipt lands beside it
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseSNST); got != 1 {
			t.Errorf("node %s PHASE_FAILED rows = %d, want exactly 1", node, got)
		}
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}
}

// TestMCSSpecPipelineSnstDomainRunningMemberBlocksRelaunch pins the mid-run
// wait: with one member's run still in flight, a sibling due a
// retry launches nothing — a group mid-test only waits — and the tick after
// the run settles, both due members ride one rerun wave together.
func TestMCSSpecPipelineSnstDomainRunningMemberBlocksRelaunch(t *testing.T) {
	t.Parallel()

	sim := newSpecSnstDomainSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, 2)
	running := nodes[0]
	due := nodes[1]
	env := setupSpecSnstDomainEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	inFlight := seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{running}, "nvl72rack1",
		screentesthistory.EventTypeRunning, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{due}, "nvl72rack1",
		screentesthistory.EventTypeFailed, base, 1)

	// MNST waits silently: its members' SNST work is in flight and due —
	// the pipeline's own, so the wait needs no human decision
	runSpecSnstDomainTick(t, env, nil, nil)

	if sets := specSnstDomainNewDispatchSets(t, env, specSimSNST, map[string]bool{}); len(sets) != 0 {
		t.Errorf("dispatched %v beside a mid-run member, want no launch", sets)
	}
	// the running member is never written over while its run is in flight;
	// the due sibling's under-cap failure is still observed
	if got := specSimAllTransitionCount(t, env, running); got != 0 {
		t.Errorf("running member accrued %d transition rows mid-run, want 0", got)
	}
	if got := specSimTransitionCount(t, env, due, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseSNST); got != 1 {
		t.Errorf("due member PHASE_FAILED rows = %d, want exactly 1", got)
	}

	// the in-flight run settles as a failure under the cap: both members now
	// owe a retry, and the next wave carries them together as one run
	settleSpecSnstDomainRun(t, env, specSimSNST, inFlight, []string{running}, "nvl72rack1",
		screentesthistory.EventTypeFailed, base.Add(30*time.Minute))

	// MNST waits silently on the rerun wave, which is the pipeline's own work
	runSpecSnstDomainTick(t, env, nodes, nil)

	requireSpecSnstDomainSingleDispatch(t, env, specSimSNST, map[string]bool{}, nodes)
	for _, node := range nodes {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}
}

// TestMCSSpecPipelineSnstDomainRepairReturnRejoinsWholeWave pins the
// repair-return wave. A member with attempts left is taken to the breakfix
// reservation mid-campaign (external intake — the engine itself routes only exhausted
// evidence), its passed peers graduate without it, and on return it owes SNST
// a retry.
//
// Rule pinned: the peers are settled at SNST and their group has not moved
// past it (MNST waits on the member), so the returned member is due, not
// stranded, and settled peers ride along in the relaunch: the return wave is
// one run over the entire domain, passed peers included. The peers'
// projections do not regress (their receipts thin against the story already
// at MNST) and their recorded passes stay single.
func TestMCSSpecPipelineSnstDomainRepairReturnRejoinsWholeWave(t *testing.T) {
	t.Parallel()

	sim := newSpecSnstDomainSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
	member := nodes[0]
	peers := nodes[1:]
	env := setupSpecSnstDomainEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, peers, "nvl72rack1",
		screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{member}, "nvl72rack1",
		screentesthistory.EventTypeFailed, base, 1)
	sim.moveNode(t, member, specSimResBreakfix)
	sim.drainNode(t, member, "breakfix: repair in progress")

	// tick 1, member away: the peers' passes graduate without waiting and
	// write no SNST wait rows, since none of them owes SNST a launch; MNST
	// withholds on the breakfix participant and counts its passed peers at
	// quorum, so no insufficient-nodes condition is raised
	runSpecSnstDomainTick(t, env, nil, nil)

	for _, node := range peers {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
			t.Errorf("peer %s PHASE_PASSED rows at SNST = %d, want 1", node, got)
		}
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("peer %s launched MNST beside a breakfix participant: %d rows, want 0", node, got)
		}
	}
	sim.requireOnlyReservation(t, member, specSimResBreakfix)

	// the repair completes: the member is resumed and returned to the
	// screening reservation, still owing SNST its retry
	sim.resumeNode(t, member)
	sim.moveNode(t, member, specSimResScreening)

	// deterministic either way the same-tick read ordering falls: the
	// member's SNST work reads as due-with-budget or in-flight, and both are
	// the pipeline's own pending work — members mid-prerequisite never raise
	// MNST's insufficient-nodes condition, so the raise set is exact
	runSpecSnstDomainTick(t, env, nodes, nil)

	// one run, whole domain: settled peers ride along in the relaunch
	requireSpecSnstDomainSingleDispatch(t, env, specSimSNST, map[string]bool{}, nodes)
	if got := specSimTransitionCount(t, env, member, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 1 {
		t.Errorf("returned member PHASE_STARTED rows at SNST = %d, want 1", got)
	}
	// the member was never engine-routed (its failure is under the cap), and
	// the peers' settled passes are not re-recorded by the rerun they rejoin
	if got := specSimTransitionCount(t, env, member, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST); got != 0 {
		t.Errorf("returned member ROUTED_TO_BREAKFIX rows = %d, want 0", got)
	}
	for _, node := range peers {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
			t.Errorf("peer %s PHASE_PASSED rows at SNST after the return wave = %d, want still 1", node, got)
		}
	}
}

// specSnstDomainCapTwoSpec is a two-attempt single-phase spec for the
// regressed-member scenario: SNST alone, domain-unit, cap 2, terminal
// on_pass straight to the healthy role — no second phase is needed to prove a
// member's own attempt history can mix a pass and a later failure
const specSnstDomainCapTwoSpec = `{
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "screening_reservation", "breakfix": "breakfix_reservation", "healthy": "healthy_reservation"},
        "role_intake_policy": {"breakfix": "quiesced", "healthy": "none"},
        "notification_channel": "#screentest-spec-harness",
    },
    "hold_policy": {"breakfix": "never"},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suites": ["snst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 4,
            "max_test_runs": 2,
            "on_fail": {"node": {"to_role": "breakfix"}},
            "on_pass": {"to_role": "healthy"},
        },
    ],
}`

func setupSpecSnstDomainCapTwoEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: specSnstDomainEngineScript, source: fmt.Sprintf(specSnstDomainEngineTemplate, specSnstDomainCapTwoSpec)},
			{name: specSimNodeSuiteScript, source: specSimNodeSuiteStarlark},
		},
	})
}

// TestMCSSpecPipelineSnstDomainRegressedMemberExhaustsAtCap pins a member
// whose own attempt history mixes a pass and a later failure: run 1 has n1
// FAILED under the cap (the multi-node grouping contract would relaunch the
// whole domain behind n1's retry), run 2 has n1 PASSED but n2 FAILED — n2's
// latest event decides its settlement, so a prior pass does not save it from
// exhausting at the cap. Both runs are seeded before the one settling tick
// (a real relaunch between them would race the suite's always-passing
// validator against the seeded regression). n2 routes on_fail while n1, n3
// and n4 graduate.
//
// The no-third-launch half of this scenario is pinned by construction, not
// by a live relaunch decision: every member already carries two runs of
// evidence before the tick runs, so nothing is due and the strict
// launched=nil expectation below only proves a third round did not fire, not
// that the engine would refuse one beside a genuinely due member. With a live
// retry, n2's routed exhaustion would be pending, so the group would wait
// silently for it rather than relaunch; that shape is not pinned here.
// failure_cap_exceeded is a data-only condition, legitimately in the raised
// list.
func TestMCSSpecPipelineSnstDomainRegressedMemberExhaustsAtCap(t *testing.T) {
	t.Parallel()

	sim := newSpecSimCluster(t, specSimResScreening, specSimResBreakfix, specSimResHealthy)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	n1, n2, n3, n4 := nodes[0], nodes[1], nodes[2], nodes[3]
	env := setupSpecSnstDomainCapTwoEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()

	// run 1: n1 fails under the cap, the rest pass
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{n1}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{n2, n3, n4}, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	// run 2: n1 recovers, n2 regresses; n3/n4 pass again
	afterRun1 := base.Add(time.Minute)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{n1, n3, n4}, "nvl72rack1", screentesthistory.EventTypePassed, afterRun1, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{n2}, "nvl72rack1", screentesthistory.EventTypeFailed, afterRun1, 1)

	// every member already carries two runs of evidence, so nothing is due
	// for a fresh launch this tick — it only settles
	runSpecSnstDomainTick(t, env, nil, []string{"failure_cap_exceeded/SNST/nvl72rack1"})

	failed := specSimTransitionReasons(t, env, n2, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseSNST)
	if len(failed) != 1 || !strings.Contains(failed[0], "1 failure in 2 runs (cap 2)") {
		t.Fatalf("node %s: SNST PHASE_FAILED reasons = %v, want exactly one naming the exhaustion breakdown", n2, failed)
	}
	sim.requireOnlyReservation(t, n2, specSimResBreakfix)
	for _, node := range []string{n1, n3, n4} {
		sim.requireOnlyReservation(t, node, specSimResHealthy)
	}
	// the strict launched=nil expectation on the settling tick above is
	// itself the no-third-launch pin (a separate PHASE_STARTED==0 check was
	// redundant with it and removed)
}
