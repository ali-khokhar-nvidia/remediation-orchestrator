// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// Hold and accounting scenarios for the spec-driven touchless engine: which
// domain members gate their group (repair peers, exhausted peers, foreign
// drains, graduated or vanished members), how the repair wait and its overdue
// exclusion behave, and how an operator's threshold approval is consumed. The
// screentest module and its store are real, so evidence, hold records and
// approvals round-trip through the database, while the platform half runs
// against MCS cluster state. The shared harness lives in spec_pipeline_sim.go.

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

const specHoldsEngineScript = "e2e_spec_pipeline_holds_engine.star"

// specHoldsBreakfixGrace is the spec's breakfix hold window; overdue fixtures
// seed run activity older than this, recent fixtures newer. The window starts
// at the latest ENTERED_BREAKFIX when it is after the node's last run, else at
// the last run, and these fixtures seed no entry event, so the last run anchors
// it
const specHoldsBreakfixGrace = 3 * time.Hour

// specHoldsEngineTemplate is the spec-driven engine tick over the four-phase
// NVL72-shaped spec, with the bindings block as its one insert point.
// stagger_seconds is left at its default of 0: the executor sleeps the stagger
// after every dispatch and no hold scenario measures pacing
const specHoldsEngineTemplate = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    %s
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

// specHoldsGroupSuiteStarlark registers the always-passing MRST/WLST validators
// under the group suite script
const specHoldsGroupSuiteStarlark = `
def multi_rack_screen_test(node_group):
    """
    Validate a group of nodes for the MRST phase.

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

func newSpecHoldsSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix, specSimResHealthy)
}

func setupSpecHoldsEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	return setupSpecHoldsEnvRecorded(t, sim, nil)
}

// setupSpecHoldsEnvRecorded also captures every pipeline-notification send at
// the module seam, for scenarios asserting notification payloads
func setupSpecHoldsEnvRecorded(t *testing.T, sim *specSimCluster, recorder *specSimNotificationRecorder) *TestEnvironment {
	t.Helper()
	roles := []string{"screening", "multirack", "breakfix", "healthy"}
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, roles...),
		scripts: []specSimScript{
			{name: specHoldsEngineScript, source: fmt.Sprintf(specHoldsEngineTemplate, specSimBindingsBlock(t, roles...))},
			{name: specSimNodeSuiteScript, source: specSimNodeSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specHoldsGroupSuiteStarlark},
		},
		notifications: recorder,
	})
}

// specHoldsSeed seeds pipeline-tagged evidence under the default scope; the
// attempts of one call run forward from at, so a multi-attempt fixture passes
// the earliest attempt's time
func specHoldsSeed(t *testing.T, env *TestEnvironment, test specSimTest, hostnames []string, group string,
	event screentesthistory.EventType, at time.Time, runs int,
) {
	t.Helper()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, test, hostnames, group, event, at, runs)
}

func specHoldsRunTick(t *testing.T, env *TestEnvironment, launched, withheld, raised []string) {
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

func specHoldsRunLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

// specHoldsCreateOverride files an operator approval through the same store
// write the operator API uses, under the default tenant
func specHoldsCreateOverride(t *testing.T, env *TestEnvironment, domain string, phase pipeline.PhaseType, minNodes int) int64 {
	t.Helper()
	result, err := pipeline.CreatePipelineDomainThresholdOverride(specSimTenantContext(t), env.Pool, "operator@example.com",
		pipeline.CreatePipelineDomainThresholdOverrideArgs{
			Scope:          pipeline.TouchlessPipelineScope(),
			DomainName:     domain,
			Phases:         []pipeline.PhaseType{phase},
			MinNodes:       minNodes,
			OverrideReason: "approved reduced cohort",
			CreatedAt:      time.Now().UTC(),
		})
	if err != nil {
		t.Fatalf("create threshold override for %s/%s: %v", domain, phase, err)
	}
	if len(result.Overrides) != 1 {
		t.Fatalf("create threshold override for %s/%s: got %d rows, want 1", domain, phase, len(result.Overrides))
	}
	return result.Overrides[0].ID
}

func specHoldsActiveOverrideIDs(t *testing.T, env *TestEnvironment) []int64 {
	t.Helper()
	result, err := pipeline.GetActivePipelineDomainThresholdOverrides(specSimTenantContext(t), env.Pool,
		pipeline.GetActivePipelineDomainThresholdOverridesArgs{Scope: pipeline.TouchlessPipelineScope()})
	if err != nil {
		t.Fatalf("read active threshold overrides: %v", err)
	}
	ids := make([]int64, 0, len(result.Overrides))
	for _, override := range result.Overrides {
		ids = append(ids, override.ID)
	}
	slices.Sort(ids)
	return ids
}

func specHoldsOverrideUsedAt(t *testing.T, env *TestEnvironment, domain string, overrideID int64) *time.Time {
	t.Helper()
	result, err := pipeline.GetLatestPipelineDomainThresholdOverridesForDomain(specSimTenantContext(t), env.Pool,
		pipeline.GetLatestPipelineDomainThresholdOverridesForDomainArgs{
			Scope:      pipeline.TouchlessPipelineScope(),
			DomainName: domain,
		})
	if err != nil {
		t.Fatalf("read latest threshold overrides for %s: %v", domain, err)
	}
	for _, override := range result.Overrides {
		if override.ID == overrideID {
			return override.UsedAt
		}
	}
	t.Fatalf("override %d for %s not found", overrideID, domain)
	return nil
}

// requireSpecHoldsParkedAtMnst pins an unrouted MNST exhaustion where it
// stands: same reservation, projection MNST/FAILED with next_step MNST
func requireSpecHoldsParkedAtMnst(t *testing.T, sim *specSimCluster, env *TestEnvironment, peer, reservation string) {
	t.Helper()
	sim.requireOnlyReservation(t, peer, reservation)
	state := specSimNodeState(t, env, peer)
	if state.CurrentPhase != pipeline.PhaseMNST || state.CurrentPhaseStatus != pipeline.PhaseStatusFailed || state.NextStep != pipeline.PhaseMNST {
		t.Errorf("peer %s: node_state = {phase=%s status=%s next=%s}, want MNST/FAILED/MNST", peer, state.CurrentPhase, state.CurrentPhaseStatus, state.NextStep)
	}
}

// ---- scenarios --------------------------------------------------------------

// TestMCSSpecPipelineHoldsBreakfixPeerWithholdsMnst: a domain peer under repair
// in the breakfix reservation, within its wait, withholds MNST for its domain;
// the waiting siblings get exactly one PHASE_SKIPPED row naming the peer and
// the peer itself gets none.
//
// The peer carries settled SNST evidence because the engine accounts repair
// occupants through run participation: a peer that never ran anything is
// invisible to the gate. The wait anchors on the peer's last run, since the
// fixture seeds no ENTERED_BREAKFIX
func TestMCSSpecPipelineHoldsBreakfixPeerWithholdsMnst(t *testing.T) {
	t.Parallel()

	sim := newSpecHoldsSim(t)
	blocked := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	peer := "nvl72rack1-repairing"
	sim.addNode(t, peer, "nvl72rack1", specSimResBreakfix)

	env := setupSpecHoldsEnv(t, sim)
	SeedRegistryNodes(t, env, append(slices.Clone(blocked), peer)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, blocked, "nvl72rack1", passedAt, specSimSNST)
	// SNST's cap is 1, so one failed run is settled evidence: the peer owes
	// SNST and sits in the repair reservation, well inside the wait
	specHoldsSeed(t, env, specSimSNST, []string{peer}, "nvl72rack1", screentesthistory.EventTypeFailed, passedAt, 1)

	// MRST is withheld as well: the siblings owe MNST, so the MRST gate counts
	// them as absent participants still at their prerequisite. Its bell stays
	// silent because that owed MNST work is the pipeline's own next dispatch
	withheld := []string{"MNST:nvl72rack1", "MRST:nvl72rack1", "SNST:" + peer}
	specHoldsRunTick(t, env, nil, withheld, nil)
	specHoldsRunLooseTick(t, env)

	for _, node := range blocked {
		expectSpecSimSkippedOnce(t, env, node, "MNST", peer, "under repair", "breakfix")
	}
	// the hold is recorded on the waiting siblings only; the peer's absence is
	// accounted by its own settled evidence sitting in the breakfix reservation
	if count := specSimAllTransitionCount(t, env, peer); count != 0 {
		t.Errorf("breakfix peer %s: %d transition rows, want 0", peer, count)
	}
	sim.requireOnlyReservation(t, peer, specSimResBreakfix)
}

// TestMCSSpecPipelineHoldsForeignDrainedPeerHoldsAndRecords: a peer in the
// screening reservation under a drain the pipeline did not place is held by
// others, so its domain holds and the wait is recorded on the siblings exactly
// once per state. The peer has never run, so it also owes SNST in its own group
func TestMCSSpecPipelineHoldsForeignDrainedPeerHoldsAndRecords(t *testing.T) {
	t.Parallel()

	sim := newSpecHoldsSim(t)
	blocked := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	peer := "nvl72rack1-mid-move"
	sim.addNode(t, peer, "nvl72rack1", specSimResScreening)
	// a drain reason outside the pipeline's own move prefix is never lifted
	sim.drainNode(t, peer, "breakfix repair in progress")

	env := setupSpecHoldsEnv(t, sim)
	SeedRegistryNodes(t, env, append(slices.Clone(blocked), peer)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecPassedThrough(t, env, blocked, "nvl72rack1", specSimEvidenceBase(), specSimSNST)

	// MRST withholds on the siblings' owed MNST work, which is the pipeline's
	// own, so nothing is raised
	withheld := []string{"SNST:" + peer, "MNST:nvl72rack1", "MRST:nvl72rack1"}
	specHoldsRunTick(t, env, nil, withheld, nil)
	specHoldsRunLooseTick(t, env)

	for _, node := range blocked {
		expectSpecSimSkippedOnce(t, env, node, "MNST", peer)
		// a hold record still updates node_state like any other transition:
		// current_phase and next_step both land on the held phase, SKIPPED
		state := specSimNodeState(t, env, node)
		if state.CurrentPhase != pipeline.PhaseMNST || state.CurrentPhaseStatus != pipeline.PhaseStatusSkipped || state.NextStep != pipeline.PhaseMNST {
			t.Errorf("node %s: node_state = {phase=%s status=%s next=%s}, want MNST/SKIPPED/MNST", node, state.CurrentPhase, state.CurrentPhaseStatus, state.NextStep)
		}
	}
	if !sim.isDrained(t, peer) {
		t.Errorf("peer %s: foreign drain was lifted, want it left in place", peer)
	}
}

// TestMCSSpecPipelineHoldsExhaustedMnstPeerBlocksMrst: a domain member whose
// MNST evidence exhausted its cap with no failure route is parked, so it holds
// its whole domain at any count, escalates for review once at MNST, and
// records once. Peers still in screening record their passes and wait to move.
// A parked member with a group gets only its group's review, never the
// stray-label one, and the gates it blocks stay silent
func TestMCSSpecPipelineHoldsExhaustedMnstPeerBlocksMrst(t *testing.T) {
	t.Parallel()

	sim := newSpecHoldsSim(t)
	// a domain larger than its MNST minimum, still in screening: every member
	// passed SNST, the peer exhausted MNST, the rest passed it
	passers := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	peer := "nvl72rack1-mnst-failed"
	sim.addNode(t, peer, "nvl72rack1", specSimResScreening)
	all := append(slices.Clone(passers), peer)

	recorder := &specSimNotificationRecorder{}
	env := setupSpecHoldsEnvRecorded(t, sim, recorder)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, passers, "nvl72rack1", base, specSimSNST, specSimMNST)
	specHoldsSeed(t, env, specSimSNST, []string{peer}, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	// three attempts ending at base, the latest result
	specHoldsSeed(t, env, specSimMNST, []string{peer}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-2*time.Minute), 3)

	specHoldsRunLooseTick(t, env)
	specHoldsRunLooseTick(t, env)

	for _, node := range passers {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
			t.Errorf("node %s moved past its parked peer: %d move records, want 0", node, got)
		}
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s MNST pass rows = %d, want exactly 1", node, got)
		}
	}
	for _, node := range all {
		for _, phase := range []pipeline.PhaseType{pipeline.PhaseMNST, pipeline.PhaseMRST, pipeline.PhaseWLST} {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, phase); got != 0 {
				t.Errorf("node %s launched %s beside a parked peer: %d PHASE_STARTED rows, want 0", node, phase, got)
			}
		}
	}

	failed := specSimTransitionReasons(t, env, peer, pipeline.NodeTransitionPhaseFailed, "MNST")
	if len(failed) != 1 {
		t.Errorf("peer %s: PHASE_FAILED rows at MNST = %d (%q), want exactly 1", peer, len(failed), failed)
	}
	requireSpecHoldsParkedAtMnst(t, sim, env, peer, specSimResScreening)
	reviewRaises := recorder.raisesFor("group_needs_review/MNST/nvl72rack1")
	if len(reviewRaises) != 1 || !slices.Equal(reviewRaises[0].Hostnames, []string{peer}) {
		t.Errorf("group review posts = %+v, want exactly one naming only [%s]", reviewRaises, peer)
	}
	if reviewRaises := recorder.raisesFor("group_needs_review/MNST/+strays"); len(reviewRaises) != 0 {
		t.Errorf("stray review posts = %+v, want none: the group review names the parked peer", reviewRaises)
	}
	if posts := recorder.raisesWithPrefix(""); len(posts) != 1 {
		t.Errorf("posts = %+v, want only the MNST review: the MRST and WLST gates it blocks stay silent", posts)
	}
}

// TestMCSSpecPipelineHoldsBreakfixPeerWithholdsMrstAndWlst: a domain peer under
// repair with MRST work outstanding withholds the blocked phase for its whole
// domain, the waiting siblings' PHASE_SKIPPED rows name it exactly once, and
// two ready domains combine and launch the same phase as one dispatch beside it
func TestMCSSpecPipelineHoldsBreakfixPeerWithholdsMrstAndWlst(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		phase    pipeline.PhaseType
		test     specSimTest
		through  []specSimTest
		withheld []string
	}{
		{
			phase: pipeline.PhaseMRST, test: specSimMRST, through: []specSimTest{specSimSNST, specSimMNST},
			// the ready pair's WLST waits silently on its own MRST dispatch
			withheld: []string{"MRST:nvl72rack1", "WLST:nvl72rack1", "WLST:nvl72rack2", "WLST:nvl72rack3"},
		},
		{
			phase: pipeline.PhaseWLST, test: specSimWLST, through: []specSimTest{specSimSNST, specSimMNST, specSimMRST},
			withheld: []string{"MRST:nvl72rack1", "WLST:nvl72rack1"},
		},
	} {
		testCase := testCase
		t.Run(string(testCase.phase), func(t *testing.T) {
			t.Parallel()

			sim := newSpecHoldsSim(t)
			blocked := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
			ready := append(
				addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes),
				addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)...)
			peer := "nvl72rack1-repairing"
			sim.addNode(t, peer, "nvl72rack1", specSimResBreakfix)

			env := setupSpecHoldsEnv(t, sim)
			SeedRegistryNodes(t, env, append(append(slices.Clone(blocked), ready...), peer)...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			passedAt := specSimEvidenceBase()
			seedSpecPassedThrough(t, env, blocked, "nvl72rack1", passedAt, testCase.through...)
			seedSpecPassedThrough(t, env, ready[:specSimMinNodes], "nvl72rack2", passedAt, testCase.through...)
			seedSpecPassedThrough(t, env, ready[specSimMinNodes:], "nvl72rack3", passedAt, testCase.through...)
			// under the MRST cap with a failure: the peer still owes MRST from the
			// repair reservation, within its wait
			seedSpecPassedThrough(t, env, []string{peer}, "nvl72rack1", passedAt, specSimSNST, specSimMNST)
			specHoldsSeed(t, env, specSimMRST, []string{peer}, "nvl72rack1", screentesthistory.EventTypeFailed, passedAt, 1)

			specHoldsRunTick(t, env, ready, testCase.withheld, nil)
			dispatches := specSimNewDispatches(t, env, testCase.test, specSeedRunPrefix, map[string]bool{})
			if want := slices.Sorted(slices.Values(ready)); len(dispatches) != 1 || !slices.Equal(dispatches[0].Nodes, want) {
				t.Errorf("%s dispatches = %+v, want one combining the ready domains %v", testCase.phase, dispatches, want)
			}
			specHoldsRunLooseTick(t, env)

			for _, node := range blocked {
				expectSpecSimSkippedOnce(t, env, node, testCase.phase, peer, "under repair", "breakfix")
			}
			// the peer's visibility is reconcile's held-elsewhere row, thinned to one
			expectSpecSimSkippedOnce(t, env, peer, "MRST", "held elsewhere", "breakfix")
			sim.requireOnlyReservation(t, peer, specSimResBreakfix)
		})
	}
}

// TestMCSSpecPipelineHoldsOverdueExclusionDoesNotBypassRunningMnstGate: the
// overdue exclusion never waves a domain past its running gate. With a member's
// MNST still in flight, the domain stays withheld even after its overdue
// breakfix peer is dropped from the wait
func TestMCSSpecPipelineHoldsOverdueExclusionDoesNotBypassRunningMnstGate(t *testing.T) {
	t.Parallel()

	sim := newSpecHoldsSim(t)
	blocked := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes+1)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResMultirack, specSimMinNodes)
	domain3 := addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)
	ready := append(slices.Clone(domain2), domain3...)
	overdue := "nvl72rack1-overdue-breakfix"
	sim.addNode(t, overdue, "nvl72rack1", specSimResBreakfix)

	env := setupSpecHoldsEnv(t, sim)
	SeedRegistryNodes(t, env, append(append(slices.Clone(blocked), ready...), overdue)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := specSimEvidenceBase()
	runningNode := blocked[0]
	seedSpecPassedThrough(t, env, blocked, "nvl72rack1", passedAt, specSimSNST)
	seedSpecPassedThrough(t, env, blocked[1:], "nvl72rack1", passedAt, specSimMNST)
	seedSpecPassedThrough(t, env, domain2, "nvl72rack2", passedAt, specSimSNST, specSimMNST)
	seedSpecPassedThrough(t, env, domain3, "nvl72rack3", passedAt, specSimSNST, specSimMNST)
	specHoldsSeed(t, env, specSimMNST, []string{runningNode}, "nvl72rack1", screentesthistory.EventTypeRunning, passedAt, 1)
	// a running test occupies its node, as on the cluster
	sim.setSlurmState(t, runningNode, "ALLOCATED")
	overdueAt := time.Now().Add(-specHoldsBreakfixGrace - time.Hour)
	specHoldsSeed(t, env, specSimSNST, []string{overdue}, "nvl72rack1", screentesthistory.EventTypePassed, overdueAt, 1)
	specHoldsSeed(t, env, specSimMNST, []string{overdue}, "nvl72rack1", screentesthistory.EventTypeFailed, overdueAt, 1)

	withheld := []string{
		"MNST:nvl72rack1", "MRST:nvl72rack1",
		"WLST:nvl72rack1", "WLST:nvl72rack2", "WLST:nvl72rack3",
	}
	// a running member is coming, so its group waits silently at MNST (no
	// member is parked, so no group_needs_review) and every WLST echo stays
	// silent because the members' owed work is the pipeline's own. The overdue
	// peer is ignored with its one participant_overdue, raised only at MNST,
	// the phase it owes
	raised := []string{"participant_overdue/MNST/nvl72rack1"}
	specHoldsRunTick(t, env, ready, withheld, raised)

	// a node mid-test is never written over or moved: zero transition rows and
	// its placement untouched
	if count := specSimAllTransitionCount(t, env, runningNode); count != 0 {
		t.Errorf("running node %s: %d transition rows, want 0", runningNode, count)
	}
	for _, node := range blocked {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
	}
	sim.requireOnlyReservation(t, overdue, specSimResBreakfix)
	// the overdue notice is the peer's only word: no hold or exclusion record
	for _, transition := range []pipeline.NodeTransitionType{pipeline.NodeTransitionPhaseSkipped, pipeline.NodeTransitionExcluded} {
		if count := specSimTransitionCount(t, env, overdue, transition, pipeline.PhaseMNST); count != 0 {
			t.Errorf("overdue node %s: %d %s rows at MNST, want 0", overdue, count, transition)
		}
	}
}

// TestMCSSpecPipelineHoldsRecentBreakfixPeerStillBlocksAfterOverdueExcluded:
// dropping an overdue peer must not drop its domain's other, still-in-wait
// peer. That one still blocks, and the hold record names only the peer actually
// waited for
func TestMCSSpecPipelineHoldsRecentBreakfixPeerStillBlocksAfterOverdueExcluded(t *testing.T) {
	t.Parallel()

	sim := newSpecHoldsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
	domain4 := addSpecSimDomain(t, sim, "nvl72rack4", specSimResMultirack, specSimMinNodes)
	ready := append(slices.Clone(domain1), domain4...)
	blocked := addSpecSimDomain(t, sim, "nvl72rack3", specSimResMultirack, specSimMinNodes)
	overdue := "nvl72rack3-overdue-breakfix"
	recent := "nvl72rack3-recent-breakfix"
	sim.addNode(t, overdue, "nvl72rack3", specSimResBreakfix)
	sim.addNode(t, recent, "nvl72rack3", specSimResBreakfix)

	env := setupSpecHoldsEnv(t, sim)
	SeedRegistryNodes(t, env, append(append(append(slices.Clone(ready), blocked...), overdue), recent)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	passedAt := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, domain1, "nvl72rack1", passedAt, specSimSNST, specSimMNST)
	seedSpecPassedThrough(t, env, domain4, "nvl72rack4", passedAt, specSimSNST, specSimMNST)
	seedSpecPassedThrough(t, env, blocked, "nvl72rack3", passedAt, specSimSNST, specSimMNST)
	overdueAt := time.Now().Add(-specHoldsBreakfixGrace - time.Hour)
	specHoldsSeed(t, env, specSimSNST, []string{overdue}, "nvl72rack3", screentesthistory.EventTypePassed, overdueAt, 1)
	specHoldsSeed(t, env, specSimMNST, []string{overdue}, "nvl72rack3", screentesthistory.EventTypeFailed, overdueAt, 1)
	specHoldsSeed(t, env, specSimSNST, []string{recent}, "nvl72rack3", screentesthistory.EventTypePassed, passedAt, 1)
	specHoldsSeed(t, env, specSimMNST, []string{recent}, "nvl72rack3", screentesthistory.EventTypeFailed, passedAt, 1)

	withheld := []string{
		"MNST:nvl72rack3", "MRST:nvl72rack3",
		"WLST:nvl72rack1", "WLST:nvl72rack3", "WLST:nvl72rack4",
	}
	// the recent peer is repairing within its wait, so it is coming and its
	// group waits silently at MNST (no member is parked and nothing is due, so
	// neither a review nor a shortfall); every WLST echo stays silent because
	// the members' owed work is the pipeline's own. The overdue peer is ignored
	// with its one participant_overdue, raised only at MNST
	raised := []string{"participant_overdue/MNST/nvl72rack3"}
	specHoldsRunTick(t, env, ready, withheld, raised)

	for _, node := range blocked {
		reasons := specSimTransitionReasons(t, env, node, pipeline.NodeTransitionPhaseSkipped, "MRST")
		if len(reasons) != 1 {
			t.Errorf("node %s: PHASE_SKIPPED rows at MRST = %d (%q), want 1", node, len(reasons), reasons)
			continue
		}
		if !strings.Contains(reasons[0], recent) {
			t.Errorf("node %s: PHASE_SKIPPED reason %q must name the recent peer %s", node, reasons[0], recent)
		}
		if strings.Contains(reasons[0], overdue) {
			t.Errorf("node %s: PHASE_SKIPPED reason %q must not name the excluded overdue peer %s", node, reasons[0], overdue)
		}
	}
	sim.requireOnlyReservation(t, overdue, specSimResBreakfix)
	sim.requireOnlyReservation(t, recent, specSimResBreakfix)
}

// TestMCSSpecPipelineHoldsGraduationTargetPeerOwesNothing: a former domain
// member already standing in the graduation target (WLST's terminal healthy
// role) is located but absent from MNST's own discovery while its old group
// runs MNST. It is handed off, so the group is not held for it: no
// participant_overdue raise, no sibling skip reason names it, and reconcile
// writes no hold row for it either
func TestMCSSpecPipelineHoldsGraduationTargetPeerOwesNothing(t *testing.T) {
	t.Parallel()

	sim := newSpecHoldsSim(t)
	viable := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	graduate := "nvl72rack1-graduate"
	sim.addNode(t, graduate, "nvl72rack1", specSimResHealthy)

	env := setupSpecHoldsEnv(t, sim)
	SeedRegistryNodes(t, env, append(slices.Clone(viable), graduate)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecPassedThrough(t, env, append(slices.Clone(viable), graduate), "nvl72rack1", specSimEvidenceBase(), specSimSNST)

	// MRST waits silently because its members' MNST work is this very tick's
	// dispatch
	withheld := []string{"MRST:nvl72rack1"}
	specHoldsRunTick(t, env, viable, withheld, nil)

	byNode := specSimLastTransitions(t, env, append(slices.Clone(viable), graduate))
	for _, node := range viable {
		transition := byNode[node]
		if transition.TransitionType != pipeline.NodeTransitionPhaseStarted || transition.CurrentPhase != "MNST" {
			t.Errorf("viable node %s: last transition = %s at %s, want PHASE_STARTED at MNST", node, transition.TransitionType, transition.CurrentPhase)
		}
	}
	// the group carries no story about the graduate: no sibling's MNST skip
	// reason names it, and it was never written off
	if got := specSimTransitionCount(t, env, graduate, pipeline.NodeTransitionRoutedToUnhealthy, pipeline.PhaseNone); got != 0 {
		t.Errorf("graduate %s: ROUTED_TO_UNHEALTHY rows = %d, want 0", graduate, got)
	}
	for _, node := range viable {
		for _, reason := range specSimTransitionReasons(t, env, node, pipeline.NodeTransitionPhaseSkipped, "MNST") {
			if strings.Contains(reason, graduate) {
				t.Errorf("viable node %s: MNST skip reason %q names the graduate; the group must not wait for it", node, reason)
			}
		}
	}
	if reasons := specSimTransitionReasons(t, env, graduate, pipeline.NodeTransitionPhaseSkipped, "MNST"); len(reasons) != 0 {
		t.Errorf("graduate %s: MNST skip reasons = %q, want none for a handed-off member", graduate, reasons)
	}
	sim.requireOnlyReservation(t, graduate, specSimResHealthy)
}

// TestMCSSpecPipelineHoldsThresholdOverrideConsumedAtAllPassed: the approval is
// consumed exactly when the viable cohort fully passes the overridden phase,
// and the consumed approval leaves the next tick's snapshot so the phase's
// default quorum governs again. The lone settled domain still consumes it
// although MRST combines domains in twos
func TestMCSSpecPipelineHoldsThresholdOverrideConsumedAtAllPassed(t *testing.T) {
	t.Parallel()

	sim := newSpecHoldsSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes-1)

	env := setupSpecHoldsEnv(t, sim)
	SeedRegistryNodes(t, env, domain1...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecPassedThrough(t, env, domain1, "nvl72rack1", specSimEvidenceBase(), specSimSNST, specSimMNST, specSimMRST)
	overrideID := specHoldsCreateOverride(t, env, "nvl72rack1", pipeline.PhaseMRST, specSimMinNodes-1)

	// tick 1: the overridden gate passes the three-node cohort, every member is
	// already a settled MRST pass, so the group graduates and the approval is
	// consumed; WLST (not overridden) withholds below quorum
	withheld := []string{"WLST:nvl72rack1"}
	raised := []string{"insufficient_nodes/WLST/nvl72rack1"}
	specHoldsRunTick(t, env, nil, withheld, raised)

	if usedAt := specHoldsOverrideUsedAt(t, env, "nvl72rack1", overrideID); usedAt == nil {
		t.Errorf("override %d: used_at not set after the viable cohort passed MRST", overrideID)
	}
	if got := specHoldsActiveOverrideIDs(t, env); len(got) != 0 {
		t.Errorf("active override IDs after consumption = %v, want none", got)
	}

	// tick 2: the consumed approval left the snapshot, but every MRST member is
	// a settled pass, so no member is due there and MRST neither withholds nor
	// raises for shortfall; only WLST's doorbell stands
	specHoldsRunTick(t, env, nil, withheld, raised)
}

// TestMCSSpecPipelineHoldsVanishedParticipantBelowQuorumHoldsUntilOverride: a
// prior run participant absent from every role the spec knows stops gating its
// group, and the engine writes nothing for it: the operator UI derives the
// node's missing lane from its untouched projection, so a record here would
// erase that visibility. The hold that remains is quorum's own, since the loss
// thinned the group below its minimum, and an operator's threshold approval
// still admits the thinned remainder
func TestMCSSpecPipelineHoldsVanishedParticipantBelowQuorumHoldsUntilOverride(t *testing.T) {
	t.Parallel()

	sim := newSpecHoldsSim(t)
	siblings := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes-1)
	ghost := "nvl72rack1-node5"

	env := setupSpecHoldsEnv(t, sim)
	SeedRegistryNodes(t, env, append(slices.Clone(siblings), ghost)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecPassedThrough(t, env, append(slices.Clone(siblings), ghost), "nvl72rack1", specSimEvidenceBase(), specSimSNST)

	// tick 1: the ghost's run participation nominates it, no placement holds it,
	// and the group is judged on the rest: below quorum, so scarcity withholds
	// and raises while the ghost itself gates and records nothing. SNST neither
	// withholds nor raises because its members are all settled passes. MRST's
	// echo stays silent since the one human decision is MNST's override
	withheld := []string{"MNST:nvl72rack1", "MRST:nvl72rack1"}
	raised := []string{"insufficient_nodes/MNST/nvl72rack1"}
	specHoldsRunTick(t, env, nil, withheld, raised)
	specHoldsRunLooseTick(t, env)

	for _, node := range siblings {
		expectSpecSimSkippedOnce(t, env, node, "MNST", "quorum")
	}
	if count := specSimAllTransitionCount(t, env, ghost); count != 0 {
		t.Errorf("vanished node %s: %d transition rows, want 0", ghost, count)
	}

	// the operator reviews the thinned group and approves it at its current
	// size; the quorum hold releases and the remainder launches, while MRST
	// (not approved, its participants still at MNST) keeps waiting silently
	specHoldsCreateOverride(t, env, "nvl72rack1", pipeline.PhaseMNST, specSimMinNodes-1)
	withheld = []string{"MRST:nvl72rack1"}
	specHoldsRunTick(t, env, siblings, withheld, nil)

	byNode := specSimLastTransitions(t, env, siblings)
	for _, node := range siblings {
		if transition := byNode[node]; transition.TransitionType != pipeline.NodeTransitionPhaseStarted || transition.CurrentPhase != "MNST" {
			t.Errorf("node %s: last transition = %s at %s, want PHASE_STARTED at MNST after the override released the hold",
				node, transition.TransitionType, transition.CurrentPhase)
		}
	}
	if count := specSimAllTransitionCount(t, env, ghost); count != 0 {
		t.Errorf("vanished node %s: %d transition rows after the override, want 0", ghost, count)
	}
}
