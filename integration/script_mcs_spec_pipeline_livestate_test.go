// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MCS scenario family for the spec-driven touchless engine: live platform
// state at the pipeline's boundaries — foreign drains, hard-unhealthy
// settlement, zero-runs pen occupants, scheduler claims, and the quiesce
// fence. The screentest module and its store are REAL — evidence, receipts
// and transitions round-trip through the actual DB — while the platform half
// performs against MCS cluster state through touchless.SlurmAPI.
//
// Scenario classification (vs the monolith):
//   - PARITY: same observable behavior, asserted the same way.
//   - LEDGERED: deliberately different; asserted OUR way with the
//     divergence noted at the assertion.
//
// The shared harness lives in spec_pipeline_sim.go (the integration library
// every per-file target embeds); this file keeps the engine spec, the suite
// stubs, and the live-state scenarios.

import (
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
)

const specLiveEngineScript = "e2e_spec_pipeline_livestate_engine.star"

// specLiveMoveDrainReason is the transient quiesce reason the engine's own
// move choreography writes (slurm_placement.go); the quiesce-fence fixture
// strands a node under it exactly as an interrupted post-move resume would
const specLiveMoveDrainReason = "[M] screen test pipeline: moving to " + specSimResMultirack

// specLiveNvl72Spec is the NVL72-shaped spec. stagger_seconds is
// deliberately omitted (default 0): these scenarios do not measure pacing
// and the executor's stagger is a literal sleep on this real-time server
const specLiveNvl72Spec = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    __BINDINGS__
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
`

// specLiveTickHelpers is the shared engine tick body appended to whichever
// SPEC a scenario declares. It also surfaces the tick's collected effect
// failures: an action the platform refused arrives as outcome DATA
// (outcome.errors), never a tick error — erroring would skip the later
// phases and the flush that reports the failure
const specLiveTickHelpers = `
def run_tick():
    """
    Run one spec-driven engine tick over every phase.

    Returns:
        dict: launched hostnames, withheld phase:group labels, the tick's
        netted raised condition keys, and the collected effect failures.
    """
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    condition_sets = []
    launched = []
    withheld = []
    errors = []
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
    # the harness runs no chat sender, so raise sends can fail while the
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

    Used for follow-up ticks whose in-flight test completions make the
    summary racy; the durable assertions read the store Go-side.
    """
    run_tick()

register_workflow(tick_expect)
register_workflow(tick_loose)
`

// specLiveSuiteStarlark registers always-passing SNST/MNST validators under
// the monolith's test script name; failure evidence is seeded, never produced
// by a validator, so every launched run resolves deterministically
const specLiveSuiteStarlark = `
def snst_phase(node_group):
    """
    Validate a group of nodes for the SNST phase.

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

def mnst_phase(node_group):
    """
    Validate a group of nodes for the MNST phase.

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

screentest.validator(register_workflow(snst_phase))
screentest.validator(register_workflow(mnst_phase))
`

// specLiveHobbitsStarlark registers the MRST/WLST validators under the
// monolith's multirack script name
const specLiveHobbitsStarlark = `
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

// ---- environment ---------------------------------------------------------------

func newSpecLiveSim(t *testing.T) *specSimCluster {
	t.Helper()
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix, specSimResHealthy)
}

func setupSpecLiveEnv(t *testing.T, sim *specSimCluster, wrap func(touchless.SlurmAPI) touchless.SlurmAPI) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: specLiveEngineScript, source: strings.Replace(specLiveNvl72Spec, "__BINDINGS__", specSimBindingsBlock(t, "screening", "breakfix", "multirack", "healthy"), 1) + specLiveTickHelpers},
			{name: specSimNodeSuiteScript, source: specLiveSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specLiveHobbitsStarlark},
		},
		wrapPlatform: wrap,
	})
}

// ---- evidence seeding through the real store ---------------------------------

// ---- tick drivers -------------------------------------------------------------

func runSpecLiveTick(t *testing.T, env *TestEnvironment, script string, launched, withheld, raised []string) {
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

func runSpecLiveLooseTick(t *testing.T, env *TestEnvironment, script string) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

func specLiveAwaitVerdicts(t *testing.T, env *TestEnvironment, test specSimTest, hostnames []string, want screentesthistory.EventType) {
	t.Helper()
	awaitSpecSimVerdicts(t, env, test, hostnames, want)
}

// ---- scenarios ----------------------------------------------------------------

// TestMCSSpecPipelineLiveStateVisibleForeignDrainHoldsTheNode pins what the
// engine guarantees for an operator drain (a reason the pipeline does not
// own) on a settled member that the tick's slurm sync can see: the drained
// node is held at MNST, never moved, and its drain reason stays untouched,
// while the rest of its group graduates without it. Once the operator lifts
// the drain, the node moves on and its domain launches MRST whole. Runs on
// the NVL72 shape, whose MNST->MRST edge is the graduation move.
func TestMCSSpecPipelineLiveStateVisibleForeignDrainHoldsTheNode(t *testing.T) {
	t.Parallel()

	const foreignReason = "operator investigating link flaps"
	sim := newSpecLiveSim(t)
	graduating := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	sibling := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
	drained := graduating[0]
	env := setupSpecLiveEnv(t, sim, nil)
	all := append(slices.Clone(graduating), sibling...)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, graduating, "nvl72rack1", base, specSimSNST, specSimMNST)
	seedSpecPassedThrough(t, env, sibling, "nvl72rack2", base, specSimSNST)
	// the drain lands before the tick's sync; one landing after the phase's
	// sync and before its move is an accepted window the veto does not guard
	sim.drainNode(t, drained, foreignReason)

	// tick 1: the sibling domain launches MNST; the drained node holds its
	// group at MNST while its three peers graduate to MRST without it, where
	// three of four is short with nothing coming
	runSpecLiveTick(t, env, specLiveEngineScript, sibling,
		[]string{"MNST:nvl72rack1", "MRST:nvl72rack1", "MRST:nvl72rack2", "WLST:nvl72rack1"},
		[]string{"insufficient_nodes/MRST/nvl72rack1"})

	sim.requireOnlyReservation(t, drained, specSimResScreening)
	if reason := sim.drainReason(t, drained); reason != foreignReason {
		t.Errorf("node %s: drain reason = %q, want untouched %q", drained, reason, foreignReason)
	}
	if got := specSimTransitionCount(t, env, drained, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
		t.Errorf("drained node %s: MNST move rows = %d, want 0: a visibly drained node is never moved", drained, got)
	}
	for _, node := range graduating[1:] {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
	}

	// the operator lifts the drain; the next tick graduates the node, and
	// both domains launch MRST whole from the destination role. WLST waits
	// silently on this tick's own MRST dispatch
	specLiveAwaitVerdicts(t, env, specSimMNST, sibling, screentesthistory.EventTypePassed)
	sim.resumeNode(t, drained)
	runSpecLiveTick(t, env, specLiveEngineScript, all, []string{"WLST:nvl72rack1", "WLST:nvl72rack2"}, nil)

	for _, node := range all {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
		if sim.isDrained(t, node) {
			t.Errorf("node %s: left drained after the graduation move", node)
		}
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMRST)
	}
}

// TestMCSSpecPipelineLiveStateZeroRunsFailureDestinationOccupantDoesNotHold pins the
// walk-membership boundary from the pen side: a node with no recorded runs
// sitting in the breakfix pen adds NO membership hold — the pen's absences
// are the hold_policy's to judge, and with zero run activity there is no
// repair wait to anchor, so its domain launches without it. The living-role
// half of the boundary (a zero-runs occupant of another LIVING role holds its
// group through its location) is pinned in
// TestMCSSpecPipelineReconZeroRunsStrayHoldsItsGroup and deliberately not
// duplicated here.
func TestMCSSpecPipelineLiveStateZeroRunsFailureDestinationOccupantDoesNotHold(t *testing.T) {
	t.Parallel()

	sim := newSpecLiveSim(t)
	domain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	occupant := "nvl72rack1-neverran"
	sim.addNode(t, occupant, "nvl72rack1", specSimResBreakfix)
	env := setupSpecLiveEnv(t, sim, nil)
	SeedRegistryNodes(t, env, append(slices.Clone(domain), occupant)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	// deliberately no seeded evidence anywhere: the occupant has zero runs,
	// so neither nomination nor the walk-membership rule may surface it

	// tick 1: SNST launches the domain whole around the pen occupant.
	// MNST's shortfall is that very dispatch — coming work, silent under the
	// sharpened scarcity rule
	runSpecLiveTick(t, env, specLiveEngineScript, domain, []string{"MNST:nvl72rack1"}, nil)
	for _, node := range domain {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}
	if got := specSimAllTransitionCount(t, env, occupant); got != 0 {
		t.Errorf("zero-runs pen occupant %s: %d transition rows, want 0", occupant, got)
	}
	sim.requireOnlyReservation(t, occupant, specSimResBreakfix)

	// tick 2: the occupant still owes its group nothing at the next phase;
	// MRST waits silently on the domain's own MNST dispatch (coming-chain
	// ruling)
	specLiveAwaitVerdicts(t, env, specSimSNST, domain, screentesthistory.EventTypePassed)
	runSpecLiveTick(t, env, specLiveEngineScript, domain, []string{"MRST:nvl72rack1"},
		nil)
	for _, node := range domain {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	if got := specSimAllTransitionCount(t, env, occupant); got != 0 {
		t.Errorf("zero-runs pen occupant %s: %d transition rows after tick 2, want 0", occupant, got)
	}
	sim.requireOnlyReservation(t, occupant, specSimResBreakfix)
}

// TestMCSSpecPipelineLiveStatePlannedFlagResolvesInPlace pins the PLANNED
// scheduler claim as a self-resolving occupation: the claimed node's own SNST
// group waits (no exclusion, no route) while its domain-mates, judged alone,
// launch, and it launches alone once the claim clears
func TestMCSSpecPipelineLiveStatePlannedFlagResolvesInPlace(t *testing.T) {
	t.Parallel()

	sim := newSpecLiveSim(t)
	domain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	target := domain[0]
	siblings := domain[1:]
	env := setupSpecLiveEnv(t, sim, nil)
	SeedRegistryNodes(t, env, domain...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	// the pending-job claim: idle to the eye, spoken for by the scheduler
	sim.setStateOverride(t, target, []string{"IDLE", "PLANNED"})

	// the planned node holds only its own SNST group, which has nobody due,
	// so no shortfall is raised; the siblings launch in one domain dispatch.
	// MNST stays silent: its members' SNST work is still coming
	runSpecLiveTick(t, env, specLiveEngineScript, siblings, []string{"SNST:" + target, "MNST:nvl72rack1"}, nil)

	if got := specSimAllTransitionCount(t, env, target); got != 0 {
		t.Errorf("planned node %s: %d transition rows, want 0 (no exclusion, no route)", target, got)
	}
	sim.requireOnlyReservation(t, target, specSimResScreening)
	for _, node := range siblings {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}

	// the scheduler resolves its claim: the late node is due on its own and
	// launches alone. The siblings' runs settle first so the tick reads one
	// world (a real slurm sync per read outlasts the stub runs); MNST and
	// MRST wait silently on the late node's SNST work
	sim.clearStateOverride(t, target)
	specLiveAwaitVerdicts(t, env, specSimSNST, siblings, screentesthistory.EventTypePassed)
	runSpecLiveTick(t, env, specLiveEngineScript, []string{target}, []string{"MNST:nvl72rack1", "MRST:nvl72rack1"}, nil)
	requireSpecSimLastTransition(t, env, target, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	if got := specSimTransitionCount(t, env, siblings[0], pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 1 {
		t.Errorf("sibling %s SNST PHASE_STARTED rows = %d, want 1: a sibling never relaunches beside the late node", siblings[0], got)
	}
}

// TestMCSSpecPipelineLiveStateGraduationMoveStripsSourceReservation pins the
// physical membership contract of a graduation move on the sim's real strip
// semantics: after the MNST->MRST move each node holds the destination
// reservation and NOT the source one — asserted directly on sim reservation
// state, not only through recorded transitions.
func TestMCSSpecPipelineLiveStateGraduationMoveStripsSourceReservation(t *testing.T) {
	t.Parallel()

	sim := newSpecLiveSim(t)
	domain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	env := setupSpecLiveEnv(t, sim, nil)
	SeedRegistryNodes(t, env, domain...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecPassedThrough(t, env, domain, "nvl72rack1", specSimEvidenceBase(), specSimSNST, specSimMNST)

	// WLST waits silently on the unrun prerequisite (coming-chain ruling)
	runSpecLiveTick(t, env, specLiveEngineScript, nil, []string{"WLST:nvl72rack1"},
		nil)

	for _, node := range domain {
		reservations := sim.reservationsOf(t, node)
		if !slices.Contains(reservations, specSimResMultirack) {
			t.Errorf("node %s: reservations = %v, want membership in the destination %s", node, reservations, specSimResMultirack)
		}
		if slices.Contains(reservations, specSimResScreening) {
			t.Errorf("node %s: reservations = %v, want the source %s stripped by the move", node, reservations, specSimResScreening)
		}
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s: MNST MOVED_TO_NEXT_PHASE_RESERVATION rows = %d, want exactly 1", node, got)
		}
	}
}

// specLiveShortReadOmitter drops one node from every by-ID node read — the
// short-read shape a mid-read scontrol hiccup produces — while
// reservation-population reads stay whole
type specLiveShortReadOmitter struct {
	touchless.SlurmAPI
	node string
}

// classification and the placement veto share the cache read, so a node the
// table cannot answer for is short for both
func (o *specLiveShortReadOmitter) GetNodesByIDs(ctx workflow.Context, nodeIDs []string) ([]*slurm.Node, error) {
	nodes, err := o.SlurmAPI.GetNodesByIDs(ctx, nodeIDs)
	if err != nil {
		return nodes, err
	}
	return o.omit(nodes), nil
}

func (o *specLiveShortReadOmitter) omit(nodes []*slurm.Node) []*slurm.Node {
	kept := make([]*slurm.Node, 0, len(nodes))
	for _, node := range nodes {
		if node != nil && node.NodeID == o.node {
			continue
		}
		kept = append(kept, node)
	}
	return kept
}

// TestMCSSpecPipelineLiveStateShortReadExcludesBeforeMove pins the fail-closed
// answer to a node the state read cannot see: classification excludes it as
// unclassifiable before any move is planned, so the MNST->MRST graduation
// moves only its settled peers; the unseen node never moves and nothing
// drains — the same read serves classification and the placement veto, so
// silence never reaches a move (ledger row 7). Runs on the NVL72 shape,
// whose MNST->MRST edge is the graduation move.
func TestMCSSpecPipelineLiveStateShortReadExcludesBeforeMove(t *testing.T) {
	t.Parallel()

	sim := newSpecLiveSim(t)
	graduating := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	sibling := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
	unseen := graduating[0]
	env := setupSpecLiveEnv(t, sim, func(api touchless.SlurmAPI) touchless.SlurmAPI {
		return &specLiveShortReadOmitter{SlurmAPI: api, node: unseen}
	})
	all := append(slices.Clone(graduating), sibling...)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, graduating, "nvl72rack1", base, specSimSNST, specSimMNST)
	seedSpecPassedThrough(t, env, sibling, "nvl72rack2", base, specSimSNST)

	// the sibling domain launches MNST; the unseen node never reaches a move.
	// Rule pinned: the unseen node is ignored (excluded), so MRST has three
	// due with nothing coming and its insufficient_nodes is the operator's
	// notice for the group; WLST waits silently on the owed MRST work, and
	// MRST lists rack2 withheld while its members run MNST. The
	// graduation_held keys are data-only; an exclusion's key belongs to the
	// phase the node owes, MRST, whose role does not hold it
	runSpecLiveTick(t, env, specLiveEngineScript, sibling,
		[]string{"MRST:nvl72rack1", "MRST:nvl72rack2", "WLST:nvl72rack1"},
		[]string{
			"graduation_held/MNST/", "graduation_held/SNST/",
			"insufficient_nodes/MRST/nvl72rack1",
		})

	// the unseen node's pass is held where it stands; its settled peers move on
	sim.requireOnlyReservation(t, unseen, specSimResScreening)
	for _, node := range graduating[1:] {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
	}
	for _, node := range graduating {
		if sim.isDrained(t, node) {
			t.Errorf("node %s drained after the tick; the graduation resumes what it moves", node)
		}
	}
}

// TestMCSSpecPipelineLiveStateStaleExclusionDoesNotSuppressSettledVerdict pins
// the same-phase carve's tick scope end to end: a node excluded while its
// MNST evidence was unsettled keeps the EXCLUDED story, and when the evidence
// later settles exhausted with the node back up, the settled FAILED verdict
// lands over the stale exclusion — the cross-tick trap was suppressing the
// verdict on the stale hold story forever. Before the evidence settles, the
// down tick's records are exact and later ticks add no FAILED/hold alternation
func TestMCSSpecPipelineLiveStateStaleExclusionDoesNotSuppressSettledVerdict(t *testing.T) {
	t.Parallel()

	sim := newSpecLiveSim(t)
	domain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	target := domain[0]
	siblings := domain[1:]
	// an in-grace repair peer keeps the group withheld on every tick, so the
	// verdict records land without any launch noise
	peer := "nvl72rack1-repairing"
	sim.addNode(t, peer, "nvl72rack1", specSimResBreakfix)
	env := setupSpecLiveEnv(t, sim, nil)
	SeedRegistryNodes(t, env, append(slices.Clone(domain), peer)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, domain, "nvl72rack1", base, specSimSNST)
	seedSpecPassedThrough(t, env, []string{peer}, "nvl72rack1", base, specSimSNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{target}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{peer}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)

	// tick 1: the under-cap failure records as it happened; MRST waits
	// silently while the domain's members are still upstream (coming-chain
	// ruling)
	scarcityRaised := []string(nil)
	runSpecLiveTick(t, env, specLiveEngineScript, nil, []string{"MNST:nvl72rack1", "MRST:nvl72rack1"}, scarcityRaised)
	failed := specSimTransitionReasons(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST)
	if len(failed) != 1 || failed[0] != "failed MNST" {
		t.Fatalf("target %s: PHASE_FAILED rows at MNST = %q, want exactly one under-cap record", target, failed)
	}
	expectSpecSimSkippedOnce(t, env, target, pipeline.PhaseMNST, peer, "under repair")

	// tick 2 (tick N of the trap): the node goes DOWN with nothing settled;
	// the exclusion records over the failure — the story's last word is a hold
	sim.setStateOverride(t, target, []string{"DOWN"})
	// SNST has no due member (all settled passes); MNST stays silent while
	// the in-grace repair peer is coming. The target owes MNST, so its
	// unhealthy key is MNST-only (rule 6)
	downRaised := []string{
		"graduation_held/SNST/nvl72rack1", "unhealthy_nodes/MNST/",
	}
	downWithheld := []string{"MNST:nvl72rack1", "MRST:nvl72rack1"}
	runSpecLiveTick(t, env, specLiveEngineScript, nil, downWithheld, downRaised)
	requireSpecSimLastTransition(t, env, target, pipeline.NodeTransitionExcluded, pipeline.PhaseMNST)

	// the down tick's story is settled under the store's byte dedup: the
	// exclusion lands once and no FAILED/hold alternation follows on any
	// later tick against the same world
	expectTargetStream := func() {
		t.Helper()
		requireSpecSimTransitionOnce(t, env, target, pipeline.NodeTransitionExcluded, pipeline.PhaseMNST,
			pipeline.ReasonCodeSlurmUnhealthy, "DOWN")
		requireSpecSimExcludedProjection(t, env, target, pipeline.PhaseMNST)
		if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST); got != 1 {
			t.Errorf("target %s: PHASE_FAILED rows at MNST = %d, want exactly 1 (no FAILED/hold alternation)", target, got)
		}
		if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST); got != 1 {
			t.Errorf("target %s: PHASE_SKIPPED rows at MNST = %d, want exactly 1 (no FAILED/hold alternation)", target, got)
		}
		// the whole stream, exact: the healthy tick's pass + hold + failure,
		// the down tick's exclusion, and nothing else ever again
		if got := specSimAllTransitionCount(t, env, target); got != 4 {
			t.Errorf("target %s: %d transition rows, want exactly 4 (PASSED, SKIPPED, FAILED, EXCLUDED)", target, got)
		}
		for _, node := range siblings {
			expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, peer, "under repair")
		}
	}
	expectTargetStream()
	for tick := 0; tick < 3; tick++ {
		runSpecLiveTick(t, env, specLiveEngineScript, nil, downWithheld, downRaised)
		expectTargetStream()
	}

	// tick 3 (tick N+1): the evidence settles exhausted while the story still
	// says EXCLUDED, and the node comes back up — no live hold accompanies
	// the settled verdict, so it must land instead of being suppressed
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{target}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(time.Hour), 2)
	sim.clearStateOverride(t, target)
	// the target parks at MNST (exhausted, no failure route), but the
	// in-grace repair peer is still coming: a coming member blocks a new
	// park review's raise (it never blocks a clear). MRST stays silent
	// behind the owed prerequisite regardless
	settledRaised := []string(nil)
	settledWithheld := []string{"MNST:nvl72rack1", "MRST:nvl72rack1"}
	runSpecLiveTick(t, env, specLiveEngineScript, nil, settledWithheld, settledRaised)
	requireSpecSimLastTransition(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST)
	if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST); got != 2 {
		t.Errorf("target %s: PHASE_FAILED rows at MNST = %d, want the settled verdict landed as the second", target, got)
	}

	// one more tick against the same world: the landed verdict is itself
	// dedup-stable — no EXCLUDED/FAILED alternation begins
	runSpecLiveTick(t, env, specLiveEngineScript, nil, settledWithheld, settledRaised)
	if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST); got != 2 {
		t.Errorf("target %s: PHASE_FAILED rows at MNST = %d after the settled tick, want no alternation", target, got)
	}
	if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionExcluded, pipeline.PhaseMNST); got != 1 {
		t.Errorf("target %s: EXCLUDED rows at MNST = %d, want exactly the down tick's one", target, got)
	}
}
