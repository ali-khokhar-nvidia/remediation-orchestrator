// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// Return intake scenarios: a node the engine routed to repair, which breakfix
// then takes out of every reservation for a provider power cycle. The domain
// keeps waiting for it inside the repair wait and judges it overdue past it,
// and reconcile pulls it into the role of the phase it owes once it returns.
//
// Each script_mcs_spec_pipeline_*_test.go file is its own go_test target, so
// this file carries its own spec template and drivers.

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const specIntakeEngineScript = "e2e_spec_pipeline_intake_engine.star"

const specIntakeWaitSeconds = 3 * 60 * 60

// specIntakeTemplate is a two-phase spec (SNST -> MNST in one screening role,
// SNST failures routed to breakfix). %s takes the bindings block, so one
// template serves both the reservation-bound and the release-bound failure
// destination. The remaining verbs take the breakfix wait, MNST's launch mode
// and MNST's min_nodes
const specIntakeTemplate = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    %s
    "hold_policy": {"breakfix": {"wait_seconds": %d}},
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
            "max_test_runs": 1,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suites": ["mnst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": %q},
            "min_nodes": %d,
            "max_test_runs": 1,
            "on_pass": {"to_role": "healthy"},
        },
    ],
}

def run_tick():
    """
    Run one spec-driven engine tick over every phase.

    Returns:
        dict: launched hostnames and the tick's netted raised condition keys.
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

def tick_check(expected_launched, raised_any, not_raised):
    """
    Run one live tick and assert its summary.

    Args:
        expected_launched: list[string], hostnames the tick must have launched a test for.
        raised_any: list[string], key prefixes that must match a raised key.
        not_raised: list[string], key prefixes that must match none.
    """
    summary = run_tick()
    testing.assert(sorted(expected_launched), sorted(summary["launched"]))
    testing.assert([], summary["errors"])
    for prefix in raised_any:
        testing.assert(True, any([key.startswith(prefix) for key in summary["raised"]]))
    for prefix in not_raised:
        testing.assert(False, any([key.startswith(prefix) for key in summary["raised"]]))

def tick_loose():
    """
    Run one live tick without asserting its summary.
    """
    run_tick()

register_workflow(tick_check)
register_workflow(tick_loose)
`

const specIntakeSuiteStarlark = `
def snst_phase(node_group):
    """
    Validate a group of nodes for the SNST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {"result": True, "failure_reason": "", "failed_test": "", "repro_cmd": "", "log_path": "", "known_bad_nodes": {}}

def mnst_phase(node_group):
    """
    Validate a group of nodes for the MNST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {"result": True, "failure_reason": "", "failed_test": "", "repro_cmd": "", "log_path": "", "known_bad_nodes": {}}

screentest.validator(register_workflow(snst_phase))
screentest.validator(register_workflow(mnst_phase))
`

const specIntakeBoundBindings = `"bindings": {
        "role_bindings": {"screening": "screening_reservation", "breakfix": "breakfix_reservation", "healthy": "healthy_reservation"},
        "role_intake_policy": {"breakfix": "quiesced", "healthy": "none"},
        "notification_channel": "#screentest-spec-harness",
    },`

// specIntakePlatform records every move script, so a scenario can pin how many
// MoveNodes calls an intake costs
type specIntakePlatform struct {
	touchless.SlurmAPI
	mu      sync.Mutex
	batches [][]string
}

func (p *specIntakePlatform) RunScontrolUpdates(ctx workflow.Context, nodeIDs []string, script string, args []string, timeout time.Duration) (*command.ExecuteCommandResult, error) {
	// Replayed workflow code does not send another SSH command.
	if !workflow.IsReplaying(ctx) {
		p.mu.Lock()
		p.batches = append(p.batches, append([]string(nil), nodeIDs...))
		p.mu.Unlock()
	}
	return p.SlurmAPI.RunScontrolUpdates(ctx, nodeIDs, script, args, timeout)
}

func (p *specIntakePlatform) moves() [][]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([][]string(nil), p.batches...)
}

func newSpecIntakeSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResBreakfix, specSimResHealthy)
}

func setupSpecIntakeEnv(t *testing.T, sim *specSimCluster, bindings string, recorder *specSimNotificationRecorder) (*TestEnvironment, *specIntakePlatform) {
	t.Helper()
	return setupSpecIntakeEnvWithMNST(t, sim, bindings, recorder, specIntakeWaitSeconds, "available", 1)
}

// setupSpecIntakeEnvWithMNST also takes MNST's launch mode and min_nodes, so a
// scenario can make a domain hold for its away member, or need it to launch
func setupSpecIntakeEnvWithMNST(t *testing.T, sim *specSimCluster, bindings string, recorder *specSimNotificationRecorder, waitSeconds int, mnstMode string, mnstMinNodes int) (*TestEnvironment, *specIntakePlatform) {
	t.Helper()
	platform := &specIntakePlatform{}
	env := setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix", "healthy"),
		wrapPlatform: func(api touchless.SlurmAPI) touchless.SlurmAPI {
			platform.SlurmAPI = api
			return platform
		},
		notifications: recorder,
		scripts: []specSimScript{
			{name: specIntakeEngineScript, source: fmt.Sprintf(specIntakeTemplate, bindings, waitSeconds, mnstMode, mnstMinNodes)},
			{name: specSimNodeSuiteScript, source: specIntakeSuiteStarlark},
		},
	})
	return env, platform
}

func specIntakeTick(t *testing.T, env *TestEnvironment, launched, raisedAny, notRaised []string) {
	t.Helper()
	for _, list := range []*[]string{&launched, &raisedAny, &notRaised} {
		if *list == nil {
			*list = []string{}
		}
	}
	run := runSpecSimEntry(env, "tick_check", map[string]any{
		"expected_launched": launched,
		"raised_any":        raisedAny,
		"not_raised":        notRaised,
	})
	if run == nil {
		t.Fatal("tick_check run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_check: %v", err)
	}
}

func specIntakeLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

// the all-nodes filter keeps today's population: only the bound reservations'
// members, so a free node outside them is never pulled in
func TestMCSSpecPipelineIntakeAllNodesFilterTouchesNothingOutsideBoundReservations(t *testing.T) {
	t.Parallel()

	sim := newSpecIntakeSim(t)
	free, held, member := "alldom-freea", "alldom-helda", "alldom-membera"
	sim.addNode(t, free, "alldom", "")
	sim.addNode(t, held, "alldom", "someone_elses_reservation")
	sim.addNode(t, member, "alldom", specSimResScreening)
	env, platform := setupSpecIntakeEnv(t, sim, specIntakeBoundBindings, nil)
	SeedRegistryNodes(t, env, free, held, member)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	specIntakeTick(t, env, []string{member}, nil, nil)

	if got := sim.reservationsOf(t, free); len(got) != 0 {
		t.Errorf("node %s: reservations = %v, want none", free, got)
	}
	sim.requireOnlyReservation(t, held, "someone_elses_reservation")
	if moves := platform.moves(); len(moves) != 0 {
		t.Errorf("move calls = %v, want none", moves)
	}
	for _, node := range []string{free, held} {
		if got := specSimAllTransitionCount(t, env, node); got != 0 {
			t.Errorf("node %s: recorded %d transitions, want 0", node, got)
		}
	}
}

// a listed node that passed every phase owes nothing: it is never moved and
// never recorded, whatever breakfix trace it also carries
func TestMCSSpecPipelineIntakeGraduatedListedNodeIsLeftAlone(t *testing.T) {
	t.Parallel()

	sim := newSpecIntakeSim(t)
	node := "graduated-node1"
	sim.addNode(t, node, "graduated", "")
	env, platform := setupSpecIntakeEnv(t, sim, specIntakeBoundBindings, nil)
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, node)
	passedAt := time.Now().Add(-2 * time.Hour)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{node}, "graduated", screentesthistory.EventTypePassed, passedAt, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, "graduated", screentesthistory.EventTypePassed, passedAt.Add(time.Minute), 1)
	// the breakfix trace proves graduation outranks it, not that the node
	// never reached the ladder
	specSimSeedRemediationEvent(t, env, node, history.ENTERED_BREAKFIX, time.Now().Add(-time.Hour))

	specIntakeLooseTick(t, env)

	if got := sim.reservationsOf(t, node); len(got) != 0 || len(platform.moves()) != 0 {
		t.Errorf("node %s: reservations = %v moves = %v, want none: a graduate owes nothing", node, got, platform.moves())
	}
	if got := specSimAllTransitionCount(t, env, node); got != 0 {
		t.Errorf("node %s: recorded %d transitions, want 0", node, got)
	}
}

// ---- provider repair away from every pipeline role --------------------------

// specIntakeParking is where breakfix parks a node for a provider power cycle:
// a reservation no role binds, or no reservation at all
type specIntakeParking struct {
	name        string
	reservation string
}

// the reservation breakfix parks a node in for a provider cycle; no role binds it
const specIntakeUnboundReservation = "provider_repair_reservation"

// the empty parking is the shape the engine places in repair
var specIntakeParkings = []specIntakeParking{
	{name: "no reservation", reservation: ""},
}

// swapReservation is breakfix's add-then-remove move: the node holds both
// reservations between the two calls and ends in only the target, or in none
func (p specIntakeParking) swapReservation(t *testing.T, sim *specSimCluster, node, from, to string) {
	t.Helper()
	if to != "" {
		sim.joinReservation(t, node, to)
	}
	if from != "" {
		sim.scontrol(t, node, fmt.Sprintf("scontrol update reservation=%s nodes-=%s", from, node))
	}
	if got := sim.reservationsOf(t, node); to == "" && len(got) != 0 || to != "" && (len(got) != 1 || got[0] != to) {
		t.Fatalf("node %s: reservations = %v after the swap, want %q only", node, got, to)
	}
}

// a node that failed SNST sits in the failure destination, then breakfix takes
// it out of every reservation for a provider power cycle. Its domain keeps
// waiting for it: no launch, no overdue or shortfall notice, nothing moved or
// recorded. It comes back inside the wait (attested exit, no
// reservation, undrained and idle), intake pulls it into the role of the phase
// it owes, and the domain launches whole
func TestMCSSpecPipelineIntakeProviderRepairReturnWithinGraceRejoinsGroup(t *testing.T) {
	t.Parallel()

	for _, parking := range specIntakeParkings {
		parking := parking
		t.Run(parking.name, func(t *testing.T) {
			t.Parallel()

			sim := newSpecIntakeSim(t)
			away, peer := "rmadom-nodea", "rmadom-nodeb"
			sim.addNode(t, away, "rmadom", specSimResScreening)
			sim.addNode(t, peer, "rmadom", specSimResScreening)
			recorder := &specSimNotificationRecorder{}
			// MNST needs both members, so the domain cannot launch without the away one
			env, platform := setupSpecIntakeEnvWithMNST(t, sim, specIntakeBoundBindings, recorder, specIntakeWaitSeconds, "available", 2)
			SeedRegistryNodes(t, env, away, peer)
			scopeSpecSimPipeline(t, env, away+","+peer)
			base := time.Now()
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{away}, "rmadom", screentesthistory.EventTypeFailed, base, 1)
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{peer}, "rmadom", screentesthistory.EventTypePassed, base, 1)
			waiting := []string{"insufficient_nodes", "group_needs_review", "participant_overdue"}

			// the failure routes to breakfix; the domain waits on it
			specIntakeTick(t, env, nil, nil, waiting)
			sim.requireOnlyReservation(t, away, specSimResBreakfix)
			requireSpecSimLastTransition(t, env, away, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST)
			routedTransitions := specSimAllTransitionCount(t, env, away)
			movesAfterRouting := len(platform.moves())

			// breakfix accepts the node, drains it and parks it for the power cycle
			specSimSeedRemediationEvent(t, env, away, history.ENTERED_BREAKFIX, base.Add(time.Second))
			sim.drainNode(t, away, "breakfix: provider power cycle")
			parking.swapReservation(t, sim, away, specSimResBreakfix, parking.reservation)

			// parked, the node is under repair: the engine neither moves nor records it
			for range 2 {
				specIntakeTick(t, env, nil, nil, waiting)
				sim.requireOnlyReservation(t, peer, specSimResScreening)
				if got := len(platform.moves()); got != movesAfterRouting {
					t.Fatalf("move calls = %d, want %d: the engine leaves a node in repair where it is", got, movesAfterRouting)
				}
				if got := specSimAllTransitionCount(t, env, away); got != routedTransitions {
					t.Fatalf("node %s: transitions = %d, want %d: waiting records nothing", away, got, routedTransitions)
				}
			}
			requireSpecSimLastTransition(t, env, away, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST)

			// the power cycle is done: breakfix swaps it back into its own reservation
			parking.swapReservation(t, sim, away, parking.reservation, specSimResBreakfix)
			specIntakeTick(t, env, nil, nil, waiting)
			sim.requireOnlyReservation(t, away, specSimResBreakfix)

			// then exits it to production: attestation, resume, every reservation removed
			specSimSeedRemediationEvent(t, env, away, history.EXITED_BREAKFIX, base.Add(2*time.Second))
			sim.resumeNode(t, away)
			sim.moveNode(t, away, "")
			if got := sim.reservationsOf(t, away); len(got) != 0 || sim.isDrained(t, away) || sim.slurmState(t, away) != mcs.SlurmIdle {
				t.Fatalf("node %s: reservations = %v drained = %v state = %v, want none, undrained and idle",
					away, got, sim.isDrained(t, away), sim.slurmState(t, away))
			}

			// intake pulls it into the role of MNST, the phase its credited failure
			// leaves owed; nothing launches until the next tick finds it there
			specIntakeTick(t, env, nil, nil, waiting)
			sim.requireOnlyReservation(t, away, specSimResScreening)
			if got := specSimTransitionCount(t, env, away, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 1 {
				t.Errorf("node %s: MOVED rows at MNST = %d, want exactly 1: the credit settles SNST", away, got)
			}
			moves := platform.moves()
			if len(moves) != movesAfterRouting+1 || len(moves[len(moves)-1]) != 1 || moves[len(moves)-1][0] != away {
				t.Errorf("move calls = %v, want one more call carrying only %s", moves, away)
			}

			specIntakeTick(t, env, []string{away, peer}, nil, waiting)
			for _, node := range []string{away, peer} {
				requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
			}
			if posts := recorder.raisesWithPrefix(""); len(posts) != 0 {
				t.Errorf("posted notices = %+v, want none across the journey", posts)
			}
		})
	}
}

// the same repair, but the node stays away past the breakfix wait: inside it
// the domain holds, past it the node is judged overdue, the notice names it,
// and the domain launches with the rest at a quorum they still meet
func TestMCSSpecPipelineIntakeProviderRepairOutlivingTheWaitGoesOverdue(t *testing.T) {
	t.Parallel()

	for _, parking := range specIntakeParkings {
		parking := parking
		t.Run(parking.name, func(t *testing.T) {
			t.Parallel()

			sim := newSpecIntakeSim(t)
			away, peerA, peerB := "rmalatedom-nodea", "rmalatedom-nodeb", "rmalatedom-nodec"
			sim.addNode(t, away, "rmalatedom", specSimResScreening)
			sim.addNode(t, peerA, "rmalatedom", specSimResScreening)
			sim.addNode(t, peerB, "rmalatedom", specSimResScreening)
			recorder := &specSimNotificationRecorder{}
			// all_or_nothing holds the domain for its away member; the two present
			// members meet MNST's quorum without it
			env, platform := setupSpecIntakeEnvWithMNST(t, sim, specIntakeBoundBindings, recorder, specIntakeWaitSeconds, "all_or_nothing", 2)
			SeedRegistryNodes(t, env, away, peerA, peerB)
			scopeSpecSimPipeline(t, env, strings.Join([]string{away, peerA, peerB}, ","))
			base := time.Now()
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{away}, "rmalatedom", screentesthistory.EventTypeFailed, base, 1)
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{peerA}, "rmalatedom", screentesthistory.EventTypePassed, base, 1)
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{peerB}, "rmalatedom", screentesthistory.EventTypePassed, base, 1)
			waiting := []string{"insufficient_nodes", "group_needs_review", "participant_overdue"}

			// the engine's own routing record is what lets it find the node once
			// it sits in no reservation
			specIntakeTick(t, env, nil, nil, waiting)
			sim.requireOnlyReservation(t, away, specSimResBreakfix)
			routedTransitions := specSimAllTransitionCount(t, env, away)

			specSimSeedRemediationEvent(t, env, away, history.ENTERED_BREAKFIX, time.Now())
			sim.drainNode(t, away, "breakfix: provider power cycle")
			parking.swapReservation(t, sim, away, specSimResBreakfix, parking.reservation)
			movesBefore := len(platform.moves())

			// inside the wait the domain holds even though two members already meet the quorum
			specIntakeTick(t, env, nil, nil, waiting)

			// the node stays parked past the wait: its run and entry are backdated
			// past it instead of waiting the wait out
			const wait = specIntakeWaitSeconds * time.Second
			backdateSpecIntakeRepair(t, env, away, time.Now().Add(-3*wait), time.Now().Add(-2*wait))

			overdueKey := "participant_overdue/SNST/rmalatedom"
			specIntakeTick(t, env, []string{peerA, peerB}, []string{overdueKey}, []string{"insufficient_nodes", "group_needs_review"})
			sends := recorder.raisesFor(overdueKey)
			if len(sends) != 1 || len(sends[0].Hostnames) != 1 || sends[0].Hostnames[0] != away {
				t.Fatalf("posted overdue notices = %+v, want exactly one naming %s", sends, away)
			}
			if !strings.Contains(sends[0].Reason, "outlived the repair wait") {
				t.Errorf("notice reason = %q, want it to say the repair outlived the wait", sends[0].Reason)
			}
			requireSpecSimNotificationStanding(t, env, overdueKey, []string{away})

			// the overdue node is left where it is and recorded nowhere new; the rest run
			if got := len(platform.moves()); got != movesBefore {
				t.Errorf("move calls = %d, want %d: an overdue node is never moved", got, movesBefore)
			}
			if got := specSimAllTransitionCount(t, env, away); got != routedTransitions {
				t.Errorf("node %s: transitions = %d, want %d: the overdue notice speaks for it", away, got, routedTransitions)
			}
			for _, node := range []string{peerA, peerB} {
				requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
			}
		})
	}
}

// backdateSpecIntakeRepair moves a node's last run and its breakfix entry
// attestation back, so a scenario crosses the repair wait without sleeping
// through it. The entry stays newer than the run, because an older one
// anchors nothing
func backdateSpecIntakeRepair(t *testing.T, env *TestEnvironment, hostname string, ranAt, enteredAt time.Time) {
	t.Helper()
	ctx := specSimTenantContext(t)
	if _, err := env.Pool.Exec(ctx, `
		UPDATE screentest_history SET occurred_at = @occurred_at
		WHERE tenant_uuid = @tenant_uuid AND hostname = @hostname`,
		pgx.NamedArgs{"occurred_at": ranAt.UTC(), "tenant_uuid": tenant.DefaultTenantUUID, "hostname": hostname}); err != nil {
		t.Fatalf("backdate runs for %s: %v", hostname, err)
	}
	if _, err := env.Pool.Exec(ctx, `
		UPDATE node_history SET occurred_at = @occurred_at
		WHERE tenant_uuid = @tenant_uuid AND hostname = @hostname AND event_type = @event_type`,
		pgx.NamedArgs{"occurred_at": enteredAt.UTC(), "tenant_uuid": tenant.DefaultTenantUUID, "hostname": hostname, "event_type": history.ENTERED_BREAKFIX}); err != nil {
		t.Fatalf("backdate entry for %s: %v", hostname, err)
	}
}

// a node parked in a reservation no role binds is judged vanished, so the peers
// launch on the first tick: no repair wait applies to it, no overdue is raised,
// and the node is neither moved nor recorded
func TestMCSSpecPipelineIntakeRmaParkedNodeGetsNoWaitAndNoOverdue(t *testing.T) {
	t.Parallel()

	sim := newSpecIntakeSim(t)
	away, peerA, peerB := "rmanowaitdom-nodea", "rmanowaitdom-nodeb", "rmanowaitdom-nodec"
	sim.addNode(t, away, "rmanowaitdom", specSimResBreakfix)
	sim.addNode(t, peerA, "rmanowaitdom", specSimResScreening)
	sim.addNode(t, peerB, "rmanowaitdom", specSimResScreening)
	recorder := &specSimNotificationRecorder{}
	// a wait long enough that a launch on the first tick cannot be a lapsed one
	const waitSeconds = 3600
	env, platform := setupSpecIntakeEnvWithMNST(t, sim, specIntakeBoundBindings, recorder, waitSeconds, "all_or_nothing", 2)
	SeedRegistryNodes(t, env, away, peerA, peerB)
	scopeSpecSimPipeline(t, env, strings.Join([]string{away, peerA, peerB}, ","))
	base := time.Now()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{away}, "rmanowaitdom", screentesthistory.EventTypeFailed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{peerA}, "rmanowaitdom", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{peerB}, "rmanowaitdom", screentesthistory.EventTypePassed, base, 1)

	specSimSeedRemediationEvent(t, env, away, history.ENTERED_BREAKFIX, time.Now())
	sim.drainNode(t, away, "breakfix: provider power cycle")
	specIntakeParking{reservation: specIntakeUnboundReservation}.swapReservation(t, sim, away, specSimResBreakfix, specIntakeUnboundReservation)
	movesBefore := len(platform.moves())

	specIntakeTick(t, env, []string{peerA, peerB}, nil, []string{"participant_overdue", "insufficient_nodes", "group_needs_review"})
	if posts := recorder.raisesWithPrefix(""); len(posts) != 0 {
		t.Errorf("posted notices = %+v, want none", posts)
	}
	sim.requireOnlyReservation(t, away, specIntakeUnboundReservation)
	if got := len(platform.moves()); got != movesBefore {
		t.Errorf("move calls = %d, want %d: an ignored node is never moved", got, movesBefore)
	}
	if got := specSimAllTransitionCount(t, env, away); got != 0 {
		t.Errorf("node %s: transitions = %d, want 0: an ignored node is recorded nowhere", away, got)
	}
	for _, node := range []string{peerA, peerB} {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
}
