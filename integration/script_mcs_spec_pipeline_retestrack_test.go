// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MCS scenario family for retest_phase at a rack-grouped phase: a returnee
// reruns its own rack's phase and nothing else. The screentest module and its
// store are REAL; the platform half performs against MCS cluster state. The
// spec runs under the spec pipeline scope, the only one whose phase list
// carries the rack phase.

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// specRetestRackTemplate is SNST (node) -> FAST_IN_RACK (rack, retest_phase) -> MNST
// (domain): the retest scope is the rack, and no later phase groups finer
const specRetestRackTemplate = `
SPEC = {
    "name": "e2e_touchless_spec_pipeline",
%s
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
        "rckst": {"script_name": "node_suite.star", "workflow_name": "rckst_phase"},
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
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
            "on_pass": {"to": "FAST_IN_RACK", "via": "history"},
        },
        {
            "name": "FAST_IN_RACK",
            "role": "screening",
            "suites": ["rckst"],
            "grouping": {"unit": "rack"},
            "launch": {"unit": "rack", "mode": "available"},
            "min_nodes": 2,
            "max_test_runs": 3,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "retest_phase"}},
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

def run_tick():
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
    Run one live tick and assert its launches exactly and its raised keys by
    prefix.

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

func newSpecRetestRackSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResBreakfix)
}

func setupSpecRetestRackEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix"),
		scripts: []specSimScript{
			{name: specRackEngineScript, source: fmt.Sprintf(specRetestRackTemplate, specSimBindingsBlock(t, "screening", "breakfix"))},
			{name: specSimNodeSuiteScript, source: specRackSuiteStarlark},
		},
	})
}

func specRetestRackEntry(t *testing.T, env *TestEnvironment, entry string, args map[string]any) {
	t.Helper()
	run := env.RunWorkflow(pipeline.TouchlessPipelineScriptName, pipeline.TouchlessPipelineSpecEntrypointName,
		map[string]any{"entry": entry, "args": args})
	if run == nil {
		t.Fatalf("%s run was nil", entry)
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("%s: %v", entry, err)
	}
}

func specRetestRackTick(t *testing.T, env *TestEnvironment, launched, raisedAny, notRaised []string) {
	t.Helper()
	specRetestRackEntry(t, env, "tick_check", map[string]any{
		"expected_launched": append([]string{}, launched...),
		"raised_any":        append([]string{}, raisedAny...),
		"not_raised":        append([]string{}, notRaised...),
	})
}

func specRetestRackLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	specRetestRackEntry(t, env, "tick_loose", map[string]any{})
}

// specRetestRackReturnNode performs the breakfix exit choreography:
// reservation swap, resume, then the attestation
func specRetestRackReturnNode(t *testing.T, sim *specSimCluster, env *TestEnvironment, hostname string, at time.Time) {
	t.Helper()
	sim.moveNode(t, hostname, specSimResScreening)
	sim.resumeNode(t, hostname)
	specSimSeedRemediationEvent(t, env, hostname, history.EXITED_BREAKFIX, at)
}

// specRetestRackReset is one RESET marker the engine wrote
type specRetestRackReset struct {
	node, domain, rack string
}

// specRetestRackResets reads the engine's RESET markers at FAST_IN_RACK
func specRetestRackResets(t *testing.T, env *TestEnvironment) []specRetestRackReset {
	t.Helper()
	scope := pipeline.TouchlessPipelineSpecScope()
	rows, err := env.Pool.Query(specSimTenantContext(t), `
		SELECT datacenter_node_id, COALESCE(domain_name, ''), COALESCE(rack_name, '')
		FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3
		  AND transition_type = 'RESET' AND phase = $4 AND created_by = 'touchless-engine'
		ORDER BY datacenter_node_id`,
		tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, string(phaseRCKST))
	if err != nil {
		t.Fatalf("read reset markers: %v", err)
	}
	defer rows.Close()
	var out []specRetestRackReset
	for rows.Next() {
		var r specRetestRackReset
		if err := rows.Scan(&r.node, &r.domain, &r.rack); err != nil {
			t.Fatalf("scan reset marker: %v", err)
		}
		out = append(out, r)
	}
	return out
}

// specRetestRackFixture is dom1 with two racks of two nodes: every node
// passed SNST; rack1's first node exhausted FAST_IN_RACK and routed to breakfix while
// the rest passed it
func specRetestRackFixture(t *testing.T) (sim *specSimCluster, env *TestEnvironment, rack1, rack2 []string) {
	t.Helper()
	sim = newSpecRetestRackSim(t)
	rack1 = addSpecSimRack(t, sim, "dom1", "rack1", specSimResScreening, 2)
	rack2 = addSpecSimRack(t, sim, "dom1", "rack2", specSimResScreening, 2)
	all := append(slices.Clone(rack1), rack2...)
	env = setupSpecRetestRackEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipelineForScope(t, env, specRackScope, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecRackSNSTPass(t, env, all, base)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specRackRCKST, rack1[:1], "rack1", screentesthistory.EventTypeFailed, base, 3)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specRackRCKST, rack1[1:], "rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specRackRCKST, rack2, "rack2", screentesthistory.EventTypePassed, base, 1)
	specRetestRackLooseTick(t, env)
	return sim, env, rack1, rack2
}

// TestMCSSpecPipelineRetestRackResetsOnlyTheRack: a rack member exits
// breakfix inside its wait; the reset covers its own rack alone, its marker
// rows name the rack and its domain, and the other rack is neither reset nor
// rerun. The rack then reruns FAST_IN_RACK as one unit.
func TestMCSSpecPipelineRetestRackResetsOnlyTheRack(t *testing.T) {
	t.Parallel()

	sim, env, rack1, rack2 := specRetestRackFixture(t)
	dead := rack1[0]
	sim.requireOnlyReservation(t, dead, specSimResBreakfix)
	if rows := specRetestRackResets(t, env); len(rows) != 0 {
		t.Fatalf("reset markers before any return = %+v, want none", rows)
	}

	specRetestRackReturnNode(t, sim, env, dead, time.Now())
	specRetestRackLooseTick(t, env)
	sim.requireOnlyReservation(t, dead, specSimResScreening)
	resets := specRetestRackResets(t, env)
	if len(resets) != len(rack1) {
		t.Fatalf("reset markers = %+v, want one per rack1 member", resets)
	}
	for _, reset := range resets {
		if !slices.Contains(rack1, reset.node) || reset.rack != "rack1" || reset.domain != "dom1" {
			t.Errorf("reset marker = %+v, want a rack1 member named for rack1 and dom1", reset)
		}
	}
	for _, node := range rack2 {
		if slices.ContainsFunc(resets, func(r specRetestRackReset) bool { return r.node == node }) {
			t.Errorf("rack2 node %s was reset by a rack1 return", node)
		}
	}
	if got := specSimTransitionCountForScope(t, env, specRackScope, dead, pipeline.NodeTransitionRoutedToBreakfix, phaseRCKST); got != 1 {
		t.Errorf("returnee ROUTED_TO_BREAKFIX rows = %d, want 1: the reset defers it, no second routing", got)
	}

	// the rack reruns FAST_IN_RACK; rack2 launches nothing
	specRetestRackTick(t, env, rack1, nil, nil)
	for _, node := range rack2 {
		if got := specSimTransitionCountForScope(t, env, specRackScope, node, pipeline.NodeTransitionPhaseStarted, phaseRCKST); got != 0 {
			t.Errorf("rack2 node %s FAST_IN_RACK PHASE_STARTED rows = %d, want 0: its rack was never reset", node, got)
		}
	}
}

// TestMCSSpecPipelineRetestRackFailedRetestHoldsTheRack: the returnee fails
// FAST_IN_RACK again after the engine's own reset; the rack parks on a review that
// names it, the returnee is not routed a second time, and the other rack
// stays untouched.
func TestMCSSpecPipelineRetestRackFailedRetestHoldsTheRack(t *testing.T) {
	t.Parallel()

	sim, env, rack1, rack2 := specRetestRackFixture(t)
	dead := rack1[0]
	specRetestRackReturnNode(t, sim, env, dead, time.Now())
	specRetestRackLooseTick(t, env)

	// the rerun fails again after the reset's cutoff
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specRackRCKST, []string{dead}, "rack1", screentesthistory.EventTypeFailed, time.Now().Add(time.Minute), 3)
	reviewKey := "group_needs_review/FAST_IN_RACK/rack1"
	specRetestRackTick(t, env, nil, []string{reviewKey}, []string{"group_needs_review/FAST_IN_RACK/rack2"})
	if got := specSimTransitionCountForScope(t, env, specRackScope, dead, pipeline.NodeTransitionRoutedToBreakfix, phaseRCKST); got != 1 {
		t.Errorf("returnee ROUTED_TO_BREAKFIX rows = %d, want 1: the failed retest parks, it never routes again", got)
	}
	if resets := specRetestRackResets(t, env); len(resets) != len(rack1) {
		t.Errorf("reset markers = %+v, want the one rack1 reset and no second", resets)
	}
	for _, node := range rack2 {
		if got := specSimTransitionCountForScope(t, env, specRackScope, node, pipeline.NodeTransitionPhaseStarted, phaseRCKST); got != 0 {
			t.Errorf("rack2 node %s FAST_IN_RACK PHASE_STARTED rows = %d, want 0", node, got)
		}
	}
}
