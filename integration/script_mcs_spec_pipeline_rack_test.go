// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MCS scenario family for the touchless engine's rack grouping unit: node ->
// rack -> domain. The rack phase sits strictly inside a domain: its quorum is
// a rack's own member count, never the domain's, and on_fail stays node-only
// at every phase, the same as every other family.
//
// The screentest module and its store are REAL: evidence, receipts and
// transitions round-trip through the actual DB, while the platform half
// performs against MCS cluster state through touchless.SlurmAPI. The engine
// spec's scope identity and the seeding helpers shared with the other
// rack-grouped families live in spec_pipeline_sim.go; this file keeps the
// rack-shape scenarios.

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// specRackEngineTemplate is the spec-driven engine tick with the bindings
// block as the insert point: this family binds only the two roles it uses,
// matching the exact role_bindings coverage the siblings enforce
const specRackEngineTemplate = `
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
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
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

def run_tick():
    """
    Run one spec-driven engine tick over every phase.

    Returns:
        dict: launched hostnames and the tick's netted raised condition keys
        for the harness to assert on.
    """
    spec = touchless.resolve_spec(SPEC)
    # the harness runs this under the spec pipeline scope, the only one whose
    # phase list carries the rack phase
    tick = touchless.begin_tick(spec)
    condition_sets = []
    launched = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        condition_sets.extend([dconds, sconds, rconds, oconds])
        launched.extend(outcome.launched)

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
    return {"launched": launched, "raised": raised}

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
    testing.assert(sorted(summary["launched"]), sorted(expected_launched))
    testing.assert(sorted(summary["raised"]), sorted(expected_raised))

register_workflow(tick_expect)
`

func newSpecRackSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResBreakfix)
}

func setupSpecRackEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix"),
		scripts: []specSimScript{
			{name: specRackEngineScript, source: fmt.Sprintf(specRackEngineTemplate, specSimBindingsBlock(t, "screening", "breakfix"))},
			{name: specSimNodeSuiteScript, source: specRackSuiteStarlark},
		},
	})
}

// runSpecRackTick runs one engine tick as a registered workflow (minting a
// pipeline run requires the recorded script workflow run row only real
// workflow dispatch creates) and asserts its launches and raised keys exactly
func runSpecRackTick(t *testing.T, env *TestEnvironment, launched, raised []string) {
	t.Helper()
	if launched == nil {
		launched = []string{}
	}
	if raised == nil {
		raised = []string{}
	}
	run := env.RunWorkflow(pipeline.TouchlessPipelineScriptName, pipeline.TouchlessPipelineSpecEntrypointName, map[string]any{"entry": "tick_expect", "args": map[string]any{
		"expected_launched": launched,
		"expected_raised":   raised,
	}})
	if run == nil {
		t.Fatal("tick_expect run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_expect: %v", err)
	}
}

// TestMCSSpecPipelineRackLaunchesAtQuorumHoldsBelow pins the rack unit's
// quorum: two racks share a domain, one meets RCKST's min_nodes and one sits
// a member short. Only the rack at quorum launches; the short rack can never
// reach its own quorum, so it raises insufficient_nodes for its own sake,
// not as a byproduct of another phase's coming work
func TestMCSSpecPipelineRackLaunchesAtQuorumHoldsBelow(t *testing.T) {
	t.Parallel()

	sim := newSpecRackSim(t)
	atQuorum := addSpecSimRack(t, sim, "dom1", "rack1", specSimResScreening, 2)
	belowQuorum := addSpecSimRack(t, sim, "dom1", "rack2", specSimResScreening, 1)
	all := append(slices.Clone(atQuorum), belowQuorum...)
	env := setupSpecRackEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipelineForScope(t, env, specRackScope, pipeline.PipelineEligibleNodesFilterAllObserved)

	base := specSimEvidenceBase()
	seedSpecRackSNSTPass(t, env, all, base)

	runSpecRackTick(t, env, atQuorum, []string{"insufficient_nodes/FAST_IN_RACK/rack2"})
	for _, node := range atQuorum {
		requireSpecSimLastTransitionForScope(t, env, specRackScope, node, pipeline.NodeTransitionPhaseStarted, phaseRCKST)
	}
	for _, node := range belowQuorum {
		if got := specSimTransitionCountForScope(t, env, specRackScope, node, pipeline.NodeTransitionPhaseStarted, phaseRCKST); got != 0 {
			t.Errorf("node %s RCKST PHASE_STARTED rows = %d, want 0 while its rack sits below quorum", node, got)
		}
	}
}

// TestMCSSpecPipelineRackNodeFailureRoutesOnlyThatNode pins the node-level
// failure route inside a rack phase: one rack member exhausts its attempts
// and routes to breakfix while its rack peer's pass is recorded in place —
// only the failed node moves
func TestMCSSpecPipelineRackNodeFailureRoutesOnlyThatNode(t *testing.T) {
	t.Parallel()

	sim := newSpecRackSim(t)
	nodes := addSpecSimRack(t, sim, "dom1", "rack1", specSimResScreening, 2)
	survivor, failing := nodes[0], nodes[1]
	env := setupSpecRackEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipelineForScope(t, env, specRackScope, pipeline.PipelineEligibleNodesFilterAllObserved)

	base := specSimEvidenceBase()
	seedSpecRackSNSTPass(t, env, nodes, base)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specRackRCKST, []string{survivor}, "rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specRackRCKST, []string{failing}, "rack1", screentesthistory.EventTypeFailed, base, 3)

	runSpecRackTick(t, env, nil, []string{
		"failure_cap_exceeded/FAST_IN_RACK/rack1",
	})

	requireSpecSimLastTransitionForScope(t, env, specRackScope, failing, pipeline.NodeTransitionRoutedToBreakfix, phaseRCKST)
	if got := specSimTransitionCountForScope(t, env, specRackScope, failing, pipeline.NodeTransitionPhaseFailed, phaseRCKST); got != 1 {
		t.Errorf("failing node RCKST PHASE_FAILED rows = %d, want 1", got)
	}
	if got := specSimTransitionCountForScope(t, env, specRackScope, survivor, pipeline.NodeTransitionPhasePassed, phaseRCKST); got != 1 {
		t.Errorf("survivor RCKST PHASE_PASSED rows = %d, want 1", got)
	}
	if got := specSimTransitionCountForScope(t, env, specRackScope, survivor, pipeline.NodeTransitionRoutedToBreakfix, phaseRCKST); got != 0 {
		t.Errorf("survivor routed-to-breakfix rows = %d, want 0; only the failed node moves", got)
	}
}

// TestMCSSpecPipelineRackFullChainGraduatesByRackThenDomain runs the whole
// process live: two racks in one domain both settle RCKST, and once the
// domain's members are all present MNST launches as one domain-wide wave —
// the process graduates by rack, then by domain
func TestMCSSpecPipelineRackFullChainGraduatesByRackThenDomain(t *testing.T) {
	t.Parallel()

	sim := newSpecRackSim(t)
	rack1 := addSpecSimRack(t, sim, "dom1", "rack1", specSimResScreening, 2)
	rack2 := addSpecSimRack(t, sim, "dom1", "rack2", specSimResScreening, 2)
	all := append(slices.Clone(rack1), rack2...)
	env := setupSpecRackEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipelineForScope(t, env, specRackScope, pipeline.PipelineEligibleNodesFilterAllObserved)

	base := specSimEvidenceBase()
	seedSpecRackSNSTPass(t, env, all, base)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specRackRCKST, rack1, "rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specRackRCKST, rack2, "rack2", screentesthistory.EventTypePassed, base, 1)

	runSpecRackTick(t, env, all, nil)
	for _, node := range all {
		if got := specSimTransitionCountForScope(t, env, specRackScope, node, pipeline.NodeTransitionPhasePassed, phaseRCKST); got != 1 {
			t.Errorf("node %s RCKST PHASE_PASSED rows = %d, want 1", node, got)
		}
		requireSpecSimLastTransitionForScope(t, env, specRackScope, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
}

// TestMCSSpecPipelineRackUnlabeledNodeRefusesTheTick pins the rack unit's
// refusal of a node with no rack label: the cluster's naming gives the unit
// nothing to group it by, so the tick is refused naming the missing label and
// nothing launches, labeled peers included
func TestMCSSpecPipelineRackUnlabeledNodeRefusesTheTick(t *testing.T) {
	t.Parallel()

	sim := newSpecRackSim(t)
	labeled := addSpecSimRack(t, sim, "dom1", "rack1", specSimResScreening, 2)
	unlabeled := "dom1-norack-node1"
	sim.addNode(t, unlabeled, "dom1", specSimResScreening)
	all := append(slices.Clone(labeled), unlabeled)
	env := setupSpecRackEnv(t, sim)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipelineForScope(t, env, specRackScope, pipeline.PipelineEligibleNodesFilterAllObserved)

	seedSpecRackSNSTPass(t, env, all, specSimEvidenceBase())

	run := env.RunWorkflow(pipeline.TouchlessPipelineScriptName, pipeline.TouchlessPipelineSpecEntrypointName, map[string]any{"entry": "tick_expect", "args": map[string]any{
		"expected_launched": []string{},
		"expected_raised":   []string{},
	}})
	if run == nil {
		t.Fatal("tick_expect run was nil")
	}
	err := run.Get(env.Context(), nil)
	if err == nil || !strings.Contains(err.Error(), "has no rack label") {
		t.Fatalf("tick error = %v, want a refusal naming the missing rack label", err)
	}
	for _, node := range all {
		if got := specSimTransitionCountForScope(t, env, specRackScope, node, pipeline.NodeTransitionPhaseStarted, phaseRCKST); got != 0 {
			t.Errorf("node %s RCKST PHASE_STARTED rows = %d, want 0: a refused tick launches nothing", node, got)
		}
	}
}
