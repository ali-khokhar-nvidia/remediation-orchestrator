// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MCS scenario family for the spec-driven touchless engine: the exclusion
// owner invariant. A node discover_and_classify EXCLUDES (in its role, not
// launchable this tick — here DOWN) is excluded from every later step of the
// same tick: never launched, never counted toward quorum, never makes its
// group owe the phase (no insufficient_nodes shortfall, no withhold on its
// account), never stranded or parked, never keeps passed peers from
// graduating, never triggers a review. Its only trace is its EXCLUDED
// transition record, and the exclusion kinds it raises are data-only — the
// operator channel never hears about it.
//
// The spec is a two-phase cut of the template (SNST graduates by move into
// the multirack role, MNST graduates to healthy; MNST launches
// all_or_nothing as the template's does), so the excluded node and the peers
// it must not hold back sit in different roles and one phase's exclusion
// cannot leak into the other through shared discovery.
//
// The shared harness lives in spec_pipeline_sim.go (the integration library
// every per-file target embeds); this file keeps the engine spec, the suite
// stubs, and the exclusion scenarios.

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const specExclEngineScript = "e2e_spec_pipeline_exclusion_engine.star"

// specExclEngineTemplate takes the bindings block, SNST's edge into MNST,
// MNST's role, then MNST's min_nodes. stagger_seconds is omitted (default 0): these scenarios do not
// measure pacing
const specExclEngineTemplate = `
SPEC = {
    "name": "e2e_touchless_pipeline",
%s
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
            "grouping": {"unit": "node"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 1,
            "max_test_runs": 1,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "%s"},
        },
        {
            "name": "MNST",
            "role": "%s",
            "suites": ["mnst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": %d,
            "max_test_runs": 3,
            "on_pass": {"to_role": "healthy"},
        },
    ],
}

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
    Run one tick under a fresh pipeline run and assert its whole summary.

    One assertion over the whole summary, so a mismatch reports every
    field's diff at once instead of stopping at the first; testing.assert
    labels its first argument "expected"

    Args:
        expected_launched: list[string], hostnames the tick must have launched a test for.
        expected_withheld: list[string], phase:group labels the readiness gates must have withheld.
        expected_raised: list[string], condition keys the tick must have raised after netting.
    """
    summary = run_tick()
    got = {
        "launched": sorted(summary["launched"]),
        "withheld": sorted(summary["withheld"]),
        "raised": sorted(summary["raised"]),
        "errors": summary["errors"],
    }
    want = {
        "launched": sorted(expected_launched),
        "withheld": sorted(expected_withheld),
        "raised": sorted(expected_raised),
        "errors": [],
    }
    testing.assert(want, got)

register_workflow(tick_expect)
`

// specExclSuiteStarlark registers always-passing SNST/MNST validators; the
// scenarios' prior evidence is seeded, so every launched run passes
const specExclSuiteStarlark = `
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

const specExclDomain = "dom1"

// ---- MCS-backed platform half ------------------------------------------------

func newSpecExclSim(t *testing.T) *specSimCluster {
	t.Helper()
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix, specSimResHealthy)
}

// specExclShape is where MNST runs, how SNST's passers reach it, and the
// roles the spec binds
type specExclShape struct {
	snstVia  string
	mnstRole string
	roles    []string
}

var (
	specExclMoveShape    = specExclShape{snstVia: "move", mnstRole: "multirack", roles: []string{"screening", "multirack", "breakfix", "healthy"}}
	specExclOneRoleShape = specExclShape{snstVia: "history", mnstRole: "screening", roles: []string{"screening", "breakfix", "healthy"}}
)

// setupSpecExclEnv wires the notification recorder in every scenario: the
// data-only half of the invariant is asserted at the module seam
func setupSpecExclEnv(t *testing.T, sim *specSimCluster, shape specExclShape, mnstMin int, recorder *specSimNotificationRecorder) *TestEnvironment {
	t.Helper()
	roles := shape.roles
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, roles...),
		scripts: []specSimScript{
			{name: specExclEngineScript, source: fmt.Sprintf(specExclEngineTemplate, specSimBindingsBlock(t, roles...), shape.snstVia, shape.mnstRole, mnstMin)},
			{name: specSimNodeSuiteScript, source: specExclSuiteStarlark},
		},
		notifications: recorder,
	})
}

// ---- tick driver ----------------------------------------------------------------

// runSpecExclTick reports a summary mismatch with Errorf so the scenario's
// store assertions still run and report alongside it
func runSpecExclTick(t *testing.T, env *TestEnvironment, launched, withheld, raised []string) {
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
		t.Errorf("tick_expect: %v", err)
	}
}

// ---- invariant assertions ---------------------------------------------------------

type specExclRow struct {
	transition pipeline.NodeTransitionType
	phase      pipeline.PhaseType
	reasonCode pipeline.ReasonCodeType
	reason     string
}

// specExclRows reads one node's whole transition stream with reason codes,
// oldest first; no library helper returns the code
func specExclRows(t *testing.T, env *TestEnvironment, node string) []specExclRow {
	t.Helper()
	scope := pipeline.TouchlessPipelineScope()
	rows, err := env.Pool.Query(specSimTenantContext(t), `
		SELECT transition_type, phase, reason_code, COALESCE(reason, '')
		FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3 AND datacenter_node_id = $4
		ORDER BY id`,
		tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, node)
	if err != nil {
		t.Fatalf("read transition rows for %s: %v", node, err)
	}
	defer rows.Close()
	out := make([]specExclRow, 0)
	for rows.Next() {
		var transition, phase, reasonCode, reason string
		if err := rows.Scan(&transition, &phase, &reasonCode, &reason); err != nil {
			t.Fatalf("scan transition row for %s: %v", node, err)
		}
		out = append(out, specExclRow{
			transition: pipeline.NodeTransitionType(transition), phase: pipeline.PhaseType(phase),
			reasonCode: pipeline.ReasonCodeType(reasonCode), reason: reason,
		})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read transition rows for %s: %v", node, err)
	}
	return out
}

// expectOnlyExcluded pins the excluded node's one trace: exactly one EXCLUDED
// row at the phase that excluded it, coded SLURM_UNHEALTHY with the DOWN
// state named (every caller's node is DOWN; M:2009-2019), no other row of
// any kind, and the projection parked at that phase
func expectOnlyExcluded(t *testing.T, env *TestEnvironment, node string, phase pipeline.PhaseType) {
	t.Helper()
	rows := specExclRows(t, env, node)
	if len(rows) != 1 {
		t.Errorf("excluded node %s: transition rows = %+v, want exactly one EXCLUDED at %s", node, rows, phase)
		return
	}
	row := rows[0]
	if row.transition != pipeline.NodeTransitionExcluded || row.phase != phase {
		t.Errorf("excluded node %s: only row is %s at %s (%q), want EXCLUDED at %s", node, row.transition, row.phase, row.reason, phase)
	}
	if row.reasonCode != pipeline.ReasonCodeSlurmUnhealthy {
		t.Errorf("excluded node %s: EXCLUDED reason code = %s, want SLURM_UNHEALTHY", node, row.reasonCode)
	}
	if !strings.Contains(row.reason, "DOWN") {
		t.Errorf("excluded node %s: EXCLUDED reason %q, want the DOWN state named", node, row.reason)
	}
	requireSpecSimExcludedProjection(t, env, node, phase)
}

// expectNoOperatorNoticeFor pins the data-only half: no review or scarcity
// notice reached the module seam, and no send of any kind names the node
func expectNoOperatorNoticeFor(t *testing.T, recorder *specSimNotificationRecorder, node string) {
	t.Helper()
	for _, prefix := range []string{"group_needs_review/", "insufficient_nodes/"} {
		if sends := recorder.raisesWithPrefix(prefix); len(sends) > 0 {
			t.Errorf("notification sends with %s = %+v, want none", prefix, sends)
		}
	}
	for _, send := range recorder.raisesWithPrefix("") {
		if slices.Contains(send.Hostnames, node) {
			t.Errorf("notification %s names excluded node %s: %+v", send.Key, node, send)
		}
	}
}

// ---- scenarios ------------------------------------------------------------------

// TestMCSSpecPipelineExclusionDownNodeOwesNothingAtSnst: a,b,c passed SNST, d
// is DOWN with no SNST evidence (it would owe SNST if launchable). SNST judges
// d alone, and d is excluded, so it owes nothing: no withhold, no
// insufficient_nodes, no review. a,b,c graduate by move and launch MNST
// (quorum 3) the same tick
func TestMCSSpecPipelineExclusionDownNodeOwesNothingAtSnst(t *testing.T) {
	t.Parallel()

	sim := newSpecExclSim(t)
	domain := addSpecSimDomain(t, sim, specExclDomain, specSimResScreening, 4)
	passed, down := domain[:3], domain[3]
	sim.setStateOverride(t, down, []string{"DOWN"})
	recorder := &specSimNotificationRecorder{}
	env := setupSpecExclEnv(t, sim, specExclMoveShape, 3, recorder)
	SeedRegistryNodes(t, env, domain...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, passed, specExclDomain, screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

	runSpecExclTick(t, env, passed, nil, []string{"unhealthy_nodes/SNST/"})

	for _, node := range passed {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	sim.requireOnlyReservation(t, down, specSimResScreening)
	expectOnlyExcluded(t, env, down, pipeline.PhaseSNST)
	expectNoOperatorNoticeFor(t, recorder, down)
}

// TestMCSSpecPipelineExclusionExcludedMemberIsNeverStranded: a,b,c settled
// past MNST (graduated to healthy); d, the only member left owing MNST, is
// DOWN. A member owing a phase its group moved past would be stranded, but d
// is excluded, and ignored precedes every other state: no group_needs_review,
// no insufficient_nodes, no withhold.
// Rule pinned: ignored (excluded) outranks stranded; its only trace is the
// data record at the owed phase
func TestMCSSpecPipelineExclusionExcludedMemberIsNeverStranded(t *testing.T) {
	t.Parallel()

	sim := newSpecExclSim(t)
	past := make([]string, 0, 3)
	for n := 1; n <= 3; n++ {
		id := fmt.Sprintf("%s-node%d", specExclDomain, n)
		sim.addNode(t, id, specExclDomain, specSimResHealthy)
		past = append(past, id)
	}
	down := specExclDomain + "-node4"
	sim.addNode(t, down, specExclDomain, specSimResMultirack)
	sim.setStateOverride(t, down, []string{"DOWN"})
	all := append(slices.Clone(past), down)
	recorder := &specSimNotificationRecorder{}
	env := setupSpecExclEnv(t, sim, specExclMoveShape, 4, recorder)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, all, specExclDomain, screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, past, specExclDomain, screentesthistory.EventTypePassed, base, 1)

	runSpecExclTick(t, env, nil, nil, []string{"unhealthy_nodes/MNST/"})

	for _, node := range past {
		sim.requireOnlyReservation(t, node, specSimResHealthy)
	}
	sim.requireOnlyReservation(t, down, specSimResMultirack)
	expectOnlyExcluded(t, env, down, pipeline.PhaseMNST)
	expectNoOperatorNoticeFor(t, recorder, down)
}

// TestMCSSpecPipelineExclusionMixedCohortLaunchesWithoutExcluded: SNST and
// MNST share the screening role. a,b due, c passed, d DOWN. a,b launch in one
// domain dispatch without c; c owes MNST in place and waits there for a,b,
// which are due upstream and so coming (no shortfall); d is never launched
// and never counted, its trace only at SNST, the phase it owes
func TestMCSSpecPipelineExclusionMixedCohortLaunchesWithoutExcluded(t *testing.T) {
	t.Parallel()

	sim := newSpecExclSim(t)
	domain := addSpecSimDomain(t, sim, specExclDomain, specSimResScreening, 4)
	due, passed, down := domain[:2], domain[2], domain[3]
	sim.setStateOverride(t, down, []string{"DOWN"})
	recorder := &specSimNotificationRecorder{}
	env := setupSpecExclEnv(t, sim, specExclOneRoleShape, 3, recorder)
	SeedRegistryNodes(t, env, domain...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{passed}, specExclDomain, screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

	runSpecExclTick(t, env, due, []string{"MNST:" + specExclDomain}, []string{"unhealthy_nodes/SNST/"})

	for _, node := range due {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}
	sim.requireOnlyReservation(t, passed, specSimResScreening)
	for _, phase := range []pipeline.PhaseType{pipeline.PhaseSNST, pipeline.PhaseMNST} {
		if got := specSimTransitionCount(t, env, passed, pipeline.NodeTransitionPhaseStarted, phase); got != 0 {
			t.Errorf("passed node %s %s PHASE_STARTED rows = %d, want 0: it never reruns SNST and waits for a,b at MNST", passed, phase, got)
		}
	}
	sim.requireOnlyReservation(t, down, specSimResScreening)
	expectOnlyExcluded(t, env, down, pipeline.PhaseSNST)
	expectNoOperatorNoticeFor(t, recorder, down)
}
