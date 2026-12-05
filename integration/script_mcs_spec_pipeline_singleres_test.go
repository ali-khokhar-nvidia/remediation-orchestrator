// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// Single-reservation pipeline scenarios on a non-BCM Slurm cluster. Every
// phase declares the same role, so one reservation backs the whole campaign:
// every passing edge is via history, the terminal phase finishes in place, and
// no tick may ever plan a placement write. The full campaign runs live here,
// beside the never-move and manager-health pins the shape makes assertable; the
// review-hold scenarios resolve an unrouted or canceled park through the
// operator's test reset. A two-role chain of its own covers the review hold's
// interaction with reconcile.
//
// The screentest module and its store are real, so evidence, receipts and
// transitions round-trip through the database, while the platform half runs
// against MCS cluster state through touchless.SlurmAPI. The shared harness
// lives in spec_pipeline_sim.go.

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const specSingleResEngineScript = "e2e_spec_pipeline_singleres_engine.star"

// specSingleResEngineTemplate is the spec-driven engine tick with the SPEC dict
// as the insert point: the scenarios vary the phase shape (the single-reservation
// chain, the stray-member two-role chain), so each states its spec whole rather
// than patching a shared one
const specSingleResEngineTemplate = `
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

// specSingleResSpecTemplate is the single-reservation chain: SNST, MNST, MRST
// and WLST all run in the screening role, every passing edge declares history,
// and the terminal phase's to_role names its own role, the finish-in-place
// shape. No phase declares an on_fail route, so exhausted failures hold where
// they stand, and with no failure destinations to cover the spec omits
// hold_policy entirely. MRST and WLST combine domains in twos and MNST, MRST
// and WLST launch all_or_nothing, so a lone domain is always partnerless there
// and scenarios that must launch carry a partner domain
const specSingleResSpecTemplate = `{
    "name": "e2e_touchless_pipeline",
    %s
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
            "on_pass": {"to": "MRST", "via": "history"},
        },
        {
            "name": "MRST",
            "role": "screening",
            "suites": ["mrst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
            "min_nodes": 4,
            "max_test_runs": 3,
            "on_pass": {"to": "WLST", "via": "history"},
        },
        {
            "name": "WLST",
            "role": "screening",
            "suites": ["wlst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
            "min_nodes": 4,
            "max_test_runs": 1,
            "on_pass": {"to_role": "screening"},
        },
    ],
}`

// specSingleResSuiteStarlark registers always-passing validators for the node
// suite; failure evidence is seeded, never produced by a validator, so every
// launched run resolves deterministically
const specSingleResSuiteStarlark = `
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

// specSingleResGroupSuiteStarlark registers the MRST and WLST validators; the
// full-campaign scenario dispatches both live over a domain pair
const specSingleResGroupSuiteStarlark = `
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

// specSingleResPlatform wraps the sim to refuse every placement write. In a
// single-reservation pipeline no tick has any business moving, draining or
// state-writing a node, so an attempted write is the scenario's failure,
// refused where it happens so the offending tick fails with the write's own
// arguments instead of surfacing later as displaced fixture state. Moves run
// as scontrol scripts, so refusing RunScontrolUpdates is what makes the write
// counter prove the never-move claim
type specSingleResPlatform struct {
	touchless.SlurmAPI
	writes atomic.Int64
}

var _ touchless.SlurmAPI = (*specSingleResPlatform)(nil)

func (p *specSingleResPlatform) BulkDrain(_ workflow.Context, nodeIDs []string, reason string) error {
	p.writes.Add(1)
	return fmt.Errorf("single-reservation pipeline attempted a drain of %v (%q)", nodeIDs, reason)
}

func (p *specSingleResPlatform) BulkSetSlurmState(_ workflow.Context, nodeIDs []string, state string) (*slurm.BulkSetSlurmStateResult, error) {
	p.writes.Add(1)
	return nil, fmt.Errorf("single-reservation pipeline attempted a state write %q on %v", state, nodeIDs)
}

func (p *specSingleResPlatform) RunScontrolUpdates(_ workflow.Context, nodeIDs []string, script string, _ []string, _ time.Duration) (*command.ExecuteCommandResult, error) {
	p.writes.Add(1)
	return nil, fmt.Errorf("single-reservation pipeline attempted scontrol updates on %v (%q)", nodeIDs, script)
}

// specSingleResBCM is the non-BCM cluster's manager-health capability with its
// consultations counted. The capability seam absorbs enablement, so the engine
// asks the manager-health question every tick even where no manager exists: a
// non-BCM cluster's answer is the wiring's all-clear, backed by no manager
// read. This stand-in holds no manager to consult, and the counter pins that
// the question itself is still asked
type specSingleResBCM struct {
	calls atomic.Int64
}

var _ touchless.BCMCapability = (*specSingleResBCM)(nil)

func (b *specSingleResBCM) UnavailableNodes(workflow.Context, []string) (map[string]string, error) {
	b.calls.Add(1)
	return nil, nil
}

// the pipeline names no role beyond screening, so the cluster declares no
// other reservation
func newSpecSingleResSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening)
}

// the screening role is the only binding, the platform seam refuses every write,
// and manager health is the counted managerless capability. The config leaves
// check_bcm off with no bcm_module named, the non-BCM cluster shape
func setupSpecSingleResEnv(t *testing.T, sim *specSimCluster) (*TestEnvironment, *specSingleResPlatform, *specSingleResBCM) {
	t.Helper()
	platform := &specSingleResPlatform{}
	bcm := &specSingleResBCM{}
	spec := fmt.Sprintf(specSingleResSpecTemplate, specSimBindingsBlock(t, "screening"))
	env := setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening"),
		wrapPlatform: func(api touchless.SlurmAPI) touchless.SlurmAPI {
			platform.SlurmAPI = api
			return platform
		},
		bcm: bcm,
		scripts: []specSimScript{
			{name: specSingleResEngineScript, source: fmt.Sprintf(specSingleResEngineTemplate, spec)},
			{name: specSimNodeSuiteScript, source: specSingleResSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specSingleResGroupSuiteStarlark},
		},
	})
	return env, platform, bcm
}

// runSpecSingleResFamilyTick runs one engine tick as a registered workflow
// (minting a pipeline run requires the recorded script workflow run row only
// real workflow dispatch creates) and asserts its launches and raised keys
// exactly
func runSpecSingleResFamilyTick(t *testing.T, env *TestEnvironment, launched, raised []string) {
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

func seedSpecSingleResEvidence(t *testing.T, env *TestEnvironment, test specSimTest, hostnames []string, domain string,
	event screentesthistory.EventType, at time.Time, runs int,
) {
	t.Helper()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, test, hostnames, domain, event, at, runs)
}

// specSingleResTransitionTypeCount counts one node's recorded transitions of
// one type across every phase, so the planned half of the never-move pin reads
// the record stream whole rather than probing phases one by one
func specSingleResTransitionTypeCount(t *testing.T, env *TestEnvironment, node string, transition pipeline.NodeTransitionType) int {
	t.Helper()
	scope := pipeline.TouchlessPipelineScope()
	var count int
	if err := env.Pool.QueryRow(specSimTenantContext(t), `
		SELECT COUNT(*)
		FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3
		  AND datacenter_node_id = $4 AND transition_type = $5`,
		tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, node, string(transition)).Scan(&count); err != nil {
		t.Fatalf("count %s rows for %s: %v", transition, node, err)
	}
	return count
}

// requireSpecSingleResNeverMoved is the campaign-wide never-move pin, both
// halves: no placement write ever reached the platform seam (the wrapper would
// have failed the offending tick, and the counter restates it), and no
// move-flavored record was ever planned into the store
func requireSpecSingleResNeverMoved(t *testing.T, env *TestEnvironment, platform *specSingleResPlatform, nodes []string) {
	t.Helper()
	if got := platform.writes.Load(); got != 0 {
		t.Errorf("platform writes = %d, want 0 across the whole campaign", got)
	}
	for _, node := range nodes {
		for _, transition := range []pipeline.NodeTransitionType{
			pipeline.NodeTransitionMovedToNextPhaseReservation,
			pipeline.NodeTransitionRoutedToBreakfix,
			pipeline.NodeTransitionRoutedToUnhealthy,
		} {
			if got := specSingleResTransitionTypeCount(t, env, node, transition); got != 0 {
				t.Errorf("node %s recorded %d %s rows, want 0 in a single-reservation pipeline", node, got, transition)
			}
		}
	}
}

// TestMCSSpecPipelineSingleReservationFullCampaignFinishesInPlace runs the
// whole chain live inside the one reservation: each tick's settled passes
// graduate the domains to the next phase via history alone, the terminal pass
// records the completion where the node stands, and a further tick over the
// finished world records nothing. MRST and WLST combine the two domains in the
// same reservation
func TestMCSSpecPipelineSingleReservationFullCampaignFinishesInPlace(t *testing.T) {
	t.Parallel()

	sim := newSpecSingleResSim(t)
	nodes := append(
		addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes),
		addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)...)
	env, platform, bcm := setupSpecSingleResEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	// every later phase's shortfall is this very tick's SNST dispatch, the
	// pipeline's own coming work, so all stay silent
	runSpecSingleResFamilyTick(t, env, nodes, nil)
	for _, node := range nodes {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}
	awaitSpecSimVerdicts(t, env, specSimSNST, nodes, screentesthistory.EventTypePassed)

	// the members' MNST launch this tick is coming work, so the later phases'
	// shortfalls stay silent
	runSpecSingleResFamilyTick(t, env, nodes, nil)
	for _, node := range nodes {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
			t.Errorf("node %s PHASE_PASSED rows at SNST = %d, want 1", node, got)
		}
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	awaitSpecSimVerdicts(t, env, specSimMNST, nodes, screentesthistory.EventTypePassed)

	runSpecSingleResFamilyTick(t, env, nodes, nil)
	for _, node := range nodes {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s PHASE_PASSED rows at MNST = %d, want 1", node, got)
		}
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMRST)
	}
	awaitSpecSimVerdicts(t, env, specSimMRST, nodes, screentesthistory.EventTypePassed)

	runSpecSingleResFamilyTick(t, env, nodes, nil)
	for _, node := range nodes {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseMRST); got != 1 {
			t.Errorf("node %s PHASE_PASSED rows at MRST = %d, want 1", node, got)
		}
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseWLST)
	}
	awaitSpecSimVerdicts(t, env, specSimWLST, nodes, screentesthistory.EventTypePassed)

	// the completion tick: the terminal pass leaves the pipeline where the node
	// stands. The completion row lands at phase NONE because the store collapses
	// exit transitions to a phase-insensitive dedup key at write time
	runSpecSingleResFamilyTick(t, env, nil, nil)
	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseWLST); got != 1 {
			t.Errorf("node %s PHASE_PASSED rows at WLST = %d, want 1", node, got)
		}
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone); got != 1 {
			t.Errorf("node %s completion (MOVED_TO_HEALTHY) rows = %d, want 1", node, got)
		}
		// the node-state projection keeps the terminal phase as the exit's place
		// in the story even though the transition row dedups at NONE
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseWLST)
	}

	// a finished node is left alone: another tick over the completed world
	// launches nothing and mints no record, since the campaign's story is
	// closed and not retold
	before := map[string]int{}
	for _, node := range nodes {
		before[node] = specSimAllTransitionCount(t, env, node)
	}
	runSpecSingleResFamilyTick(t, env, nil, nil)
	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		if got := specSimAllTransitionCount(t, env, node); got != before[node] {
			t.Errorf("node %s transition rows grew %d -> %d on a post-completion tick, want no new records", node, before[node], got)
		}
	}

	requireSpecSingleResNeverMoved(t, env, platform, nodes)
	// the health question is asked every tick even here: a non-BCM cluster
	// differs in the answer's backing (no manager read), never in whether the
	// engine asks
	if got := bcm.calls.Load(); got == 0 {
		t.Error("manager-health capability was never consulted; the seam is expected to be asked every tick")
	}
}

// ---- review holds ----------------------------------------------------------

const specStrayEngineScript = "e2e_spec_pipeline_stray_engine.star"

// specStraySpecTemplate is the stray scenarios' chain: a node-grouped entry
// phase, a domain-grouped successor in the same role (the first launch that
// must account every domain member), and a second living role whose
// reservation hosts the stray, so the scan of roles beyond the phase's own can
// see it. The terminal finishes in place; nothing routes on failure
const specStraySpecTemplate = `{
    "name": "e2e_touchless_pipeline",
    %s
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
        "wlst": {"script_name": "group_suite.star", "workflow_name": "workload_screen_test_nemo_only"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suites": ["snst"],
            "grouping": {"unit": "node"},
            "launch": {"unit": "domain", "mode": "available"},
            "max_test_runs": 1,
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
            "on_pass": {"to": "WLST", "via": "move"},
        },
        {
            "name": "WLST",
            "role": "multirack",
            "suites": ["wlst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 4,
            "max_test_runs": 1,
            "on_pass": {"to_role": "multirack"},
        },
    ],
}`

// two living roles are bound and the sim itself is the platform, so the
// reconcile move performs
func setupSpecStrayEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	spec := fmt.Sprintf(specStraySpecTemplate, specSimBindingsBlock(t, "screening", "multirack"))
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack"),
		scripts: []specSimScript{
			{name: specStrayEngineScript, source: fmt.Sprintf(specSingleResEngineTemplate, spec)},
			{name: specSimNodeSuiteScript, source: specSingleResSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specSingleResGroupSuiteStarlark},
		},
	})
}

// resetSpecSingleResTest files the operator's test-targeted reset for the given
// nodes through the same store write the reset API uses
func resetSpecSingleResTest(t *testing.T, env *TestEnvironment, phase pipeline.PhaseType, test specSimTest, nodes []string) []string {
	t.Helper()
	hostnames := make(map[string]string, len(nodes))
	for _, node := range nodes {
		hostnames[node] = node
	}
	flipped, err := pipeline.ResetPipelineTests(specSimTenantContext(t), env.Pool, "operator@example.com",
		pipeline.ResetPipelineTestsArgs{
			Scope:                   pipeline.TouchlessPipelineScope(),
			Phase:                   phase,
			Tests:                   []pipeline.ResetTest{{ScriptName: test.script, WorkflowName: test.workflow}},
			DomainName:              "nvl72rack1",
			DatacenterNodeIDs:       nodes,
			DatacenterNodeHostnames: hostnames,
			ResetAt:                 time.Now().UTC(),
			CreatedBy:               "operator@example.com",
		})
	if err != nil {
		t.Fatalf("operator test reset: %v", err)
	}
	return flipped
}

// TestMCSSpecPipelineReviewHoldResolvedByOperatorTestReset: an unrouted
// exhaustion's review hold is operator-resolvable end to end. The tick holds
// the group under its needs-review condition and mints the failed record; the
// operator's per-node test-targeted reset releases the hold, the condition
// clears, the node's evidence reads fresh, and the group launches including it
func TestMCSSpecPipelineReviewHoldResolvedByOperatorTestReset(t *testing.T) {
	t.Parallel()

	sim := newSpecSingleResSim(t)
	// one above quorum so the hold is the spec's choice, not scarcity's
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
	target := nodes[0]
	env, _, _ := setupSpecSingleResEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecSingleResEvidence(t, env, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecSingleResEvidence(t, env, specSimMNST, []string{target}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-2*time.Minute), 3)

	// MNST's review is the one notice: the successor MRST gate it blocks stays
	// silent, and no scarcity notice rides beside it
	raised := []string{"group_needs_review/MNST/nvl72rack1"}
	runSpecSingleResFamilyTick(t, env, nil, raised)
	requireSpecSimLastTransition(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST)

	if flipped := resetSpecSingleResTest(t, env, pipeline.PhaseMNST, specSimMNST, []string{target}); len(flipped) != 1 || flipped[0] != target {
		t.Fatalf("flipped = %v, want the exhausted node moved back to IN_PROGRESS", flipped)
	}

	// the reset released the hold: the whole domain launches MNST, the reviewed
	// node included with fresh attempts, and the review key clears. WLST's
	// shortfall is now that very MNST dispatch, coming work, so it stays silent
	runSpecSingleResFamilyTick(t, env, nodes, nil)
	for _, node := range nodes {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s MNST PHASE_STARTED rows after the reset = %d, want 1", node, got)
		}
	}
	requireSpecSimLastTransition(t, env, target, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
}

// TestMCSSpecPipelineReviewHeldGroupStillReconcilesStrayHome: a group
// review-held over an unrouted exhausted member does not stop reconcile from
// moving the group's owed under-cap stray home. The hold governs launching, not
// living, so the tick launches nothing, the stray's move records the reconcile
// shape, and the review raise names the group
func TestMCSSpecPipelineReviewHeldGroupStillReconcilesStrayHome(t *testing.T) {
	t.Parallel()

	sim := newSpecSimCluster(t, specSimResScreening, specSimResMultirack)
	home := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	exhausted := home[0]
	stray := "nvl72rack1-node5"
	sim.addNode(t, stray, "nvl72rack1", specSimResMultirack)
	nodes := append(slices.Clone(home), stray)
	env := setupSpecStrayEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecSingleResEvidence(t, env, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	// the review hold: one home member exhausts MNST unrouted; the stray owes
	// MNST with attempts left
	seedSpecSingleResEvidence(t, env, specSimMNST, []string{exhausted}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-2*time.Minute), 3)
	seedSpecSingleResEvidence(t, env, specSimMNST, []string{stray}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)

	// MNST's review is the one notice: WLST, MNST's successor, stays silent on
	// the exhausted prerequisite while that review stands, and no scarcity
	// notice rides beside it
	runSpecSingleResFamilyTick(t, env, nil, []string{"group_needs_review/MNST/nvl72rack1"})

	// the correction happened under the hold: the stray is home with the
	// reconcile record, and nothing launched anywhere
	sim.requireOnlyReservation(t, stray, specSimResScreening)
	reasons := specSimTransitionReasons(t, env, stray, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST)
	if len(reasons) != 1 || !strings.Contains(reasons[0], "reconciled while in role multirack") {
		t.Errorf("stray reconcile records = %q, want exactly one naming the reconcile from role multirack", reasons)
	}
	for _, node := range nodes {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("node %s launched MNST under a review hold: %d rows, want 0", node, got)
		}
	}
}

// TestMCSSpecPipelineTerminalCancelParkRaisesReview: a run canceled at the
// terminal WLST phase parks the node and the tick itself raises
// group_needs_review naming it, since no successor gate exists there to raise
// for a canceled prerequisite, while the sibling passes defer with the park.
// The operator's test-targeted reset resolves the park, the whole cohort
// relaunches WLST together with its partner domain, and the raise stops.
// WLST combines domains in twos in this shape, so the relaunch needs the
// partner domain; settled peers ride along in the relaunch
func TestMCSSpecPipelineTerminalCancelParkRaisesReview(t *testing.T) {
	t.Parallel()

	sim := newSpecSingleResSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	parked := nodes[0]
	peers := nodes[1:]
	// the partner domain owes WLST, so it waits partnerless while the park
	// holds nvl72rack1 and combines with it after the reset
	partner := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
	env, _, _ := setupSpecSingleResEnv(t, sim)
	SeedRegistryNodes(t, env, append(slices.Clone(nodes), partner...)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	// the terminal-cancel subject is WLST, so the earlier phases' passes are
	// seeded through rather than driven live
	seedSpecPassedThrough(t, env, nodes, "nvl72rack1", base, specSimSNST, specSimMNST, specSimMRST)
	seedSpecPassedThrough(t, env, partner, "nvl72rack2", base, specSimSNST, specSimMNST, specSimMRST)
	seedSpecSingleResEvidence(t, env, specSimWLST, peers, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecSingleResEvidence(t, env, specSimWLST, []string{parked}, "nvl72rack1", screentesthistory.EventTypeCanceled, base, 1)

	// two ticks: the raise stands, the park records once, and no peer completes
	// the pipeline past it
	raised := []string{"group_needs_review/WLST/nvl72rack1"}
	runSpecSingleResFamilyTick(t, env, nil, raised)
	runSpecSingleResFamilyTick(t, env, nil, raised)
	if got := specSimTransitionCount(t, env, parked, pipeline.NodeTransitionPhaseCanceled, pipeline.PhaseWLST); got != 1 {
		t.Errorf("parked node PHASE_CANCELED rows = %d, want exactly 1 across two ticks", got)
	}
	for _, peer := range peers {
		// the store forces MOVED_TO_HEALTHY to phase NONE, so counting it at
		// WLST could never be non-zero regardless of what the engine did
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone); got != 0 {
			t.Errorf("peer %s completed the pipeline past the parked member: %d rows, want 0", peer, got)
		}
	}

	// the operator resolves the park with the test-targeted reset; the canceled
	// evidence is disowned and the cohort relaunches together
	if flipped := resetSpecSingleResTest(t, env, pipeline.PhaseWLST, specSimWLST, []string{parked}); len(flipped) != 1 || flipped[0] != parked {
		t.Fatalf("flipped = %v, want the parked node reopened", flipped)
	}

	runSpecSingleResFamilyTick(t, env, append(slices.Clone(nodes), partner...), nil)
	for _, node := range nodes {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseWLST); got != 1 {
			t.Errorf("node %s WLST PHASE_STARTED rows after the reset = %d, want 1 (the cohort relaunches together)", node, got)
		}
	}
}

// TestMCSSpecPipelineMidPipelineCancelParkRaisesAtItsPhase: a run canceled at
// the non-terminal MNST phase raises group_needs_review at MNST itself, the one
// notice, while the successor gate it blocks stays silent. The raise is the
// phase's own because a via-move successor would never discover the parked
// node, so the park must not depend on who sits downstream. The operator's
// test-targeted reset resolves the park, the cohort relaunches MNST together,
// and the raise clears
func TestMCSSpecPipelineMidPipelineCancelParkRaisesAtItsPhase(t *testing.T) {
	t.Parallel()

	sim := newSpecSingleResSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	parked := nodes[0]
	peers := nodes[1:]
	env, _, _ := setupSpecSingleResEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecSingleResEvidence(t, env, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecSingleResEvidence(t, env, specSimMNST, peers, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecSingleResEvidence(t, env, specSimMNST, []string{parked}, "nvl72rack1", screentesthistory.EventTypeCanceled, base, 1)

	// two ticks: the phase's own raise stands while the successor MRST gate it
	// blocks stays silent and the park records once. A member parked for review
	// raises only the review, never insufficient_nodes
	raised := []string{"group_needs_review/MNST/nvl72rack1"}
	runSpecSingleResFamilyTick(t, env, nil, raised)
	runSpecSingleResFamilyTick(t, env, nil, raised)
	if got := specSimTransitionCount(t, env, parked, pipeline.NodeTransitionPhaseCanceled, pipeline.PhaseMNST); got != 1 {
		t.Errorf("parked node PHASE_CANCELED rows = %d, want exactly 1 across two ticks", got)
	}
	// no downstream launch check: MRST combines domains in twos and this is a
	// lone domain, so it never launches whether or not the park holds. The exact
	// empty launch list on both ticks pins only that MNST does not relaunch
	// beside the park

	// the store does not expand a test reset to the whole domain, so the
	// operator names every member: each carries the cutoff, the canceled
	// evidence is disowned, the cohort relaunches MNST together, and no review
	// key raises again. Only the parked node's state flips
	if flipped := resetSpecSingleResTest(t, env, pipeline.PhaseMNST, specSimMNST, nodes); len(flipped) != 1 || flipped[0] != parked {
		t.Fatalf("flipped = %v, want the parked node reopened", flipped)
	}

	// WLST's shortfall is this tick's own MNST relaunch, coming work, so silent
	runSpecSingleResFamilyTick(t, env, nodes, nil)
	if got := specSimTransitionCount(t, env, parked, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
		t.Errorf("parked node MNST PHASE_STARTED rows after the reset = %d, want 1", got)
	}
	// the relaunched peers record their start too: the reset's cutoff disowns
	// the wait story the successor gate wrote while the park stood, so the delta
	// rule reads no story and MNST STARTED lands instead of being dropped as a
	// backward walk
	for _, peer := range peers {
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("peer %s MNST PHASE_STARTED rows = %d, want 1 (the reset cutoff disowned its wait story)", peer, got)
		}
	}
}
