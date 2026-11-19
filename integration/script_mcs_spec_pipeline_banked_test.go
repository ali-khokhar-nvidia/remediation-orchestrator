// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// Placement and membership scenarios for the spec-driven touchless engine that
// pin behavior on its own terms: externally locked members, the breakfix
// round trip, the live classifier shapes, the trial (advisory) lane, a
// canceled test beside an exhausted sibling, and the in-place pipeline
// terminal. The screentest module and its store are real, so evidence,
// receipts, locks and transitions round-trip through the database, while the
// platform half runs against MCS cluster state. The shared harness lives in
// spec_pipeline_sim.go.

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const specBankedEngineScript = "e2e_spec_pipeline_banked_engine.star"

// specBankedEngineTemplate is the spec-driven engine tick with the whole SPEC
// dict as the insert point: the scenarios vary suite composition (trial and
// two-test folds), failure routes and terminal shape, so each states its spec
// whole rather than patching a shared one. stagger_seconds is left at its
// default of 0 because the executor sleeps the stagger after every dispatch
// and no scenario measures pacing
const specBankedEngineTemplate = `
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

def tick_expect(expected_launched, expected_raised_prefixes):
    """
    Run one live tick under a fresh pipeline run and assert its summary.

    Asserted in-script because a script workflow's return value never reaches
    the test; durable effects are asserted Go-side against the store.

    Args:
        expected_launched: list[string], hostnames the tick must have launched a test for.
        expected_raised_prefixes: list[string], prefixes each of which must match
            a raised condition key (prefix rather than whole key because the
            one-shot kinds carry occurrence suffixes).
    """
    summary = run_tick()
    testing.assert(sorted(expected_launched), sorted(summary["launched"]))
    testing.assert([], summary["errors"])
    for prefix in expected_raised_prefixes:
        matched = False
        for key in summary["raised"]:
            if key.startswith(prefix):
                matched = True
        testing.assert(True, matched)

def tick_loose():
    """
    Run one live tick without asserting its summary.

    Used where the summary is racy (in-flight completions) or incidental; the
    scenario's pins read the store Go-side.
    """
    run_tick()

register_workflow(tick_expect)
register_workflow(tick_loose)
`

// specBankedSpecTemplate is the NVL72-shaped four-phase spec the placement
// scenarios run on: SNST routes failures to breakfix with credit on return,
// MRST and WLST combine domains in twos, and the breakfix wait is 3h. It takes
// the bindings block, MNST's extra suite definitions, the suite names MNST's
// phase runs, and MNST's optional on_fail route
const specBankedSpecTemplate = `{
    "name": "e2e_touchless_pipeline",
    %s
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
        %s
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
            "suites": [%s],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": 4,
            "max_test_runs": 3,
            %s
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
}`

// specBankedMnst shapes MNST's tests: the suites defined beside the required
// "mnst" suite, and the suite names the phase runs
type specBankedMnst struct {
	extraSuites string
	phaseSuites string
}

var (
	specBankedMnstSuite = specBankedMnst{phaseSuites: `"mnst"`}
	// the trial launches with the required test, its outcome never gates the
	// phase, and graduating with it unrun is news and not a hold
	specBankedMnstTrialSuite = specBankedMnst{
		extraSuites: `"mnst_trial": {"script_name": "node_suite.star", "workflow_name": "mnst_trial", "advisory_on_failure": True},`,
		phaseSuites: `"mnst", "mnst_trial"`,
	}
	// a two-test phase plus a breakfix failure route, so a canceled test beside
	// an at-cap sibling has a route to take
	specBankedMnstTwoTestSuite = specBankedMnst{
		extraSuites: `"mnst_second": {"script_name": "node_suite.star", "workflow_name": "mnst_second"},`,
		phaseSuites: `"mnst", "mnst_second"`,
	}
)

const specBankedMnstBreakfixRoute = `"on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},`

func specBankedSpec(t *testing.T, mnst specBankedMnst, mnstOnFail string) string {
	t.Helper()
	return fmt.Sprintf(specBankedSpecTemplate,
		specSimBindingsBlock(t, "screening", "multirack", "breakfix", "healthy"),
		mnst.extraSuites, mnst.phaseSuites, mnstOnFail)
}

// specBankedInPlaceSpecTemplate ends the pipeline where it stands: the terminal
// phase's to_role names its own role, the spec grammar's finish-in-place shape.
// The empty hold_policy is valid because the spec routes no failures
const specBankedInPlaceSpecTemplate = `{
    "name": "e2e_touchless_pipeline",
    %s
    "hold_policy": {},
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

// specBankedSuiteStarlark registers always-passing validators for every
// workflow the specs name under the node suite; failure evidence is seeded,
// never produced by a validator, so launched runs resolve deterministically
const specBankedSuiteStarlark = `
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

def mnst_second(node_group):
    """
    Validate a group of nodes for the second MNST suite test.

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

def mnst_trial(node_group):
    """
    Validate a group of nodes for the MNST advisory trial test.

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
screentest.validator(register_workflow(mnst_second))
screentest.validator(register_workflow(mnst_trial))
`

// specBankedGroupSuiteStarlark registers the MRST/WLST validators under the
// group suite script
const specBankedGroupSuiteStarlark = `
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

// the extra suite entries: the two-test fold and the advisory trial lane
var (
	specBankedMNSTSecond = specSimTest{script: specSimNodeSuiteScript, workflow: "mnst_second"}
	specBankedMNSTTrial  = specSimTest{script: specSimNodeSuiteScript, workflow: "mnst_trial"}
)

func newSpecBankedSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix, specSimResHealthy)
}

func setupSpecBankedEnv(t *testing.T, sim *specSimCluster, spec string) *TestEnvironment {
	t.Helper()
	return setupSpecBankedEnvRecorded(t, sim, spec, nil)
}

// setupSpecBankedEnvRecorded attaches a notification recorder, for scenarios
// that assert what posts and what does not
func setupSpecBankedEnvRecorded(t *testing.T, sim *specSimCluster, spec string, recorder *specSimNotificationRecorder) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: specBankedEngineScript, source: fmt.Sprintf(specBankedEngineTemplate, spec)},
			{name: specSimNodeSuiteScript, source: specBankedSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specBankedGroupSuiteStarlark},
		},
		notifications: recorder,
	})
}

// setupSpecBankedInPlaceEnv binds only the screening role the in-place spec uses
func setupSpecBankedInPlaceEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	spec := fmt.Sprintf(specBankedInPlaceSpecTemplate, specSimBindingsBlock(t, "screening"))
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening"),
		scripts: []specSimScript{
			{name: specBankedEngineScript, source: fmt.Sprintf(specBankedEngineTemplate, spec)},
			{name: specSimNodeSuiteScript, source: specBankedSuiteStarlark},
		},
	})
}

// seedSpecBankedEvidence seeds pipeline-tagged evidence under the default
// scope; the attempts of one call run forward from at, so a multi-attempt
// fixture passes the earliest attempt's time
func seedSpecBankedEvidence(t *testing.T, env *TestEnvironment, test specSimTest, hostnames []string, domain string,
	event screentesthistory.EventType, at time.Time, runs int,
) {
	t.Helper()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, test, hostnames, domain, event, at, runs)
}

// lockSpecBankedNodes inserts screen-test node locks directly, standing in for
// a run that holds them: the engine's lock read consumes the same table. A lock
// whose Temporal execution does not exist is reaped the next time a launch
// acquires locks, so scenarios using it assert within the tick that follows
func lockSpecBankedNodes(t *testing.T, env *TestEnvironment, workflowID, runID string, hostnames []string) {
	t.Helper()
	if _, err := env.Pool.Exec(specSimTenantContext(t),
		"INSERT INTO screentest_node_locks (tenant_uuid, hostname, workflow_id, run_id) SELECT $1, UNNEST($2::text[]), $3, $4",
		tenant.DefaultTenantUUID, hostnames, workflowID, runID); err != nil {
		t.Fatalf("seed node locks: %v", err)
	}
}

// seedSpecBankedForeignRun inserts a screentest run outside the pipeline: no
// pipeline tag and a workflow the specs never name. It gives a foreign lock a
// real holder row (the lock table's run reference is a foreign key) while
// contributing no evidence any pipeline read matches
func seedSpecBankedForeignRun(t *testing.T, env *TestEnvironment, workflowID, runID string) {
	t.Helper()
	if _, err := env.Pool.Exec(specSimTenantContext(t), `
		INSERT INTO screentest_runs (tenant_uuid, workflow_id, run_id, script_name, entrypoint_name, node_selection, max_parallel_tests)
		VALUES ($1, $2, $3, 'manual_debug.star', 'screen_test_manual_debug', '{}'::jsonb, 1)`,
		tenant.DefaultTenantUUID, workflowID, runID); err != nil {
		t.Fatalf("seed foreign run %s: %v", runID, err)
	}
}

func runSpecBankedTick(t *testing.T, env *TestEnvironment, launched, raisedPrefixes []string) {
	t.Helper()
	if launched == nil {
		launched = []string{}
	}
	if raisedPrefixes == nil {
		raisedPrefixes = []string{}
	}
	run := runSpecSimEntry(env, "tick_expect", map[string]any{
		"expected_launched":        launched,
		"expected_raised_prefixes": raisedPrefixes,
	})
	if run == nil {
		t.Fatal("tick_expect run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_expect: %v", err)
	}
}

func runSpecBankedLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

// specBankedRunCount counts the screentest runs the engine dispatched for one
// test workflow; seeded evidence runs are excluded by their id prefix
func specBankedRunCount(t *testing.T, env *TestEnvironment, test specSimTest) int {
	t.Helper()
	return len(specSimNewDispatches(t, env, test, specSeedRunPrefix, map[string]bool{}))
}

// ---- scenarios --------------------------------------------------------------

// TestMCSSpecPipelineBankedForeignLockHoldsGroup: a node lock held by a run
// outside the pipeline, such as a manual debug run, counts as the pipeline's own
// work in flight. The locked member is in flight, so its group waits silently
// with no exclusion recorded and no notice, while its peers, judged alone in
// the node-grouped SNST phase, launch
func TestMCSSpecPipelineBankedForeignLockHoldsGroup(t *testing.T) {
	t.Parallel()

	sim := newSpecBankedSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	lockedNode := nodes[0]
	peers := nodes[1:]
	recorder := &specSimNotificationRecorder{}
	env := setupSpecBankedEnvRecorded(t, sim, specBankedSpec(t, specBankedMnstSuite, ""), recorder)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	// a manual run outside the pipeline holds the lock and left no
	// pipeline-tagged evidence
	seedSpecBankedForeignRun(t, env, "manual-debug-wf", "manual-debug-run")
	lockSpecBankedNodes(t, env, "manual-debug-wf", "manual-debug-run", []string{lockedNode})

	runSpecBankedTick(t, env, peers, nil)

	sim.requireOnlyReservation(t, lockedNode, specSimResScreening)
	if got := specSimTransitionCount(t, env, lockedNode, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 0 {
		t.Errorf("locked node launched SNST: %d PHASE_STARTED rows, want 0", got)
	}
	if got := specSimTransitionCount(t, env, lockedNode, pipeline.NodeTransitionExcluded, pipeline.PhaseSNST); got != 0 {
		t.Errorf("locked node recorded EXCLUDED: %d rows, want 0, since a lock is work in flight and not an exclusion", got)
	}
	if got := specSimAllTransitionCount(t, env, lockedNode); got != 0 {
		t.Errorf("locked node accrued %d transition rows, want 0: its group waits silently", got)
	}
	for _, node := range peers {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}
	if posts := recorder.raisesWithPrefix(""); len(posts) != 0 {
		t.Errorf("posts = %+v, want none while the lock holder's work is in flight", posts)
	}
}

// TestMCSSpecPipelineBankedBreakfixRoundTrip: a node that failed SNST returns
// from breakfix still carrying breakfix's final drain. The remediation exit
// credits its SNST failure under on_return, so the node is not re-routed, but
// the drain was not placed by the pipeline: the node is held by others, its
// domain holds MNST and the waiting members name it, the drain is never lifted,
// and the tick after the resume launches the whole domain
func TestMCSSpecPipelineBankedBreakfixRoundTrip(t *testing.T) {
	t.Parallel()

	sim := newSpecBankedSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	returned := nodes[0]
	peers := nodes[1:]
	env := setupSpecBankedEnv(t, sim, specBankedSpec(t, specBankedMnstSuite, ""))
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecBankedEvidence(t, env, specSimSNST, peers, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecBankedEvidence(t, env, specSimSNST, []string{returned}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)
	specSimSeedRemediationEvent(t, env, returned, history.ENTERED_BREAKFIX, base.Add(10*time.Minute))
	specSimSeedRemediationEvent(t, env, returned, history.EXITED_BREAKFIX, base.Add(30*time.Minute))
	// the reason is not the pipeline's own move prefix, so nothing may lift it
	sim.drainNode(t, returned, "breakfix: repair validation pending resume")

	runSpecBankedTick(t, env, nil, nil)

	sim.requireOnlyReservation(t, returned, specSimResScreening)
	if got := specSimTransitionCount(t, env, returned, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST); got != 0 {
		t.Errorf("quiesced returned node re-routed: %d ROUTED_TO_BREAKFIX rows, want 0", got)
	}
	for _, node := range peers {
		expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, returned)
	}
	if !sim.isDrained(t, returned) {
		t.Fatalf("returned node's foreign drain was lifted by the tick; only the pipeline's own move drains are its to lift")
	}

	sim.resumeNode(t, returned)
	runSpecBankedTick(t, env, nodes, nil)

	for _, node := range nodes {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
}

// TestMCSSpecPipelineBankedClassifierShapes drives a production shape through
// live discovery: the classifier consumes the node's full scontrol token list
// off the platform read, so the case presents its exact tokens. MAINT is
// deliberately benign, so a node carrying it launches with its domain. The
// pipeline never moves the node: it stays in the screening reservation beside
// the maintenance reservation that produces the MAINT token
func TestMCSSpecPipelineBankedClassifierShapes(t *testing.T) {
	t.Parallel()

	t.Run("maint is benign and launches", func(t *testing.T) {
		t.Parallel()

		sim := newSpecBankedSim(t)
		viable := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		shaped := "nvl72rack1-shaped"
		sim.addNode(t, shaped, "nvl72rack1", specSimResScreening)
		sim.setStateOverride(t, shaped, []string{"IDLE", "MAINT", "RESERVED"})
		all := append(slices.Clone(viable), shaped)
		env := setupSpecBankedEnv(t, sim, specBankedSpec(t, specBankedMnstSuite, ""))
		SeedRegistryNodes(t, env, all...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		seedSpecBankedEvidence(t, env, specSimSNST, all, "nvl72rack1", screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

		runSpecBankedTick(t, env, all, nil)

		requireSpecSimLastTransition(t, env, shaped, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
		want := []string{specSimResScreening, specSimMaintReservation}
		if got := sim.reservationsOf(t, shaped); !slices.Equal(got, want) {
			t.Errorf("node %s reservations = %v, want %v", shaped, got, want)
		}
	})
}

// TestMCSSpecPipelineBankedTrialLane pins the advisory (trial) lane: a trial
// launches with its suite's required test, any outcome settles it, its failure
// gates nothing, and graduating with it unrun is news and not a hold
func TestMCSSpecPipelineBankedTrialLane(t *testing.T) {
	t.Parallel()

	t.Run("fresh cohort launches the trial with the required test", func(t *testing.T) {
		t.Parallel()

		sim := newSpecBankedSim(t)
		nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		env := setupSpecBankedEnv(t, sim, specBankedSpec(t, specBankedMnstTrialSuite, ""))
		SeedRegistryNodes(t, env, nodes...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		seedSpecBankedEvidence(t, env, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

		runSpecBankedLooseTick(t, env)

		if got := specBankedRunCount(t, env, specSimMNST); got != 1 {
			t.Errorf("required MNST test dispatches = %d, want 1", got)
		}
		if got := specBankedRunCount(t, env, specBankedMNSTTrial); got != 1 {
			t.Errorf("trial test dispatches = %d, want 1 (the trial rides its suite's launch)", got)
		}
		awaitSpecSimVerdicts(t, env, specSimMNST, nodes, screentesthistory.EventTypePassed)
		awaitSpecSimVerdicts(t, env, specBankedMNSTTrial, nodes, screentesthistory.EventTypePassed)
	})
}

// TestMCSSpecPipelineBankedCanceledBesideExhaustedSibling: a node with one
// required test canceled beside a sibling required test at its attempt cap, at
// a phase with a failure route, is routed to the failure destination and not
// parked; the canceled test reruns after it returns. While it is routed its
// group waits silently, and the passed peers' verdicts still write when they
// settle. Routed exhaustion is coming work, so it outranks the canceled park:
// one ROUTED_TO_BREAKFIX, no review, no relaunch while it is away
func TestMCSSpecPipelineBankedCanceledBesideExhaustedSibling(t *testing.T) {
	t.Parallel()

	sim := newSpecBankedSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	routed := nodes[0]
	peers := nodes[1:]
	recorder := &specSimNotificationRecorder{}
	env := setupSpecBankedEnvRecorded(t, sim, specBankedSpec(t, specBankedMnstTwoTestSuite, specBankedMnstBreakfixRoute), recorder)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecBankedEvidence(t, env, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecBankedEvidence(t, env, specSimMNST, peers, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecBankedEvidence(t, env, specBankedMNSTSecond, peers, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecBankedEvidence(t, env, specSimMNST, []string{routed}, "nvl72rack1", screentesthistory.EventTypeCanceled, base, 1)
	seedSpecBankedEvidence(t, env, specBankedMNSTSecond, []string{routed}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-2*time.Minute), 3)

	runSpecBankedLooseTick(t, env)
	runSpecBankedLooseTick(t, env)

	sim.requireOnlyReservation(t, routed, specSimResBreakfix)
	if got := specSimTransitionCount(t, env, routed, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("routed node ROUTED_TO_BREAKFIX rows = %d, want exactly 1 across two ticks (the failure route wins over the canceled park)", got)
	}
	if reviews := recorder.raisesWithPrefix("group_needs_review/"); len(reviews) != 0 {
		t.Errorf("review posts = %+v, want none: a routed member is coming, not parked", reviews)
	}
	if shortfalls := recorder.raisesWithPrefix("insufficient_nodes/"); len(shortfalls) != 0 {
		t.Errorf("insufficient_nodes posts = %+v, want none while a member is coming", shortfalls)
	}
	if got := specBankedRunCount(t, env, specSimMNST); got != 0 {
		t.Errorf("MNST relaunched while a member is routed away: %d dispatches, want 0", got)
	}
	// the waiting group's movement holds, so the passed peers stay in the
	// screening role with no move records, but verdicts write when they settle:
	// each peer's MNST pass is on the record exactly once across both ticks
	for _, peer := range peers {
		sim.requireOnlyReservation(t, peer, specSimResScreening)
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
			t.Errorf("peer %s graduated past the routed sibling: %d move records, want 0", peer, got)
		}
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionPhasePassed, pipeline.PhaseMNST); got != 1 {
			t.Errorf("peer %s MNST pass rows = %d, want exactly 1: the verdict writes at settlement and only movement defers", peer, got)
		}
	}
}

// TestMCSSpecPipelineBankedInPlaceTerminal pins the spec grammar's
// finish-in-place terminal: a last phase whose to_role names its own role
// records the completion, PHASE_PASSED plus the MOVED_TO_HEALTHY completion
// record, and the node never moves. A second tick over the same settled world
// re-records nothing.
//
// The second tick is the regression pin. The terminal pass and the completion
// share a phase, where the cross-phase supersession walk cannot order them, so
// an in-place terminal node, still discoverable at its own role, once
// re-recorded its pass on every tick and flipped the projection back, reopening
// the completion with one alternating row per tick forever. A node that
// physically moves out at completion leaves discovery and never hit it
func TestMCSSpecPipelineBankedInPlaceTerminal(t *testing.T) {
	t.Parallel()

	sim := newSpecBankedSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	env := setupSpecBankedInPlaceEnv(t, sim)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecPassedThrough(t, env, nodes, "nvl72rack1", specSimEvidenceBase(), specSimSNST, specSimMNST)

	runSpecBankedTick(t, env, nil, nil)

	// the completion row lands at phase NONE: the store collapses the exit
	// transitions to a phase-insensitive dedup key at write time
	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s PHASE_PASSED rows at MNST = %d, want 1", node, got)
		}
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone); got != 1 {
			t.Errorf("node %s completion (MOVED_TO_HEALTHY) rows = %d, want 1", node, got)
		}
	}

	runSpecBankedTick(t, env, nil, nil)

	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s PHASE_PASSED rows at MNST after tick 2 = %d, want still 1", node, got)
		}
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone); got != 1 {
			t.Errorf("node %s completion rows after tick 2 = %d, want still 1", node, got)
		}
	}
}
