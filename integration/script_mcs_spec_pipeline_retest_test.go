// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MCS scenario family for the retest_phase return policy: a returnee at a
// retest_phase edge plans a whole-unit test reset instead of a credit, and
// the routing breaker holds a unit whose reset already had its one shot.
// Each script_mcs_spec_pipeline_*_test.go file is its own go_test target, so
// this file carries its own spec template and drivers.
//
// The screentest module and its store are REAL; the platform half performs
// against MCS cluster state through touchless.SlurmAPI, same as every file
// in this tier.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// specRetestEngineScript names this file's own engine script — distinct
// from every sibling family's, since each is its own go_test target and
// registers scripts into its own test environment
const specRetestEngineScript = "e2e_spec_pipeline_retest_engine.star"

// specRetestTouchlessEngineIdentity mirrors touchless.touchlessEngineIdentity
// (unexported in that package): the created_by the retest_phase reset writes
// and the routing breaker reads back
const specRetestTouchlessEngineIdentity = "touchless-engine"

// specRetestEngineTemplate is a three-phase spec (SNST -> MNST -> MRST):
// MNST's on_fail declares on_return: retest_phase toward the breakfix role,
// with its own attempt cap parameterized so a scenario can exhaust it
// quickly. SNST carries an optional on_fail edge for the credit-edge
// scenario, otherwise routes nowhere
const specRetestEngineTemplate = `
SPEC = {
    "name": "e2e_touchless_pipeline",
%s
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
        "mrst": {"script_name": "group_suite.star", "workflow_name": "multi_rack_screen_test"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suite": "snst",
            "grouping": {"unit": "domain"},
            "min_nodes": %d,
            "max_test_runs": 1,
            "launch": {"unit": "domain", "mode": "available"},
            %s
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suite": "mnst",
            "grouping": {"unit": "domain"},
            "min_nodes": %d,
            "max_test_runs": %d,
            "launch": {"unit": "domain", "mode": "available"},
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "retest_phase"}},
            "on_pass": {"to": "MRST", "via": "move"},
        },
        {
            "name": "MRST",
            "role": "multirack",
            "suite": "mrst",
            "grouping": {"unit": "domain"},
            "min_nodes": %d,
            "max_test_runs": 3,
            "launch": {"unit": "domain", "mode": "available"},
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
    Run one live tick under a fresh pipeline run and assert its summary.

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
    Run one live tick without asserting its summary; durable effects are
    asserted Go-side against the store.
    """
    run_tick()

def override_lever(run_id, nodes):
    """
    Flip the named nodes' latest result in one run to PASSED, the operator's
    override path — the same activity the REPL binding drives.

    Args:
        run_id: string, the run whose results are overridden.
        nodes: string, SLURM node-list expression naming the nodes.
    """
    screentest.override_run(run_id, "operator accepts the result", nodes = nodes, result = "PASSED")

register_workflow(tick_check)
register_workflow(tick_loose)
register_workflow(override_lever)
`

const specRetestGroupSuiteStarlark = `
def multi_rack_screen_test(node_group):
    """
    Validate a group of nodes for the MRST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {"result": True, "failure_reason": "", "failed_test": "", "repro_cmd": "", "log_path": "", "known_bad_nodes": {}}

screentest.validator(register_workflow(multi_rack_screen_test))
`

const (
	specRetestSnstNoFail  = ""
	specRetestSnstCredit  = `"on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},`
	specRetestSnstRetest  = `"on_fail": {"node": {"to_role": "breakfix", "on_return": "retest_phase"}},`
	specRetestDefaultCap  = 2
	specRetestWaitSeconds = 3 * 60 * 60
)

func newSpecRetestSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix, specSimResHealthy)
}

// specRetestSpec parameterizes the template: minNodes sizes every phase's
// quorum identically (a spec-driven domain), mnstCap is MNST's own attempt
// cap, and snstOnFail is an optional whole fixture fragment (credit-edge
// scenario) or empty
type specRetestSpec struct {
	minNodes   int
	mnstCap    int
	snstOnFail string
	// snstNodeUnit makes SNST node-grouped (grouping, launch and quorum of 1)
	// while every later phase keeps its domain grouping
	snstNodeUnit bool
}

func specRetestEngineStarlark(t *testing.T, spec specRetestSpec) string {
	t.Helper()
	mnstCap := spec.mnstCap
	if mnstCap == 0 {
		mnstCap = specRetestDefaultCap
	}
	template := specRetestEngineTemplate
	if spec.snstNodeUnit {
		// the first occurrence of each fragment is SNST's own
		template = strings.Replace(template, `"grouping": {"unit": "domain"}`, `"grouping": {"unit": "node"}`, 1)
		template = strings.Replace(template, `"launch": {"unit": "domain"`, `"launch": {"unit": "node"`, 1)
		template = strings.Replace(template, `"min_nodes": %d`, `"min_nodes": 1`, 1)
		return fmt.Sprintf(template, specSimBindingsBlock(t, "screening", "multirack", "breakfix", "healthy"), spec.snstOnFail, spec.minNodes, mnstCap, spec.minNodes)
	}
	return fmt.Sprintf(template, specSimBindingsBlock(t, "screening", "multirack", "breakfix", "healthy"), spec.minNodes, spec.snstOnFail, spec.minNodes, mnstCap, spec.minNodes)
}

func setupSpecRetestEnv(t *testing.T, sim *specSimCluster, spec specRetestSpec) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: specRetestEngineScript, source: specRetestEngineStarlark(t, spec)},
			{name: specSimNodeSuiteScript, source: specSimNodeSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specRetestGroupSuiteStarlark},
		},
	})
}

// specRetestSeedFailuresAfter writes count separate single-run FAILED
// evidence rows for one test at an increasing timestamp starting just after
// startAt. Every row lands after startAt, which is the shape a returnee's
// post-reset re-exhaustion needs: backdating an attempt to before a reset
// that landed only moments earlier would make it invisible to the reset's
// own cutoff. Each run also gets the entity_type=orchestration marker row
// screentest.override_run reads latest results through (no phase, no group),
// so the operator-lever scenario can override the newest seeded run
func specRetestSeedFailuresAfter(t *testing.T, env *TestEnvironment, test specSimTest, hostname, domain string, count int, startAt time.Time) {
	t.Helper()
	for i := 0; i < count; i++ {
		// barely after startAt, so the failures are already in the past when the
		// test writes its next record
		at := startAt.Add(time.Duration(i+1) * time.Microsecond)
		seeded := seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, test, []string{hostname}, domain, screentesthistory.EventTypeFailed, at, 1)
		if err := screentesthistory.Insert(specSimTenantContext(t), env.Pool, &screentesthistory.ScreenTestHistory{
			OccurredAt:      at.UTC(),
			OrchestrationID: seeded.orchestrationIDs[len(seeded.orchestrationIDs)-1],
			TestKind:        test.workflow,
			EventType:       screentesthistory.EventTypeFailed,
			WorkflowID:      seeded.runID,
			RunID:           seeded.runID,
			Tags:            map[string]string{},
		}); err != nil {
			t.Fatalf("seed orchestration marker row for run %s: %v", seeded.runID, err)
		}
	}
}

// specRetestAttest records the remediation-exit attestation exactly as a
// breakfix workflow does after its reservation swap and resume
func specRetestAttest(t *testing.T, env *TestEnvironment, hostname string, at time.Time) {
	t.Helper()
	specSimSeedRemediationEvent(t, env, hostname, history.EXITED_BREAKFIX, at)
}

// specRetestReturnNode performs the breakfix exit choreography a workflow
// performs: reservation swap, resume, then the attestation
func specRetestReturnNode(t *testing.T, sim *specSimCluster, env *TestEnvironment, hostname, reservation string, at time.Time) {
	t.Helper()
	sim.moveNode(t, hostname, reservation)
	sim.resumeNode(t, hostname)
	specRetestAttest(t, env, hostname, at)
}

func specRetestTick(t *testing.T, env *TestEnvironment, launched, raisedAny, notRaised []string) {
	t.Helper()
	if launched == nil {
		launched = []string{}
	}
	if raisedAny == nil {
		raisedAny = []string{}
	}
	if notRaised == nil {
		notRaised = []string{}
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

func specRetestLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

// specRetestLatestRunID reads the newest engine-launched run for one test
func specRetestLatestRunID(t *testing.T, env *TestEnvironment, test specSimTest) string {
	t.Helper()
	var runID string
	if err := env.Pool.QueryRow(specSimTenantContext(t), `
		SELECT run_id FROM screentest_runs
		WHERE tenant_uuid = $1 AND entrypoint_name = $2 AND run_id NOT LIKE $3
		ORDER BY created_at DESC, run_id DESC LIMIT 1`,
		tenant.DefaultTenantUUID, testnames.NormalizeTestWorkflowName(test.workflow), specSeedRunPrefix+"%").Scan(&runID); err != nil {
		t.Fatalf("read latest %s run: %v", test.workflow, err)
	}
	return runID
}

// specRetestLatestSeededRunID is specRetestLatestRunID without excluding
// this file's own seeded runs — every scenario here seeds evidence rather
// than dispatching real runs, so the override-lever scenario needs the
// newest seeded run, not the newest engine-launched one
func specRetestLatestSeededRunID(t *testing.T, env *TestEnvironment, test specSimTest) string {
	t.Helper()
	var runID string
	if err := env.Pool.QueryRow(specSimTenantContext(t), `
		SELECT run_id FROM screentest_runs
		WHERE tenant_uuid = $1 AND entrypoint_name = $2
		ORDER BY created_at DESC, run_id DESC LIMIT 1`,
		tenant.DefaultTenantUUID, testnames.NormalizeTestWorkflowName(test.workflow)).Scan(&runID); err != nil {
		t.Fatalf("read latest seeded %s run: %v", test.workflow, err)
	}
	return runID
}

// specRetestOverrideRun drives the real override write path against the
// newest run
func specRetestOverrideRun(t *testing.T, env *TestEnvironment, nodes string, test specSimTest) {
	t.Helper()
	specRetestOverrideRunID(t, env, nodes, specRetestLatestRunID(t, env, test))
}

// specRetestOverrideSeededRun overrides the newest seeded run of test —
// every scenario in this file seeds evidence rather than dispatching real
// runs, so the override-lever scenario needs the seeded run, not the newest
// engine-launched one specRetestLatestRunID looks for
func specRetestOverrideSeededRun(t *testing.T, env *TestEnvironment, nodes string, test specSimTest) {
	t.Helper()
	specRetestOverrideRunID(t, env, nodes, specRetestLatestSeededRunID(t, env, test))
}

func specRetestOverrideRunID(t *testing.T, env *TestEnvironment, nodes, runID string) {
	t.Helper()
	run := runSpecSimEntry(env, "override_lever", map[string]any{
		"run_id": runID,
		"nodes":  nodes,
	})
	if run == nil {
		t.Fatal("override_lever run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("override_lever: %v", err)
	}
}

// specRetestOperatorCreatedBy is the created_by an operator's own manual
// reset carries: anything other than the touchless engine's own attribution,
// which is the fact the routing breaker's marker read keys on
const specRetestOperatorCreatedBy = "operator-test"

// specRetestManualReset drives an operator's own manual MNST reset for a
// whole domain, straight through pipeline.ResetPipelineTests rather than the
// screentest Starlark binding: the binding expands the domain through a
// topology provider this harness does not wire, while the store call needs
// only the explicit hostnames and domain every other seed helper in this file
// already has
func specRetestManualReset(t *testing.T, env *TestEnvironment, domain string, nodes []string) {
	t.Helper()
	hostnames := make(map[string]string, len(nodes))
	for _, n := range nodes {
		hostnames[n] = n
	}
	if _, err := pipeline.ResetPipelineTests(specSimTenantContext(t), env.Pool, specRetestOperatorCreatedBy, pipeline.ResetPipelineTestsArgs{
		Scope:                   pipeline.TouchlessPipelineScope(),
		Phase:                   pipeline.PhaseMNST,
		Tests:                   []pipeline.Validator{{ScriptName: specSimNodeSuiteScript, WorkflowName: specSimMNST.workflow}},
		DomainName:              domain,
		DatacenterNodeIDs:       nodes,
		DatacenterNodeHostnames: hostnames,
		ResetAt:                 time.Now(),
		CreatedBy:               specRetestOperatorCreatedBy,
	}); err != nil {
		t.Fatalf("manual reset: %v", err)
	}
}

// specRetestResetRow is one RESET transition row at MNST
type specRetestResetRow struct {
	node      string
	createdAt time.Time
}

// specRetestResetRows reads every RESET transition at phase for the given
// nodes and created_by, so a scenario can pin exactly how many reset calls
// landed and whether they shared one timestamp (one call) or several
func specRetestResetRows(t *testing.T, env *TestEnvironment, phase pipeline.PhaseType, createdBy string, nodes []string) []specRetestResetRow {
	t.Helper()
	scope := pipeline.TouchlessPipelineScope()
	rows, err := env.Pool.Query(specSimTenantContext(t), `
		SELECT datacenter_node_id, created_at FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3
		  AND datacenter_node_id = ANY($4) AND transition_type = 'RESET' AND phase = $5 AND created_by = $6
		ORDER BY created_at, datacenter_node_id`,
		tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, nodes, string(phase), createdBy)
	if err != nil {
		t.Fatalf("read reset rows: %v", err)
	}
	defer rows.Close()
	var out []specRetestResetRow
	for rows.Next() {
		var r specRetestResetRow
		if err := rows.Scan(&r.node, &r.createdAt); err != nil {
			t.Fatalf("scan reset row: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read reset rows: %v", err)
	}
	return out
}

// specRetestDistinctResetCalls counts the distinct reset timestamps among
// rows — the engine-level "one reset call" fact, since every node a single
// ActionResetPhaseTest covers gets a row sharing that one resetAt
func specRetestDistinctResetCalls(rows []specRetestResetRow) int {
	seen := map[time.Time]bool{}
	for _, r := range rows {
		seen[r.createdAt] = true
	}
	return len(seen)
}

// ---- scenarios ----------------------------------------------------------

// TestMCSSpecPipelineRetestPeersAccompanyLaterPhases: one node exhausts MNST,
// routes, and exits inside the wait window. The retest_phase policy resets
// the whole domain's MNST evidence exactly once, and the reset clears the
// peers' standing pass too, so MNST relaunches for the full domain, once.
// After MNST re-passes for everyone, the whole domain — the returnee and its
// peers alike — advances to MRST together and graduation waits for the
// group to settle.
func TestMCSSpecPipelineRetestPeersAccompanyLaterPhases(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	nodes := addSpecSimDomain(t, sim, domain, specSimResScreening, specSimMinNodes)
	dead := nodes[0]
	peers := nodes[1:]
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: specSimMinNodes})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimSNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{dead}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)
	for _, peer := range peers {
		seedSpecPassedThrough(t, env, []string{peer}, domain, base, specSimMNST)
	}
	specRetestLooseTick(t, env)
	requireSpecSimLastTransition(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST)
	sim.requireOnlyReservation(t, dead, specSimResBreakfix)
	if rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, nodes); len(rows) != 0 {
		t.Fatalf("reset rows before any return = %d, want 0", len(rows))
	}
	// the unit defers whole on the tick the reset plans, so one exit lands it
	specRetestReturnNode(t, sim, env, dead, specSimResScreening, time.Now())
	specRetestLooseTick(t, env)
	sim.requireOnlyReservation(t, dead, specSimResScreening)
	if got := specSimTransitionCount(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("dead node ROUTED_TO_BREAKFIX rows = %d, want 1 (unchanged): the reset defers the unit, it never routes again", got)
	}
	rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, nodes)
	if len(rows) != len(nodes) {
		t.Fatalf("reset rows = %d, want one per unit member (%d)", len(rows), len(nodes))
	}
	if got := specRetestDistinctResetCalls(rows); got != 1 {
		t.Errorf("distinct reset timestamps = %d, want 1: exactly one reset call for the whole unit", got)
	}

	// the whole domain re-runs MNST fresh after the reset and passes
	// together; the returnee's peers accompany it forward — none moves
	// alone, and the group settles and moves as one
	specRetestTick(t, env, nodes, nil, nil)
	for _, n := range nodes {
		if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s: MNST PHASE_STARTED rows = %d, want exactly 1 (one relaunch of the whole unit)", n, got)
		}
	}
	awaitSpecSimVerdicts(t, env, specSimMNST, nodes, screentesthistory.EventTypePassed)
	// one tick both settles-and-moves the domain out of MNST and, within
	// the same run_tick() phase loop, discovers it already in multirack and
	// launches MRST for the whole group in the same pass
	specRetestLooseTick(t, env)
	for _, n := range nodes {
		sim.requireOnlyReservation(t, n, specSimResMultirack)
		if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got < 1 {
			t.Errorf("node %s: MOVED_TO_NEXT_PHASE rows at MNST = %d, want at least 1: the whole domain moves together once settled", n, got)
		}
		if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMRST); got != 1 {
			t.Errorf("node %s: MRST PHASE_STARTED rows = %d, want 1: MRST launches with the whole domain", n, got)
		}
	}
}

// TestMCSSpecPipelineRetestSeveralReturneesOneReset: three members route
// away and exit in the same tick; the unit-wide fold collapses them into one
// reset action, one rerun, never one reset per returnee.
func TestMCSSpecPipelineRetestSeveralReturneesOneReset(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	nodes := addSpecSimDomain(t, sim, domain, specSimResScreening, specSimMinNodes)
	dead := nodes[:3]
	peer := nodes[3]
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: specSimMinNodes})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimSNST)
	}
	for _, n := range dead {
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{n}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)
	}
	seedSpecPassedThrough(t, env, []string{peer}, domain, base, specSimMNST)

	specRetestLooseTick(t, env)
	for _, n := range dead {
		sim.requireOnlyReservation(t, n, specSimResBreakfix)
	}

	now := time.Now()
	for _, n := range dead {
		specRetestReturnNode(t, sim, env, n, specSimResScreening, now)
	}
	// the unit defers whole on the tick the reset plans: one round of exits
	// lands all three back in screening with cleared evidence
	specRetestLooseTick(t, env)
	for _, n := range dead {
		sim.requireOnlyReservation(t, n, specSimResScreening)
	}

	rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, nodes)
	if len(rows) != len(nodes) {
		t.Fatalf("reset rows = %d, want one per unit member (%d)", len(rows), len(nodes))
	}
	if got := specRetestDistinctResetCalls(rows); got != 1 {
		t.Errorf("distinct reset timestamps = %d, want 1: three returnees in one tick collapse to one reset call", got)
	}

	specRetestTick(t, env, nodes, nil, nil)
	for _, n := range nodes {
		if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s: MNST PHASE_STARTED rows = %d, want exactly 1 (one rerun)", n, got)
		}
	}
}

// TestMCSSpecPipelineRetestLaterReturneeFiresNothing: three members route
// and exit on consecutive ticks; only the first exit's tick plans the reset
// (unit-wide, covering every eventual returnee once it lands), and MNST
// launches once when the whole domain is viable again.
func TestMCSSpecPipelineRetestLaterReturneeFiresNothing(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	nodes := addSpecSimDomain(t, sim, domain, specSimResScreening, specSimMinNodes)
	dead := nodes[:3]
	peer := nodes[3]
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: specSimMinNodes})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimSNST)
	}
	for _, n := range dead {
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{n}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)
	}
	seedSpecPassedThrough(t, env, []string{peer}, domain, base, specSimMNST)
	specRetestLooseTick(t, env)

	// exits land on three consecutive ticks. The first's own tick plans the
	// unit-wide reset and defers the whole unit, so it lands in one round;
	// the reset it triggered already cleared the other two's evidence
	// before their own exits, so their later exits fire nothing new
	for _, n := range dead {
		specRetestReturnNode(t, sim, env, n, specSimResScreening, time.Now())
		specRetestLooseTick(t, env)
	}

	rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, nodes)
	if len(rows) != len(nodes) {
		t.Fatalf("reset rows = %d, want one per unit member (%d)", len(rows), len(nodes))
	}
	if got := specRetestDistinctResetCalls(rows); got != 1 {
		t.Errorf("distinct reset timestamps = %d, want 1: the first exit's reset already covers the unit; later returnees fire nothing new", got)
	}

	// the domain may already have relaunched within the return loop above
	// (each exit's own tick can see fresh, launchable evidence), so the
	// exact tick a launch lands on is not pinned — only the total count is
	specRetestLooseTick(t, env)
	specRetestLooseTick(t, env)
	for _, n := range nodes {
		if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s: MNST PHASE_STARTED rows = %d, want exactly 1", n, got)
		}
	}
}

// TestMCSSpecPipelineRetestResetDeferredWhileRunning: a returnee lands while
// a unit peer's MNST run is still in flight — the reset defers until the
// run settles, then fires.
func TestMCSSpecPipelineRetestResetDeferredWhileRunning(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	nodes := addSpecSimDomain(t, sim, domain, specSimResScreening, 2)
	dead, peer := nodes[0], nodes[1]
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: 2})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimSNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{dead}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{peer}, domain, screentesthistory.EventTypeRunning, base, 1)

	specRetestLooseTick(t, env)
	sim.requireOnlyReservation(t, dead, specSimResBreakfix)

	specRetestReturnNode(t, sim, env, dead, specSimResScreening, time.Now())
	specRetestLooseTick(t, env)
	if rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, nodes); len(rows) != 0 {
		t.Fatalf("reset rows while the peer's run is in flight = %d, want 0", len(rows))
	}
	// the returnee's stale exhaustion is never judged as a fresh one while
	// the unit runs: it is not routed a second time
	if got := specSimTransitionCount(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("returnee ROUTED_TO_BREAKFIX rows while the unit runs = %d, want 1 (unchanged)", got)
	}
	sim.requireOnlyReservation(t, dead, specSimResScreening)

	// the peer's run settles; the next tick's reset is no longer deferred
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{peer}, domain, screentesthistory.EventTypePassed, time.Now(), 1)
	specRetestLooseTick(t, env)
	rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, nodes)
	if len(rows) != len(nodes) {
		t.Fatalf("reset rows once the run settled = %d, want one per unit member (%d)", len(rows), len(nodes))
	}
	if got := specRetestDistinctResetCalls(rows); got != 1 {
		t.Errorf("distinct reset timestamps = %d, want 1", got)
	}
}

// TestMCSSpecPipelineRetestPostRepairFailureHoldsTheUnit: the returnee
// exhausts MNST again after its own reset — the routing breaker holds the
// unit instead of routing it a second time, raising one needs-review
// condition keyed to the domain, and the hold stands (not re-routed) across
// a later tick.
func TestMCSSpecPipelineRetestPostRepairFailureHoldsTheUnit(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	nodes := addSpecSimDomain(t, sim, domain, specSimResScreening, specSimMinNodes)
	dead := nodes[0]
	peers := nodes[1:]
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: specSimMinNodes})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimSNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{dead}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)
	for _, peer := range peers {
		seedSpecPassedThrough(t, env, []string{peer}, domain, base, specSimMNST)
	}
	specRetestLooseTick(t, env)
	// the unit defers whole on the tick the reset plans, so one exit lands
	// dead back in screening
	specRetestReturnNode(t, sim, env, dead, specSimResScreening, time.Now())
	specRetestLooseTick(t, env)

	// the returnee fails again after the reset's cutoff; the breaker's own
	// marker is newer than the breakfix exit and no pass has landed since
	specRetestSeedFailuresAfter(t, env, specSimMNST, dead, domain, specRetestDefaultCap, time.Now())

	// the hold gates launches for the whole unit, not just the held member:
	// peers wait too rather than launching without it
	reviewKey := "group_needs_review/MNST/" + domain
	specRetestTick(t, env, nil, []string{reviewKey}, nil)
	if got := specSimTransitionCount(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("dead node ROUTED_TO_BREAKFIX rows = %d, want 1: the breaker holds instead of routing a second time", got)
	}

	// the hold stands on a later tick too: still raised, still not re-routed
	specRetestTick(t, env, nil, []string{reviewKey}, nil)
	if got := specSimTransitionCount(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("dead node ROUTED_TO_BREAKFIX rows after a second held tick = %d, want 1 (unchanged)", got)
	}
	if rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, nodes); len(rows) != len(nodes) {
		t.Errorf("reset rows = %d, want the one unit-wide reset from before the second failure, not a new one", len(rows))
	}
}

// TestMCSSpecPipelineRetestHoldReleasesOnOperatorLevers exercises the three
// exits from a breaker hold, each from the same post-repair-failure state.
func TestMCSSpecPipelineRetestHoldReleasesOnOperatorLevers(t *testing.T) {
	t.Parallel()

	setup := func(t *testing.T) (*specSimCluster, *TestEnvironment, string, []string, string) {
		t.Helper()
		sim := newSpecRetestSim(t)
		domain := "nvl72rack1"
		nodes := addSpecSimDomain(t, sim, domain, specSimResScreening, specSimMinNodes)
		dead := nodes[0]
		peers := nodes[1:]
		env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: specSimMinNodes})
		SeedRegistryNodes(t, env, nodes...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		base := specSimEvidenceBase()
		for _, n := range nodes {
			seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimSNST)
		}
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{dead}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)
		for _, peer := range peers {
			seedSpecPassedThrough(t, env, []string{peer}, domain, base, specSimMNST)
		}
		specRetestLooseTick(t, env)
		// the unit defers whole on the tick the reset plans, so one exit
		// lands dead back in screening
		specRetestReturnNode(t, sim, env, dead, specSimResScreening, time.Now())
		specRetestLooseTick(t, env)
		specRetestSeedFailuresAfter(t, env, specSimMNST, dead, domain, specRetestDefaultCap, time.Now())
		reviewKey := "group_needs_review/MNST/" + domain
		// peers may also have evidence to settle after the earlier reset,
		// so this tick's exact launch set is not pinned; a second tick
		// confirms the hold is standing once anything else has settled
		specRetestLooseTick(t, env)
		specRetestTick(t, env, nil, []string{reviewKey}, nil)
		return sim, env, domain, nodes, reviewKey
	}

	t.Run("exclude the node", func(t *testing.T) {
		_, env, _, nodes, reviewKey := setup(t)
		peers := nodes[1:]
		scopeSpecSimPipeline(t, env, strings.Join(peers, ","))
		specRetestTick(t, env, nil, nil, []string{reviewKey})
	})

	t.Run("override its result", func(t *testing.T) {
		sim, env, _, nodes, reviewKey := setup(t)
		dead := nodes[0]
		specRetestOverrideSeededRun(t, env, dead, specSimMNST)
		// peers hold no standing MNST evidence after the earlier reset, so
		// this tick both clears the hold (dead's flipped result settles)
		// and lets the fresh peers launch in the same batch; dead's own
		// pass defers behind the peers' runs until the group resolves
		specRetestTick(t, env, nodes, nil, []string{reviewKey})
		awaitSpecSimVerdicts(t, env, specSimMNST, nodes[1:], screentesthistory.EventTypePassed)
		specRetestLooseTick(t, env)
		sim.requireOnlyReservation(t, dead, specSimResMultirack)
	})

	t.Run("operator manual reset", func(t *testing.T) {
		_, env, domain, nodes, reviewKey := setup(t)
		specRetestManualReset(t, env, domain, nodes)
		// the first tick after the reset relaunches the whole domain fresh
		// and confirms the hold cleared
		specRetestTick(t, env, nodes, nil, []string{reviewKey})
	})
}

// TestMCSSpecPipelineRetestOperatorResetThenFailureRoutes: an operator resets
// MNST by hand before any exhaustion; the routing breaker never arms because
// no engine-created marker exists, so a later exhaustion still routes.
func TestMCSSpecPipelineRetestOperatorResetThenFailureRoutes(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	node := domain + "-node1"
	sim.addNode(t, node, domain, specSimResScreening)
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: 1})
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, []string{node}, domain, base, specSimSNST)
	// under-cap evidence, only to satisfy the reset's "no history" guard
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, domain, screentesthistory.EventTypeFailed, base, 1)

	specRetestManualReset(t, env, domain, []string{node})
	specRetestSeedFailuresAfter(t, env, specSimMNST, node, domain, specRetestDefaultCap, time.Now())

	specRetestLooseTick(t, env)
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("ROUTED_TO_BREAKFIX rows = %d, want 1: an operator reset never arms the breaker", got)
	}
	if rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, []string{node}); len(rows) != 0 {
		t.Errorf("engine-attributed reset rows = %d, want 0: the reset was the operator's own", len(rows))
	}
}

// TestMCSSpecPipelineRetestFirstTimeFailureOnRerunRoutes: after a unit
// reset and rerun, a different node exhausts — it routes to breakfix
// normally; the breaker's marker check requires the node's own breakfix
// exit, so a peer with no breakfix history is never mistaken for a
// repeat of the returnee's original failure.
func TestMCSSpecPipelineRetestFirstTimeFailureOnRerunRoutes(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	nodes := addSpecSimDomain(t, sim, domain, specSimResScreening, specSimMinNodes)
	dead := nodes[0]
	other := nodes[1]
	rest := nodes[2:]
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: specSimMinNodes})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimSNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{dead}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)
	for _, n := range append([]string{other}, rest...) {
		seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimMNST)
	}
	specRetestLooseTick(t, env)
	// the unit defers whole on the tick the reset plans, so one exit lands;
	// one more tick settles the post-reset unit before the new evidence
	specRetestReturnNode(t, sim, env, dead, specSimResScreening, time.Now())
	specRetestLooseTick(t, env)
	specRetestLooseTick(t, env)
	// the post-reset rerun is a real launch; it settles before the new
	// evidence lands, so its pass can never postdate the seeded failures
	awaitSpecSimVerdicts(t, env, specSimMNST, nodes, screentesthistory.EventTypePassed)

	// this cycle, a different node exhausts
	afterReset := time.Now()
	for _, n := range nodes {
		if n == other {
			specRetestSeedFailuresAfter(t, env, specSimMNST, n, domain, specRetestDefaultCap, afterReset)
			continue
		}
		seedSpecPassedThrough(t, env, []string{n}, domain, afterReset, specSimMNST)
	}

	capKey := "failure_cap_exceeded/MNST/" + domain
	reviewKey := "group_needs_review/MNST/" + domain
	specRetestTick(t, env, nil, []string{capKey}, []string{reviewKey})
	if got := specSimTransitionCount(t, env, other, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("newly-exhausted peer ROUTED_TO_BREAKFIX rows = %d, want 1: it routes normally, never mistaken for the returnee", got)
	}
}

// TestMCSSpecPipelineRetestLateReturneeAfterOverdueIsNotReset: a mate
// exits after its destination's wait window (anchored on the last test
// event, no entry attestation on record) — late, so no reset plans and the
// mate stays ignored as overdue: one "returned late" record, no review, and
// never routed a second time.
func TestMCSSpecPipelineRetestLateReturneeAfterOverdueIsNotReset(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	nodes := addSpecSimDomain(t, sim, domain, specSimResScreening, specSimMinNodes)
	mate := nodes[0]
	peers := nodes[1:]
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: specSimMinNodes})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	// the anchor (last test event; no entry attestation) is 4h old against
	// the breakfix role's 3h wait, so an exit at "now" lands outside it
	base := time.Now().Add(-4 * time.Hour)
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, domain, base, specSimSNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{mate}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)
	for _, peer := range peers {
		seedSpecPassedThrough(t, env, []string{peer}, domain, base, specSimMNST)
	}

	specRetestLooseTick(t, env)
	sim.requireOnlyReservation(t, mate, specSimResBreakfix)

	// the mate exits after anchor+wait: late, ignored, not reset
	specRetestReturnNode(t, sim, env, mate, specSimResScreening, time.Now())
	reviewKey := "group_needs_review/MNST/" + domain
	specRetestLooseTick(t, env)
	specRetestTick(t, env, nil, nil, []string{reviewKey})
	if rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, nodes); len(rows) != 0 {
		t.Errorf("reset rows after a late return = %d, want 0: a late exit is never taken back", len(rows))
	}
	if got := specSimTransitionCount(t, env, mate, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("mate ROUTED_TO_BREAKFIX rows = %d, want 1 (unchanged): a late return never routes it again", got)
	}
	late := 0
	for _, reason := range specSimTransitionReasons(t, env, mate, pipeline.NodeTransitionExcluded, pipeline.PhaseMNST) {
		if reason == "excluded: returned late, not taken back" {
			late++
		}
	}
	if late != 1 {
		t.Errorf("returned-late records for the mate = %d, want exactly one across two ticks", late)
	}
}

// TestMCSSpecPipelineRetestLateReturneeWithoutEnteredIsIgnored: a node
// breakfix never admitted (no ENTERED attestation) is late when its exit
// lands after its last test event plus the wait window — ignored, not reset;
// its twin exiting inside the window resets normally.
func TestMCSSpecPipelineRetestLateReturneeWithoutEnteredIsIgnored(t *testing.T) {
	t.Parallel()

	t.Run("late is ignored", func(t *testing.T) {
		t.Parallel()
		sim := newSpecRetestSim(t)
		domain := "nvl72rack1"
		node := domain + "-late1"
		sim.addNode(t, node, domain, specSimResScreening)
		env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: 1})
		SeedRegistryNodes(t, env, node)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		// no ENTERED event ever: the anchor is the last test event alone,
		// 4h old against the 3h wait
		base := time.Now().Add(-4 * time.Hour)
		seedSpecPassedThrough(t, env, []string{node}, domain, base, specSimSNST)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)

		specRetestLooseTick(t, env)
		sim.requireOnlyReservation(t, node, specSimResBreakfix)

		specRetestReturnNode(t, sim, env, node, specSimResScreening, time.Now())
		reviewKey := "group_needs_review/MNST/" + domain
		specRetestLooseTick(t, env)
		specRetestTick(t, env, nil, nil, []string{reviewKey})
		if rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, []string{node}); len(rows) != 0 {
			t.Errorf("reset rows = %d, want 0: a late exit with no entry is ignored, not reset", len(rows))
		}
	})

	t.Run("in window resets", func(t *testing.T) {
		t.Parallel()
		sim := newSpecRetestSim(t)
		domain := "nvl72rack2"
		node := domain + "-onwindow1"
		sim.addNode(t, node, domain, specSimResScreening)
		env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: 1})
		SeedRegistryNodes(t, env, node)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		// still no ENTERED event, but the exit lands well inside the wait
		base := specSimEvidenceBase()
		seedSpecPassedThrough(t, env, []string{node}, domain, base, specSimSNST)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, domain, screentesthistory.EventTypeFailed, base.Add(-time.Duration(specRetestDefaultCap-1)*time.Minute), specRetestDefaultCap)

		specRetestLooseTick(t, env)
		sim.requireOnlyReservation(t, node, specSimResBreakfix)

		specRetestReturnNode(t, sim, env, node, specSimResScreening, time.Now())
		specRetestLooseTick(t, env)
		if rows := specRetestResetRows(t, env, pipeline.PhaseMNST, specRetestTouchlessEngineIdentity, []string{node}); len(rows) != 1 {
			t.Errorf("reset rows = %d, want 1: an in-window exit resets the unit", len(rows))
		}
	})
}

// TestMCSSpecPipelineRetestCreditEdgeNeverResets: an ordinary credit edge
// (SNST here) never plans a reset on a return: planning a reset is a no-op for any
// edge whose on_return is not retest_phase.
func TestMCSSpecPipelineRetestCreditEdgeNeverResets(t *testing.T) {
	t.Parallel()

	sim := newSpecRetestSim(t)
	domain := "nvl72rack1"
	node := domain + "-node1"
	sim.addNode(t, node, domain, specSimResScreening)
	env := setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: 1, snstOnFail: specRetestSnstCredit})
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{node}, domain, screentesthistory.EventTypeFailed, base, 1)

	specRetestLooseTick(t, env)
	requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST)
	sim.requireOnlyReservation(t, node, specSimResBreakfix)

	specRetestReturnNode(t, sim, env, node, specSimResScreening, time.Now())
	specRetestTick(t, env, []string{node}, nil, nil)

	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 0 {
		t.Errorf("SNST PHASE_STARTED rows = %d, want 0: credit settles the routed test without a rerun", got)
	}
	if rows := specRetestResetRows(t, env, pipeline.PhaseSNST, specRetestTouchlessEngineIdentity, []string{node}); len(rows) != 0 {
		t.Errorf("reset rows for a credit edge = %d, want 0: credit never plans a reset", len(rows))
	}
}

// specRetestNodeUnitFixture is a domain of four nodes: dead exhausted SNST
// (node-grouped, retest_phase edge) and the peers passed it; the first tick
// routes dead to breakfix
func specRetestNodeUnitFixture(t *testing.T) (sim *specSimCluster, env *TestEnvironment, domain string, nodes []string) {
	t.Helper()
	sim = newSpecRetestSim(t)
	domain = "nvl72rack1"
	nodes = addSpecSimDomain(t, sim, domain, specSimResScreening, specSimMinNodes)
	env = setupSpecRetestEnv(t, sim, specRetestSpec{minNodes: specSimMinNodes, snstOnFail: specRetestSnstRetest, snstNodeUnit: true})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{nodes[0]}, domain, screentesthistory.EventTypeFailed, base, 1)
	for _, peer := range nodes[1:] {
		seedSpecPassedThrough(t, env, []string{peer}, domain, base, specSimSNST)
	}
	specRetestLooseTick(t, env)
	return sim, env, domain, nodes
}

// TestMCSSpecPipelineRetestNodeUnit: retest_phase on a node-grouped phase
// resets the returnee alone. Peers that already passed SNST are not reset, and
// MNST (domain-grouped) holds until the returnee finishes its rerun, then
// launches with it.
func TestMCSSpecPipelineRetestNodeUnit(t *testing.T) {
	t.Parallel()

	t.Run("returnee reruns alone then MNST launches with it", func(t *testing.T) {
		t.Parallel()
		sim, env, _, nodes := specRetestNodeUnitFixture(t)
		dead, peers := nodes[0], nodes[1:]
		requireSpecSimLastTransition(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST)
		sim.requireOnlyReservation(t, dead, specSimResBreakfix)
		if rows := specRetestResetRows(t, env, pipeline.PhaseSNST, specRetestTouchlessEngineIdentity, nodes); len(rows) != 0 {
			t.Fatalf("reset rows before any return = %d, want 0", len(rows))
		}

		specRetestReturnNode(t, sim, env, dead, specSimResScreening, time.Now())
		specRetestLooseTick(t, env)
		sim.requireOnlyReservation(t, dead, specSimResScreening)
		rows := specRetestResetRows(t, env, pipeline.PhaseSNST, specRetestTouchlessEngineIdentity, nodes)
		if len(rows) != 1 || rows[0].node != dead {
			t.Fatalf("SNST reset rows = %+v, want exactly the returnee's own", rows)
		}
		for _, peer := range peers {
			if got := specRetestResetRows(t, env, pipeline.PhaseSNST, specRetestTouchlessEngineIdentity, []string{peer}); len(got) != 0 {
				t.Errorf("peer %s SNST reset rows = %d, want 0: a node-unit retest never resets peers", peer, len(got))
			}
		}
		if got := specSimTransitionCount(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST); got != 1 {
			t.Errorf("returnee ROUTED_TO_BREAKFIX rows = %d, want 1 (unchanged): the reset defers it, no second routing", got)
		}

		// the returnee reruns SNST alone; MNST does not launch with its peers
		// while the returnee still owes SNST
		specRetestTick(t, env, []string{dead}, nil, nil)
		for _, n := range nodes {
			if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
				t.Errorf("node %s: MNST PHASE_STARTED rows = %d, want 0 while the returnee reruns SNST", n, got)
			}
		}
		for _, peer := range peers {
			if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 0 {
				t.Errorf("peer %s: SNST PHASE_STARTED rows = %d, want 0: peers are not rerun", peer, got)
			}
		}

		// the rerun passes; MNST launches for the whole domain
		awaitSpecSimVerdicts(t, env, specSimSNST, []string{dead}, screentesthistory.EventTypePassed)
		specRetestTick(t, env, nodes, nil, nil)
		for _, n := range nodes {
			if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
				t.Errorf("node %s: MNST PHASE_STARTED rows = %d, want 1: MNST launches with the returnee", n, got)
			}
		}
	})

	t.Run("failed rerun parks the returnee", func(t *testing.T) {
		t.Parallel()
		sim, env, _, nodes := specRetestNodeUnitFixture(t)
		dead := nodes[0]
		specRetestReturnNode(t, sim, env, dead, specSimResScreening, time.Now())
		specRetestLooseTick(t, env)
		if rows := specRetestResetRows(t, env, pipeline.PhaseSNST, specRetestTouchlessEngineIdentity, nodes); len(rows) != 1 {
			t.Fatalf("SNST reset rows = %d, want the returnee's one reset", len(rows))
		}

		// the rerun fails after the reset's cutoff
		specRetestSeedFailuresAfter(t, env, specSimSNST, dead, specSimDomainOf(dead), 1, time.Now())
		specRetestTick(t, env, nil, []string{"group_needs_review/SNST"}, nil)
		specRetestTick(t, env, nil, []string{"group_needs_review/SNST"}, nil)
		if got := specSimTransitionCount(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST); got != 1 {
			t.Errorf("returnee ROUTED_TO_BREAKFIX rows = %d, want 1: the failed retest parks, it never routes again", got)
		}
		sim.requireOnlyReservation(t, dead, specSimResScreening)
		if rows := specRetestResetRows(t, env, pipeline.PhaseSNST, specRetestTouchlessEngineIdentity, nodes); len(rows) != 1 {
			t.Errorf("SNST reset rows = %d, want the one reset and no second", len(rows))
		}
		for _, n := range nodes {
			if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
				t.Errorf("node %s: MNST PHASE_STARTED rows = %d, want 0 while the parked returnee owes SNST", n, got)
			}
		}
	})
}

// ---- spec load refusals --------------------------------------------------

const specRetestTerminalRefusalScript = "e2e_spec_pipeline_retest_terminal_refusal.star"

// specRetestTerminalRefusalStarlark declares retest_phase on a terminal
// (finish-in-place) phase; spec load accepts it, since the rerun itself
// re-verifies the node, where a credited return there is refused
const specRetestTerminalRefusalStarlark = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "screening_reservation", "breakfix": "breakfix_reservation"},
        "role_intake_policy": {"breakfix": "quiesced"},
        "notification_channel": "#screentest-spec-harness",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
    },
    "phases": [
        {
            "name": "MNST",
            "role": "screening",
            "suite": "mnst",
            "grouping": {"unit": "domain"},
            "min_nodes": 1,
            "max_test_runs": 2,
            "launch": {"unit": "domain", "mode": "available"},
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "retest_phase"}},
            "on_pass": {"to_role": "screening"},
        },
    ],
}

def check():
    """
    Resolve the spec; a terminal phase declaring on_return "retest_phase"
    loads, where a credited return on a terminal phase would be refused.
    """
    spec = touchless.resolve_spec(SPEC)

register_workflow(check)
`

func setupSpecRetestRefusalEnv(t *testing.T, script, source string) *TestEnvironment {
	t.Helper()
	sim := newSpecSimCluster(t, specSimResScreening, specSimResBreakfix)
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix"),
		scripts: []specSimScript{
			{name: script, source: source},
		},
	})
}

// TestMCSSpecPipelineRetestSpecAcceptsTerminalRetestPhase pins that spec load accepts
// retest_phase on a terminal phase.
func TestMCSSpecPipelineRetestSpecAcceptsTerminalRetestPhase(t *testing.T) {
	t.Parallel()

	t.Run("terminal phase may retest", func(t *testing.T) {
		t.Parallel()
		env := setupSpecRetestRefusalEnv(t, specRetestTerminalRefusalScript, specRetestTerminalRefusalStarlark)
		run := env.RunWorkflow(specRetestTerminalRefusalScript, "check", nil)
		if run == nil {
			t.Fatal("check run was nil")
		}
		if err := run.Get(env.Context(), nil); err != nil {
			t.Fatalf("resolve_spec refused a terminal retest_phase edge: %v", err)
		}
	})
}
