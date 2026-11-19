// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// Breakfix-return semantics of the spec-driven touchless engine: the
// attestation-as-epoch mechanism (a node-history EXITED_BREAKFIX event is the
// epoch; the routing edge's on_return names what it re-opens) and the
// walk-supersession rule (owed work is the successor of the furthest settled
// pass, so a later tagged pass advances a node past a dead earlier phase and
// routing never routes the superseded exhaustion).
//
// The screentest module and its store are real and the platform half runs
// against MCS cluster state; the shared harness lives in spec_pipeline_sim.go.
// Returns are performed the way a breakfix workflow performs them (reservation
// swap, resume, then the attestation history event) and every verdict is
// asserted against the durable store.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const specReturnsEngineScript = "e2e_spec_pipeline_returns_engine.star"

// specReturnsEngineTemplate is the spec-driven engine tick with four fixture
// insert points: the hold_policy dict, the group phases' min_nodes, SNST's attempt cap plus
// optional on_fail route, and MNST's optional on_fail route. tick_check
// asserts launches exactly and raised keys by containment/absence: the
// return scenarios pin specific notices (the cap, the review) without
// re-pinning every sibling family's condition inventory
const specReturnsEngineTemplate = `
SPEC = {
    "name": "e2e_touchless_pipeline",
%s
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
            "max_test_runs": %d,
            %s
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suites": ["mnst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": %d,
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
            "min_nodes": %d,
            "max_test_runs": 3,
            "on_pass": {"to": "WLST", "via": "history"},
        },
        {
            "name": "WLST",
            "role": "multirack",
            "suites": ["wlst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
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

    # raised keys are netted from the primitives' condition sets (last word
    # per key wins, mirroring the flush): the harness runs no chat sender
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

    Key arguments are prefixes: one-shot kinds append their named hostnames to
    the key, so scenarios pin kind/phase/group without restating the payload.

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
    override door — the same activity the REPL binding drives.

    Args:
        run_id: string, the run whose results are overridden.
        nodes: string, SLURM node-list expression naming the nodes.
    """
    screentest.override_run(run_id, "operator accepts the result", nodes = nodes, result = "PASSED")

register_workflow(tick_check)
register_workflow(tick_loose)
register_workflow(override_lever)
`

// specReturnsSpec parameterizes the template. onFail lines must be whole
// fixture fragments (including the trailing comma) or empty
type specReturnsSpec struct {
	holdPolicy string
	minNodes   int
	snstCap    int
	snstOnFail string
	mnstOnFail string
}

// specReturnsEngineStarlark renders the template for one scenario's hold
// policy and routes. Which handoff role the spec binds follows the hold_policy
// itself: every role it names, routed to or only held in, is one role_bindings
// must cover too
func specReturnsEngineStarlark(t *testing.T, spec specReturnsSpec) string {
	t.Helper()
	holdPolicy := ""
	roles := []string{"screening", "multirack", "healthy"}
	if spec.holdPolicy != "" {
		holdPolicy = `"hold_policy": ` + spec.holdPolicy + ","
		// the roles a spec needs are whichever its hold_policy text names, not
		// which named constant it happens to equal, since a spec can hold more
		// than one role at once (see specReturnsBothHolds)
		if strings.Contains(spec.holdPolicy, `"breakfix"`) {
			roles = append(roles, "breakfix")
		}
		if strings.Contains(spec.holdPolicy, `"debug"`) {
			roles = append(roles, "debug")
		}
		if strings.Contains(spec.holdPolicy, `"triage"`) {
			roles = append(roles, "triage")
		}
	}
	return fmt.Sprintf(specReturnsEngineTemplate, specSimBindingsBlock(t, roles...),
		holdPolicy, spec.snstCap, spec.snstOnFail, spec.minNodes, spec.mnstOnFail, spec.minNodes, spec.minNodes)
}

const (
	specReturnsSnstToBreakfix       = `"on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},`
	specReturnsSnstToBreakfixCredit = `"on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},`
	specReturnsMnstToBreakfix       = `"on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},`
	specReturnsMnstToBreakfixCredit = `"on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},`
	specReturnsMnstToDebug          = `"on_fail": {"node": {"to_role": "debug", "on_return": "credit"}},`
	specReturnsBreakfixHold         = `{"breakfix": {"wait_seconds": 3 * 60 * 60}}`
	specReturnsDebugHold            = `{"debug": {"wait_seconds": 3 * 60 * 60}}`
	specReturnsBothHolds            = `{"breakfix": {"wait_seconds": 3 * 60 * 60}, "debug": {"wait_seconds": 3 * 60 * 60}}`
	// triage is where breakfix keeps a node while it repairs it; no route targets it
	specReturnsBreakfixTriageHolds = `{"breakfix": {"wait_seconds": 3 * 60 * 60}, "triage": {"wait_seconds": 3 * 60 * 60}}`
)

// specReturnsSuiteStarlark registers the SNST/MNST validators. Nodes whose
// hostname carries the "-bad" marker fail SNST deterministically, so the
// repeat-cycle scenario can spend real attempts instead of seeding them
const specReturnsSuiteStarlark = `
def snst_phase(node_group):
    """
    Validate a group of nodes for the SNST phase; "-bad" nodes always fail.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    bad = {}
    for node in node_group.nodes:
        if "-bad" in node:
            bad[node] = "synthetic screening failure"
    if bad:
        return {
            "result": False,
            "failure_reason": "synthetic screening failure",
            "failed_test": "snst_synthetic",
            "repro_cmd": "",
            "log_path": "",
            "known_bad_nodes": bad,
        }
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

const specReturnsGroupSuiteStarlark = `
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

func newSpecReturnsSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix,
		specSimResHealthy, specSimResDebug)
}

func setupSpecReturnsEnv(t *testing.T, sim *specSimCluster, spec specReturnsSpec) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy", "debug"),
		scripts: []specSimScript{
			{name: specReturnsEngineScript, source: specReturnsEngineStarlark(t, spec)},
			{name: specSimNodeSuiteScript, source: specReturnsSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specReturnsGroupSuiteStarlark},
		},
	})
}

// specReturnsAttest records the remediation-exit attestation exactly as a
// breakfix workflow does after its reservation swap and resume: a node-history
// EXITED_BREAKFIX event on the hostname. That event is the node's epoch
func specReturnsAttest(t *testing.T, env *TestEnvironment, hostname string, at time.Time) {
	t.Helper()
	if _, err := env.Pool.Exec(specSimTenantContext(t), `
		INSERT INTO node_history (tenant_uuid, hostname, workflow_id, event_type, occurred_at)
		VALUES (@tenant_uuid, @hostname, 'wf-breakfix-return', @event_type, @occurred_at)`,
		pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "hostname": hostname, "event_type": history.EXITED_BREAKFIX, "occurred_at": at.UTC()}); err != nil {
		t.Fatalf("insert attestation for %s: %v", hostname, err)
	}
}

// specReturnsReturnNode performs the breakfix exit choreography the workflow
// scripts perform: reservation swap, resume, then the attestation
func specReturnsReturnNode(t *testing.T, sim *specSimCluster, env *TestEnvironment, hostname, reservation string, at time.Time) {
	t.Helper()
	sim.moveNode(t, hostname, reservation)
	sim.resumeNode(t, hostname)
	specReturnsAttest(t, env, hostname, at)
}

// specReturnsSeedReset writes an operator reset cutoff row directly; the
// GREATEST scenario pins the read path, and the operator door's own writes
// (reset transitions beside the cutoff) are covered by the reset family
func specReturnsSeedReset(t *testing.T, env *TestEnvironment, nodeID string, resetAt time.Time) {
	t.Helper()
	scope := pipeline.TouchlessPipelineScope()
	if _, err := env.Pool.Exec(specSimTenantContext(t), `
		INSERT INTO screentest_pipeline_resets (tenant_uuid, script_name, entrypoint_name, datacenter_node_id, created_by, reset_at)
		VALUES (@tenant_uuid, @script_name, @entrypoint_name, @node_id, 'mcs-returns', @reset_at)`,
		pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "script_name": scope.ScriptName, "entrypoint_name": scope.EntrypointName, "node_id": nodeID, "reset_at": resetAt.UTC()}); err != nil {
		t.Fatalf("insert reset for %s: %v", nodeID, err)
	}
}

func specReturnsTick(t *testing.T, env *TestEnvironment, launched, raisedAny, notRaised []string) {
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

func specReturnsLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

// ---- scenarios --------------------------------------------------------------

// TestMCSSpecPipelineReturnsPassedSnstStaysPlainUnderCredit: a node whose
// SNST evidence already settled PASSED returns from an MNST breakfix routing
// with a fresh attestation — credit only ever touches blocking evidence, so
// the standing SNST pass is untouched (no credit, no relaunch) and the node
// graduates normally on its own recorded pass. Breakfix hands it back to
// screening although it now owes MRST, so reconcile also moves it home
func TestMCSSpecPipelineReturnsPassedSnstStaysPlainUnderCredit(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	node := "nvl72rack1-node1"
	sim.addNode(t, node, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixHold, minNodes: 1, snstCap: 1, mnstOnFail: specReturnsMnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, []string{node}, "nvl72rack1", base, specSimSNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-time.Duration(3-1)*time.Minute), 3)

	specReturnsLooseTick(t, env)
	requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST)
	sim.requireOnlyReservation(t, node, specSimResBreakfix)

	specReturnsReturnNode(t, sim, env, node, specSimResScreening, time.Now())
	specReturnsLooseTick(t, env)

	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 0 {
		t.Errorf("SNST PHASE_STARTED rows = %d, want 0: credit never touches a settled pass", got)
	}
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
		t.Errorf("SNST PHASE_PASSED rows = %d, want 1: the original pass stands, uncredited", got)
	}
	// credit settles MNST in place, so MNST never relaunches; the node owes
	// MRST, which runs in the multirack role, so the return tick hands it
	// over and the next tick holds it at MRST: MRST launches in domain pairs
	// and its lone domain waits for a partner
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
		t.Errorf("MNST PHASE_STARTED rows = %d, want 0: MNST's credited failure settles in place, no rerun", got)
	}
	sim.requireOnlyReservation(t, node, specSimResMultirack)
	specReturnsTick(t, env, nil, nil, nil)
	specReturnsRequirePartnerWait(t, env, node)
}

// specReturnsRequirePartnerWait pins a lone domain's arrival at MRST: the
// node owes MRST, and MRST launching in domain pairs holds it for a partner
func specReturnsRequirePartnerWait(t *testing.T, env *TestEnvironment, node string) {
	t.Helper()
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMRST); got != 1 {
		t.Errorf("%s MRST PHASE_SKIPPED rows = %d, want 1: the node owes MRST and waits for a partner domain", node, got)
	}
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMRST); got != 0 {
		t.Errorf("%s MRST PHASE_STARTED rows = %d, want 0: a lone domain never launches a pair phase", node, got)
	}
}

// TestMCSSpecPipelineReturnsUnknownRoutedReturn: a node whose routing
// evidence settled UNKNOWN at its cap returns — UNKNOWN is a blocking
// verdict (only NONE is not a verdict), so credit applies exactly as for a
// failed routing: the verdict predates the breakfix exit.
func TestMCSSpecPipelineReturnsUnknownRoutedReturn(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	node := "nvl72rack1-node1"
	sim.addNode(t, node, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixHold, minNodes: 1, snstCap: 1, snstOnFail: specReturnsSnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{node}, "nvl72rack1", screentesthistory.EventTypeUnknown, specSimEvidenceBase(), 1)

	specReturnsLooseTick(t, env)
	requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST)
	sim.requireOnlyReservation(t, node, specSimResBreakfix)

	specReturnsReturnNode(t, sim, env, node, specSimResScreening, time.Now())
	specReturnsTick(t, env, []string{node}, nil, nil)
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 0 {
		t.Errorf("SNST PHASE_STARTED rows = %d, want 0: credit settles the routed UNKNOWN verdict in place, no relaunch", got)
	}
}

// TestMCSSpecPipelineReturnsSupersessionLever: a node dead at MNST (exhausted
// unrouted, group held, review raised) is advanced by an operator's tagged
// manual MRST pass — the walk owes past MNST, the park dissolves, the review
// clears, and the group graduates on resolution.
func TestMCSSpecPipelineReturnsSupersessionLever(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	dead := nodes[0]
	peers := nodes[1:]
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{minNodes: specSimMinNodes, snstCap: 1})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, "nvl72rack1", base, specSimSNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{dead}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-time.Duration(3-1)*time.Minute), 3)
	for _, peer := range peers {
		seedSpecPassedThrough(t, env, []string{peer}, "nvl72rack1", base, specSimMNST)
	}

	reviewKey := "group_needs_review/MNST/nvl72rack1"
	specReturnsTick(t, env, nil, []string{reviewKey}, nil)
	for _, n := range nodes {
		sim.requireOnlyReservation(t, n, specSimResScreening)
	}
	for _, peer := range peers {
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
			t.Errorf("peer %s graduated %d times while the park stands, want 0", peer, got)
		}
	}

	// the operator lever: a tagged manual MRST run records a pass for the
	// dead node — the next tick's walk owes it past MNST
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{dead}, "nvl72rack1", screentesthistory.EventTypePassed, time.Now(), 1)
	specReturnsTick(t, env, nil, nil, []string{reviewKey})
	specReturnsLooseTick(t, env)

	for _, n := range nodes {
		sim.requireOnlyReservation(t, n, specSimResMultirack)
	}
	for _, peer := range peers {
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 1 {
			t.Errorf("peer %s graduated %d times after the park dissolved, want 1", peer, got)
		}
	}
	if got := specSimTransitionCount(t, env, dead, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 0 {
		t.Errorf("dead node routed %d times, want 0: MNST routes nowhere and the exhaustion is superseded", got)
	}
}

// TestMCSSpecPipelineReturnsSupersededExhaustionNeverRoutes pins the routing
// half of the lever on a routed phase: an MNST exhaustion the spec would
// route to breakfix is superseded by a later MRST pass — the node is
// never handed to the destination, and the walk carries it to the owed
// phase's role instead.
func TestMCSSpecPipelineReturnsSupersededExhaustionNeverRoutes(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	node := "nvl72rack1-node1"
	sim.addNode(t, node, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixHold, minNodes: 1, snstCap: 1, mnstOnFail: specReturnsMnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, []string{node}, "nvl72rack1", base, specSimSNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-time.Duration(3-1)*time.Minute), 3)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{node}, "nvl72rack1", screentesthistory.EventTypePassed, base.Add(30*time.Minute), 1)

	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, node, specSimResMultirack)
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 0 {
		t.Errorf("node routed %d times, want 0: a superseded exhaustion is never routed", got)
	}
}

// TestMCSSpecPipelineReturnsSkipRecipeSupersedesAcrossExclusion pins the
// full skip recipe on an unrouted-exhaustion park, end to end: the operator
// excludes the parked node from eligibility, physically moves it to the next
// phase's role and records a tagged later-phase pass while it is out of
// scope, then re-includes it. The walk owes the node nothing in between —
// the later pass supersedes the exhaustion — so the pipeline never drags it
// back, the park clears, and the node stands with its group.
func TestMCSSpecPipelineReturnsSkipRecipeSupersedesAcrossExclusion(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	parked := nodes[0]
	peers := nodes[1:]
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{minNodes: specSimMinNodes, snstCap: 1})
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	for _, n := range nodes {
		seedSpecPassedThrough(t, env, []string{n}, "nvl72rack1", base, specSimSNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{parked}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-time.Duration(3-1)*time.Minute), 3)
	for _, peer := range peers {
		seedSpecPassedThrough(t, env, []string{peer}, "nvl72rack1", base, specSimMNST)
	}

	// the park stands while the parked node owes MNST
	reviewKey := "group_needs_review/MNST/nvl72rack1"
	specReturnsTick(t, env, nil, []string{reviewKey}, nil)

	// recipe step 1: exclude the parked node from eligibility — it reads as
	// vanished everywhere and its group stops waiting
	scopeSpecSimPipeline(t, env, strings.Join(peers, ","))

	// recipe steps 2-3: while excluded, the operator moves the node to the
	// next phase's role and a tagged manual MRST run records its pass; a
	// tick in between must not touch the out-of-scope node
	sim.moveNode(t, parked, specSimResMultirack)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, []string{parked}, "nvl72rack1", screentesthistory.EventTypePassed, time.Now(), 1)
	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, parked, specSimResMultirack)
	// with the parked node gone, its peers settle MNST and reach MRST three
	// short of four with nothing coming: a shortfall wait, once each
	shortfall := "3 launchable member(s) of quorum 4"
	for _, peer := range peers {
		requireSpecSimTransitionOnce(t, env, peer, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMRST,
			pipeline.ReasonCodeNone, shortfall)
	}

	// recipe step 4: re-include — the walk owes the node nothing in between
	// (the MRST pass supersedes the MNST exhaustion), so the park stays
	// cleared and nothing pulls the node back. The whole unit reaches MRST
	// together: a passed member stays a cohort peer until its group settles,
	// so rejoining the group's next campaign is the recipe's end state; the
	// lone domain then waits for an MRST partner, a wait its due peers record
	// and the node that already passed MRST does not
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	specReturnsTick(t, env, nil, nil, []string{reviewKey})
	requirePartnerWaitAfterShortfall := func() {
		t.Helper()
		requirePartnerWaitOnce := func(n string) {
			t.Helper()
			waits := 0
			for _, reason := range specSimTransitionReasons(t, env, n, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMRST) {
				if strings.Contains(reason, "too few partner groups ready") {
					waits++
				} else if reason != shortfall || n == parked {
					t.Errorf("%s MRST PHASE_SKIPPED reason %q, want only the partner wait or a peer's earlier shortfall", n, reason)
				}
			}
			want := 1
			if n == parked {
				want = 0
			}
			if waits != want {
				t.Errorf("%s MRST partner-wait rows = %d, want %d", n, waits, want)
			}
			if got := specSimTransitionCount(t, env, n, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMRST); got != 0 {
				t.Errorf("%s MRST PHASE_STARTED rows = %d, want 0: a lone domain never launches a pair phase", n, got)
			}
		}
		for _, n := range nodes {
			requirePartnerWaitOnce(n)
		}
	}
	requirePartnerWaitAfterShortfall()
	// an unchanged wait is written once: the next tick restates nothing
	specReturnsLooseTick(t, env)
	requirePartnerWaitAfterShortfall()
	for _, n := range nodes {
		sim.requireOnlyReservation(t, n, specSimResMultirack)
	}
	for _, peer := range peers {
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 1 {
			t.Errorf("peer %s graduated %d times through the recipe, want 1", peer, got)
		}
	}
	if got := specSimTransitionCount(t, env, parked, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 0 {
		t.Errorf("parked routed %d times, want 0: the exhaustion is superseded", got)
	}
	if got := specSimTransitionCount(t, env, parked, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
		t.Errorf("parked moved by the pipeline %d times, want 0: the operator's move is the recipe's", got)
	}
}

// ---- credit scenarios ---------------------------------------------------------

// specReturnsEnter records the remediation-entry attestation the way a
// breakfix workflow does when it accepts a routed node
func specReturnsEnter(t *testing.T, env *TestEnvironment, hostname string, at time.Time) {
	t.Helper()
	if _, err := env.Pool.Exec(specSimTenantContext(t), `
		INSERT INTO node_history (tenant_uuid, hostname, workflow_id, event_type, occurred_at)
		VALUES (@tenant_uuid, @hostname, 'wf-breakfix-entry', @event_type, @occurred_at)`,
		pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "hostname": hostname, "event_type": history.ENTERED_BREAKFIX, "occurred_at": at.UTC()}); err != nil {
		t.Fatalf("insert entry attestation for %s: %v", hostname, err)
	}
}

// TestMCSSpecPipelineReturnsCreditAdvancesWithoutRerun: the NVL72 parity
// shape — an SNST breakfix edge with on_return: credit. The failed node is
// routed, EXITED_BREAKFIX lands, the node returns, and SNST folds
// credited-settled: it advances to MNST with its peer, no SNST rerun and no
// minted SNST pass record — the failure story stands as routing wrote it.
func TestMCSSpecPipelineReturnsCreditAdvancesWithoutRerun(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	failed := "nvl72rack1-node1"
	peer := "nvl72rack1-node2"
	sim.addNode(t, failed, "nvl72rack1", specSimResScreening)
	sim.addNode(t, peer, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixHold, minNodes: 2, snstCap: 1, snstOnFail: specReturnsSnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, failed, peer)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, []string{peer}, "nvl72rack1", base, specSimSNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{failed}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)

	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, failed, specSimResBreakfix)
	if got := specSimTransitionCount(t, env, failed, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST); got != 1 {
		t.Fatalf("ROUTED_TO_BREAKFIX rows = %d, want 1", got)
	}

	specReturnsReturnNode(t, sim, env, failed, specSimResScreening, time.Now())
	specReturnsTick(t, env, []string{failed, peer}, nil, nil)

	if got := specSimTransitionCount(t, env, failed, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 0 {
		t.Errorf("SNST PHASE_STARTED rows = %d, want 0: credit settles the routed test without a rerun", got)
	}
	for _, node := range []string{failed, peer} {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("%s MNST PHASE_STARTED rows = %d, want 1: the credited node advances with its peer", node, got)
		}
	}
	if got := specSimTransitionCount(t, env, failed, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 0 {
		t.Errorf("SNST PHASE_PASSED rows = %d, want 0: credit never mints a pass record", got)
	}
	// the returned node runs undrained in its home reservation
	sim.requireOnlyReservation(t, failed, specSimResScreening)
	if sim.isDrained(t, failed) {
		t.Errorf("returned node %s left drained after advancing to MNST", failed)
	}
}

// TestMCSSpecPipelineReturnsCreditWaitsWhileBreakfixHoldsElsewhere: a
// breakfix that moves the routed node into its own triage reservation while it
// repairs it. The spec declares triage in hold_policy with no route to it, so
// the node is still in repair there: its domain waits instead of judging it
// vanished and raising insufficient_nodes for the lone peer, and the return is
// credited into MNST beside that peer
func TestMCSSpecPipelineReturnsCreditWaitsWhileBreakfixHoldsElsewhere(t *testing.T) {
	t.Parallel()

	sim := newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix,
		specSimResHealthy, specSimResTriage)
	failed := "nvl72rack1-node1"
	peer := "nvl72rack1-node2"
	sim.addNode(t, failed, "nvl72rack1", specSimResScreening)
	sim.addNode(t, peer, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixTriageHolds, minNodes: 2, snstCap: 1, snstOnFail: specReturnsSnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, failed, peer)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, []string{peer}, "nvl72rack1", base, specSimSNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{failed}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)

	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, failed, specSimResBreakfix)

	// breakfix takes the node in, then keeps it in its own reservation while it repairs it
	specReturnsEnter(t, env, failed, time.Now())
	sim.moveNode(t, failed, specSimResTriage)
	specReturnsTick(t, env, nil, nil, []string{"insufficient_nodes/MNST/"})

	specReturnsReturnNode(t, sim, env, failed, specSimResScreening, time.Now())
	specReturnsTick(t, env, []string{failed, peer}, nil, nil)
	for _, node := range []string{failed, peer} {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("%s MNST PHASE_STARTED rows = %d, want 1: the credited node advances with its peer", node, got)
		}
	}
}

// TestMCSSpecPipelineReturnsCreditCrashWindowFallsBackToRedundantCycle: the
// verified breakfix crash window — reservation swap and resume land before
// the exit record, then the workflow dies. A returned node with no fresh
// attestation folds nothing, so it behaves as any exhausted node would:
// its settled evidence re-routes it for one redundant
// remediation cycle, self-healing and with no operator park; the exit record
// the second cycle writes then credits it forward.
func TestMCSSpecPipelineReturnsCreditCrashWindowFallsBackToRedundantCycle(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	node := "nvl72rack1-bad1"
	sim.addNode(t, node, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixHold, minNodes: 1, snstCap: 1, snstOnFail: specReturnsSnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	specReturnsTick(t, env, []string{node}, nil, nil)
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{node}, screentesthistory.EventTypeFailed)
	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, node, specSimResBreakfix)

	// the crash window: swap and resume happened, the exit record never landed
	sim.moveNode(t, node, specSimResScreening)
	sim.resumeNode(t, node)
	specReturnsTick(t, env, nil, nil, []string{"group_needs_review/SNST/nvl72rack1"})
	sim.requireOnlyReservation(t, node, specSimResBreakfix)
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
		t.Errorf("MNST PHASE_STARTED rows = %d, want 0: no attestation credits nothing", got)
	}

	// the second cycle exits properly: the attestation lands and the return credits
	specReturnsReturnNode(t, sim, env, node, specSimResScreening, time.Now())
	specReturnsTick(t, env, []string{node}, nil, nil)
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
		t.Errorf("MNST PHASE_STARTED rows = %d, want 1: the attested return credits the node forward", got)
	}
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 1 {
		t.Errorf("SNST PHASE_STARTED rows = %d, want 1: the fallback never reruns the credited test", got)
	}
}

// TestMCSSpecPipelineReturnsCreditNeverMintsPasses: an attestation older than
// the node's last event settles nothing. Hostnames get reused — the observed
// case is a whole rack's hostnames reassigned to new hardware a month after
// the previous rack finished testing — and the newer-than-last-event
// predicate plus the serial-keyed routing join is what keeps those stale
// hostname-keyed attestations inert against fresh hardware. The node routes
// to breakfix, returns with only the stale attestation, and re-routes.
// Rule pinned: credit needs a blocking verdict predating the breakfix exit;
// an exit older than the verdict credits nothing
func TestMCSSpecPipelineReturnsCreditNeverMintsPasses(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	node := "nvl72rack1-bad1"
	sim.addNode(t, node, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixHold, minNodes: 1, snstCap: 1, snstOnFail: specReturnsSnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	// the previous hardware's exit under this hostname, a month stale
	specReturnsAttest(t, env, node, time.Now().Add(-30*24*time.Hour))
	specReturnsEnter(t, env, node, time.Now().Add(-31*24*time.Hour))

	specReturnsTick(t, env, []string{node}, nil, nil)
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{node}, screentesthistory.EventTypeFailed)
	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, node, specSimResBreakfix)

	// the node comes back the crash-window way (swap and resume, no fresh
	// exit record), so only the stale attestation exists
	sim.moveNode(t, node, specSimResScreening)
	sim.resumeNode(t, node)
	specReturnsLooseTick(t, env)
	// back in breakfix: the uncredited return re-routes
	sim.requireOnlyReservation(t, node, specSimResBreakfix)
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
		t.Errorf("MNST PHASE_STARTED rows = %d, want 0: a stale attestation credits nothing", got)
	}
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 0 {
		t.Errorf("SNST PHASE_PASSED rows = %d, want 0: credit never mints a pass", got)
	}
}

// specReturnsBothBadSuiteStarlark is the suite variant the repeat-cycle
// credit scenario needs: "-bad" nodes fail MNST too, so the second cycle
// spends real attempts the way the first did
const specReturnsBothBadSuiteStarlark = `
def snst_phase(node_group):
    """
    Validate a group of nodes for the SNST phase; "-bad" nodes always fail.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    bad = {}
    for node in node_group.nodes:
        if "-bad" in node:
            bad[node] = "synthetic screening failure"
    if bad:
        return {
            "result": False,
            "failure_reason": "synthetic screening failure",
            "failed_test": "snst_synthetic",
            "repro_cmd": "",
            "log_path": "",
            "known_bad_nodes": bad,
        }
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
    Validate a group of nodes for the MNST phase; "-bad" nodes always fail.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    bad = {}
    for node in node_group.nodes:
        if "-bad" in node:
            bad[node] = "synthetic multi-node failure"
    if bad:
        return {
            "result": False,
            "failure_reason": "synthetic multi-node failure",
            "failed_test": "mnst_synthetic",
            "repro_cmd": "",
            "log_path": "",
            "known_bad_nodes": bad,
        }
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

func setupSpecReturnsBothBadEnv(t *testing.T, sim *specSimCluster, spec specReturnsSpec) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy", "debug"),
		scripts: []specSimScript{
			{name: specReturnsEngineScript, source: specReturnsEngineStarlark(t, spec)},
			{name: specSimNodeSuiteScript, source: specReturnsBothBadSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specReturnsGroupSuiteStarlark},
		},
	})
}

// TestMCSSpecPipelineReturnsCreditRepeatCycleReanchors: fail at SNST, route,
// credit; fail at MNST, route, credit — each cycle's credit keys on its own
// phase's routing and its own newer attestation, so the SNST credit survives
// the MNST routing and the second exit credits MNST without touching SNST.
func TestMCSSpecPipelineReturnsCreditRepeatCycleReanchors(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	node := "nvl72rack1-bad1"
	sim.addNode(t, node, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsBothBadEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixHold, minNodes: 1, snstCap: 1,
		snstOnFail: specReturnsSnstToBreakfixCredit, mnstOnFail: specReturnsMnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	// cycle one: SNST fails at its cap of 1, routes, returns credited
	specReturnsTick(t, env, []string{node}, nil, nil)
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{node}, screentesthistory.EventTypeFailed)
	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, node, specSimResBreakfix)
	specReturnsReturnNode(t, sim, env, node, specSimResScreening, time.Now())

	// cycle two: MNST spends its cap of 3, routes, returns credited
	for range 3 {
		specReturnsTick(t, env, []string{node}, nil, nil)
		awaitSpecSimVerdicts(t, env, specSimMNST, []string{node}, screentesthistory.EventTypeFailed)
	}
	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, node, specSimResBreakfix)
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Fatalf("MNST ROUTED_TO_BREAKFIX rows = %d, want 1", got)
	}
	specReturnsReturnNode(t, sim, env, node, specSimResScreening, time.Now())

	// the second credit carries the node past MNST: reconcile delivers it to
	// the multirack role, where its lone domain waits for an MRST partner
	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, node, specSimResMultirack)
	specReturnsTick(t, env, nil, nil, nil)
	specReturnsRequirePartnerWait(t, env, node)
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 1 {
		t.Errorf("SNST PHASE_STARTED rows = %d, want 1: the first credit survives the second routing", got)
	}
	if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 3 {
		t.Errorf("MNST PHASE_STARTED rows = %d, want 3: attempts spent before the MNST routing stay that epoch's", got)
	}
}

// TestMCSSpecPipelineReturnsRepairWindowAnchorsOnEntry: the overdue clock
// anchors on the breakfix-entry attestation when one postdates the node's
// last run — a slow manual routing raises no false overdue — and a node
// breakfix never accepted still raises the overdue notice at the window from
// its run anchor, because the failure destination has no other signal.
func TestMCSSpecPipelineReturnsRepairWindowAnchorsOnEntry(t *testing.T) {
	t.Parallel()

	run := func(t *testing.T, accepted bool, wantOverdue bool) {
		t.Parallel()
		sim := newSpecReturnsSim(t)
		node := "nvl72rack1-node1"
		sim.addNode(t, node, "nvl72rack1", specSimResScreening)
		env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
			holdPolicy: specReturnsBreakfixHold, minNodes: 1, snstCap: 1, mnstOnFail: specReturnsMnstToBreakfixCredit,
		})
		SeedRegistryNodes(t, env, node)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		// the run evidence is already past the 3h wait when the tick routes
		// the node: only an entry attestation can keep the group waiting
		base := time.Now().Add(-4 * time.Hour)
		seedSpecPassedThrough(t, env, []string{node}, "nvl72rack1", base, specSimSNST)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, "nvl72rack1", screentesthistory.EventTypeFailed, base.Add(-time.Duration(3-1)*time.Minute), 3)

		specReturnsLooseTick(t, env)
		sim.requireOnlyReservation(t, node, specSimResBreakfix)
		if accepted {
			specReturnsEnter(t, env, node, time.Now().Add(-10*time.Minute))
		}

		overdueKey := "participant_overdue/MNST/nvl72rack1"
		if wantOverdue {
			specReturnsTick(t, env, nil, []string{overdueKey}, nil)
		} else {
			specReturnsTick(t, env, nil, nil, []string{overdueKey})
		}
	}
	t.Run("accepted late anchors on entry", func(t *testing.T) { run(t, true, false) })
	t.Run("never accepted raises at the window", func(t *testing.T) { run(t, false, true) })
}

// TestMCSSpecPipelineReturnsEligibilityExclusionStopsRepairWait pins the
// membership algebra's eligibility arm on a mid-custody repair: a routed
// member removed from the eligibility scope reads as the vanished class
// everywhere — the occupant scan shares discovery's one eligibility door —
// so its group stops waiting immediately. Below the quorum the shortfall
// raises the scarcity notice, never participant_overdue, and an approved
// override then launches the remaining members at the lowered bar.
func TestMCSSpecPipelineReturnsEligibilityExclusionStopsRepairWait(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	failed := "nvl72rack1-node1"
	peer := "nvl72rack1-node2"
	sim.addNode(t, failed, "nvl72rack1", specSimResScreening)
	sim.addNode(t, peer, "nvl72rack1", specSimResScreening)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{
		holdPolicy: specReturnsBreakfixHold, minNodes: 2, snstCap: 1, snstOnFail: specReturnsSnstToBreakfixCredit,
	})
	SeedRegistryNodes(t, env, failed, peer)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecPassedThrough(t, env, []string{peer}, "nvl72rack1", base, specSimSNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{failed}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)

	// the exhausted failure routes to the failure destination; the group waits on the repair,
	// so neither the scarcity nor the overdue notice is raised
	specReturnsLooseTick(t, env)
	sim.requireOnlyReservation(t, failed, specSimResBreakfix)
	specReturnsTick(t, env, nil, nil, []string{
		"insufficient_nodes/MNST/nvl72rack1", "participant_overdue/MNST/nvl72rack1",
	})

	// the operator removes the mid-custody member from the eligibility scope:
	// the group stops waiting the same tick — the shortfall raises the
	// scarcity notice, and participant_overdue never fires for a member the scope
	// disowned
	scopeSpecSimPipeline(t, env, peer)
	specReturnsTick(t, env, nil, []string{"insufficient_nodes/MNST/nvl72rack1"}, []string{"participant_overdue/MNST/nvl72rack1"})

	// the scarcity notice answered at the thinned size launches the remaining member
	if _, err := pipeline.CreatePipelineDomainThresholdOverride(specSimTenantContext(t), env.Pool, "operator@example.com",
		pipeline.CreatePipelineDomainThresholdOverrideArgs{
			Scope:          pipeline.TouchlessPipelineScope(),
			DomainName:     "nvl72rack1",
			Phases:         []pipeline.PhaseType{pipeline.PhaseMNST},
			MinNodes:       1,
			OverrideReason: "approved reduced cohort",
			CreatedAt:      time.Now().UTC(),
		}); err != nil {
		t.Fatalf("create threshold override: %v", err)
	}
	specReturnsTick(t, env, []string{peer}, nil, []string{"participant_overdue/MNST/nvl72rack1"})
}

// ---- operator override lever -------------------------------------------------

// specReturnsLatestRunID reads the newest engine-launched run for one test —
// the run id the runs list shows an operator, which the override door keys on
// (node result rows resolve through the run's orchestrations)
func specReturnsLatestRunID(t *testing.T, env *TestEnvironment, test specSimTest) string {
	t.Helper()
	var runID string
	if err := env.Pool.QueryRow(specSimTenantContext(t), `
		SELECT run_id FROM screentest_runs
		WHERE tenant_uuid = @tenant_uuid AND entrypoint_name = @entrypoint_name AND run_id NOT LIKE @seed_prefix
		ORDER BY created_at DESC, run_id DESC LIMIT 1`,
		pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "entrypoint_name": testnames.NormalizeTestWorkflowName(test.workflow), "seed_prefix": specSeedRunPrefix + "%"}).Scan(&runID); err != nil {
		t.Fatalf("read latest %s run: %v", test.workflow, err)
	}
	return runID
}

// specReturnsOverrideRun drives the real override write path — the
// screentest.override_run binding and its activity — against the newest run,
// so the tag and same-orchestration mechanics are production's. nodes narrows
// the flip; empty overrides every node whose latest result differs
func specReturnsOverrideRun(t *testing.T, env *TestEnvironment, nodes string, test specSimTest) {
	t.Helper()
	run := runSpecSimEntry(env, "override_lever", map[string]any{
		"run_id": specReturnsLatestRunID(t, env, test),
		"nodes":  nodes,
	})
	if run == nil {
		t.Fatal("override_lever run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("override_lever: %v", err)
	}
}

// TestMCSSpecPipelineReturnsOverrideRunClearsPark is the override lever
// end-to-end: a member exhausts an unrouted phase and parks its group; the
// operator flips its failed run to PASSED through the real override door, and
// the next tick's review clears — the group graduates and the next phase
// launches whole.
func TestMCSSpecPipelineReturnsOverrideRunClearsPark(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	bad := "nvl72rack1-bad1"
	sim.addNode(t, bad, "nvl72rack1", specSimResScreening)
	peers := make([]string, 0, 3)
	for n := 1; n <= 3; n++ {
		peer := fmt.Sprintf("nvl72rack1-node%d", n)
		sim.addNode(t, peer, "nvl72rack1", specSimResScreening)
		peers = append(peers, peer)
	}
	all := append([]string{bad}, peers...)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{minNodes: 4, snstCap: 2})
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	// SNST judges each node alone but launches per domain, so the park's
	// review keys on the domain
	snstReview := "group_needs_review/SNST/nvl72rack1"
	mnstReview := "group_needs_review/MNST/nvl72rack1"
	reviewKeys := []string{snstReview, mnstReview}

	// two real attempts spend the cap; the peers accompany the retry
	specReturnsTick(t, env, all, nil, reviewKeys)
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{bad}, screentesthistory.EventTypeFailed)
	specReturnsTick(t, env, all, nil, reviewKeys)
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{bad}, screentesthistory.EventTypeFailed)

	// exhausted with no failure route: the park — SNST holds whole and raises
	// the one review, while MNST holds silently on the parked prerequisite
	specReturnsTick(t, env, nil, []string{snstReview}, []string{mnstReview})
	// (deleted: a peer SNST PHASE_PASSED==0 check here was vacuous — the
	// peers' latest evidence is UNKNOWN from the failed group run above, so
	// no pass exists to defer in the first place; this held true whether or
	// not the park worked)

	// the operator's override flips the failed run's results to PASSED — the
	// bad node's FAILED and the peers' UNKNOWN alike, because a failed group
	// run leaves every member's latest event blocking
	specReturnsOverrideRun(t, env, "", specSimSNST)

	// next tick: the override is the latest evidence, the park dissolves, the
	// reviews clear, and MNST launches the whole group
	specReturnsTick(t, env, all, nil, reviewKeys)
	for _, node := range all {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s: MNST PHASE_STARTED rows = %d, want 1 after the override cleared the park", node, got)
		}
	}
	if got := specSimTransitionCount(t, env, bad, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 2 {
		t.Errorf("bad node SNST PHASE_STARTED rows = %d, want 2: the override never relaunches the test", got)
	}
}

// ---- RMA of a parked member ---------------------------------------------------

// TestMCSSpecPipelineReturnsRMADissolvesPark pins the RMA hypothesis: a parked
// (exhausted unrouted) member removed from the cluster entirely — registry row
// and placement both gone — dissolves its park through the vanished class; the
// deferred passes graduate and the group proceeds.
func TestMCSSpecPipelineReturnsRMADissolvesPark(t *testing.T) {
	t.Parallel()

	sim := newSpecReturnsSim(t)
	bad := "nvl72rack1-bad1"
	sim.addNode(t, bad, "nvl72rack1", specSimResScreening)
	peers := make([]string, 0, 3)
	for n := 1; n <= 3; n++ {
		peer := fmt.Sprintf("nvl72rack1-node%d", n)
		sim.addNode(t, peer, "nvl72rack1", specSimResScreening)
		peers = append(peers, peer)
	}
	all := append([]string{bad}, peers...)
	env := setupSpecReturnsEnv(t, sim, specReturnsSpec{minNodes: 3, snstCap: 1})
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	reviewKey := "group_needs_review/SNST/nvl72rack1"

	// the parked world, seeded: the peers passed and the bad member spent the
	// cap without a failure route
	base := specSimEvidenceBase()
	for _, peer := range peers {
		seedSpecPassedThrough(t, env, []string{peer}, "nvl72rack1", base, specSimSNST)
	}
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{bad}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)
	specReturnsTick(t, env, nil, []string{reviewKey}, nil)
	// verdicts write when they settle; only movement defers: each peer's SNST
	// pass is on the record while the park stands, and only graduation waits
	for _, peer := range peers {
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
			t.Errorf("peer %s: SNST PHASE_PASSED rows = %d, want 1 the tick the pass settled", peer, got)
		}
	}

	// the RMA: the node leaves every placement and the registry — gone from
	// the cluster entirely
	sim.moveNode(t, bad, "")
	ctx := specSimTenantContext(t)
	for _, table := range []string{"datacenter_node_identifiers", "datacenter_nodes"} {
		if _, err := env.Pool.Exec(ctx,
			"DELETE FROM "+table+" WHERE tenant_uuid = @tenant_uuid AND datacenter_node_id = @node_id",
			pgx.NamedArgs{"tenant_uuid": tenant.DefaultTenantUUID, "node_id": bad}); err != nil {
			t.Fatalf("delete %s row for %s: %v", table, bad, err)
		}
	}

	// next tick: the vanished class dissolves the park — the deferred passes
	// graduate and MNST launches the remaining cohort at its quorum
	specReturnsTick(t, env, peers, nil, []string{reviewKey})

	for _, peer := range peers {
		// the graduation shows as MNST progression atop the settle-time pass
		// row: graduation restates the SNST verdict into silence (the
		// late-verdict rule — one row per settle, restatement refused), so
		// the pass count stays exactly one
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
			t.Errorf("peer %s: SNST PHASE_PASSED rows = %d, want the settle-time row not restated by graduation", peer, got)
		}
		if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
			t.Errorf("peer %s: MNST PHASE_STARTED rows = %d, want 1 after the park dissolved", peer, got)
		}
		requireSpecSimLastTransition(t, env, peer, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	// the removed member's park record stays true and untouched; nothing new
	// is written for a node the cluster no longer has
	if got := specSimTransitionCount(t, env, bad, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseSNST); got != 1 {
		t.Errorf("removed node PHASE_FAILED rows = %d, want the one settled record left standing", got)
	}
}
