// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MCS scenario family D for the spec-driven touchless engine: reconciliation,
// auto-resume and the deployment flavors, ported from
// script_mcs_touchless_pipeline_test.go onto the engine harness. The
// screentest module and its store are REAL — evidence, receipts and
// transitions round-trip through the actual DB — while the platform half
// performs against MCS cluster state through touchless.SlurmAPI.
//
// Scenario classification (vs the monolith):
//   - PARITY: same observable behavior, asserted the same way.
//   - LEDGERED: deliberately different; asserted OUR way with the
//     divergence noted at the assertion.
//   - Divergences newly found by this port are flagged NEW-DIVERGENCE at the
//     pinning assertion.
//
// The GCP flavor scenarios run a two-phase spec (SNST -> MNST, MNST exits
// on_pass to the aidot debug role): PARITY-via-spec — the monolith expressed
// GCP by emptying the MRST/WLST suites and overriding the healthy
// reservation; the spec expresses the same deployment as its own shape, with
// MNST's role bound to the multirack reservation GCP tooling already drops
// repaired nodes into.
//
// The shared harness lives in spec_pipeline_sim.go (the integration library
// every per-file target embeds); this file keeps the engine specs, the suite
// stubs, and the reconciliation scenarios.

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const (
	specReconEngineScript = "e2e_spec_pipeline_recon_engine.star"
	specReconSnstWorkflow = "snst_phase"
	specReconMnstWorkflow = "mnst_phase"
	specReconMrstWorkflow = "multi_rack_screen_test"
	specReconWlstWorkflow = "workload_screen_test_nemo_only"
)

// specReconMoveDrainReason is the transient quiesce reason the engine's own
// move choreography writes (slurm_placement.go): the auto-resume fixtures
// strand nodes under it exactly as an interrupted move would
const specReconMoveDrainReason = "[M] screen test pipeline: moving to " + specSimResMultirack

// specReconNvl72SpecTemplate is the NVL72-shaped spec with two fixture insert
// points: the hold_policy dict and an optional MNST on_fail route (used by
// the writeoff-pen scenario to make "unhealthy" a spec pen). stagger_seconds
// is deliberately omitted (default 0): these scenarios do not measure pacing
// and the executor's stagger is a literal sleep on this real-time server
const specReconNvl72SpecTemplate = `
SPEC = {
    "name": "e2e_touchless_pipeline",
%s
    "hold_policy": %s,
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
}
`

// specReconGcpSpec is the GCP flavor: a two-phase spec. GCP runs SNST and
// MNST in the same reservation (one screening role) and has no separate
// multirack reservation at all, so MNST runs via: history on the SNST edge
// and exits on_pass to the aidot debug pen directly from screening. An
// earlier version of this fixture bound MNST to the multirack reservation to
// model the monolith's breakfix drop-off workaround; that placement was never
// approved (only the two-phase terminal shape was
// approved, not the role placement) and is fixed here. MNST launches
// all_or_nothing: the GCP config (e2e_touchless_pipeline-gcp-us-east4-b)
// sets no launch mode, so it inherits the template's MNST launch
// (LaunchScreentestMode.ALL_OR_NOTHING)
const specReconGcpSpec = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    __BINDINGS__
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
            "on_pass": {"to_role": "debug"},
        },
    ],
}
`

// specReconTickHelpers is the shared engine tick body appended to whichever
// SPEC a scenario declares
const specReconTickHelpers = `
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

// specReconBaseHoldPolicy is the monolith mirror: one repair pen with the
// template's 3h grace
const specReconBaseHoldPolicy = `{"breakfix": {"wait_seconds": 3 * 60 * 60}}`

// specReconWriteoffHoldPolicy adds the unhealthy reservation as a written-off
// pen ("never"): its occupants owe their groups nothing (ledger row 23). The
// MNST on_fail route is what makes "unhealthy" a spec pen the policy may name
const (
	specReconWriteoffHoldPolicy = `{"breakfix": {"wait_seconds": 3 * 60 * 60}, "unhealthy": "never"}`
	specReconWriteoffMnstOnFail = `"on_fail": {"node": {"to_role": "unhealthy"}},`
	// specReconMnstBreakfixOnFail gives MNST the same on_fail route SNST
	// already declares; the template leaves MNST unrouted by default
	specReconMnstBreakfixOnFail = `"on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},`
)

// specReconEngineStarlark renders the template for one scenario's hold
// policy and MNST route; the writeoff variant's route mints "unhealthy" as
// a spec pen, so its bindings must bind it too
func specReconEngineStarlark(t *testing.T, holdPolicy, mnstOnFail string) string {
	t.Helper()
	roles := []string{"screening", "multirack", "breakfix", "healthy"}
	if mnstOnFail == specReconWriteoffMnstOnFail {
		roles = append(roles, "unhealthy")
	}
	return fmt.Sprintf(specReconNvl72SpecTemplate, specSimBindingsBlock(t, roles...), holdPolicy, mnstOnFail) + specReconTickHelpers
}

func specReconGcpEngineStarlark(t *testing.T) string {
	t.Helper()
	return strings.Replace(specReconGcpSpec, "__BINDINGS__", specSimBindingsBlock(t, "screening", "breakfix", "debug"), 1) + specReconTickHelpers
}

// specReconSuiteStarlark registers always-passing SNST/MNST validators under
// the monolith's test script name; failure evidence is seeded, never produced
// by a validator, so every launched run resolves deterministically
const specReconSuiteStarlark = `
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

// specReconHobbitsStarlark registers the MRST/WLST validators under the
// monolith's multirack script name
const specReconHobbitsStarlark = `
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

// ---- MCS-backed platform half ----------------------------------------------

// newSpecReconSim declares this family's pens, the writeoff and debug pens
// included
func newSpecReconSim(t *testing.T) *specSimCluster {
	t.Helper()
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix,
		specSimResHealthy, specSimResUnhealthy, specSimResDebug)
}

// setupSpecReconEnv assembles the shared spec harness with this family's
// parameterization: every pen a reconciliation scenario touches is bound,
// the GCP flavor's debug pen included (an extra binding a spec never names
// is inert)
func setupSpecReconEnv(t *testing.T, sim *specSimCluster, engineStarlark string, extraOpts ...TestOption) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy", "unhealthy", "debug"),
		scripts: []specSimScript{
			{name: specReconEngineScript, source: engineStarlark},
			{name: specSimNodeSuiteScript, source: specReconSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specReconHobbitsStarlark},
		},
		extra: extraOpts,
	})
}

func seedSpecReconPassedThrough(t *testing.T, env *TestEnvironment, hostnames []string, domain string, at time.Time, tests ...specSimTest) {
	t.Helper()
	for _, test := range tests {
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, test, hostnames, domain, screentesthistory.EventTypePassed, at, 1)
	}
}

// ---- tick drivers and durable-store assertion helpers -----------------------

func runSpecReconTick(t *testing.T, env *TestEnvironment, launched, withheld, raised []string) {
	t.Helper()
	if err := runSpecReconTickErr(t, env, launched, withheld, raised); err != nil {
		t.Fatalf("tick_expect: %v", err)
	}
}

func runSpecReconTickErr(t *testing.T, env *TestEnvironment, launched, withheld, raised []string) error {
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
	return run.Get(env.Context(), nil)
}

func runSpecReconLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

func specReconLockedCount(t *testing.T, env *TestEnvironment, hostnames []string) int {
	t.Helper()
	var locked int
	if err := env.Pool.QueryRow(specSimTenantContext(t),
		"SELECT COUNT(*) FROM screentest_node_locks WHERE tenant_uuid = $1 AND hostname = ANY($2)",
		tenant.DefaultTenantUUID, hostnames).Scan(&locked); err != nil {
		t.Fatalf("read node locks: %v", err)
	}
	return locked
}

// awaitSpecReconQuiet waits until no test is running on the cohort: no
// screen-test lock held and no RUNNING as any of the four tests' latest
// evidence — the between-ticks settling the full progression needs without
// knowing which stage each tick launched
func awaitSpecReconQuiet(t *testing.T, env *TestEnvironment, hostnames []string) {
	t.Helper()
	ctx := specSimTenantContext(t)
	scope := pipeline.TouchlessPipelineScope()
	tests := []specSimTest{specSimSNST, specSimMNST, specSimMRST, specSimWLST}
	deadline := time.Now().Add(3 * time.Minute)
	for {
		quiet := specReconLockedCount(t, env, hostnames) == 0
		if quiet {
			for _, test := range tests {
				statuses, err := screentesthistory.GetScreenTestStatusesByDatacenterNodeIDs(ctx, env.Pool,
					test.script, testnames.NormalizeTestWorkflowName(test.workflow),
					hostnames, []string{screentest.E2ETouchlessPipelineTag}, 0, true, scope.ScriptName, scope.EntrypointName, nil, "")
				if err != nil {
					quiet = false
					break
				}
				for _, status := range statuses {
					if status != nil && status.EventType == screentesthistory.EventTypeRunning {
						quiet = false
						break
					}
				}
				if !quiet {
					break
				}
			}
		}
		if quiet {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for in-flight screen tests to settle")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// specReconRunCount counts dispatched screentest runs for one test workflow —
// seeded runs are excluded by their seed id prefix, so the count reads
// only what the engine actually launched
func specReconRunCount(t *testing.T, env *TestEnvironment, test specSimTest) int {
	t.Helper()
	var count int
	if err := env.Pool.QueryRow(specSimTenantContext(t),
		"SELECT COUNT(*) FROM screentest_runs WHERE tenant_uuid = $1 AND entrypoint_name = $2 AND run_id NOT LIKE $3",
		tenant.DefaultTenantUUID, testnames.NormalizeTestWorkflowName(test.workflow), specSeedRunPrefix+"%").Scan(&count); err != nil {
		t.Fatalf("count %s runs: %v", test.workflow, count)
	}
	return count
}

// ---- scenarios ---------------------------------------------------------------

// TestMCSSpecPipelineReconStrandedStraysMoveBack ports the monolith's
// stranded-MRST-nodes reconciliation: nodes whose evidence still owes MNST
// but whose placement says multirack are the pipeline's to move back.
// LEDGERED row 25, asserted deliberately: the correction lands THIS tick (the
// strays' reservation flips back to screening and the move is recorded), but
// the corrected nodes join the cohort NEXT tick — the monolith moved and
// launched in the same tick, this engine never re-reads a world it already
// judged. The waiting domain withholds tick 1 on the strays' located-elsewhere
// absence and launches whole on tick 2.
func TestMCSSpecPipelineReconStrandedStraysMoveBack(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	ready := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	strays := []string{"nvl72rack1-stranded1", "nvl72rack1-stranded2"}
	for _, node := range strays {
		sim.addNode(t, node, "nvl72rack1", specSimResMultirack)
	}
	all := append(slices.Clone(ready), strays...)
	env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecReconPassedThrough(t, env, all, "nvl72rack1", specSimEvidenceBase(), specSimSNST)

	// tick 1: reconcile corrects the placement; nothing launches — the gate
	// judged the tick's own discovery, in which the strays were still away.
	// No bell anywhere: every shortfall is the domain's own owed work
	// (coming-chain ruling)
	runSpecReconTick(t, env, nil,
		[]string{"MNST:nvl72rack1", "MRST:nvl72rack1"}, nil)

	for _, node := range strays {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		moved := specSimTransitionReasons(t, env, node, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST)
		if len(moved) != 1 || !strings.Contains(moved[0], "reconciled") {
			t.Errorf("stray %s: MOVED_TO_NEXT_PHASE_RESERVATION rows = %q, want exactly one reconcile record", node, moved)
		}
		if sim.isDrained(t, node) {
			t.Errorf("stray %s: left drained after the reconcile move", node)
		}
	}
	for _, node := range ready {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("ready node %s launched MNST on the correction tick: %d PHASE_STARTED rows (row 25: pickup is next tick)", node, got)
		}
	}

	// tick 2: the corrected strays are this tick's discovery; the whole
	// domain launches MNST together
	runSpecReconTick(t, env, all, []string{"MRST:nvl72rack1"}, nil)
	for _, node := range all {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
}

// CONSOLIDATED B13, membership from the evidence walk: a node the pipeline
// has never run sits in another living role — run participation cannot
// nominate it, so its location is the only membership evidence. SNST judges
// each node alone: the stray's own group waits for it while its domain-mates
// launch, the same tick's reconcile pulls the historyless occupant back to
// the entry phase's role, and it launches alone the next tick
func TestMCSSpecPipelineReconZeroRunsStrayHoldsItsGroup(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	ready := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	stray := "nvl72rack1-neverran"
	sim.addNode(t, stray, "nvl72rack1", specSimResMultirack)
	all := append(slices.Clone(ready), stray)
	env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	// deliberately no seeded evidence anywhere: the whole domain owes SNST,
	// and the stray owes it from the wrong pen with zero runs to nominate it

	// tick 1: SNST holds the stray's own group on its walk-owed member (the
	// stray was invisible before membership derived from the walk) and
	// launches its domain-mates; SNST's reconcile then moves the historyless
	// occupant back, so MNST discovers it at screening the same tick and
	// waits silently on the unrun prerequisite — due work the pipeline itself
	// dispatches (coming-chain ruling)
	runSpecReconTick(t, env, ready, []string{"SNST:" + stray, "MNST:nvl72rack1"},
		nil)
	sim.requireOnlyReservation(t, stray, specSimResScreening)
	moved := specSimTransitionReasons(t, env, stray, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseSNST)
	if len(moved) != 1 || !strings.Contains(moved[0], "reconciled") {
		t.Errorf("stray %s: MOVED_TO_NEXT_PHASE_RESERVATION rows = %q, want exactly one reconcile record", stray, moved)
	}
	for _, node := range ready {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}
	// MNST's own withholding is due-work silence (coming-chain ruling), never
	// a "has not run SNST" prerequisite hold — the pull-back already
	// happened this same tick, so no member is left short of a run to name
	// Silence is no MNST hold row at all (a scan for has-not-run reasons
	// passed vacuously when nothing was written)
	for _, node := range all {
		if reasons := specSimTransitionReasons(t, env, node, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST); len(reasons) != 0 {
			t.Errorf("node %s: MNST skip rows %q, want none: due upstream work is coming, not a hold", node, reasons)
		}
	}

	// tick 2: the corrected stray is this tick's discovery and, due on its
	// own, launches SNST alone. Its domain-mates' runs settle first so the
	// tick reads one world (a real slurm sync per read outlasts the stub
	// runs); MNST's shortfall and MRST's absent participants are the stray's
	// due work — coming, silent under the sharpened scarcity rule
	awaitSpecSimVerdicts(t, env, specSimSNST, ready, screentesthistory.EventTypePassed)
	runSpecReconTick(t, env, []string{stray}, []string{"MNST:nvl72rack1", "MRST:nvl72rack1"}, nil)
	requireSpecSimLastTransition(t, env, stray, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	for _, node := range ready {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 1 {
			t.Errorf("ready node %s SNST PHASE_STARTED rows = %d, want 1: a running node never relaunches beside the late stray", node, got)
		}
	}
}

// TestMCSSpecPipelineReconStrayClasses ports the remaining MNST-reconciliation
// stray classes: a mid-run stray is left alone, an ahead stray is never
// dragged back, exhausted strays are observed, not moved, and a fully
// graduated squatter is re-graduated out of pipeline custody.
func TestMCSSpecPipelineReconStrayClasses(t *testing.T) {
	t.Parallel()

	t.Run("running stray is left alone and holds its domain", func(t *testing.T) {
		// the placement is LEFT alone (PARITY: a run owns its node), but where
		// the monolith launched MNST for the ready peers around the running
		// stray, this engine holds the group for the member that will return
		// (LEDGERED row 8: launching around a member that resolves strands it
		// behind its own group)
		sim := newSpecReconSim(t)
		ready := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		stray := "nvl72rack1-mnst-running"
		sim.addNode(t, stray, "nvl72rack1", specSimResMultirack)
		env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
		all := append(slices.Clone(ready), stray)
		SeedRegistryNodes(t, env, all...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		base := specSimEvidenceBase()
		seedSpecReconPassedThrough(t, env, all, "nvl72rack1", base, specSimSNST)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{stray}, "nvl72rack1", screentesthistory.EventTypeRunning, base, 1)

		// the multirack phases also withhold, silently: MRST awaits the peers
		// still at MNST and WLST the unrun MRST — a mid-run stray and due
		// upstream work are the pipeline's own (coming-chain ruling)
		runSpecReconTick(t, env, nil, []string{"MNST:nvl72rack1", "MRST:nvl72rack1", "WLST:nvl72rack1"},
			nil)

		sim.requireOnlyReservation(t, stray, specSimResMultirack)
		if got := specSimAllTransitionCount(t, env, stray); got != 0 {
			t.Errorf("running stray %s: %d transition rows, want 0 (mid-run nodes are never written over)", stray, got)
		}
		for _, node := range ready {
			expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, stray)
		}
	})

	// M:2761/2783: a busy (ALLOCATED) domain member sitting in the multirack
	// reservation. With SNST history it owes MNST with its domain: someone
	// else's job makes it held by others, not coming, so the group holds
	// rather than launching around it (the monolith launched around it:
	// divergent by that rule), and its placement is left alone
	t.Run("ALLOCATED wrong-reservation peer with SNST history is held by others", func(t *testing.T) {
		sim := newSpecReconSim(t)
		ready := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		peer := "nvl72rack1-allocated-mrst"
		sim.addNode(t, peer, "nvl72rack1", specSimResMultirack)
		sim.setSlurmState(t, peer, "ALLOCATED")
		env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
		all := append(slices.Clone(ready), peer)
		SeedRegistryNodes(t, env, all...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		seedSpecReconPassedThrough(t, env, all, "nvl72rack1", specSimEvidenceBase(), specSimSNST)

		runSpecReconTick(t, env, nil, []string{"MNST:nvl72rack1", "MRST:nvl72rack1", "WLST:nvl72rack1"}, nil)

		sim.requireOnlyReservation(t, peer, specSimResMultirack)
		for _, phase := range []pipeline.PhaseType{pipeline.PhaseSNST, pipeline.PhaseMNST} {
			if got := specSimTransitionCount(t, env, peer, pipeline.NodeTransitionMovedToNextPhaseReservation, phase); got != 0 {
				t.Errorf("held peer %s: %d %s reconcile-move rows, want 0", peer, got, phase)
			}
		}
		for _, node := range ready {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
				t.Errorf("ready node %s launched MNST around the held-by-others peer: %d PHASE_STARTED rows", node, got)
			}
			expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, peer)
		}
	})

	t.Run("SNST-less MNST-passed node is judged by its furthest pass", func(t *testing.T) {
		// M:2580 left a lone screening node whose only evidence is an MNST
		// pass in place. The walk judges a node by its furthest pass, so the
		// MNST pass graduates it into MRST's role; alone it is below quorum
		// and never launches MRST
		sim := newSpecReconSim(t)
		node := "nvl72rack1-mnst-passed-snst"
		sim.addNode(t, node, "nvl72rack1", specSimResScreening)
		env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
		SeedRegistryNodes(t, env, node)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{node}, "nvl72rack1", screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

		runSpecReconLooseTick(t, env)

		sim.requireOnlyReservation(t, node, specSimResMultirack)
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMRST); got != 0 {
			t.Errorf("lone node %s launched MRST below quorum: %d PHASE_STARTED rows", node, got)
		}
	})

	t.Run("exhausted stray in the failure destination gets held-elsewhere silence", func(t *testing.T) {
		// settled evidence in the failure destination is exactly where routing puts it:
		// reconcile observes nothing (the absence is accounted by evidence),
		// so the node gains no rows this tick while its group still
		// withholds on the in-grace repair (PARITY on the hold)
		sim := newSpecReconSim(t)
		ready := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		penned := "nvl72rack1-mnst-exhausted"
		sim.addNode(t, penned, "nvl72rack1", specSimResBreakfix)
		env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
		all := append(slices.Clone(ready), penned)
		SeedRegistryNodes(t, env, all...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		base := specSimEvidenceBase()
		seedSpecReconPassedThrough(t, env, all, "nvl72rack1", base, specSimSNST)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{penned}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 3)

		runSpecReconLooseTick(t, env)

		sim.requireOnlyReservation(t, penned, specSimResBreakfix)
		if got := specSimAllTransitionCount(t, env, penned); got != 0 {
			t.Errorf("exhausted node %s in the failure destination: %d transition rows, want 0 (held-elsewhere silence per the evidence rule)", penned, got)
		}
		for _, node := range ready {
			expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, penned)
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
				t.Errorf("ready node %s launched MNST beside an in-grace exhausted peer: %d rows", node, got)
			}
		}
	})

	t.Run("graduated squatter in a testing role is re-graduated", func(t *testing.T) {
		// the ahead-stray spectrum's far end (Clary ruling, 2026-09-14): a node
		// whose evidence says it finished the whole pipeline is found sitting in
		// a testing role. Testing roles are pipeline custody — the engine undoes
		// any placement whose evidence says the node belongs elsewhere, and a
		// graduated node's evidence says it belongs out — so the hosting phases'
		// passes read the settled evidence, record the walk, and carry the node
		// through the move boundaries to the graduation destination within the
		// tick: self-healing over stranded. No review raises for it, and the
		// tick after the correction re-mints nothing
		sim := newSpecReconSim(t)
		graduated := addSpecSimDomain(t, sim, "nvl72rack1", specSimResHealthy, specSimMinNodes)
		squatter := graduated[0]
		peers := graduated[1:]
		sim.moveNode(t, squatter, specSimResScreening)
		notifications := &specSimNotificationRecorder{}
		env := setupSpecSimEnv(t, sim, specSimHarness{
			config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy", "unhealthy", "debug"),
			scripts: []specSimScript{
				{name: specReconEngineScript, source: specReconEngineStarlark(t, specReconBaseHoldPolicy, "")},
				{name: specSimNodeSuiteScript, source: specReconSuiteStarlark},
				{name: specSimGroupSuiteScript, source: specReconHobbitsStarlark},
			},
			notifications: notifications,
		})
		SeedRegistryNodes(t, env, graduated...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		seedSpecReconPassedThrough(t, env, graduated, "nvl72rack1", specSimEvidenceBase(),
			specSimSNST, specSimMNST, specSimMRST, specSimWLST)

		runSpecReconLooseTick(t, env)

		// the hard invariants: out of the testing role, landed in the healthy pen
		sim.requireOnlyReservation(t, squatter, specSimResHealthy)
		if sim.isDrained(t, squatter) {
			t.Errorf("re-graduated squatter %s left drained after the move choreography", squatter)
		}
		// the recorded walk, as observed live: each phase's pass, the MNST
		// via:move boundary the correction crossed, and the completion — six
		// rows, and the projection closes at the terminal phase
		for _, want := range []struct {
			transition pipeline.NodeTransitionType
			phase      pipeline.PhaseType
		}{
			{pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST},
			{pipeline.NodeTransitionPhasePassed, pipeline.PhaseMNST},
			{pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST},
			{pipeline.NodeTransitionPhasePassed, pipeline.PhaseMRST},
			{pipeline.NodeTransitionPhasePassed, pipeline.PhaseWLST},
			{pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone},
		} {
			if got := specSimTransitionCount(t, env, squatter, want.transition, want.phase); got != 1 {
				t.Errorf("squatter %s rows at %s = %d, want 1", want.transition, want.phase, got)
			}
		}
		if got := specSimAllTransitionCount(t, env, squatter); got != 6 {
			t.Errorf("squatter transition rows = %d, want the 6-row re-graduation walk", got)
		}
		requireSpecSimLastTransition(t, env, squatter, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseWLST)
		// the already-home peers are not dragged anywhere by the correction
		for _, node := range peers {
			sim.requireOnlyReservation(t, node, specSimResHealthy)
		}
		// no review raise anywhere: the squatter is corrected, not surfaced
		for _, phase := range []string{"SNST", "MNST", "MRST", "WLST"} {
			for _, group := range []string{"nvl72rack1", "+strays"} {
				key := "group_needs_review/" + phase + "/" + group
				if raises := notifications.raisesFor(key); len(raises) != 0 {
					t.Errorf("review raised for the re-graduated squatter: %s = %+v, want none", key, raises)
				}
			}
		}

		// the tick after the correction re-reads a finished world: no new rows
		// for anyone, nothing moves — the group was held by the squatter for at
		// most the correction tick itself
		before := map[string]int{}
		for _, node := range graduated {
			before[node] = specSimAllTransitionCount(t, env, node)
		}
		runSpecReconLooseTick(t, env)
		for _, node := range graduated {
			sim.requireOnlyReservation(t, node, specSimResHealthy)
			if got := specSimAllTransitionCount(t, env, node); got != before[node] {
				t.Errorf("node %s transition rows grew %d -> %d on the post-correction tick, want no new records", node, before[node], got)
			}
		}
	})

	t.Run("exhausted stray in a living role gets its failing phase's verdict in place", func(t *testing.T) {
		// the monolith's exhausted-failed-MRST-peer scenario, never a move —
		// the failure story follows the node: an operator reading its row sees
		// MNST's PHASE_FAILED verdict as the node's single narrative (no
		// held-elsewhere row rides beside a settled failure, from any seat),
		// and the failing phase raises the needs-review condition because
		// routing never sees a node exhausted away from its role. The verdict
		// lands exactly once — the second tick asserts no ping-pong
		sim := newSpecReconSim(t)
		ready := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		stray := "nvl72rack1-mnst-exhausted-mrst"
		sim.addNode(t, stray, "nvl72rack1", specSimResMultirack)
		env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
		all := append(slices.Clone(ready), stray)
		SeedRegistryNodes(t, env, all...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		base := specSimEvidenceBase()
		seedSpecReconPassedThrough(t, env, all, "nvl72rack1", base, specSimSNST)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{stray}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 3)

		// MNST's own gate reviews the absent parked member under the group
		// key, its one notice, so reconcile raises nothing on the stray label;
		// the successor MRST gate it blocks withholds silently while MNST's
		// review stands, and no scarcity notice rides beside it
		runSpecReconTick(t, env, nil,
			[]string{"MNST:nvl72rack1", "MRST:nvl72rack1", "WLST:nvl72rack1"},
			[]string{"group_needs_review/MNST/nvl72rack1"})

		expectExhaustedStrayStory := func() {
			sim.requireOnlyReservation(t, stray, specSimResMultirack)
			if got := specSimTransitionCount(t, env, stray, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST); got != 0 {
				t.Errorf("exhausted stray %s: %d hold rows at MNST, want 0 — the settled verdict owns the story", stray, got)
			}
			failures := specSimTransitionReasons(t, env, stray, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST)
			if len(failures) != 1 || failures[0] != "failed MNST; exhausted: 3 failures in 3 runs (cap 3)" {
				t.Errorf("exhausted stray %s: PHASE_FAILED rows at MNST = %q, want exactly one verdict carrying the run breakdown", stray, failures)
			}
			if got := specSimTransitionCount(t, env, stray, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
				t.Errorf("exhausted stray %s: %d reconcile-move rows, want 0", stray, got)
			}
			for _, node := range ready {
				if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
					t.Errorf("ready node %s launched MNST beside an exhausted stray: %d rows", node, got)
				}
			}
		}
		expectExhaustedStrayStory()
		requireSpecSimLastTransition(t, env, stray, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST)

		runSpecReconLooseTick(t, env)
		expectExhaustedStrayStory()
		requireSpecSimLastTransition(t, env, stray, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST)
	})

	t.Run("canceled stray parks with the cancel record and keeps its phase as next step", func(t *testing.T) {
		// a canceled stray: the engine cannot tell an operator's cancel from
		// a platform one, so a canceled run away from the role
		// parks for review rather than relaunching. The written record is
		// PHASE_CANCELED/CANCELED (never SKIPPED — a skip implies the engine
		// chose to pass over live work, but nothing here was live), the
		// group's review is its one notice, and the record keeps MNST as
		// its next step while the park is never auto-relaunched.
		// Rule pinned: a canceled park keeps next_step = its phase
		sim := newSpecReconSim(t)
		ready := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		stray := "nvl72rack1-mnst-canceled"
		sim.addNode(t, stray, "nvl72rack1", specSimResMultirack)
		env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
		all := append(slices.Clone(ready), stray)
		SeedRegistryNodes(t, env, all...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		base := specSimEvidenceBase()
		seedSpecReconPassedThrough(t, env, all, "nvl72rack1", base, specSimSNST)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{stray}, "nvl72rack1", screentesthistory.EventTypeCanceled, base, 1)

		// like the exhausted-stray class beside it, MNST's gate reviews the
		// absent parked member under the group key, and the MRST gate the
		// park blocks withholds silently while that review stands
		runSpecReconTick(t, env, nil,
			[]string{"MNST:nvl72rack1", "MRST:nvl72rack1", "WLST:nvl72rack1"},
			[]string{"group_needs_review/MNST/nvl72rack1"})

		expectCanceledStrayStory := func() {
			sim.requireOnlyReservation(t, stray, specSimResMultirack)
			last := requireSpecSimLastTransition(t, env, stray, pipeline.NodeTransitionPhaseCanceled, pipeline.PhaseMNST)
			if last.CurrentPhaseStatus != pipeline.PhaseStatusCanceled {
				t.Errorf("canceled stray %s: phase status = %s, want CANCELED", stray, last.CurrentPhaseStatus)
			}
			if last.NextStep != pipeline.PhaseMNST {
				t.Errorf("canceled stray %s: next step = %q, want MNST — a park keeps its phase as next step", stray, last.NextStep)
			}
			if got := specSimTransitionCount(t, env, stray, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST); got != 0 {
				t.Errorf("canceled stray %s: %d PHASE_SKIPPED rows at MNST, want 0 — the cancel is never mistold as a skip", stray, got)
			}
			if got := specSimTransitionCount(t, env, stray, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
				t.Errorf("canceled stray %s: %d reconcile-move rows, want 0 — a park is never auto-relaunched", stray, got)
			}
			for _, node := range ready {
				if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
					t.Errorf("ready node %s launched MNST beside a canceled peer: %d rows", node, got)
				}
			}
		}
		expectCanceledStrayStory()

		// the park stands: a second tick re-derives the same review raises
		// rather than re-minting a second cancel record
		runSpecReconTick(t, env, nil,
			[]string{"MNST:nvl72rack1", "MRST:nvl72rack1", "WLST:nvl72rack1"},
			[]string{"group_needs_review/MNST/nvl72rack1"})
		expectCanceledStrayStory()
		if got := specSimTransitionCount(t, env, stray, pipeline.NodeTransitionPhaseCanceled, pipeline.PhaseMNST); got != 1 {
			t.Errorf("canceled stray %s: %d PHASE_CANCELED rows across two ticks, want exactly 1 — the park is not re-recorded", stray, got)
		}
	})
}

// TestMCSSpecPipelineReconAutoResumeStrandedMoveDrains pins that reconcile
// never lifts the pipeline's own move drain while a test of the node's is
// still running; the other lift and keep cases are pinned by unit tests
func TestMCSSpecPipelineReconAutoResumeStrandedMoveDrains(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	nodeID := "nvl72rack1-node1"
	sim.addNode(t, nodeID, "nvl72rack1", specSimResScreening)
	if err := sim.cluster.InjectScenario(nodeID, &mcs.Scenario{
		ID:           "stranded-move-drain",
		InitialState: "s0",
		NodeState: mcs.NodeTemplate{
			SlurmState:   mcs.SlurmDrained,
			DrainReason:  specReconMoveDrainReason,
			Reservations: []string{specSimResScreening},
		},
	}); err != nil {
		t.Fatalf("inject scenario for %s: %v", nodeID, err)
	}
	env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
	SeedRegistryNodes(t, env, nodeID)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	// FLAG: this port found and fixed a production bug here — the sweep's busy
	// check read only the current phase's evidence, so MNST's reconcile
	// (sharing SNST's role) lifted the quiesce while the node's SNST test
	// still ran; the check now walks the whole spec's evidence
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{nodeID}, "nvl72rack1",
		screentesthistory.EventTypeRunning, specSimEvidenceBase(), 1)

	runSpecReconLooseTick(t, env)

	if reason := sim.drainReason(t, nodeID); reason != specReconMoveDrainReason {
		t.Errorf("node %s: drain reason = %q, want untouched %q", nodeID, reason, specReconMoveDrainReason)
	}
}

// TestMCSSpecPipelineReconResumeRefusedRetriesTruthfully pins the
// refused-readback flavor of the stale-quiesce lift: the platform accepts
// the resume (scontrol succeeds) but the refused node's state never moves —
// a health daemon re-draining it the moment slurmctld frees it. The tick
// surfaces action_failed on the reconcile seat, the refused node's drain
// persists truthfully (nothing pretends the lift landed), a sibling in the
// same resume batch still lifts, and the next tick's retry succeeds and
// clears. The transport-failure flavor (the resume call itself dying) is the
// interrupted-move scenario above, deliberately not restated here.
func TestMCSSpecPipelineReconResumeRefusedRetriesTruthfully(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	domain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	refused := "nvl72rack1-refused"
	accepted := "nvl72rack1-accepted"
	for _, nodeID := range []string{refused, accepted} {
		sim.addNode(t, nodeID, "nvl72rack1", specSimResScreening)
		if err := sim.cluster.InjectScenario(nodeID, &mcs.Scenario{
			ID:           "resume-refused-" + nodeID,
			InitialState: "s0",
			NodeState: mcs.NodeTemplate{
				SlurmState:   mcs.SlurmDrained,
				DrainReason:  specReconMoveDrainReason,
				Reservations: []string{specSimResScreening},
			},
		}); err != nil {
			t.Fatalf("inject scenario for %s: %v", nodeID, err)
		}
	}
	sim.cluster.SetResumeRefused(refused, true)

	env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
	all := append(slices.Clone(domain), refused, accepted)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	// tick 1: the refused node's readback shows its state unchanged, so the
	// failure surfaces as the reconcile action_failed of SNST, the phase both
	// drained nodes owe, while its batch sibling lifts; both drained nodes hold
	// their own SNST groups as the launchable domain-mates launch
	runSpecReconTick(t, env, domain, []string{"MNST:nvl72rack1", "SNST:" + accepted, "SNST:" + refused},
		[]string{"action_failed/SNST/+reconcile"})
	if !sim.isDrained(t, refused) {
		t.Fatalf("node %s: resume was refused but the drain did not persist", refused)
	}
	if reason := sim.drainReason(t, refused); reason != specReconMoveDrainReason {
		t.Errorf("node %s: drain reason = %q, want the pipeline's own %q kept", refused, reason, specReconMoveDrainReason)
	}
	if sim.isDrained(t, accepted) {
		t.Errorf("node %s: still drained; the refused sibling must not hold up its batch peer", accepted)
	}

	// tick 2: the refusal stops (the daemon released the node); the retry is
	// the same replanned lift and it lands, so the action_failed keys
	// re-derive as their clears. The node lifted last tick is due and
	// launches alone; the tick's classification snapshot predates its own
	// reconcile, so the refused node's group still withholds on its drain
	sim.cluster.SetResumeRefused(refused, false)
	// the domain-mates' runs settle first so the tick reads one world (a
	// real slurm sync per read outlasts the stub runs)
	awaitSpecSimVerdicts(t, env, specSimSNST, domain, screentesthistory.EventTypePassed)
	runSpecReconTick(t, env, []string{accepted}, []string{"MNST:nvl72rack1", "MRST:nvl72rack1", "SNST:" + refused}, nil)
	if sim.isDrained(t, refused) {
		t.Errorf("node %s: still drained after the refusal cleared; the retry should have lifted it", refused)
	}

	// tick 3: the refused node, lifted last tick, launches SNST alone. The
	// accepted node's run settles first so the tick reads one world: the
	// settled groups are not withheld, and MNST waits silently on the
	// refused node's run
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{accepted}, screentesthistory.EventTypePassed)
	runSpecReconTick(t, env, []string{refused}, []string{"MNST:nvl72rack1", "MRST:nvl72rack1"}, nil)
}

// TestMCSSpecPipelineReconHolodeckUnhealthyObservation ports the holodeck
// unhealthy-reservation observation onto the spec's hold_policy vocabulary.
func TestMCSSpecPipelineReconHolodeckUnhealthyObservation(t *testing.T) {
	t.Parallel()

	t.Run("write-off role occupant is observed once and owes its group nothing", func(t *testing.T) {
		// LEDGERED row 23: with the spec routing MNST failures to "unhealthy"
		// and its hold_policy declaring the pen "never", an occupant with run
		// participation records ROUTED_TO_UNHEALTHY (delta-thinned to one row,
		// unlike the monolith's every-tick re-assert) and its group proceeds
		// at quorum. An occupant with no participation — the monolith's
		// inactive-domain case — is invisible: nomination comes from run
		// history, not from a reservation-name convention
		sim := newSpecReconSim(t)
		healthy := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		activeOccupant := "nvl72rack1-unhealthy"
		sim.addNode(t, activeOccupant, "nvl72rack1", specSimResUnhealthy)
		unrelatedOccupant := "nvl72rack2-unhealthy"
		sim.addNode(t, unrelatedOccupant, "nvl72rack2", specSimResUnhealthy)
		env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconWriteoffHoldPolicy, specReconWriteoffMnstOnFail))
		SeedRegistryNodes(t, env, append(slices.Clone(healthy), activeOccupant, unrelatedOccupant)...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		base := specSimEvidenceBase()
		seedSpecReconPassedThrough(t, env, append(slices.Clone(healthy), activeOccupant), "nvl72rack1", base, specSimSNST)

		// MRST withholds silently on its own accounting: the healthy nodes are
		// its prerequisite's participants, still at MNST — the pipeline's own
		// coming work (coming-chain ruling)
		runSpecReconTick(t, env, healthy, []string{"MRST:nvl72rack1"},
			nil)

		// the written-off observation records at phase NONE: the store
		// collapses terminal-handoff transitions so two code paths cannot
		// mint two rows for one handoff
		assertObservedOnce := func() {
			t.Helper()
			records := specSimTransitionRecords(t, env, activeOccupant, pipeline.NodeTransitionRoutedToUnhealthy, pipeline.PhaseNone)
			if len(records) != 1 {
				t.Fatalf("occupant %s: ROUTED_TO_UNHEALTHY rows = %d (%+v), want exactly 1 (ledger row 23)", activeOccupant, len(records), records)
			}
			if !strings.Contains(records[0].Reason, "written off") || !strings.Contains(records[0].Reason, "unhealthy") {
				t.Errorf("occupant %s: reason %q, want a written-off observation naming the pen", activeOccupant, records[0].Reason)
			}
			// M:1453-1471: the record and the projection carry the domain and
			// the failure destination, and the node is terminal.
			// Rule pinned: a written-off node's projection keeps the phase it
			// failed at (MNST/FAILED/NONE), though the transition row
			// collapses to NONE
			if records[0].DomainName != "nvl72rack1" || records[0].ToReservation != specSimResUnhealthy {
				t.Errorf("occupant %s: ROUTED_TO_UNHEALTHY domain/to_reservation = %q/%q, want nvl72rack1/%s",
					activeOccupant, records[0].DomainName, records[0].ToReservation, specSimResUnhealthy)
			}
			state := specSimNodeState(t, env, activeOccupant)
			domain := ""
			if state.DomainName != nil {
				domain = *state.DomainName
			}
			if state.CurrentPhase != pipeline.PhaseMNST || state.CurrentPhaseStatus != pipeline.PhaseStatusFailed ||
				state.NextStep != pipeline.PhaseNone || domain != "nvl72rack1" {
				t.Errorf("occupant %s: node_state = {phase=%s status=%s next=%s domain=%q}, want MNST/FAILED/NONE/nvl72rack1",
					activeOccupant, state.CurrentPhase, state.CurrentPhaseStatus, state.NextStep, domain)
			}
		}
		assertObservedOnce()
		if got := specSimAllTransitionCount(t, env, unrelatedOccupant); got != 0 {
			t.Errorf("non-participant occupant %s: %d transition rows, want 0 (nomination is run participation)", unrelatedOccupant, got)
		}
		for _, node := range healthy {
			requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
		}

		awaitSpecSimVerdicts(t, env, specSimMNST, healthy, screentesthistory.EventTypePassed)
		runSpecReconLooseTick(t, env)
		assertObservedOnce()
		sim.requireOnlyReservation(t, activeOccupant, specSimResUnhealthy)
	})

	t.Run("occupant of a reservation the spec never names proceeds at quorum", func(t *testing.T) {
		// PARITY with the monolith's proceed (the external-pen vocabulary gap
		// family A found): the base spec routes nothing to "unhealthy", so
		// the reservation is outside every discovery and its participant
		// occupant reads as vanished — the group is judged on the rest and
		// proceeds at quorum. The engine deliberately writes nothing for the
		// occupant: the operator UI derives its MISSING lane from the node's
		// untouched projection (pinned in the pipeline store's
		// stale-projection-to-missing coverage), where the monolith instead
		// observed ROUTED_TO_UNHEALTHY by name convention
		sim := newSpecReconSim(t)
		healthy := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		occupant := "nvl72rack1-unhealthy"
		sim.addNode(t, occupant, "nvl72rack1", specSimResUnhealthy)
		env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
		SeedRegistryNodes(t, env, append(slices.Clone(healthy), occupant)...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		seedSpecReconPassedThrough(t, env, append(slices.Clone(healthy), occupant), "nvl72rack1", specSimEvidenceBase(), specSimSNST)

		// MRST withholds silently on its own accounting: the healthy nodes are
		// its prerequisite's participants, still at MNST — the pipeline's own
		// coming work (coming-chain ruling)
		runSpecReconTick(t, env, healthy, []string{"MRST:nvl72rack1"},
			nil)

		sim.requireOnlyReservation(t, occupant, specSimResUnhealthy)
		if got := specSimAllTransitionCount(t, env, occupant); got != 0 {
			t.Errorf("vanished occupant %s: %d transition rows, want 0 (its stale projection is the missing-lane signal)", occupant, got)
		}
		for _, node := range healthy {
			requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
		}
	})
}

// TestMCSSpecPipelineReconGraduationSurvivesQueuedJobPressure simulates the
// race the quiesce-move-resume choreography exists to close (PARITY). Under
// queued-job pressure the sim allocates any idle, undrained, reservation-less
// node immediately, and a reservation add naming an allocated node fails —
// so the MNST graduation move only lands because MoveNodes drains the cohort
// through the window between removing its reservations and adding the next
// one, and resumes after.
func TestMCSSpecPipelineReconGraduationSurvivesQueuedJobPressure(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecReconPassedThrough(t, env, nodes, "nvl72rack1", specSimEvidenceBase(), specSimSNST, specSimMNST)

	// enabled only after setup: node creation also passes through reservation
	// adds, which would otherwise race the simulated queue before the test starts
	sim.cluster.SetQueuedJobPressure(true)
	runSpecReconLooseTick(t, env)

	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
		if sim.isDrained(t, node) {
			t.Errorf("node %s: still drained after graduating under queued-job pressure", node)
		}
		if sim.slurmState(t, node) == mcs.SlurmAlloc {
			t.Errorf("node %s: allocated by the simulated queue mid-move; the quiesce did not cover the window", node)
		}
		// the last transition is already MRST's partnerless pair wait; the
		// graduation itself is the recorded move
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 1 {
			t.Errorf("node %s: MNST MOVED_TO_NEXT_PHASE_RESERVATION rows = %d, want exactly 1", node, got)
		}
	}
}

// TestMCSSpecPipelineReconGcpFlavorMnstHandoffToDebug pins the GCP variant's
// terminal handoff (PARITY-via-spec on placement): MNST graduates exit to the
// aidot debug reservation and nothing launches for them afterwards. The
// record vocabulary differs by design: the engine writes the terminal-exit
// pair (PHASE_PASSED then MOVED_TO_HEALTHY with next step NONE) where the
// monolith wrote MOVED_TO_NEXT_PHASE_RESERVATION.
func TestMCSSpecPipelineReconGcpFlavorMnstHandoffToDebug(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	env := setupSpecReconEnv(t, sim, specReconGcpEngineStarlark(t))
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecReconPassedThrough(t, env, nodes, "nvl72rack1", specSimEvidenceBase(), specSimSNST, specSimMNST)

	runSpecReconTick(t, env, nil, nil, nil)

	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResDebug)
		if sim.isDrained(t, node) {
			t.Errorf("node %s: left drained after the debug handoff (the pen declares no quiesce intake)", node)
		}
		exited := requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseMNST)
		if exited.NextStep != pipeline.PhaseNone {
			t.Errorf("node %s: exit next step = %s, want NONE", node, exited.NextStep)
		}
	}

	// a further tick must not launch anything for the handed-off nodes, and
	// the exit record is not re-asserted (ledger row 10)
	runSpecReconTick(t, env, nil, nil, nil)
	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResDebug)
		// terminal-handoff transition rows collapse to phase NONE in the
		// store; the one exit names the debug reservation (M:4142-4145)
		exits := specSimTransitionRecords(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone)
		if len(exits) != 1 || exits[0].ToReservation != specSimResDebug {
			t.Errorf("node %s: MOVED_TO_HEALTHY rows = %+v, want exactly 1 with to_reservation %s", node, exits, specSimResDebug)
		}
	}
}

// TestMCSSpecPipelineReconGcpFlavorMultirackIntake was removed: it modeled
// GCP breakfix dropping repaired nodes into a separate multirack
// reservation that the GCP spec's MNST role was bound to, so the drop-off
// doubled as the intake. That role placement was never approved
// (only the two-phase terminal shape was approved) and is
// wrong: GCP runs SNST and MNST in one reservation with no multirack role at
// all (specReconGcpSpec above). Under the corrected spec there is no
// drop-off reservation for reconcile to see, so a repaired node returning
// from breakfix lands nowhere the engine can bring home — the monolith's
// return path (M:4184, both the repaired-cohort and never-run shapes) has
// no spec-tier equivalent until GCP's breakfix return drop-off is designed.
// That is an open item, not a ledger row. The likely home is the approved
// return design (take back when exited & not overdue & free & owes phase & group hasn't
// launched the owed phase since it left, via reconcile move-home) once GCP
// declares a drop-off role for it to key on — on the returns branch rather
// than the touchless-engine (10002) tree. Coverage is restored there, not
// here.

// TestMCSSpecPipelineReconStrandedAtLaterPhaseNoRepeatNotice pins the
// stranded ruling at a later phase: three of a four-member domain pass MNST
// and move on to multirack, the fourth owes MNST alone. Its group moved past
// MNST without it, so it is stranded: one group_needs_review naming only it,
// while its graduated peers are left alone entirely — no rerun, no hold, no
// mention in the review. The notice then stands across further ticks
// carrying unrelated churn on another domain, restating the exact same
// payload rather than reposting, until the operator's domain reset resolves
// it and it clears.
func TestMCSSpecPipelineReconStrandedAtLaterPhaseNoRepeatNotice(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	abc, d := nodes[:3], nodes[3]
	// the churn domain: the identical stranded shape under its own
	// group_needs_review, so toggling its stranded member's Slurm state is
	// inert noise rather than a launch or a review-state change
	churnNodes := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
	churnAbc, churnD := churnNodes[:3], churnNodes[3]

	recorder := &specSimNotificationRecorder{}
	env := setupSpecReconRecordedEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""), recorder)
	SeedRegistryNodes(t, env, append(slices.Clone(nodes), churnNodes...)...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()

	seedSpecReconPassedThrough(t, env, nodes, "nvl72rack1", base, specSimSNST)
	seedSpecReconPassedThrough(t, env, abc, "nvl72rack1", base, specSimMNST)
	for _, node := range abc {
		sim.moveNode(t, node, specSimResMultirack)
	}
	seedSpecReconPassedThrough(t, env, churnNodes, "nvl72rack2", base, specSimSNST)
	seedSpecReconPassedThrough(t, env, churnAbc, "nvl72rack2", base, specSimMNST)
	for _, node := range churnAbc {
		sim.moveNode(t, node, specSimResMultirack)
	}

	parkKeyD := "group_needs_review/MNST/nvl72rack1"

	runSpecReconLooseTick(t, env)
	assertStrandedParkStillRaisedNoRepost := func(t *testing.T) specSimNotificationSend {
		t.Helper()
		got := recorder.raisesFor(parkKeyD)
		if len(got) != 1 {
			t.Fatalf("stranded-at-MNST park posts = %+v, want exactly one (a standing key never reposts)", got)
		}
		if !slices.Equal(got[0].Hostnames, []string{d}) {
			t.Errorf("stranded-at-MNST park post = %+v, want it naming only %s", got[0], d)
		}
		requireSpecSimNotificationStanding(t, env, parkKeyD, []string{d})
		return got[0]
	}
	assertStrandedParkStillRaisedNoRepost(t)
	for _, node := range abc {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
		// abc's MNST pass was seeded, never launched live, so no engine
		// dispatch ever touched them; the park must not add one either
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("graduated peer %s: MNST PHASE_STARTED rows = %d, want 0 (no rerun)", node, got)
		}
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST); got != 0 {
			t.Errorf("graduated peer %s: MNST PHASE_SKIPPED rows = %d, want 0 (no hold)", node, got)
		}
	}

	// further ticks carry unrelated churn on the other domain's stranded
	// member: no launch results, the review's payload is unchanged, so the
	// notice must stay the exact same standing content throughout
	for _, state := range []string{"DOWN", "IDLE", "DOWN"} {
		sim.setSlurmState(t, churnD, state)
		runSpecReconLooseTick(t, env)
		assertStrandedParkStillRaisedNoRepost(t)
	}

	// the stranded member is resolved here through the operator's domain
	// reset (the parked hold it resolves is pinned by
	// TestMCSSpecPipelinePairsCanceledFamily and, in the touchless package,
	// TestExecuteTestRoundsDefersPassBesideParkedExhaustion);
	// an eligible-list removal or a fresh pass for it are the other ruled
	// levers that clear a stranded review
	hostnames := make(map[string]string, len(nodes))
	for _, node := range nodes {
		hostnames[node] = node
	}
	if err := pipeline.ResetPipelineDomain(specSimTenantContext(t), env.Pool, "operator@example.com",
		pipeline.ResetPipelineDomainArgs{
			Scope:                   pipeline.TouchlessPipelineScope(),
			DomainName:              "nvl72rack1",
			DatacenterNodeIDs:       nodes,
			DatacenterNodeHostnames: hostnames,
			ResetAt:                 time.Now().UTC(),
			CreatedBy:               "operator@example.com",
		}); err != nil {
		t.Fatalf("operator domain reset: %v", err)
	}
	// the reset disowns nvl72rack1's evidence wholesale. A loose tick lands the reset's pickup (row-25-style lag, as with every
	// other correction in this file); the strict tick after confirms the
	// park is gone and the intact cohort reruns SNST together, while the
	// churn domain's own standing park is untouched by nvl72rack1's reset.
	// The pickup's exact lag (one tick vs two) proved non-deterministic
	// empirically, so poll loose ticks for the durable, order-independent
	// signal — a fresh SNST PHASE_STARTED row for every node — instead of
	// pinning an exact tick count
	deadline := time.Now().Add(2 * time.Minute)
	for {
		runSpecReconLooseTick(t, env)
		allStarted := true
		for _, node := range nodes {
			if specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST) == 0 {
				allStarted = false
				break
			}
		}
		if allStarted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("domain reset never relaunched SNST for the intact cohort")
		}
	}
	// the relaunch is itself the durable, structural proof the park
	// dissolved: a group_needs_review hold governs launching (the same
	// ruling TestMCSSpecPipelineReviewHeldGroupStillReconcilesStrayHome
	// pins), so a domain that just launched whole was not held. The module's
	// durable row records the clear
	if cleared, _ := specSimNotificationState(t, env, parkKeyD); !cleared {
		t.Errorf("%s: durable row still raised after the reset resolved the park, want cleared", parkKeyD)
	}
}

// TestMCSSpecPipelineReconGcpFlavorBelowMinStrayGraduatesToDebug probes the
// vacuous-graduation safety net the monolith pinned at :4180. Asserted our
// way: a below-quorum group never launches, but settled evidence acts the
// tick it settles regardless of group readiness (route-at-settled), so an
// MNST-passed stray cohort below the domain minimum still exits to the debug
// reservation.
func TestMCSSpecPipelineReconGcpFlavorBelowMinStrayGraduatesToDebug(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes-2)
	env := setupSpecReconEnv(t, sim, specReconGcpEngineStarlark(t))
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecReconPassedThrough(t, env, nodes, "nvl72rack1", specSimEvidenceBase(), specSimSNST, specSimMNST)

	// every member is a settled MNST pass, so none is due there: no withhold
	runSpecReconTick(t, env, nil, nil, nil)

	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResDebug)
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseMNST)
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("below-quorum node %s launched MNST: %d PHASE_STARTED rows, want 0", node, got)
		}
		// the one exit names the debug reservation, as in
		// TestMCSSpecPipelineReconGcpFlavorMnstHandoffToDebug
		exits := specSimTransitionRecords(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone)
		if len(exits) != 1 || exits[0].ToReservation != specSimResDebug {
			t.Errorf("node %s: MOVED_TO_HEALTHY rows = %+v, want exactly 1 with to_reservation %s", node, exits, specSimResDebug)
		}
	}
}

// TestMCSSpecPipelineReconFullPipelineProgression drives the full NVL72 spec
// across ticks for two healthy 4-node domains — the monolith's
// end-of-suite progression analog (PARITY on the end state). Every launch is
// a real orchestration run through the registered validators; between ticks
// the harness waits for the in-flight runs to settle, standing in for the
// monolith sim's advance(). MRST and WLST both launch as one domain PAIR
// (both domains, one run); the WLST exit moves everyone to the healthy
// reservation undrained.
func TestMCSSpecPipelineReconFullPipelineProgression(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
	all := append(slices.Clone(domain1), domain2...)
	env := setupSpecReconEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""))
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	// each serial stage (SNST, MNST, graduate+MRST, WLST, healthy exit) needs
	// at most one completed tick; the bound leaves slack for lag ticks
	for tick := 0; tick < 8; tick++ {
		runSpecReconLooseTick(t, env)
		awaitSpecReconQuiet(t, env, all)
		if sim.allInReservation(t, all, specSimResHealthy) {
			break
		}
	}

	for _, node := range all {
		sim.requireOnlyReservation(t, node, specSimResHealthy)
		// the exit drains the cohort through the reservation-less window and
		// resumes after; a node left drained means the resume did not run
		if sim.isDrained(t, node) {
			t.Errorf("node %s: still drained after graduating to %s", node, specSimResHealthy)
		}
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseWLST)
	}

	// dispatch shapes: one SNST and one MNST run per domain, ONE paired MRST
	// run and ONE paired WLST run over both domains (WLST mirrors MRST's
	// domain-pair, all_or_nothing grouping — template:5081-5089)
	for _, dispatch := range []struct {
		test specSimTest
		want int
	}{
		{specSimSNST, 2},
		{specSimMNST, 2},
		{specSimMRST, 1},
		{specSimWLST, 1},
	} {
		if got := specReconRunCount(t, env, dispatch.test); got != dispatch.want {
			t.Errorf("%s dispatches = %d, want %d", dispatch.test.workflow, got, dispatch.want)
		}
	}
}

// specReconComposedSource renders the composed spec with its bindings
func specReconComposedSource(t *testing.T) string {
	t.Helper()
	return strings.Replace(specReconComposedSpec, "__BINDINGS__", specSimBindingsBlock(t, "screening", "multirack", "healthy"), 1) + specReconTickHelpers
}

// specReconComposedSpec is the re-authored stranded-member journey's spec: a
// node-grouped SNST entry (a member can catch up solo), a domain-grouped
// MNST in the same role, and WLST across the move — the shape where a
// stranded member's peers can stand in a later phase's reservation
const specReconComposedSpec = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    __BINDINGS__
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
            "on_pass": {"to_role": "healthy"},
        },
    ],
}
`

// setupSpecReconRecordedEnv is setupSpecReconEnv with the notification
// recorder attached, for journeys that assert over every send
func setupSpecReconRecordedEnv(t *testing.T, sim *specSimCluster, engineStarlark string, recorder *specSimNotificationRecorder) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy", "unhealthy", "debug"),
		scripts: []specSimScript{
			{name: specReconEngineScript, source: engineStarlark},
			{name: specSimNodeSuiteScript, source: specReconSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specReconHobbitsStarlark},
		},
		notifications: recorder,
	})
}

// TestMCSSpecPipelineReconComposedStrandedMemberJourney is the re-authored
// stranded-member journey: a fresh member appears in its domain's role while
// the peers stand in a LATER phase's reservation mid-flight. The stranded member
// catches up solo through the node-grouped entry; at the domain-grouped MNST
// the unit cannot compose — the peers' reservation is not this launch's, and
// the engine refuses the composition Slurm would refuse (the sim's launch
// gate fails any cross-reservation cohort, so a drafted launch would fail
// this journey loudly) — so the group PARKS under group_needs_review with the
// resolution menu instead of ringing the threshold-override doorbell. The
// operator resolves by the menu's first lever, a domain reset: the unit
// reruns together and the domain completes. No scarcity bell rings anywhere
// along the journey — every wait is either the pipeline's own in-flight work
// or the park whose menu is the resolution
func TestMCSSpecPipelineReconComposedStrandedMemberJourney(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	peers := addSpecSimDomain(t, sim, "nvl72rack1", specSimResMultirack, specSimMinNodes)
	stranded := "nvl72rack1-node5"
	sim.addNode(t, stranded, "nvl72rack1", specSimResScreening)
	all := append(slices.Clone(peers), stranded)
	recorder := &specSimNotificationRecorder{}
	env := setupSpecReconRecordedEnv(t, sim, specReconComposedSource(t), recorder)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	// the peers' story: SNST and MNST settled, WLST mid-flight in the
	// multirack reservation — an in-flight chain the pipeline is working
	base := specSimEvidenceBase()
	seedSpecReconPassedThrough(t, env, peers, "nvl72rack1", base, specSimSNST, specSimMNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimWLST, peers, "nvl72rack1", screentesthistory.EventTypeRunning, base.Add(10*time.Minute), 1)

	parkKey := "group_needs_review/MNST/nvl72rack1"

	// tick 1: the stranded member launches SNST solo through the node-grouped
	// entry. Its raised set is loose: MNST stays silent while that SNST run is
	// still coming, and parks if the run settles before MNST reads it — a
	// race against the sim's own test, not an engine verdict
	runSpecReconLooseTick(t, env)
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{stranded}, screentesthistory.EventTypePassed)
	if got := specReconRunCount(t, env, specSimSNST); got != 1 {
		t.Errorf("SNST dispatches = %d, want the stranded member's one solo entry run", got)
	}

	// tick 2: the stranded member stands ready at MNST and the park stands — its
	// shortfall is the settled-past peers, which no waiting can compose. The
	// stranded member never holds WLST, the phase its peers are in
	runSpecReconTick(t, env, nil, []string{"MNST:nvl72rack1"}, []string{parkKey})
	if got := specReconRunCount(t, env, specSimMNST); got != 0 {
		t.Errorf("MNST dispatches = %d, want 0: the unit cannot compose and must never draft the peers", got)
	}
	if got := specReconRunCount(t, env, specSimWLST); got != 0 {
		t.Errorf("WLST dispatches = %d, want 0 while the peers' WLST run is in flight", got)
	}
	// the park's message names the stranded member, the stuck-making fact, and the
	// resolution menu
	raises := recorder.raisesFor(parkKey)
	if len(raises) == 0 {
		t.Fatal("no park raise reached the notification seam")
	}
	park := raises[len(raises)-1]
	// operator vocabulary only (the operator-jargon ruling): no "compose" or
	// "unit"; the reset lever states the move-back precondition
	for _, want := range []string{
		"nvl72rack1 held at MNST: " + stranded + " owes MNST and some members have already passed beyond this phase — the multi-node test needs the whole domain to run together",
		"resolve by one of:",
		"• screentest.pipeline_reset_domain hostname=<any of " + stranded + "> — rerun the whole domain together (nodes already moved to the graduation target must be moved back by you first; the pipeline never moves nodes out of a graduation target or a failure destination)",
		"• exclude " + stranded + " from eligible nodes — group proceeds (approve the threshold override if it thins below minimum)",
		// no MNST run to flip, so the manual rerun stands in for override_run
		"• rerun " + stranded + " manually with the e2e tag",
	} {
		if !strings.Contains(park.Reason, want) {
			t.Errorf("park reason %q missing %q", park.Reason, want)
		}
	}

	// the operator picks the menu's domain reset lever — the
	// substrate's own full-domain reset, the only reset shape operations runs
	hostnames := make(map[string]string, len(all))
	for _, node := range all {
		hostnames[node] = node
	}
	if err := pipeline.ResetPipelineDomain(specSimTenantContext(t), env.Pool, "operator@example.com",
		pipeline.ResetPipelineDomainArgs{
			Scope:                   pipeline.TouchlessPipelineScope(),
			DomainName:              "nvl72rack1",
			DatacenterNodeIDs:       all,
			DatacenterNodeHostnames: hostnames,
			ResetAt:                 time.Now().UTC(),
			CreatedBy:               "operator@example.com",
		}); err != nil {
		t.Fatalf("operator domain reset: %v", err)
	}

	// the reset disowned the domain's evidence: the peers read as fresh
	// occupants of a far role and reconcile home, the unit reruns together
	// through SNST, MNST composes whole, and the domain completes across the
	// move — one loose tick per stage with slack for lag ticks
	for tick := 0; tick < 12; tick++ {
		runSpecReconLooseTick(t, env)
		awaitSpecReconQuiet(t, env, all)
		if sim.allInReservation(t, all, specSimResHealthy) {
			break
		}
	}
	for _, node := range all {
		sim.requireOnlyReservation(t, node, specSimResHealthy)
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseWLST)
	}
	// dispatch shapes: the stranded member's solo SNST, then the post-reset
	// rerun launching by domain — the stranded member, already home, alone,
	// and the four peers together once reconcile brings them home — one
	// composed MNST over the whole unit, one WLST
	for _, dispatch := range []struct {
		test specSimTest
		want int
	}{
		{specSimSNST, 3},
		{specSimMNST, 1},
		{specSimWLST, 1},
	} {
		if got := specReconRunCount(t, env, dispatch.test); got != dispatch.want {
			t.Errorf("%s dispatches = %d, want %d", dispatch.test.workflow, got, dispatch.want)
		}
	}
	// a settled world raises nothing
	runSpecReconTick(t, env, nil, nil, nil)
	// the journey-wide no-bell pin (the coming-chain ruling): the scarcity
	// doorbell never rang — every shortfall along the way was the pipeline's
	// own in-flight work or the park whose menu is the resolution
	if rang := recorder.raisesWithPrefix("insufficient_nodes/"); len(rang) != 0 {
		t.Errorf("insufficient_nodes raises = %+v, want none anywhere along the journey", rang)
	}
}

// specReconForeignDrainReason is a platform reason the pipeline does not own
// (no transient move-quiesce prefix), the same shape the live-state family's
// foreign-drain fixtures use
const specReconForeignDrainReason = "operator investigating link flaps"

// TestMCSSpecPipelineReconResolvingExhaustedHoldsDomain pins the member
// ladder: routed exhaustion is coming, and coming outranks held by others. A
// domain-unit MNST member carries exhausted FAILED evidence under a failure
// route and a foreign drain (a reason the pipeline does not own). The
// exhaustion routes on the first tick, drain or not: its failure records at
// MNST, while the move to breakfix is refused against the foreign drain, so
// the member stays in screening with the drain untouched and its routed
// receipt waits for the move. Its group waits silently on it. Lifting the
// drain lets the replanned move land, after which the member is coming
// (repairing within its wait), so its four remaining members wait silently
// even at quorum
func TestMCSSpecPipelineReconResolvingExhaustedHoldsDomain(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	domain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
	held := domain[2]
	peers := append(slices.Clone(domain[:2]), domain[3:]...)
	notifications := &specSimNotificationRecorder{}
	env := setupSpecReconRecordedEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, specReconMnstBreakfixOnFail), notifications)
	SeedRegistryNodes(t, env, domain...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecReconPassedThrough(t, env, domain, "nvl72rack1", base, specSimSNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{held}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 3)
	sim.drainNode(t, held, specReconForeignDrainReason)

	runSpecReconLooseTick(t, env)

	// withheld: no peer launched MNST, and the wait row on each peer names
	// the held node and the classifier's own platform-state reason — the
	// gate's hold record, not anything routing produced. Classification
	// never surfaces the operator's free-text drain reason (slurm_classification.go);
	// the drain's own reason is pinned separately, untouched, below
	for _, node := range peers {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("peer %s launched MNST while the domain held on %s: %d PHASE_STARTED rows", node, held, got)
		}
		expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, held, "temporarily unavailable")
	}
	// the held node's routed exhaustion is coming: its failure records, and
	// the refused move leaves it in screening with no routed receipt yet
	if got := specSimTransitionCount(t, env, held, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST); got != 1 {
		t.Errorf("held node %s: PHASE_FAILED rows at MNST = %d, want 1: routed exhaustion routes whatever the drain", held, got)
	}
	if got := specSimTransitionCount(t, env, held, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 0 {
		t.Errorf("held node %s: ROUTED_TO_BREAKFIX rows at MNST = %d, want 0 while the foreign drain refuses the move", held, got)
	}
	sim.requireOnlyReservation(t, held, specSimResScreening)
	if reason := sim.drainReason(t, held); reason != specReconForeignDrainReason {
		t.Errorf("held node %s: drain reason = %q, want untouched %q", held, reason, specReconForeignDrainReason)
	}
	// (deleted: a raisesFor("action_failed/...") == 0 check here was vacuous —
	// action_failed is a data-only condition kind (touchless/types.go
	// conditionDispositions); the flush never sends it, so the check could
	// never fail)

	// the operator lifts the drain: the replanned move lands the member in
	// breakfix. Routed exhaustion is coming, so the group waits silently (no
	// launch, no shortfall, no overdue) while the member repairs
	sim.resumeNode(t, held)
	runSpecReconLooseTick(t, env)

	sim.requireOnlyReservation(t, held, specSimResBreakfix)
	if got := specSimTransitionCount(t, env, held, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST); got != 1 {
		t.Errorf("held node %s: PHASE_FAILED rows at MNST = %d, want exactly 1", held, got)
	}
	if got := specSimTransitionCount(t, env, held, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST); got != 1 {
		t.Errorf("held node %s: ROUTED_TO_BREAKFIX rows at MNST = %d, want exactly 1", held, got)
	}
	for _, node := range peers {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("peer %s launched MNST beside a routed member still coming: %d PHASE_STARTED rows, want 0", node, got)
		}
	}
	for _, prefix := range []string{"insufficient_nodes/", "participant_overdue/"} {
		if posts := notifications.raisesWithPrefix(prefix); len(posts) != 0 {
			t.Errorf("%s posts = %+v, want none while the routed member is coming", prefix, posts)
		}
	}
}

// TestMCSSpecPipelineReconResolvingPassedHoldsDomain is
// TestMCSSpecPipelineReconResolvingExhaustedHoldsDomain's pass-side twin: the
// held member's evidence already settled PASSED instead of exhausting. A
// drained node that passed here is settled, so its pass records on the first
// tick, while the drain still keeps the domain from launching. Once the drain
// lifts, the settled member rides along in its peers' MNST launch and
// graduation defers until the domain's runs settle, the same group-owed
// contract a multi-node test certifies by; the domain graduates together
// once those runs settle
func TestMCSSpecPipelineReconResolvingPassedHoldsDomain(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	domain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	held := domain[2]
	peers := append(slices.Clone(domain[:2]), domain[3:]...)
	notifications := &specSimNotificationRecorder{}
	env := setupSpecReconRecordedEnv(t, sim, specReconEngineStarlark(t, specReconBaseHoldPolicy, ""), notifications)
	SeedRegistryNodes(t, env, domain...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecReconPassedThrough(t, env, domain, "nvl72rack1", base, specSimSNST)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{held}, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	sim.drainNode(t, held, specReconForeignDrainReason)

	runSpecReconLooseTick(t, env)

	for _, node := range peers {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("peer %s launched MNST while the domain held on %s: %d PHASE_STARTED rows", node, held, got)
		}
		expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, held, "temporarily unavailable")
	}
	// Rule pinned: a drained (held-by-others) node that passed here is
	// settled, so its pass is recorded on the first tick
	if got := specSimTransitionCount(t, env, held, pipeline.NodeTransitionPhasePassed, pipeline.PhaseMNST); got != 1 {
		t.Errorf("held node %s: PHASE_PASSED rows at MNST = %d, want exactly 1 while drained", held, got)
	}
	sim.requireOnlyReservation(t, held, specSimResScreening)
	if reason := sim.drainReason(t, held); reason != specReconForeignDrainReason {
		t.Errorf("held node %s: drain reason = %q, want untouched %q", held, reason, specReconForeignDrainReason)
	}
	// (deleted: a raisesFor("action_failed/...") == 0 check here was vacuous —
	// action_failed is a data-only condition kind (touchless/types.go
	// conditionDispositions); the flush never sends it, so the check could
	// never fail)

	sim.resumeNode(t, held)
	runSpecReconLooseTick(t, env)

	if got := specSimTransitionCount(t, env, held, pipeline.NodeTransitionPhasePassed, pipeline.PhaseMNST); got != 1 {
		t.Errorf("held node %s: PHASE_PASSED rows at MNST = %d, want exactly 1", held, got)
	}
	sim.requireOnlyReservation(t, held, specSimResScreening)
	if sim.isDrained(t, held) {
		t.Errorf("node %s: still drained after the lift", held)
	}
	// Rule pinned: settled here rides along in the group's relaunch
	for _, node := range domain {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}

	// the peers' own dispatched runs settle (the suite validator always
	// passes); the deferred pass restates into the graduation move and the
	// whole domain lands in MRST's reservation together
	awaitSpecReconQuiet(t, env, domain)
	runSpecReconLooseTick(t, env)

	for _, node := range domain {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
	}
}

// TestMCSSpecPipelineReconResolvingNodeUnitHoldsItself pins the grouping-unit
// boundary: a node-unit phase groups each node alone, so the drained member's
// park is a group of one — nothing else waits for it. A due sibling launches
// and an already-settled sibling records its pass in the very same tick.
// Rule pinned: a drained node exhausted with no failure route is parked
// (parked outranks held by others): PHASE_FAILED once, one review at SNST
// naming only it, next_step SNST
func TestMCSSpecPipelineReconResolvingNodeUnitHoldsItself(t *testing.T) {
	t.Parallel()

	sim := newSpecReconSim(t)
	held := "nvl72rack1-node1"
	due := "nvl72rack1-node2"
	settled := "nvl72rack1-node3"
	all := []string{held, due, settled}
	for _, node := range all {
		sim.addNode(t, node, "nvl72rack1", specSimResScreening)
	}
	recorder := &specSimNotificationRecorder{}
	env := setupSpecReconRecordedEnv(t, sim, specReconComposedSource(t), recorder)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{held}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{settled}, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	sim.drainNode(t, held, specReconForeignDrainReason)

	runSpecReconLooseTick(t, env)

	if got := specSimTransitionCount(t, env, due, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 1 {
		t.Errorf("due sibling %s: PHASE_STARTED rows at SNST = %d, want exactly 1", due, got)
	}
	if got := specSimTransitionCount(t, env, settled, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
		t.Errorf("settled sibling %s: PHASE_PASSED rows at SNST = %d, want exactly 1", settled, got)
	}
	if got := specSimTransitionCount(t, env, held, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseSNST); got != 1 {
		t.Errorf("parked node %s: PHASE_FAILED rows at SNST = %d, want exactly 1", held, got)
	}
	if state := specSimNodeState(t, env, held); state.NextStep != pipeline.PhaseSNST {
		t.Errorf("parked node %s: next_step = %s, want SNST (an unrouted exhaustion keeps its phase)", held, state.NextStep)
	}
	reviews := recorder.raisesWithPrefix("group_needs_review/SNST/")
	if len(reviews) != 1 || !slices.Equal(reviews[0].Hostnames, []string{held}) {
		t.Errorf("SNST review posts = %+v, want exactly one naming only [%s]", reviews, held)
	}
	sim.requireOnlyReservation(t, held, specSimResScreening)
}
