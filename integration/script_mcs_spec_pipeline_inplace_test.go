// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MCS scenario family for a domain member that breakfix repairs in place: the
// node stays in the screening reservation, drained, with an open
// ENTERED_BREAKFIX, and has not run in the pipeline. The member ladder judges
// it by the repair window, so its domain holds for it inside the window,
// drops it once the window lapses, and takes it back after the exit.
//
// Each script_mcs_spec_pipeline_*_test.go file in this tier is its own
// go_test target, so this file carries its own spec template and drivers.

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

const (
	specInplaceEngineScript = "e2e_spec_pipeline_inplace_engine.star"
	specInplaceDomain       = "ipd"
	specInplaceDrainReason  = "Kill task failed"
	// long enough that no scenario outlives it in real time; the lapsed
	// scenario seeds its entry older than this instead of sleeping
	specInplaceWaitSeconds = 60 * 60
)

// specInplaceTemplate is the two-phase spec both phases group by domain:
// SNST launches whatever is available, MNST needs 12 together. %s takes the
// bindings block, the hold policy's extra entries and MNST's on_fail route;
// %d takes the breakfix wait
const specInplaceTemplate = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    %s
    "hold_policy": {"breakfix": {"wait_seconds": %d}%s},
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
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": 12,
            "max_test_runs": 1,
            %s
            "on_pass": {"to_role": "healthy"},
        },
    ],
}

def run_tick():
    """
    Run one spec-driven engine tick over every phase.
    """
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    condition_sets = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        condition_sets.extend([dconds, sconds, rconds, oconds])
    touchless.flush_notifications(tick, condition_sets)

def tick_loose():
    """
    Run one live tick without asserting its summary; scenarios read the
    launches and records from the store.
    """
    run_tick()

register_workflow(tick_loose)
`

const specInplaceSuiteStarlark = `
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

// specInplaceFixture is one scenario's cluster, store and launch bookkeeping
type specInplaceFixture struct {
	sim      *specSimCluster
	env      *TestEnvironment
	recorder *specSimNotificationRecorder
	// passing are the members that already passed SNST
	passing []string
	seen    map[string]bool
}

type specInplaceOptions struct {
	// writeoff routes MNST failures to the unhealthy role and names it a
	// written-off destination in the hold policy
	writeoff bool
}

func specInplaceNode(n int) string {
	return fmt.Sprintf("%s-n%02d", specInplaceDomain, n)
}

// newSpecInplaceFixture builds a domain whose first 16 members passed SNST
// and sit in the screening reservation, plus the cluster, store and spec
func newSpecInplaceFixture(t *testing.T, opts specInplaceOptions) *specInplaceFixture {
	t.Helper()
	roles := []string{"screening", "breakfix", "healthy"}
	policyExtra, mnstOnFail := "", ""
	if opts.writeoff {
		roles = append(roles, "unhealthy")
		policyExtra = `, "unhealthy": "never"`
		mnstOnFail = `"on_fail": {"node": {"to_role": "unhealthy"}},`
	}
	sim := newSpecSimCluster(t, specSimResScreening, specSimResBreakfix, specSimResHealthy, specSimResUnhealthy)
	recorder := &specSimNotificationRecorder{}
	passing := make([]string, 0, 16)
	for n := 1; n <= 16; n++ {
		node := specInplaceNode(n)
		sim.addNode(t, node, specInplaceDomain, specSimResScreening)
		passing = append(passing, node)
	}
	env := setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, roles...),
		scripts: []specSimScript{
			{name: specInplaceEngineScript, source: fmt.Sprintf(specInplaceTemplate,
				specSimBindingsBlock(t, roles...), specInplaceWaitSeconds, policyExtra, mnstOnFail)},
			{name: specSimNodeSuiteScript, source: specInplaceSuiteStarlark},
		},
		notifications: recorder,
	})
	f := &specInplaceFixture{sim: sim, env: env, recorder: recorder, passing: passing, seen: map[string]bool{}}
	SeedRegistryNodes(t, env, passing...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := time.Now().Add(-time.Hour)
	for _, node := range passing {
		seedSpecEvidence(t, f.env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{node}, specInplaceDomain, screentesthistory.EventTypePassed, base, 1)
	}
	return f
}

// addRepairing adds members at the screening reservation that were drained
// and admitted to breakfix before the first tick and never ran here
func (f *specInplaceFixture) addRepairing(t *testing.T, enteredAt time.Time, nodeNumbers ...int) []string {
	t.Helper()
	nodes := make([]string, 0, len(nodeNumbers))
	for _, n := range nodeNumbers {
		node := specInplaceNode(n)
		f.sim.addNode(t, node, specInplaceDomain, specSimResScreening)
		SeedRegistryNodes(t, f.env, node)
		f.sim.drainNode(t, node, specInplaceDrainReason)
		specSimSeedRemediationEvent(t, f.env, node, history.ENTERED_BREAKFIX, enteredAt)
		nodes = append(nodes, node)
	}
	return nodes
}

// tick runs one engine tick and returns the node sets of the SNST and MNST
// launches it dispatched
func (f *specInplaceFixture) tick(t *testing.T) (snst, mnst [][]string) {
	t.Helper()
	run := runSpecSimEntry(f.env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(f.env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
	snst = specSimDispatchSets(specSimNewDispatches(t, f.env, specSimSNST, specSeedRunPrefix, f.seen))
	mnst = specSimDispatchSets(specSimNewDispatches(t, f.env, specSimMNST, specSeedRunPrefix, f.seen))
	return snst, mnst
}

// requireNoLaunch asserts the tick launched neither phase
func requireSpecInplaceNoLaunch(t *testing.T, snst, mnst [][]string) {
	t.Helper()
	if len(snst) != 0 {
		t.Errorf("SNST launches = %v, want none", snst)
	}
	if len(mnst) != 0 {
		t.Errorf("MNST launches = %v, want none: the domain holds for its members in repair", mnst)
	}
}

// requireSoleLaunch asserts the tick dispatched exactly one launch of the
// phase, over exactly want
func requireSpecInplaceSoleLaunch(t *testing.T, phase string, got [][]string, want []string) {
	t.Helper()
	want = slices.Sorted(slices.Values(want))
	if len(got) != 1 || !slices.Equal(got[0], want) {
		t.Errorf("%s launches = %v, want one launch of %d nodes %v", phase, got, len(want), want)
	}
}

// overdueHostnames is every hostname a posted participant_overdue notice named
func (f *specInplaceFixture) overdueHostnames() []string {
	var names []string
	for _, send := range f.recorder.raisesWithPrefix("participant_overdue") {
		names = append(names, send.Hostnames...)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// requireHeldRecords asserts every waiting member carries one PHASE_SKIPPED
// row at MNST whose reason names each repairing member
func (f *specInplaceFixture) requireHeldRecords(t *testing.T, repairing []string) {
	t.Helper()
	for _, node := range f.passing {
		expectSpecSimSkippedOnce(t, f.env, node, pipeline.PhaseMNST, repairing...)
	}
}

// requireNoMnstStart asserts no member was recorded as started at MNST
func (f *specInplaceFixture) requireNoMnstStart(t *testing.T, nodes []string) {
	t.Helper()
	for _, node := range nodes {
		if got := specSimTransitionCount(t, f.env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("node %s: PHASE_STARTED rows at MNST = %d, want 0", node, got)
		}
	}
}

// requireNoNotices asserts no notice reached the channel
func (f *specInplaceFixture) requireNoNotices(t *testing.T) {
	t.Helper()
	if posts := f.recorder.raisesWithPrefix(""); len(posts) != 0 {
		t.Errorf("posted notices = %+v, want none", posts)
	}
}

// B: a member that turns DOWN or unresponsive mid-repair, still in the
// reservation with its entry open, is still under repair: the domain keeps
// holding rather than launching without it or writing it off
func TestMCSSpecPipelineInplaceMemberDownMidRepairKeepsHolding(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name   string
		tokens []string
	}{
		{name: "down and drained", tokens: []string{"DOWN", "DRAIN"}},
		{name: "down", tokens: []string{"DOWN"}},
		{name: "not responding and drained", tokens: []string{"IDLE", "DRAIN", "NOT_RESPONDING"}},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			f := newSpecInplaceFixture(t, specInplaceOptions{})
			repairing := f.addRepairing(t, time.Now().Add(-time.Minute), 17, 18)

			snst, mnst := f.tick(t)
			requireSpecInplaceNoLaunch(t, snst, mnst)
			// the hold itself is recorded once, naming the repairing members, before the reboot
			f.requireHeldRecords(t, repairing)

			// the reboot during repair
			f.sim.setStateOverride(t, repairing[0], testCase.tokens)
			snst, mnst = f.tick(t)

			requireSpecInplaceNoLaunch(t, snst, mnst)
			f.requireNoMnstStart(t, f.passing)
			f.requireNoNotices(t)
			for _, node := range f.passing {
				last := specSimLastTransitions(t, f.env, []string{node})[node]
				if last.TransitionType != pipeline.NodeTransitionPhaseSkipped || last.CurrentPhase != pipeline.PhaseMNST {
					t.Errorf("node %s: last transition = %s at %s, want PHASE_SKIPPED at MNST", node, last.TransitionType, last.CurrentPhase)
				}
			}
			for _, node := range repairing {
				f.sim.requireOnlyReservation(t, node, specSimResScreening)
			}
		})
	}
}

// B': with every repairing member hard-unhealthy and nothing else drained,
// the open entries alone keep the domain holding: DOWN or unresponsive must
// not read as a reason to launch without them
func TestMCSSpecPipelineInplaceAllMembersDownMidRepairKeepsHolding(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name   string
		tokens []string
	}{
		{name: "down and drained", tokens: []string{"DOWN", "DRAIN"}},
		{name: "down", tokens: []string{"DOWN"}},
		{name: "not responding and drained", tokens: []string{"IDLE", "DRAIN", "NOT_RESPONDING"}},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			f := newSpecInplaceFixture(t, specInplaceOptions{})
			repairing := f.addRepairing(t, time.Now().Add(-time.Minute), 17, 18)
			for _, node := range repairing {
				f.sim.setStateOverride(t, node, testCase.tokens)
			}

			snst, mnst := f.tick(t)

			requireSpecInplaceNoLaunch(t, snst, mnst)
			f.requireNoMnstStart(t, f.passing)
			f.requireNoNotices(t)
			for _, node := range f.passing {
				last := specSimLastTransitions(t, f.env, []string{node})[node]
				if last.TransitionType != pipeline.NodeTransitionPhaseSkipped || last.CurrentPhase != pipeline.PhaseMNST {
					t.Errorf("node %s: last transition = %s at %s, want PHASE_SKIPPED at MNST", node, last.TransitionType, last.CurrentPhase)
				}
			}
		})
	}
}

// C: members that stay drained with open entries past the breakfix wait are
// overdue: the notice names them, they are left where they are, and MNST
// proceeds with the 16
func TestMCSSpecPipelineInplaceRepairPastWindowGoesOverdue(t *testing.T) {
	t.Parallel()

	f := newSpecInplaceFixture(t, specInplaceOptions{})
	// entered long enough ago that the wait has lapsed, so no scenario sleeps
	repairing := f.addRepairing(t, time.Now().Add(-2*specInplaceWaitSeconds*time.Second), 17, 18)

	snst, mnst := f.tick(t)

	if len(snst) != 0 {
		t.Errorf("SNST launches = %v, want none", snst)
	}
	requireSpecInplaceSoleLaunch(t, "MNST", mnst, f.passing)
	if got := f.overdueHostnames(); !slices.Equal(got, repairing) {
		t.Errorf("overdue notices name %v, want %v", got, repairing)
	}
	for _, send := range f.recorder.raisesWithPrefix("participant_overdue") {
		if !strings.Contains(send.Reason, "outlived the repair wait") {
			t.Errorf("notice %s reason = %q, want it to say the repair outlived the wait", send.Key, send.Reason)
		}
	}
	for _, node := range f.passing {
		requireSpecSimLastTransition(t, f.env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	f.requireNoMnstStart(t, repairing)
	for _, node := range repairing {
		f.sim.requireOnlyReservation(t, node, specSimResScreening)
	}
}

// D: when breakfix exits both members and undrains them, they run SNST as
// the domain's available members, and MNST then launches all 18 together
func TestMCSSpecPipelineInplaceReturnedMembersRunSnstThenJoinMnst(t *testing.T) {
	t.Parallel()

	f := newSpecInplaceFixture(t, specInplaceOptions{})
	enteredAt := time.Now().Add(-time.Minute)
	repairing := f.addRepairing(t, enteredAt, 17, 18)

	snst, mnst := f.tick(t)
	requireSpecInplaceNoLaunch(t, snst, mnst)

	for i, node := range repairing {
		specSimSeedRemediationEvent(t, f.env, node, history.EXITED_BREAKFIX, enteredAt.Add(time.Duration(i+1)*time.Second))
		f.sim.resumeNode(t, node)
	}
	snst, mnst = f.tick(t)
	// the domain's SNST launch may also carry members that already passed, so
	// only the returnees' inclusion is pinned
	t.Logf("SNST launches after the return: %v", snst)
	var launchedSNST []string
	for _, set := range snst {
		launchedSNST = append(launchedSNST, set...)
	}
	for _, node := range repairing {
		if !slices.Contains(launchedSNST, node) {
			t.Fatalf("SNST launches = %v, want one carrying returned member %s", snst, node)
		}
	}
	if len(mnst) != 0 {
		t.Errorf("MNST launches = %v, want none until the returned members pass SNST", mnst)
	}

	awaitSpecSimVerdicts(t, f.env, specSimSNST, slices.Compact(slices.Sorted(slices.Values(launchedSNST))), screentesthistory.EventTypePassed)
	_, mnst = f.tick(t)

	all := append(slices.Clone(f.passing), repairing...)
	requireSpecInplaceSoleLaunch(t, "MNST", mnst, all)
	for _, node := range all {
		requireSpecSimLastTransition(t, f.env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	f.requireNoNotices(t)
}

// E: a member that already graduated into the healthy reservation owes its
// domain nothing, whatever open entry it carries: it holds no group and no
// record is written for it
func TestMCSSpecPipelineInplaceGraduatedMemberWithOpenEntryHoldsNothing(t *testing.T) {
	t.Parallel()

	f := newSpecInplaceFixture(t, specInplaceOptions{})
	graduate := specInplaceNode(17)
	f.sim.addNode(t, graduate, specInplaceDomain, specSimResHealthy)
	SeedRegistryNodes(t, f.env, graduate)
	passedAt := time.Now().Add(-2 * time.Hour)
	seedSpecEvidence(t, f.env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{graduate}, specInplaceDomain, screentesthistory.EventTypePassed, passedAt, 1)
	seedSpecEvidence(t, f.env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{graduate}, specInplaceDomain, screentesthistory.EventTypePassed, passedAt.Add(time.Minute), 1)
	f.sim.drainNode(t, graduate, specInplaceDrainReason)
	specSimSeedRemediationEvent(t, f.env, graduate, history.ENTERED_BREAKFIX, time.Now().Add(-time.Minute))

	snst, mnst := f.tick(t)

	if len(snst) != 0 {
		t.Errorf("SNST launches = %v, want none", snst)
	}
	requireSpecInplaceSoleLaunch(t, "MNST", mnst, f.passing)
	if got := specSimAllTransitionCount(t, f.env, graduate); got != 0 {
		t.Errorf("graduate %s: recorded %d transitions, want 0", graduate, got)
	}
	for _, node := range f.passing {
		for _, reason := range specSimTransitionReasons(t, f.env, node, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST) {
			t.Errorf("node %s: MNST skip reason %q, want no hold on any member", node, reason)
		}
	}
	f.requireNoNotices(t)
	f.sim.requireOnlyReservation(t, graduate, specSimResHealthy)
}

// F: a member written off to the unhealthy destination owes its domain
// nothing, whatever open entry it carries: the 16 launch, no hold is
// recorded on them and no overdue notice names it
func TestMCSSpecPipelineInplaceWrittenOffMemberWithOpenEntryHoldsNothing(t *testing.T) {
	t.Parallel()

	f := newSpecInplaceFixture(t, specInplaceOptions{writeoff: true})
	writtenOff := specInplaceNode(17)
	f.sim.addNode(t, writtenOff, specInplaceDomain, specSimResUnhealthy)
	SeedRegistryNodes(t, f.env, writtenOff)
	seedSpecEvidence(t, f.env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{writtenOff}, specInplaceDomain, screentesthistory.EventTypePassed, time.Now().Add(-time.Hour), 1)
	f.sim.drainNode(t, writtenOff, specInplaceDrainReason)
	specSimSeedRemediationEvent(t, f.env, writtenOff, history.ENTERED_BREAKFIX, time.Now().Add(-time.Minute))

	snst, mnst := f.tick(t)

	if len(snst) != 0 {
		t.Errorf("SNST launches = %v, want none", snst)
	}
	requireSpecInplaceSoleLaunch(t, "MNST", mnst, f.passing)
	for _, node := range f.passing {
		for _, reason := range specSimTransitionReasons(t, f.env, node, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST) {
			t.Errorf("node %s: MNST skip reason %q, want no hold on any member", node, reason)
		}
	}
	if got := specSimTransitionCount(t, f.env, writtenOff, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST); got != 0 {
		t.Errorf("written-off %s: PHASE_SKIPPED rows at MNST = %d, want 0", writtenOff, got)
	}
	if got := f.overdueHostnames(); len(got) != 0 {
		t.Errorf("overdue notices name %v, want none", got)
	}
	f.sim.requireOnlyReservation(t, writtenOff, specSimResUnhealthy)
}
