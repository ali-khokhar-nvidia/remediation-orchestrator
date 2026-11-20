// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the reconcile composition: the prerequisite-deferral fold and
// the full spine's effects on the fake cluster
package touchless

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// twoRoleDict gives SNST and MNST distinct testing roles, so a node found in
// one shows up as the other's stray
func twoRoleDict() map[string]any {
	return map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}},
		"bindings":    testBindings([]string{"snst_role", "mnst_role"}, []string{"breakfix", "healthy"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "snst_role",
				"suites": []any{"snst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "MNST", "role": "mnst_role",
				"suites": []any{"mnst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
}

func twoRoleFixture(t *testing.T, cluster *fakeCluster) (*Module, *TickContext, phaseSpec, phaseSpec) {
	t.Helper()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(twoRoleDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName SNST: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName MNST: %v", err)
	}
	return module, mustTick(t, module, spec), snst, mnst
}

// a stray owes this phase only while its group-scoped prerequisite still owes
// runs; once the group settles, the deferral lifts and the stray is the
// phase's to judge
func TestStrayPassDeferredFollowsPrerequisiteGroupSettlement(t *testing.T) {
	run := func(t *testing.T, status nodeTestStatus, wantDeferred bool) {
		t.Helper()
		cluster := newFakeCluster()
		cluster.groups["n1"] = "dom1"
		cluster.withTestStatus("st/snst", "d-n1", status)
		module, tick, _, mnst := twoRoleFixture(t, cluster)
		census := &occupantCensus{
			roleByHostname: map[string]string{"n1": "snst_role"},
			ids:            map[string]string{"n1": "d-n1"},
		}
		deferred, err := module.strayPassDeferred(nil, tick, mnst, "n1", census)
		if err != nil {
			t.Fatalf("strayPassDeferred: %v", err)
		}
		if deferred != wantDeferred {
			t.Errorf("deferred = %v, want %v", deferred, wantDeferred)
		}
	}
	t.Run("group still owes a run", func(t *testing.T) {
		run(t, nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}, true)
	})
	t.Run("group settled its pass", func(t *testing.T) {
		run(t, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}, false)
	})
}

// a vanished peer — in no role and not discovered — answers no owes
// question, the member union included: n3's own failed SNST run must not
// defer n1's move just because a participation row still names it
func TestStrayPassDeferredSkipsVanishedPeer(t *testing.T) {
	cluster := newFakeCluster()
	cluster.groups["n1"] = "dom1"
	// n3 classifies into dom1, the group its participation row names
	cluster.groups["n3"] = "dom1"
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(twoRoleDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName MNST: %v", err)
	}
	census := &occupantCensus{
		roleByHostname: map[string]string{"n1": "snst_role"},
		ids:            map[string]string{"n1": "d-n1"},
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		cluster.seedParticipant("n3", "dom1", workflow.Now(ctx))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		deferred, deferErr := module.strayPassDeferred(ctx, tick, mnst, "n1", census)
		if deferErr != nil {
			return deferErr
		}
		if deferred {
			t.Errorf("deferred = %v, want n1's move not deferred: n3 is vanished, no role and not discovered", deferred)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// a participant the eligible list names while no role holds it, as one away in
// a repair no placement shows, still owes the prerequisite and defers a peer
func TestStrayPassDeferredCountsAnUnplacedPeer(t *testing.T) {
	cluster := newFakeCluster()
	cluster.groups["n1"] = "dom1"
	// n3 classifies into dom1, the group its participation row names
	cluster.groups["n3"] = "dom1"
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(twoRoleDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName MNST: %v", err)
	}
	census := &occupantCensus{
		roleByHostname: map[string]string{"n1": "snst_role"},
		unplaced:       map[string]bool{"n3": true},
		ids:            map[string]string{"n1": "d-n1", "n3": "d-n3"},
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		cluster.seedParticipant("n3", "dom1", workflow.Now(ctx))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		deferred, deferErr := module.strayPassDeferred(ctx, tick, mnst, "n1", census)
		if deferErr != nil {
			return deferErr
		}
		if !deferred {
			t.Errorf("deferred = %v, want n1's move deferred: n3 sits in no role but the eligible list names it, and it still owes SNST", deferred)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// an owed, launchable stray found in another testing role moves home, its
// move recorded with a MOVED transition
func TestReconcilePlacementMovesOwedLaunchableStrayHome(t *testing.T) {
	cluster := newFakeCluster().withRole("mnst_role", "strayA")
	cluster.nodeIDs["strayA"] = "d-strayA"
	cluster.groups["strayA"] = "dom1"
	module, tick, snst, _ := twoRoleFixture(t, cluster)

	result, _, err := module.reconcilePlacement(nil, tick, snst, engineDiscoveryFor("SNST"))
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 1 || result.Moved[0] != "strayA" {
		t.Fatalf("moved = %v, want strayA moved home", result.Moved)
	}
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "snst_role" || !slices.Contains(cluster.moved[0].Hostnames, "strayA") {
		t.Errorf("moved calls = %+v, want strayA moved to snst_role", cluster.moved)
	}
	var recorded bool
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionMovedToNextPhaseReservation {
			recorded = true
		}
	}
	if !recorded {
		t.Errorf("recorded = %+v, want the MOVED transition recorded", cluster.recorded)
	}
}

// a stray the cluster manager disowns is not the pipeline's to move home:
// the BCM overlay discovery applies to its own cohort must reach strays too
func TestReconcilePlacementSkipsStrayTheManagerDisowns(t *testing.T) {
	cluster := newFakeCluster().withRole("mnst_role", "strayA")
	cluster.nodeIDs["strayA"] = "d-strayA"
	cluster.groups["strayA"] = "dom1"
	cluster.bcmDown = map[string]string{"strayA": "manager reports the node down"}
	module, tick, snst, _ := twoRoleFixture(t, cluster)

	result, _, err := module.reconcilePlacement(nil, tick, snst, engineDiscoveryFor("SNST"))
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 0 || len(cluster.moved) != 0 {
		t.Errorf("moved = %v / %+v, want the manager-disowned stray never moved home", result.Moved, cluster.moved)
	}
	var excluded bool
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionExcluded {
			excluded = true
		}
	}
	if !excluded {
		t.Errorf("recorded = %+v, want the manager-disowned stray excluded instead of moved", cluster.recorded)
	}
}

// a written-off occupant's record names its domain and its destination role,
// which the recorder resolves to the bound reservation
func TestReconcilePlacementWriteOffRecordCarriesDomainAndDestination(t *testing.T) {
	dict := twoRoleDict()
	dict["bindings"] = testBindings([]string{"snst_role", "mnst_role"}, []string{"breakfix", "healthy", "rma"})
	dict["hold_policy"] = map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}, "rma": "never"}
	dict["phases"].([]any)[1].(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{"to_role": "rma"}}
	cluster := newFakeCluster().withRole("rma", "w").seedParticipant("w", "dom1", time.Now())
	cluster.nodeIDs["w"] = "d-w"
	cluster.withTestStatus("st/snst", "d-w", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}

	if _, _, err := module.reconcilePlacement(nil, mustTick(t, module, spec), mnst, engineDiscoveryFor("MNST")); err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	var writeOffs []PlannedAction
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionRoutedToUnhealthy {
			writeOffs = append(writeOffs, record)
		}
	}
	if len(writeOffs) != 1 || writeOffs[0].ToRole != "rma" || writeOffs[0].Nodes[0].Domain != "dom1" {
		t.Errorf("write-off records = %+v, want one naming role rma and domain dom1", writeOffs)
	}
}

// threeRoleDict chains SNST, MNST, and WLST through distinct testing roles,
// so a node can sit stray at a role two phases past the one it owes
func threeRoleDict() map[string]any {
	return map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"bindings":    testBindings([]string{"snst_role", "mnst_role", "wlst_role"}, []string{"breakfix", "healthy"}),
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}},
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "snst_role",
				"suites": []any{"snst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "MNST", "role": "mnst_role",
				"suites": []any{"mnst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "move"},
			},
			map[string]any{
				"name": "WLST", "role": "wlst_role",
				"suites": []any{"wlst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
}

// a located occupant the walk says owes MNST, but with no participation row,
// is not the entry phase's alone to reclaim — a phase past the entry must be
// able to pull it home too, or its group holds for it forever
func TestReconcilePlacementMovesUnNominatedOwedOccupantAtNonEntryPhase(t *testing.T) {
	cluster := newFakeCluster().withRole("wlst_role", "x")
	cluster.nodeIDs["x"] = "d-x"
	cluster.groups["x"] = "dom1"
	cluster.withTestStatus("st/snst", "d-x", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(threeRoleDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)

	result, _, err := module.reconcilePlacement(nil, tick, mnst, engineDiscoveryFor("MNST"))
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 1 || result.Moved[0] != "x" {
		t.Fatalf("moved = %v, want x pulled home to mnst_role despite never being nominated", result.Moved)
	}
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "mnst_role" || !slices.Contains(cluster.moved[0].Hostnames, "x") {
		t.Errorf("moved calls = %+v, want x moved to mnst_role", cluster.moved)
	}
}

// an own-role node drained under the engine's transient marker, with no test
// running on it, is resumed
func TestReconcilePlacementResumesIdleOwnQuiesce(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1")
	cluster.engineQuiesced = []string{"n1"}
	cluster.engineQuiescedTo = map[string]string{"n1": "screening"}
	module, tick, phase := engineFixture(t, cluster)

	if _, _, err := module.reconcilePlacement(nil, tick, phase, engineDiscoveryFor("SNST", "n1")); err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if !slices.Contains(cluster.calls, "resume:n1") {
		t.Errorf("calls = %v, want the idle stale quiesce resumed", cluster.calls)
	}
}

// a discovered non-launchable node with nothing settled elsewhere gets an
// exclusion record, the gate's silent drop made visible — judgeUnlaunchablePass
// is this record's one writer now, so execute alone must produce it
func TestExecuteTestRoundsRecordsUnsettledNonLaunchableExclusion(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1")
	module, tick, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: strayNode("n1"), Launchability: NonLaunchable, Reason: "state DOWN", ReasonCode: pipeline.ReasonCodeSlurmUnhealthy},
	}}

	if _, _, err := module.executeTestRounds(nil, tick, phase, discovered, &SelectResult{Phase: "SNST"}); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	var excluded bool
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionExcluded {
			excluded = true
		}
	}
	if !excluded {
		t.Errorf("recorded = %+v, want the unsettled non-launchable node excluded", cluster.recorded)
	}
}

// two phases sharing a role discover the same non-launchable node; only the
// phase it owes records the exclusion, so the projection stays at that phase
func TestExecuteTestRoundsExcludesOnlyAtTheOwedPhase(t *testing.T) {
	dict := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"bindings":    testBindings([]string{"screening"}, []string{"healthy"}),
		"hold_policy": map[string]any{},
		"suites": map[string]any{
			"mrst": map[string]any{"script_name": "st", "workflow_name": "mrst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "MRST", "role": "screening",
				"suites": []any{"mrst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "history"},
			},
			map[string]any{
				"name": "WLST", "role": "screening",
				"suites": []any{"wlst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	for _, tc := range []struct {
		phase    pipeline.PhaseType
		excluded bool
	}{{"MRST", true}, {"WLST", false}} {
		t.Run(string(tc.phase), func(t *testing.T) {
			cluster := newFakeCluster().withRole("screening", "n1")
			module := New(cluster.deps())
			spec, err := module.resolveSpec(dict)
			if err != nil {
				t.Fatalf("resolveSpec: %v", err)
			}
			phase, err := spec.phaseByName(tc.phase)
			if err != nil {
				t.Fatalf("phaseByName: %v", err)
			}
			discovered := &DiscoverResult{Phase: tc.phase, Nodes: []NodeClassification{
				{NodeRef: strayNode("n1"), Group: "dom1", Launchability: NonLaunchable, Reason: "state DOWN", ReasonCode: pipeline.ReasonCodeSlurmUnhealthy},
			}}
			if _, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), phase, discovered, &SelectResult{Phase: tc.phase}); err != nil {
				t.Fatalf("executeTestRounds: %v", err)
			}
			excluded := slices.ContainsFunc(cluster.recorded, func(record PlannedAction) bool {
				return record.TransitionType == pipeline.NodeTransitionExcluded
			})
			if excluded != tc.excluded {
				t.Errorf("excluded at %s = %v, want %v; recorded = %+v", tc.phase, excluded, tc.excluded, cluster.recorded)
			}
		})
	}
}

// the stray-pass deferral must fold the same group the judge folds: a peer
// still owing the prerequisite phase from outside the role a census scans
// (relocated there by an earlier move) must still defer the group's pass
func TestStrayPassDeferredCountsPeersOutsideTheRoleCensus(t *testing.T) {
	root := map[string]any{
		"name":     pipeline.E2ETouchlessPipelineTag,
		"bindings": testBindings([]string{"screening", "multirack"}, []string{"healthy"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening", "suites": []any{"snst"},
				"launch":    map[string]any{"unit": "domain"},
				"min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
			},
			map[string]any{
				"name": "MNST", "role": "multirack", "suites": []any{"mnst"},
				"launch":    map[string]any{"unit": "domain"},
				"min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	cluster := newFakeCluster().withRole("screening", "n1")
	for _, host := range []string{"n1", "n2"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		// n2 already failed SNST under cap: its own owed phase, per the walk,
		// is still SNST — but a role census scanning only "screening" (SNST's
		// own role) never finds it, since it currently sits in "multirack"
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	census := &occupantCensus{
		// n2 is located, just not under "screening": a vanished peer (no
		// role, not discovered) is the one the union must skip, not a
		// relocated one
		roleByHostname: map[string]string{"n1": "screening", "n2": "multirack"},
		ids:            map[string]string{"n1": "d-n1", "n2": "d-n2"},
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		// recent, not overdue: the deferral is about the retry being due,
		// not about n2's repair clock
		cluster.seedParticipant("n1", "dom1", workflow.Now(ctx).Add(-time.Minute))
		cluster.seedParticipant("n2", "dom1", workflow.Now(ctx).Add(-time.Minute))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		deferred, deferErr := module.strayPassDeferred(ctx, tick, mnst, "n1", census)
		if deferErr != nil {
			return deferErr
		}
		if !deferred {
			t.Errorf("deferred = %v, want n1's move deferred: n2 (relocated out of the role census, only visible through run history) still owes SNST", deferred)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// the member union files each peer by its place: n2, known from its runs and
// discovered, shares n1's domain, so it must defer n1's move
func TestStrayPassDeferredFilesPeersByTheirPlace(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1")
	cluster.nodeIDs["n1"] = "d-n1"
	cluster.groups["n1"] = "dom1"
	cluster.nodeIDs["n2"] = "d-n2"
	cluster.groups["n2"] = "dom1"
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	census := &occupantCensus{
		roleByHostname: map[string]string{"n1": "screening"},
		// n2 is discovered this tick: a vanished peer (no role, not
		// discovered) is the one the union must skip, not a discovered one
		discoveredSet: map[string]bool{"n2": true},
		ids:           map[string]string{"n1": "d-n1"},
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		cluster.seedParticipant("n1", "dom1", workflow.Now(ctx).Add(-time.Minute))
		cluster.seedParticipant("n2", "dom1", workflow.Now(ctx).Add(-time.Minute))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		deferred, deferErr := module.strayPassDeferred(ctx, tick, mnst, "n1", census)
		if deferErr != nil {
			return deferErr
		}
		if !deferred {
			t.Errorf("deferred = %v, want n1's move deferred: n2 sits in dom1 with it", deferred)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// groupOwesAt asks whether any member the phase's record holds still owes it
func groupOwesAt(ctx workflow.Context, module *Module, tick *TickContext, phase phaseSpec) (bool, error) {
	members, err := module.members(ctx, tick, phase, engineDiscoveryFor(phase.Name))
	if err != nil {
		return false, err
	}
	return planGroupOwesPhase(tick.spec, members, slices.Sorted(maps.Keys(members.facts)), phase.Name)
}

// overdueGroupDict: MNST routes failures to breakfix (1h wait) and passes
// via move to WLST — the shape strayPassDeferred's deferral checks against
func overdueGroupDict() map[string]any {
	return map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"bindings":    testBindings([]string{"multinode", "workload"}, []string{"breakfix", "healthy"}),
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}},
		"suites": map[string]any{
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "MNST", "role": "multinode",
				"suites": []any{"mnst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "move"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "WLST", "role": "workload",
				"suites": []any{"wlst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 1,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
}

// owner rule: overdue is ignored, the group moves on. dom1={a,b,c} ran
// MNST: a and b passed, c failed under cap, is located in the breakfix role,
// and its repair is now overdue. c's own MNST evidence still reads RELAUNCH
// (a due retry), but the walk's answer must not keep deferring a and b's
// move on c's account
func TestGroupOwesPrerequisiteIgnoresOverdueParticipant(t *testing.T) {
	cluster := newFakeCluster().withRole("breakfix", "c")
	for _, host := range []string{"a", "b", "c"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/mnst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-c", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(overdueGroupDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		now := workflow.Now(ctx)
		cluster.seedParticipant("a", "dom1", now.Add(-time.Minute))
		cluster.seedParticipant("b", "dom1", now.Add(-time.Minute))
		// c's repair has outlived the 1h wait: overdue
		cluster.seedParticipant("c", "dom1", now.Add(-2*time.Hour))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		owes, owesErr := groupOwesAt(ctx, module, tick, mnst)
		if owesErr != nil {
			return owesErr
		}
		if owes {
			t.Errorf("owes = %v, want false: c is overdue in breakfix and ignored, a and b already passed", owes)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// a peer located in the repair role but never run (a mid-move peer that
// never tested there) has no participation row; it is legal data, not a
// producer bug, and as at the gate it is that role owner's occupant, so it
// owes the group nothing
func TestGroupOwesPrerequisiteHeldPeerWithNoParticipationOwesNothing(t *testing.T) {
	cluster := newFakeCluster().withRole("breakfix", "c")
	for _, host := range []string{"a", "b", "c"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/mnst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-c", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(overdueGroupDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		now := workflow.Now(ctx)
		cluster.seedParticipant("a", "dom1", now.Add(-time.Minute))
		cluster.seedParticipant("b", "dom1", now.Add(-time.Minute))
		// c is located in breakfix but never seeded: no participation row
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		owes, owesErr := groupOwesAt(ctx, module, tick, mnst)
		if owesErr != nil {
			return owesErr
		}
		if owes {
			t.Errorf("owes = %v, want false: c has no participation row in a repair role, so the gate never counts it", owes)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// a peer with no run row, located in another testing role, is judged on the
// facts the gate reads: its exhaustion away from the owed role parks for an
// operator, so the campaign stays open
func TestGroupOwesPrerequisiteLocatedNonParticipantReadsTheGatesFacts(t *testing.T) {
	cluster := newFakeCluster().withRole("workload", "c")
	for _, host := range []string{"a", "b", "c"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/mnst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-c", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(overdueGroupDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		owes, owesErr := groupOwesAt(ctx, module, tick, mnst)
		if owesErr != nil {
			return owesErr
		}
		if !owes {
			t.Errorf("owes = %v, want true: c exhausted MNST away from its role and parks for an operator", owes)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// a peer no role holds has vanished, as the gate reads it: its old last run
// is never judged against the repair window, and it no longer defers a and
// b's move
func TestGroupOwesPrerequisiteUnlocatedParticipantHasVanished(t *testing.T) {
	cluster := newFakeCluster()
	for _, host := range []string{"a", "b", "c"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/mnst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-c", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(overdueGroupDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		now := workflow.Now(ctx)
		cluster.seedParticipant("a", "dom1", now.Add(-time.Minute))
		cluster.seedParticipant("b", "dom1", now.Add(-time.Minute))
		// c's last run is as old as the overdue case, but it is not located
		// anywhere: no census entry names a role for it
		cluster.seedParticipant("c", "dom1", now.Add(-2*time.Hour))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		owes, owesErr := groupOwesAt(ctx, module, tick, mnst)
		if owesErr != nil {
			return owesErr
		}
		if owes {
			t.Errorf("owes = %v, want false: c has no located role, so it has vanished", owes)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// a phase judges every repair window at one instant: the clock is read once
// per phase, through the bound clock
func TestRepairNowReadsOncePerPhase(t *testing.T) {
	cluster := newFakeCluster()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(overdueGroupDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	tick, err := module.beginTick(nil, spec, liveScope(t), false)
	if err != nil {
		t.Fatalf("beginTick: %v", err)
	}
	first := time.Date(2031, 3, 4, 5, 6, 7, 0, time.UTC)
	cluster.clock.instant = first
	cluster.clock.calls = 0
	if got := tick.repairNow(nil, "MNST"); !got.Equal(first) {
		t.Errorf("first MNST read = %v, want the bound clock's instant %v", got, first)
	}
	second := first.Add(time.Minute)
	cluster.clock.instant = second
	if got := tick.repairNow(nil, "MNST"); !got.Equal(first) {
		t.Errorf("second MNST read = %v, want the phase's first instant %v", got, first)
	}
	if got := tick.repairNow(nil, "WLST"); !got.Equal(second) {
		t.Errorf("WLST read = %v, want its own read of %v", got, second)
	}
	if cluster.clock.calls != 2 {
		t.Errorf("clock reads = %d, want one per phase (2)", cluster.clock.calls)
	}
}

// every node the eligible list names and no role holds is pulled into the
// role of the phase it owes in one batch with the strays: one move request
// per destination, however many nodes owe it
func TestReconcilePlacementPullsUnplacedNodesInOneMovePerDestination(t *testing.T) {
	cluster := newFakeCluster().withRole("mnst_role", "s").withUnplaced("a", "b", "c", "d", "e")
	for _, hostname := range []string{"a", "b", "c", "d", "e", "s"} {
		cluster.nodeIDs[hostname], cluster.groups[hostname] = "d-"+hostname, "dom1"
	}
	for _, hostname := range []string{"d", "e"} {
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	}
	module, tick, snst, mnst := twoRoleFixture(t, cluster)

	snstResult, _, err := module.reconcilePlacement(nil, tick, snst, engineDiscoveryFor("SNST"))
	if err != nil {
		t.Fatalf("reconcilePlacement SNST: %v", err)
	}
	if moved := slices.Sorted(slices.Values(snstResult.Moved)); fmt.Sprint(moved) != "[a b c s]" {
		t.Errorf("SNST moved = %v, want the three fresh nodes and the stray", moved)
	}
	if _, _, err := module.reconcilePlacement(nil, tick, mnst, engineDiscoveryFor("MNST")); err != nil {
		t.Fatalf("reconcilePlacement MNST: %v", err)
	}
	if len(cluster.moved) != 2 {
		t.Fatalf("moved calls = %+v, want one per destination", cluster.moved)
	}
	byRole := map[string][]string{}
	for _, call := range cluster.moved {
		byRole[call.Role] = call.Hostnames
	}
	if got := slices.Sorted(slices.Values(byRole["snst_role"])); fmt.Sprint(got) != "[a b c s]" {
		t.Errorf("snst_role move = %v, want a, b, c and the stray in one call", got)
	}
	if got := slices.Sorted(slices.Values(byRole["mnst_role"])); fmt.Sprint(got) != "[d e]" {
		t.Errorf("mnst_role move = %v, want the two SNST passes in one call", got)
	}
	moves := 0
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionMovedToNextPhaseReservation {
			moves += len(record.Nodes)
		}
	}
	if moves != 6 {
		t.Errorf("MOVED records for %d nodes, want all six", moves)
	}
}

// the moved-in node is judged by the next tick's discovery: this tick's
// readiness gate, read before the move, holds the group for it
func TestSelectReadyHoldsTheGroupForAnUnplacedNodeUntilItIsMovedIn(t *testing.T) {
	cluster := newFakeCluster().withUnplaced("a")
	cluster.nodeIDs["a"], cluster.groups["a"] = "d-a", "dom1"
	module, tick, snst, _ := twoRoleFixture(t, cluster)

	selected, _, err := module.selectReady(nil, tick, snst, engineDiscoveryFor("SNST"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Ready) != 0 || len(selected.Withheld) != 1 || len(selected.Candidates) != 0 {
		t.Fatalf("select = %+v, want the group withheld with nothing launchable", selected)
	}
	if reason := selected.Withheld[0].HoldReasons["a"]; !strings.Contains(reason, "sits outside every pipeline role") {
		t.Errorf("hold reason = %q, want it saying the node sits outside every pipeline role", reason)
	}
	if len(cluster.launched()) != 0 {
		t.Errorf("launched = %v, want nothing launched before the node is in its role", cluster.launched())
	}
}

// an undrained node in no reservation whose remediation entry is newer than
// its last exit is still in repair: it is never pulled in, and a finished
// repair frees it, however long ago the trip began
func TestReconcilePlacementLeavesAnUnplacedNodeInBreakfixAlone(t *testing.T) {
	run := func(t *testing.T, enteredAgo time.Duration, exited bool) *fakeCluster {
		t.Helper()
		cluster := newFakeCluster().withUnplaced("a")
		cluster.nodeIDs["a"], cluster.groups["a"] = "d-a", "dom1"
		module := New(cluster.deps())
		spec, err := module.resolveSpec(twoRoleDict())
		if err != nil {
			t.Fatalf("resolveSpec: %v", err)
		}
		snst, err := spec.phaseByName("SNST")
		if err != nil {
			t.Fatalf("phaseByName: %v", err)
		}
		testSuite := &testsuite.WorkflowTestSuite{}
		env := testSuite.NewTestWorkflowEnvironment()
		testWf := func(ctx workflow.Context) error {
			entered := workflow.Now(ctx).Add(-enteredAgo)
			events := remediationEvents{EnteredAt: entered}
			if exited {
				events.ExitedAt = workflow.Now(ctx).Add(-time.Minute)
			}
			cluster.remediationByHostname = map[string]remediationEvents{"a": events}
			tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
			if tickErr != nil {
				return tickErr
			}
			_, _, reconcileErr := module.reconcilePlacement(ctx, tick, snst, engineDiscoveryFor("SNST"))
			return reconcileErr
		}
		env.RegisterWorkflow(testWf)
		env.ExecuteWorkflow(testWf)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow: %v", err)
		}
		return cluster
	}
	t.Run("entered newer than exited", func(t *testing.T) {
		if cluster := run(t, 10*time.Minute, false); len(cluster.moved) != 0 {
			t.Errorf("moved = %+v, want the node in repair left alone", cluster.moved)
		}
	})
	t.Run("exited after entering", func(t *testing.T) {
		if cluster := run(t, 10*time.Minute, true); len(cluster.moved) != 1 {
			t.Errorf("moved = %+v, want the repaired node pulled in", cluster.moved)
		}
	})
}

// a listed node no role holds gets the same live overlay as any member, so one
// another screen test's lock holds is not the pipeline's to move
func TestReconcilePlacementLeavesALockedUnplacedNode(t *testing.T) {
	cluster := newFakeCluster().withUnplaced("a", "b")
	for _, hostname := range []string{"a", "b"} {
		cluster.nodeIDs[hostname], cluster.groups[hostname] = "d-"+hostname, "dom1"
	}
	cluster.lockedByHost["a"] = lockHolder{WorkflowID: "other-run"}
	module, tick, snst, _ := twoRoleFixture(t, cluster)

	if _, _, err := module.reconcilePlacement(nil, tick, snst, engineDiscoveryFor("SNST")); err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(cluster.moved) != 1 || fmt.Sprint(cluster.moved[0].Hostnames) != "[b]" {
		t.Errorf("moved = %+v, want only the unlocked node", cluster.moved)
	}
}

// the manager's verdict applies to an unplaced node as to any member: one it
// reports down is not pulled in, and with no verdict (check_bcm off) it is
func TestReconcilePlacementLeavesAnUnplacedNodeTheManagerDisowns(t *testing.T) {
	run := func(t *testing.T, down map[string]string) *fakeCluster {
		t.Helper()
		cluster := newFakeCluster().withUnplaced("a")
		cluster.nodeIDs["a"], cluster.groups["a"] = "d-a", "dom1"
		cluster.bcmDown = down
		module, tick, snst, _ := twoRoleFixture(t, cluster)
		if _, _, err := module.reconcilePlacement(nil, tick, snst, engineDiscoveryFor("SNST")); err != nil {
			t.Fatalf("reconcilePlacement: %v", err)
		}
		return cluster
	}
	if cluster := run(t, map[string]string{"a": "manager reports the node down"}); len(cluster.moved) != 0 {
		t.Errorf("moved = %+v, want the disowned node left alone", cluster.moved)
	}
	if cluster := run(t, nil); len(cluster.moved) != 1 {
		t.Errorf("moved = %+v, want the node pulled in without a manager verdict", cluster.moved)
	}
}

// reconcileMarked runs one reconcile pass at the named phase over a cluster
// whose nodes carry the pipeline's move stem, with the given nodes' run rows
// seeded a few minutes back
func reconcileMarked(t *testing.T, cluster *fakeCluster, dict map[string]any, phaseName pipeline.PhaseType, seeded ...string) []NotificationCondition {
	t.Helper()
	return reconcileMarkedWith(t, cluster, dict, phaseName, nil, seeded...)
}

// reconcileMarkedWith is reconcileMarked over a phase whose role holds the
// given discovered nodes
func reconcileMarkedWith(t *testing.T, cluster *fakeCluster, dict map[string]any, phaseName pipeline.PhaseType, discovered []string, seeded ...string) []NotificationCondition {
	t.Helper()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName(phaseName)
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	var conditions []NotificationCondition
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		for _, hostname := range seeded {
			cluster.seedParticipant(hostname, "dom1", workflow.Now(ctx).Add(-10*time.Minute))
		}
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		var reconcileErr error
		_, conditions, reconcileErr = module.reconcilePlacement(ctx, tick, phase, engineDiscoveryFor(phaseName, discovered...))
		return reconcileErr
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	return conditions
}

func recordedTransition(cluster *fakeCluster, transition pipeline.NodeTransitionType) bool {
	return slices.ContainsFunc(cluster.recorded, func(record PlannedAction) bool { return record.TransitionType == transition })
}

// a pull-in interrupted after its protect step leaves a node under the move
// stem: the own-drain lift frees it, and the stray pass then pulls it in
// through the normal ladder, so only the stray pass's own records land
func TestReconcilePlacementLiftsAnInterruptedPullInForTheStrayPass(t *testing.T) {
	cluster := newFakeCluster().withUnplaced("a")
	cluster.nodeIDs["a"], cluster.groups["a"] = "d-a", "dom1"
	cluster.launchabilityByHost["a"] = Resolving
	cluster.engineQuiesced = []string{"a"}
	cluster.engineQuiescedTo = map[string]string{"a": "snst_role"}
	reconcileMarked(t, cluster, twoRoleDict(), "SNST")
	if !slices.Contains(cluster.calls, "resume:a") || len(cluster.moved) != 0 || len(cluster.recorded) != 0 {
		t.Fatalf("calls = %v moved = %+v recorded = %+v, want the drain lifted and nothing else", cluster.calls, cluster.moved, cluster.recorded)
	}

	cluster.engineQuiesced = nil
	cluster.launchabilityByHost["a"] = Launchable
	cluster.recorded = nil
	reconcileMarked(t, cluster, twoRoleDict(), "SNST")
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "snst_role" {
		t.Fatalf("moved = %+v, want the stray pass to pull it in", cluster.moved)
	}
	if len(cluster.recorded) != 1 || cluster.recorded[0].TransitionType != pipeline.NodeTransitionMovedToNextPhaseReservation {
		t.Errorf("recorded = %+v, want only the stray pass's own record", cluster.recorded)
	}
}

// phases sharing a role share a stem's destination, so ownership is the walk's:
// a node unplaced and bound for the shared role is lifted once, by the phase it
// owes
func TestReconcilePlacementLiftsASharedRoleStemAtTheOwedPhase(t *testing.T) {
	cluster := newFakeCluster().withUnplaced("a")
	cluster.nodeIDs["a"], cluster.groups["a"] = "d-a", "dom1"
	cluster.engineQuiesced = []string{"a"}
	cluster.engineQuiescedTo = map[string]string{"a": "screening"}
	cluster.withTestStatus("st/snst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	resumes := func() int {
		count := 0
		for _, call := range cluster.calls {
			if call == "resume:a" {
				count++
			}
		}
		return count
	}
	for _, phase := range []pipeline.PhaseType{"SNST", "MNST", "WLST"} {
		reconcileMarked(t, cluster, engineThreePhaseDict(), phase)
		if want := map[pipeline.PhaseType]int{"SNST": 0, "MNST": 1, "WLST": 1}[phase]; resumes() != want {
			t.Errorf("after %s: calls = %v, want %d lift(s), by MNST alone", phase, cluster.calls, want)
		}
	}
}

// a node whose delivery was interrupted and whose walk then moved on has
// nothing to replay, and lifting it would leave a node stripped for a failure
// destination schedulable: it stays drained, with no notice
func TestReconcilePlacementLeavesAMovedOnDeliveryDrained(t *testing.T) {
	cluster := newFakeCluster().withUnplaced("a")
	cluster.nodeIDs["a"], cluster.groups["a"] = "d-a", "dom1"
	cluster.engineQuiesced = []string{"a"}
	cluster.engineQuiescedTo = map[string]string{"a": "breakfix"}
	cluster.withTestStatus("st/snst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	for _, phase := range []pipeline.PhaseType{"SNST", "MNST"} {
		if conditions := reconcileMarked(t, cluster, twoRoleDict(), phase); len(conditions) != 0 {
			t.Errorf("%s conditions = %+v, want no notice", phase, conditions)
		}
	}
	if slices.Contains(cluster.calls, "resume:a") || len(cluster.moved) != 0 {
		t.Errorf("calls = %v moved = %+v, want the node left drained", cluster.calls, cluster.moved)
	}
}

// a marker naming no role is lifted like any other the engine left behind:
// once, by the phase its walk sits at, with no condition raised
func TestReconcilePlacementLiftsAnUnknownMarkerOnce(t *testing.T) {
	cluster := newFakeCluster().withUnplaced("a")
	cluster.nodeIDs["a"], cluster.groups["a"] = "d-a", "dom1"
	cluster.engineQuiesced = []string{"a"}
	lifts := 0
	for _, phase := range []pipeline.PhaseType{"SNST", "MNST", "WLST"} {
		before := len(cluster.calls)
		conditions := reconcileMarked(t, cluster, engineThreePhaseDict(), phase)
		if len(conditions) != 0 {
			t.Errorf("%s conditions = %+v, want no notice", phase, conditions)
		}
		for _, call := range cluster.calls[before:] {
			if call == "resume:a" {
				lifts++
			}
		}
	}
	if lifts != 1 {
		t.Errorf("lifts across the phases = %d, want 1", lifts)
	}
}

// a failure destination's occupant marked for a testing role is an interrupted
// move out: its drain lifts
func TestReconcilePlacementLiftsAFailureDestinationOccupantMarkedForATestingRole(t *testing.T) {
	cluster := newFakeCluster().withRole("breakfix", "n9")
	cluster.nodeIDs["n9"], cluster.groups["n9"] = "d-n9", "dom1"
	cluster.engineQuiesced = []string{"n9"}
	cluster.engineQuiescedTo = map[string]string{"n9": "snst_role"}
	conditions := reconcileMarked(t, cluster, twoRoleDict(), "SNST")
	if len(conditions) != 0 || !slices.Contains(cluster.calls, "resume:n9") {
		t.Errorf("conditions = %+v calls = %v, want the drain lifted and no notice", conditions, cluster.calls)
	}
}

// an in-role node marked toward a routed destination is delivered by the
// phase's own settlement alone: one move in the whole tick, not a replay and a
// second routing
func TestTickDeliversAnInRoleMarkedNodeExactlyOnce(t *testing.T) {
	cluster := newFakeCluster().withRole("snst_role", "n1")
	cluster.nodeIDs["n1"], cluster.groups["n1"] = "d-n1", "dom1"
	cluster.engineQuiesced = []string{"n1"}
	cluster.engineQuiescedTo = map[string]string{"n1": "breakfix"}
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	runPrintTick(t, cluster, twoRoleDict(), false)
	toBreakfix := 0
	for _, move := range cluster.moved {
		if move.Role == "breakfix" {
			toBreakfix++
		}
	}
	if toBreakfix != 1 || slices.Contains(cluster.calls, "resume:n1") {
		t.Errorf("moved = %+v calls = %v, want exactly one move to breakfix and no lift", cluster.moved, cluster.calls)
	}
}

// an in-role terminal pass marked toward the graduation target waits out its
// own drain: execute defers graduation while the node is held, so the marker
// lifts first and the node graduates the next tick
func TestTickGraduatesAnInRoleMarkedPassOnceItsDrainLifts(t *testing.T) {
	cluster := newFakeCluster().withRole("mnst_role", "n1")
	cluster.nodeIDs["n1"], cluster.groups["n1"] = "d-n1", "dom1"
	cluster.launchabilityByHost["n1"] = Resolving
	cluster.engineQuiesced = []string{"n1"}
	cluster.engineQuiescedTo = map[string]string{"n1": "healthy"}
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	runPrintTick(t, cluster, twoRoleDict(), false)
	if !slices.Contains(cluster.calls, "resume:n1") {
		t.Fatalf("calls = %v, want the drain lifted in the first tick", cluster.calls)
	}
	cluster.engineQuiesced = nil
	cluster.launchabilityByHost["n1"] = Launchable
	runPrintTick(t, cluster, twoRoleDict(), false)
	graduated := false
	for _, move := range cluster.moved {
		graduated = graduated || move.Role == "healthy"
	}
	if !graduated {
		t.Errorf("moved = %+v, want the node graduated once the drain lifted", cluster.moved)
	}
}

// an in-role node marked toward a failure destination whose evidence no longer
// routes it there is lifted, not left drained
func TestReconcilePlacementLiftsAnInRoleNodeWhoseEvidenceNoLongerRoutesIt(t *testing.T) {
	cluster := newFakeCluster().withRole("snst_role", "n1")
	cluster.nodeIDs["n1"], cluster.groups["n1"] = "d-n1", "dom1"
	cluster.engineQuiesced = []string{"n1"}
	cluster.engineQuiescedTo = map[string]string{"n1": "breakfix"}
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	reconcileMarkedWith(t, cluster, twoRoleDict(), "SNST", []string{"n1"})
	if !slices.Contains(cluster.calls, "resume:n1") || len(cluster.moved) != 0 {
		t.Errorf("calls = %v moved = %+v, want the drain lifted and nothing delivered", cluster.calls, cluster.moved)
	}
}

// routedAway is the world of a node breakfix returned to no reservation under a
// filter admitting every node: the pipeline's own record last sent it to
// breakfix, and only that record can nominate it for the placement read
func routedAway() *fakeCluster {
	cluster := newFakeCluster().withUnplaced("a")
	cluster.eligible = eligibleNodes{kind: eligibleAll}
	cluster.nodeIDs["a"], cluster.groups["a"] = "d-a", "dom1"
	cluster.withTestStatus("st/snst", "d-a", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	return cluster
}

// inRoutedAwayTick runs fn at the named phase of one tick, the node's last run
// and remediation dated relative to the tick's clock
func inRoutedAwayTick(t *testing.T, cluster *fakeCluster, dict map[string]any, phaseName pipeline.PhaseType, events func(now time.Time) remediationEvents, fn func(ctx workflow.Context, module *Module, tick *TickContext, snst phaseSpec) error) {
	t.Helper()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName(phaseName)
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		now := workflow.Now(ctx)
		cluster.participation = nil
		cluster.seedParticipant("a", "dom1", now.Add(-30*time.Minute))
		cluster.remediationByHostname = map[string]remediationEvents{"a": events(now)}
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		return fn(ctx, module, tick, snst)
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

func reconcileRoutedAway(t *testing.T, cluster *fakeCluster, dict map[string]any, phaseName pipeline.PhaseType, events func(now time.Time) remediationEvents) {
	t.Helper()
	inRoutedAwayTick(t, cluster, dict, phaseName, events, func(ctx workflow.Context, module *Module, tick *TickContext, snst phaseSpec) error {
		_, _, err := module.reconcilePlacement(ctx, tick, snst, engineDiscoveryFor(phaseName))
		return err
	})
}

func repairedOnce(now time.Time) remediationEvents {
	return remediationEvents{EnteredAt: now.Add(-20 * time.Minute), ExitedAt: now.Add(-5 * time.Minute)}
}

func stillInRepair(now time.Time) remediationEvents {
	return remediationEvents{EnteredAt: now.Add(-20 * time.Minute)}
}

// a routed participant breakfix returned to no reservation is found by the
// routing record and moved to its owed role: the credited return owes MNST
func TestReconcilePlacementPullsBackAReturnedRoutedNode(t *testing.T) {
	cluster := routedAway()
	reconcileRoutedAway(t, cluster, twoRoleDict(), "MNST", repairedOnce)
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "mnst_role" || fmt.Sprint(cluster.moved[0].Hostnames) != "[a]" {
		t.Fatalf("moved = %+v, want the returned node moved back into its owed role", cluster.moved)
	}
}

// the same node while breakfix still works on it reads as under repair
func TestMembersHoldARoutedNodeStillInRepair(t *testing.T) {
	cluster := routedAway()
	inRoutedAwayTick(t, cluster, twoRoleDict(), "SNST", stillInRepair, func(ctx workflow.Context, module *Module, tick *TickContext, snst phaseSpec) error {
		members, err := module.members(ctx, tick, snst, engineDiscoveryFor("SNST"))
		if err != nil {
			return err
		}
		facts := members.facts["a"]
		if facts.vanished() || !facts.Unplaced {
			t.Errorf("facts = %+v, want the node found unplaced, never vanished", facts)
		}
		verdict, err := classifyMember(tick.spec, snst, facts, members.now)
		if err != nil {
			return err
		}
		if !verdict.Repairing {
			t.Errorf("verdict = %+v, want the node held as under repair", verdict)
		}
		if _, _, err = module.reconcilePlacement(ctx, tick, snst, engineDiscoveryFor("SNST")); err != nil {
			return err
		}
		if len(cluster.moved) != 0 {
			t.Errorf("moved = %+v, want the node in repair left alone", cluster.moved)
		}
		return nil
	})
}

// a returned node still drained is held, never moved in
func TestReconcilePlacementLeavesADrainedReturnedRoutedNode(t *testing.T) {
	cluster := routedAway()
	cluster.launchabilityByHost["a"] = Resolving
	reconcileRoutedAway(t, cluster, twoRoleDict(), "MNST", repairedOnce)
	if len(cluster.moved) != 0 {
		t.Errorf("moved = %+v, want the drained node held", cluster.moved)
	}
}

// a participant an operator pulled out of every role has no routing record, so
// nothing nominates it and it stays vanished and silent
func TestMembersKeepAnUnroutedParticipantOutOfEveryRoleVanished(t *testing.T) {
	cluster := routedAway()
	cluster.handoffs = nil
	inRoutedAwayTick(t, cluster, twoRoleDict(), "SNST", repairedOnce, func(ctx workflow.Context, module *Module, tick *TickContext, snst phaseSpec) error {
		members, err := module.members(ctx, tick, snst, engineDiscoveryFor("SNST"))
		if err != nil {
			return err
		}
		if facts := members.facts["a"]; !facts.vanished() {
			t.Errorf("facts = %+v, want the unrouted node vanished", facts)
		}
		_, conditions, err := module.reconcilePlacement(ctx, tick, snst, engineDiscoveryFor("SNST"))
		if len(cluster.moved) != 0 || len(conditions) != 0 {
			t.Errorf("moved = %+v conditions = %+v, want silence", cluster.moved, conditions)
		}
		return err
	})
}

// a returned node still drained is held with a wait row, and the row it
// writes does not end the nomination: the next tick finds it again and moves
// it back once it is free
func TestReconcilePlacementKeepsFindingAHeldReturnedRoutedNodeUntilItIsFree(t *testing.T) {
	cluster := routedAway()
	cluster.launchabilityByHost["a"] = Resolving
	reconcileRoutedAway(t, cluster, twoRoleDict(), "MNST", repairedOnce)
	if len(cluster.moved) != 0 || !recordedTransition(cluster, pipeline.NodeTransitionPhaseSkipped) {
		t.Fatalf("moved = %+v recorded = %+v, want the node held with a wait row", cluster.moved, cluster.recorded)
	}
	cluster.launchabilityByHost["a"] = Launchable
	reconcileRoutedAway(t, cluster, twoRoleDict(), "MNST", repairedOnce)
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "mnst_role" {
		t.Errorf("moved = %+v, want the freed node moved back after the hold row", cluster.moved)
	}
}
