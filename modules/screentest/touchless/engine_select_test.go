// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the readiness gate's composition: threshold overrides,
// absent-participant accounting, and repair wait windows
package touchless

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

func engineTwoPhaseDict() map[string]any {
	return map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}},
		"bindings":    testBindings([]string{"screening"}, []string{"breakfix", "healthy"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suites": []any{"snst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "history"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "MNST", "role": "screening",
				"suites": []any{"mnst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
}

// a threshold override lowers one group's bar to its approved count; a
// group still below that count is simply not admitted — the override stays
// active: the tick never invalidates

func TestSelectReadyAppliesThresholdOverrides(t *testing.T) {
	cluster := newFakeCluster()
	cluster.thresholdOverridesByPhase = map[pipeline.PhaseType]map[string]thresholdOverride{
		"SNST": {"dom1": {ID: 7, MinNodes: 1}},
	}
	module, spec, phase := engineFixture(t, cluster)
	selected, _, err := module.selectReady(nil, retick(t, module, spec), phase, engineDiscovery("n1"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Ready) != 1 || selected.Ready[0].EffectiveQuorum != 1 {
		t.Fatalf("ready = %+v, want dom1 admitted at the approved count 1", selected.Ready)
	}

	// below the approved count the threshold override does not apply: phase
	// minimum governs and the group waits, the override untouched
	cluster.thresholdOverridesByPhase["SNST"]["dom1"] = thresholdOverride{ID: 7, MinNodes: 3}
	selected, _, err = module.selectReady(nil, retick(t, module, spec), phase, engineDiscovery("n1"))
	if err != nil {
		t.Fatalf("selectReady below approved count: %v", err)
	}
	if len(selected.Ready) != 0 {
		t.Errorf("ready = %+v, want the group withheld below its approved count", selected.Ready)
	}
	if len(cluster.consumed) != 0 {
		t.Errorf("consumed = %v, want the unapplied threshold override left active", cluster.consumed)
	}
}

// a vanished participant — a prerequisite story in no known role — no longer
// gates a quorum-meeting group, and the engine writes nothing for it: the
// operator UI derives its MISSING lane from the node's untouched projection
// (pinned in the pipeline store's stale-projection-to-missing coverage), so
// any record or raise here would erase that visibility

func TestSelectReadyProceedsWithoutVanishedParticipants(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.seedParticipant("gone", "dom1", time.Time{})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	// selectReady reads workflow.Now unconditionally, so this needs a real
	// workflow context
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		selected, conditions, selectErr := module.selectReady(ctx, tick, mnst, engineDiscoveryFor("MNST", "n1", "n2"))
		if selectErr != nil {
			return selectErr
		}
		if len(selected.Ready) != 1 || len(selected.Withheld) != 0 {
			return fmt.Errorf("selected = %+v, want the group admitted without its vanished participant", selected)
		}
		if len(selected.HoldRecords) != 0 {
			return fmt.Errorf("hold records = %+v, want none: a record would advance the vanished node's projection", selected.HoldRecords)
		}
		for _, condition := range conditions {
			if condition.Kind == conditionGroupNeedsReview && !condition.Clearing() {
				return fmt.Errorf("condition = %+v, want no review raised for a vanished participant", condition)
			}
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// a vanished member carries no place to label it by, so it is judged
// ignored before any label is asked of it, even once its walk is past the
// judged phase; the group is judged on the rest
func TestSelectReadyJudgesGroupWithoutUnlabeledVanishedMember(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-gone", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.seedParticipant("gone", "", time.Time{})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		selected, _, selectErr := module.selectReady(ctx, tick, snst, engineDiscoveryFor("SNST", "n1", "n2"))
		if selectErr != nil {
			return selectErr
		}
		if len(selected.Ready) != 1 || !slices.Equal(selected.Ready[0].Members, []string{"n1", "n2"}) {
			return fmt.Errorf("ready = %+v, want dom1 judged on n1 and n2 alone", selected.Ready)
		}
		for _, record := range selected.HoldRecords {
			if slices.ContainsFunc(record.Nodes, func(node NodeRef) bool { return node.Hostname == "gone" }) {
				return fmt.Errorf("hold record %+v, want none for the vanished member", record)
			}
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// a participant settled past this phase (graduated, or advanced through a
// later phase) can never rejoin its unit here: waiting for it would never
// compose, so its group parks under group_needs_review naming it instead
func TestSelectReadyParksGroupOnParticipantSettledPast(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-gone", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-gone", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withRole("healthy", "gone")
	cluster.seedParticipant("gone", "dom1", time.Time{})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	// selectReady reads workflow.Now unconditionally, so this needs a real
	// workflow context
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		selected, conditions, selectErr := module.selectReady(ctx, tick, mnst, engineDiscoveryFor("MNST", "n1"))
		if selectErr != nil {
			return selectErr
		}
		if len(selected.Withheld) != 1 || len(selected.Ready) != 0 {
			return fmt.Errorf("selected = %+v, want dom1 withheld: n1 alone can never reach quorum 2", selected)
		}
		for _, condition := range conditions {
			if condition.Kind == conditionGroupNeedsReview && !condition.Clearing() &&
				slices.Contains(condition.Hostnames, "n1") &&
				strings.Contains(condition.Reason, "already passed beyond this phase") {
				return nil
			}
		}
		return fmt.Errorf("conditions = %+v, want the cannot-compose park: n1 can never reach quorum with gone settled past", conditions)
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// the same shape at the entry phase: the accounting has no prerequisite to
// judge against there, but the walk still answers
// whether a participant settled past the entry phase itself
func TestSelectReadyParksGroupOnParticipantSettledPastAtEntryPhase(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-gone", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-gone", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withRole("healthy", "gone")
	cluster.seedParticipant("gone", "dom1", time.Time{})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	// selectReady reads workflow.Now unconditionally, so this needs a real
	// workflow context
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		selected, conditions, selectErr := module.selectReady(ctx, tick, snst, engineDiscoveryFor("SNST", "n1"))
		if selectErr != nil {
			return selectErr
		}
		if len(selected.Withheld) != 1 || len(selected.Ready) != 0 {
			return fmt.Errorf("selected = %+v, want dom1 withheld: n1 alone can never reach quorum 2", selected)
		}
		for _, condition := range conditions {
			if condition.Kind == conditionGroupNeedsReview && !condition.Clearing() &&
				slices.Contains(condition.Hostnames, "n1") &&
				strings.Contains(condition.Reason, "already passed beyond this phase") {
				return nil
			}
		}
		return fmt.Errorf("conditions = %+v, want the cannot-compose park at the entry phase: n1 can never reach quorum with gone settled past", conditions)
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// a repair within its wait holds silently; past it the group proceeds and
// the overdue condition names who fell behind

func TestSelectReadyWaitWindow(t *testing.T) {
	run := func(t *testing.T, recordedAge time.Duration, wantReady bool, wantOverdue bool) {
		t.Helper()
		cluster := newFakeCluster().
			withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
			withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
			withRole("breakfix", "repairing")
		cluster.groups["repairing"] = "dom1"
		module := New(cluster.deps())
		spec, err := module.resolveSpec(engineTwoPhaseDict())
		if err != nil {
			t.Fatalf("resolveSpec: %v", err)
		}
		mnst, err := spec.phaseByName("MNST")
		if err != nil {
			t.Fatalf("phaseByName: %v", err)
		}
		snst, err := spec.phaseByName("SNST")
		if err != nil {
			t.Fatalf("phaseByName: %v", err)
		}
		testSuite := &testsuite.WorkflowTestSuite{}
		env := testSuite.NewTestWorkflowEnvironment()
		testWf := func(ctx workflow.Context) error {
			cluster.participation = nil
			cluster.seedParticipant("repairing", "dom1", workflow.Now(ctx).Add(-recordedAge))
			tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
			if tickErr != nil {
				return tickErr
			}
			selected, _, selectErr := module.selectReady(ctx, tick, mnst, engineDiscoveryFor("MNST", "n1", "n2"))
			if selectErr != nil {
				return selectErr
			}
			// repairing owes SNST, the entry phase it exhausted: overdue raises
			// there, never under MNST's key, which only rode it before
			_, conditions, selectErr := module.selectReady(ctx, tick, snst, &DiscoverResult{Phase: "SNST"})
			if selectErr != nil {
				return selectErr
			}
			if wantReady && (len(selected.Ready) != 1 || len(selected.Withheld) != 0) {
				return fmt.Errorf("selected = %+v, want the group proceeding without the overdue node", selected)
			}
			if !wantReady {
				if len(selected.Withheld) != 1 {
					return fmt.Errorf("selected = %+v, want the group waiting on its repair", selected)
				}
				if reason := selected.Withheld[0].HoldReasons["repairing"]; !strings.Contains(reason, "repair") {
					return fmt.Errorf("hold = %q, want the repair named", reason)
				}
			}
			overdueRaised := false
			for _, condition := range conditions {
				if condition.Kind != conditionParticipantOverdue || len(condition.Hostnames) == 0 {
					continue
				}
				overdueRaised = true
				// the hostnames field carries bare hostnames and the missed
				// window rides the reason; both derive from spec and
				// membership, so the standing raise cannot flap
				if !reflect.DeepEqual(condition.Hostnames, []string{"repairing"}) {
					return fmt.Errorf("hostnames = %v, want the bare hostname", condition.Hostnames)
				}
				if !strings.Contains(condition.Reason, "repairing from") {
					return fmt.Errorf("reason = %q, want the missed window narrated", condition.Reason)
				}
				nextTick, retickErr := module.beginTick(ctx, spec, liveScope(t), false)
				if retickErr != nil {
					return retickErr
				}
				_, again, againErr := module.selectReady(ctx, nextTick, snst, &DiscoverResult{Phase: "SNST"})
				if againErr != nil {
					return againErr
				}
				for _, later := range again {
					if later.Kind == conditionParticipantOverdue && len(later.Hostnames) > 0 &&
						(later.Reason != condition.Reason || !reflect.DeepEqual(later.Hostnames, condition.Hostnames)) {
						return fmt.Errorf("next tick raised %+v, want the standing raise byte-identical to %+v", later, condition)
					}
				}
			}
			if overdueRaised != wantOverdue {
				return fmt.Errorf("overdue raised = %v, want %v", overdueRaised, wantOverdue)
			}
			return nil
		}
		env.RegisterWorkflow(testWf)
		env.ExecuteWorkflow(testWf)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("within wait holds silently", func(t *testing.T) { run(t, 30*time.Minute, false, false) })
	t.Run("past wait proceeds and raises", func(t *testing.T) { run(t, 2*time.Hour, true, true) })
}

// a standing participant_overdue must clear once its repair re-enters its
// wait window, even when its group has never had a discovered member
func TestSelectReadyParticipantOverdueClearsWithNoDiscoveredMember(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-nb", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withRole("breakfix", "nb")
	cluster.groups["nb"] = "dom1"
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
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
		now := workflow.Now(ctx)
		// tick 1: nb's repair wait expired — participant_overdue raises for
		// dom1 at SNST, the entry phase nb exhausted, never discovered there
		cluster.seedParticipant("nb", "dom1", now.Add(-2*time.Hour))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		_, tick1Conditions, selectErr := module.selectReady(ctx, tick, snst, &DiscoverResult{Phase: "SNST"})
		if selectErr != nil {
			return selectErr
		}
		raised := conditionOf(tick1Conditions, conditionParticipantOverdue, "dom1")
		if raised == nil || raised.Clearing() {
			return fmt.Errorf("precondition: tick 1 = %+v, want participant_overdue raised for dom1", tick1Conditions)
		}
		// tick 2: nb re-enters repair fresh, back inside its wait — the
		// standing raise must clear, still with no member ever discovered
		cluster.participation = nil
		cluster.seedParticipant("nb", "dom1", now.Add(-1*time.Minute))
		cluster.seedStanding(*raised)
		tick2, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		_, tick2Conditions, selectErr := module.selectReady(ctx, tick2, snst, &DiscoverResult{Phase: "SNST"})
		if selectErr != nil {
			return selectErr
		}
		flushed, flushErr := module.flushNotifications(ctx, tick2, []*ConditionSet{{Conditions: tick2Conditions}})
		if flushErr != nil {
			return flushErr
		}
		if !slices.Equal(flushed.Cleared, []string{"participant_overdue/SNST/dom1"}) {
			return fmt.Errorf("tick 2 flushed = %+v, want participant_overdue cleared for dom1", flushed)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// a discovery handle is consumed only by the phase it was stamped for — the
// gate refuses a foreign cohort the same way reconciliation does
func TestSelectReadyRefusesForeignDiscoveryHandle(t *testing.T) {
	module, tick, phase := engineFixture(t, newFakeCluster())
	foreign := engineDiscovery("n1")
	foreign.Phase = "MNST"
	if _, _, err := module.selectReady(nil, tick, phase, foreign); err == nil || !strings.Contains(err.Error(), "MNST") {
		t.Errorf("err = %v, want the mis-stamped handle refused by name", err)
	}
}

// a never-participated occupant of another testing role that the evidence
// walk owes this phase is a member its gate must see: run participation only
// nominates, and a zero-runs node is invisible to it, so its location is the
// membership evidence
func TestSelectReadyHoldsGroupOnWalkOwedOccupant(t *testing.T) {
	root := map[string]any{
		"name":     pipeline.E2ETouchlessPipelineTag,
		"bindings": testBindings([]string{"screening", "multirack"}, nil),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening", "suites": []any{"snst"},
				"launch":    map[string]any{"unit": "domain"},
				"min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "move"},
			},
			map[string]any{
				"name": "WLST", "role": "multirack", "suites": []any{"wlst"},
				"launch":    map[string]any{"unit": "domain"},
				"min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "multirack"},
			},
		},
	}
	cluster := newFakeCluster().withRole("screening", "n1", "n2").withRole("multirack", "n9")
	for _, hostname := range []string{"n1", "n2", "n9"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	selected, _, err := module.selectReady(nil, mustTick(t, module, spec), snst, engineDiscovery("n1", "n2"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 || len(selected.Ready) != 0 {
		t.Fatalf("selected = %+v, want dom1 withheld on its walk-owed occupant", selected)
	}
	reason := selected.Withheld[0].HoldReasons["n9"]
	if !strings.Contains(reason, "owes SNST") || !strings.Contains(reason, "multirack") {
		t.Errorf("hold = %q, want it naming the owed phase and the holding role", reason)
	}
}

// an occupant of another testing role the walk owes this phase is a member
// found by location alone, and it stays due wherever it sits
func TestAbsentMembersFindsWalkOwedOccupant(t *testing.T) {
	root := map[string]any{
		"name":     pipeline.E2ETouchlessPipelineTag,
		"bindings": testBindings([]string{"screening", "multirack"}, nil),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening", "suites": []any{"snst"},
				"launch":    map[string]any{"unit": "domain"},
				"min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "move"},
			},
			map[string]any{
				"name": "WLST", "role": "multirack", "suites": []any{"wlst"},
				"launch":    map[string]any{"unit": "domain"},
				"min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "multirack"},
			},
		},
	}
	cluster := newFakeCluster().withRole("screening", "n1", "n2").withRole("multirack", "n9")
	for _, hostname := range []string{"n1", "n2", "n9"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := engineDiscovery("n1", "n2")
	members, err := module.members(nil, tick, snst, discovered)
	if err != nil {
		t.Fatalf("phaseMembers: %v", err)
	}
	absent := members.absent()
	if len(absent) != 1 || absent[0].Hostname != "n9" {
		t.Fatalf("absent = %+v, want n9 the sole walk-owed occupant", absent)
	}
	// n9 carries no SNST evidence at all, so the walk owes it a first launch
	// here: due wherever it sits, and reconcile moves it home
	accounted, err := planParticipantAccounting(spec, snst, nil, absent, time.Time{})
	if err != nil {
		t.Fatalf("planParticipantAccounting: %v", err)
	}
	if hold := accounted.holds["n9"]; hold.Verdict.State != stateDue {
		t.Errorf("holds = %+v, want n9 due at SNST", accounted.holds)
	}
}

// one notice per issue, owned where it originates: n2 parked at SNST raises
// SNST's review, and MNST, blocked by it, raises neither a second review nor
// insufficient_nodes
func TestSelectReadyAbsentCanceledPeerRaisesOnlyReview(t *testing.T) {
	root := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{},
		"bindings":    testBindings([]string{"screening", "multirack"}, []string{"healthy"}),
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
	cluster := newFakeCluster().
		withRole("screening", "n2").withRole("multirack", "n1").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
		cluster.seedParticipant(hostname, "dom1", time.Time{})
	}
	result, err := runPipelineDict(New(cluster.deps()), nil, root, liveScope(t), false)
	if err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	if len(result.PhaseErrors) > 0 {
		t.Fatalf("PhaseErrors = %v, want none", result.PhaseErrors)
	}
	assertOneNoticePerIssue(t, cluster.sentConditions, "SNST", "n2")
}

// assertOneNoticePerIssue checks a tick raised exactly one review, at the
// phase where the park originated, and no shortfall anywhere
func assertOneNoticePerIssue(t *testing.T, sent []NotificationCondition, origin pipeline.PhaseType, parked string) {
	t.Helper()
	var reviews []NotificationCondition
	for _, condition := range sent {
		if condition.Clearing() {
			continue
		}
		switch condition.Kind {
		case conditionGroupNeedsReview:
			reviews = append(reviews, condition)
		case conditionInsufficientNodes:
			t.Errorf("sent = %+v, want no insufficient_nodes over a member parked for review", condition)
		}
	}
	if len(reviews) != 1 || reviews[0].Phase != origin || !slices.Contains(reviews[0].Hostnames, parked) {
		t.Errorf("reviews = %+v, want exactly one, at %s, naming %s", reviews, origin, parked)
	}
}

// peers known only from their runs file under their own domain: a, b and c
// graduated out of dom1, so d, alone at MNST, can never compose quorum and
// parks for review instead of reading as a shortfall
func TestSelectReadyGraduatedRunOnlyPeersFileUnderTheirDomain(t *testing.T) {
	root := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{},
		"bindings":    testBindings([]string{"screening", "multirack"}, []string{"healthy"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening", "suites": []any{"snst"}, "grouping": map[string]any{"unit": "domain"},
				"launch":    map[string]any{"unit": "domain"},
				"min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
			},
			map[string]any{
				"name": "MNST", "role": "multirack", "suites": []any{"mnst"}, "grouping": map[string]any{"unit": "domain"},
				"launch":    map[string]any{"unit": "domain"},
				"min_nodes": 3, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	cluster := newFakeCluster().withRole("healthy", "a", "b", "c").withRole("multirack", "d")
	for _, hostname := range []string{"a", "b", "c", "d"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
		cluster.seedParticipant(hostname, "dom1", time.Time{})
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	}
	for _, hostname := range []string{"a", "b", "c"} {
		cluster.withTestStatus("st/mnst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	}
	result, err := runPipelineDict(New(cluster.deps()), nil, root, liveScope(t), false)
	if err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	if len(result.PhaseErrors) > 0 {
		t.Fatalf("PhaseErrors = %v, want none", result.PhaseErrors)
	}
	assertOneNoticePerIssue(t, cluster.sentConditions, "MNST", "d")
	for _, condition := range cluster.sentConditions {
		if condition.Kind == conditionGroupNeedsReview && !slices.Equal(condition.Hostnames, []string{"d"}) {
			t.Errorf("review = %+v, want it naming only d", condition)
		}
	}
	if launched := cluster.launched(); len(launched) != 0 {
		t.Errorf("launched = %v, want nothing: d alone can never compose quorum 3", launched)
	}
}

// singleResDict is the production single-reservation shape as a dict: four
// phases in role screening, chained on history, with no failure route
func singleResDict() map[string]any {
	suiteDict := func(name string) map[string]any {
		return map[string]any{"script_name": "st", "workflow_name": name}
	}
	phase := func(name, next string, minNodes, maxRuns int) map[string]any {
		out := map[string]any{
			"name": name, "role": "screening", "suites": []any{strings.ToLower(name)},
			"grouping": map[string]any{"unit": "domain"}, "launch": map[string]any{"unit": "domain", "mode": "available"},
			"min_nodes": minNodes, "max_test_runs": maxRuns,
			"on_pass": map[string]any{"to": next, "via": "history"},
		}
		if next == "" {
			out["on_pass"] = map[string]any{"to_role": "screening"}
		}
		return out
	}
	mrst := phase("MRST", "WLST", 2, 3)
	mrst["launch"] = map[string]any{"unit": "domain", "mode": "available", "combine": 2}
	return map[string]any{
		"name": pipeline.E2ETouchlessPipelineTag,
		"bindings": map[string]any{
			"role_bindings":        map[string]any{"screening": "r-screening"},
			"notification_channel": "#pipeline-alerts",
		},
		"suites": map[string]any{"snst": suiteDict("snst"), "mnst": suiteDict("mnst"), "mrst": suiteDict("mrst"), "wlst": suiteDict("wlst")},
		"phases": []any{phase("SNST", "MNST", 4, 1), phase("MNST", "MRST", 4, 3), mrst, phase("WLST", "", 4, 1)},
	}
}

// a parked member does to its group what its state says, whatever the
// platform says of it: parked at MNST it holds dom1 even where the override
// lets the three due peers reach quorum, and parked at SNST it leaves MNST
// silent instead of short. A down node and a launchable one land alike
func TestSelectReadyParkHoldsWhateverLiveStateSays(t *testing.T) {
	for _, shape := range []struct {
		name     string
		statuses map[string]map[string]nodeTestStatus
		override bool
		origin   pipeline.PhaseType
	}{
		{
			name: "parked at its own phase",
			statuses: map[string]map[string]nodeTestStatus{
				"st/mnst": {"d-n4": {LatestEvent: EventFailed, NumberOfRuns: 3}},
			},
			override: true,
			origin:   "MNST",
		},
		{
			name: "parked upstream",
			statuses: map[string]map[string]nodeTestStatus{
				"st/snst": {"d-n4": {LatestEvent: EventCanceled, NumberOfRuns: 1}},
			},
			origin: "SNST",
		},
	} {
		for _, down := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/down=%v", shape.name, down), func(t *testing.T) {
				cluster := newFakeCluster().withRole("screening", "n1", "n2", "n3", "n4")
				for _, hostname := range []string{"n1", "n2", "n3", "n4"} {
					cluster.nodeIDs[hostname] = "d-" + hostname
					cluster.groups[hostname] = "dom1"
					cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
				}
				for test, byNode := range shape.statuses {
					for id, status := range byNode {
						cluster.withTestStatus(test, id, status)
					}
				}
				if shape.override {
					cluster.thresholdOverridesByPhase = map[pipeline.PhaseType]map[string]thresholdOverride{"MNST": {"dom1": {ID: 1, MinNodes: 3}}}
				}
				if down {
					cluster.bcmDown = map[string]string{"n4": "DOWN"}
				}
				result, err := runPipelineDict(New(cluster.deps()), nil, singleResDict(), liveScope(t), false)
				if err != nil {
					t.Fatalf("runPipeline: %v", err)
				}
				if len(result.PhaseErrors) > 0 {
					t.Fatalf("PhaseErrors = %v, want none", result.PhaseErrors)
				}
				assertOneNoticePerIssue(t, cluster.sentConditions, shape.origin, "n4")
				if launched := cluster.launched(); len(launched) != 0 {
					t.Errorf("calls = %v, want no launch beside the park", cluster.calls)
				}
			})
		}
	}
}

// the same rule two phases downstream: n3 canceled at SNST blocks dom1 at WLST
// too, and only SNST speaks
func TestSelectReadyParkUpstreamSilencesEveryBlockedPhase(t *testing.T) {
	suiteDict := func(name string) map[string]any {
		return map[string]any{"script_name": "st", "workflow_name": name}
	}
	root := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{},
		"bindings":    testBindings([]string{"r1", "r2", "r3"}, []string{"healthy"}),
		"suites":      map[string]any{"a": suiteDict("a"), "b": suiteDict("b"), "c": suiteDict("c")},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "r1", "suites": []any{"a"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
			},
			map[string]any{
				"name": "MNST", "role": "r2", "suites": []any{"b"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "move"},
			},
			map[string]any{
				"name": "WLST", "role": "r3", "suites": []any{"c"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 3, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	cluster := newFakeCluster().
		withRole("r1", "n3").withRole("r3", "n1", "n2").
		withTestStatus("st/a", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/b", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/b", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n3", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
		cluster.seedParticipant(hostname, "dom1", time.Time{})
	}
	result, err := runPipelineDict(New(cluster.deps()), nil, root, liveScope(t), false)
	if err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	if len(result.PhaseErrors) > 0 {
		t.Fatalf("PhaseErrors = %v, want none", result.PhaseErrors)
	}
	assertOneNoticePerIssue(t, cluster.sentConditions, "SNST", "n3")
}

// a stranded node owing a relaunch of the prerequisite must not hold its
// domain-mates at the next phase: n3 failed SNST and sits in screening; n1
// and n2 passed and moved to multirack. SNST already carries n3's own
// shortfall — MNST must not also withhold n1/n2 over it (peers unaffected)
func TestSelectReadyStrandedRelaunchDoesNotBlockPeersDownstream(t *testing.T) {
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
	cluster := newFakeCluster().
		withRole("screening", "n3").withRole("multirack", "n1", "n2").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	selected, conditions := runSelectInWorkflow(t, module, spec, cluster,
		map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1"}, "MNST", engineDiscoveryFor("MNST", "n1", "n2"))
	if len(selected.Withheld) != 0 {
		t.Errorf("selected.Withheld = %+v, want dom1 not withheld by stranded n3", selected.Withheld)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes for dom1 at MNST over stranded n3: %q", conditions, c.Reason)
	}
}

// present and absent versions of one situation get one state: n3 owes SNST
// while n1 and n2 were passed on into multirack, so n3 is stranded wherever
// it sits, and MNST launches n1 and n2 without it
func TestSelectReadyStrandedMemberIsStrandedInEitherRole(t *testing.T) {
	t.Parallel()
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
	for name, n3Role := range map[string]string{"absent": "screening", "present": "multirack"} {
		name, n3Role := name, n3Role
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster().
				withRole("multirack", "n1", "n2").withRole(n3Role, "n3").
				withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
				withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
				withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
			for _, hostname := range []string{"n1", "n2", "n3"} {
				cluster.nodeIDs[hostname] = "d-" + hostname
				cluster.groups[hostname] = "dom1"
			}
			module := New(cluster.deps())
			spec, err := module.resolveSpec(root)
			if err != nil {
				t.Fatalf("resolveSpec: %v", err)
			}
			discovered := []string{"n1", "n2"}
			if n3Role == "multirack" {
				discovered = append(discovered, "n3")
			}
			selected, _ := runSelectInWorkflow(t, module, spec, cluster,
				map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1"}, "MNST", engineDiscoveryFor("MNST", discovered...))
			if len(selected.Withheld) != 0 || len(selected.Ready) != 1 {
				t.Errorf("selected = %+v, want dom1 ready without stranded n3", selected)
			}
			requireVerdictsMatchFacts(t, module, spec, engineDiscoveryFor("MNST", discovered...))
		})
	}
}

// the peer mark flips n3 after the build already judged it, so a cached
// verdict that outlived its facts shows up as a mismatch against a fresh
// classification of those facts
func requireVerdictsMatchFacts(t *testing.T, module *Module, spec *pipelineSpec, discovered *DiscoverResult) {
	t.Helper()
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	members, err := module.members(nil, mustTick(t, module, spec), mnst, discovered)
	if err != nil {
		t.Fatalf("members: %v", err)
	}
	if !members.facts["n3"].PeerPassedOn || len(members.verdicts) == 0 {
		t.Fatalf("n3 peer passed on = %v with %d cached verdicts, want the mark flipped beside cached verdicts", members.facts["n3"].PeerPassedOn, len(members.verdicts))
	}
	for hostname, cached := range members.verdicts {
		fresh, err := classifyMember(spec, members.phase, members.facts[hostname], members.now)
		if err != nil {
			t.Fatalf("classifyMember(%s): %v", hostname, err)
		}
		if cached != fresh {
			t.Errorf("cached verdict for %s = %+v, its facts classify as %+v", hostname, cached, fresh)
		}
	}
}

// a peer past the prerequisite that still waits in its role was never
// passed on: n1 passed SNST and sits in SNST's role, so n2, failing in the
// same group run, is coming back to it, never stranded, and holds MNST
func TestSelectReadyFailingInTheSameRunIsNotStranded(t *testing.T) {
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
	cluster := newFakeCluster().
		withRole("screening", "n1", "n2").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	// neither n1 nor n2 is discovered at MNST this tick: both are absent,
	// located only through SNST's own role occupancy
	selected, _ := runSelectInWorkflow(t, module, spec, cluster,
		map[string]string{"n1": "dom1", "n2": "dom1"}, "MNST", engineDiscoveryFor("MNST"))
	if len(selected.Withheld) != 1 {
		t.Fatalf("selected.Withheld = %+v, want dom1 withheld on n1's own owed launch", selected.Withheld)
	}
	blockers := selected.Withheld[0]
	if !slices.Contains(blockers.Blockers, "n2") {
		t.Errorf("blockers = %v, want n2 holding as coming: n1 was never passed on past SNST", blockers.Blockers)
	}
	if !slices.Contains(blockers.Blockers, "n1") {
		t.Errorf("blockers = %v, want n1 still named for its own owed MNST launch", blockers.Blockers)
	}
}

// a located nominee files under its place for peersPast bucketing, so the
// cannot-compose park lands on n1's group. gone sits in SNST's own
// "screening" role — a different role than MNST's "multirack" — so MNST's
// occupant census locates it
func TestSelectReadyPeersPastFilesLocatedNomineeByItsPlace(t *testing.T) {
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
	cluster := newFakeCluster().
		withRole("screening", "gone").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-gone", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-gone", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.seedParticipant("gone", "dom1", time.Time{})
	cluster.nodeIDs["gone"] = "d-gone"
	cluster.groups["gone"] = "dom1"
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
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
		selected, conditions, selectErr := module.selectReady(ctx, tick, mnst, engineDiscoveryFor("MNST", "n1"))
		if selectErr != nil {
			return selectErr
		}
		if len(selected.Withheld) != 1 || len(selected.Ready) != 0 {
			return fmt.Errorf("selected = %+v, want dom1 withheld: n1 alone can never reach quorum 2", selected)
		}
		for _, condition := range conditions {
			if condition.Kind == conditionGroupNeedsReview && !condition.Clearing() &&
				condition.Group == "dom1" && slices.Contains(condition.Hostnames, "n1") {
				return nil
			}
		}
		return fmt.Errorf("conditions = %+v, want the cannot-compose park on dom1: gone shares n1's domain", conditions)
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// a stranded node across a 3-phase chain SNST->MNST->WLST posts exactly one review,
// at SNST, and MNST (where nobody is even discovered) stays fully silent — no
// second review, no insufficient_nodes either
func TestSelectReadyStrandedAcrossThreePhasesPostsOneReviewOnly(t *testing.T) {
	root := map[string]any{
		"name":     pipeline.E2ETouchlessPipelineTag,
		"bindings": testBindings([]string{"r1", "r2", "r3"}, []string{"healthy"}),
		"suites": map[string]any{
			"a": map[string]any{"script_name": "st", "workflow_name": "a"},
			"b": map[string]any{"script_name": "st", "workflow_name": "b"},
			"c": map[string]any{"script_name": "st", "workflow_name": "c"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "r1", "suites": []any{"a"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
			},
			map[string]any{
				"name": "MNST", "role": "r2", "suites": []any{"b"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "move"},
			},
			map[string]any{
				"name": "WLST", "role": "r3", "suites": []any{"c"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	cluster := newFakeCluster().
		withRole("r1", "n3").withRole("r3", "n1", "n2").
		withTestStatus("st/a", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/b", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/b", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	reviews := 0
	for _, ph := range []struct {
		name  pipeline.PhaseType
		hosts []string
	}{{"SNST", []string{"n3"}}, {"MNST", nil}, {"WLST", []string{"n1", "n2"}}} {
		selected, conditions := runSelectInWorkflow(t, module, spec, cluster,
			map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1"}, ph.name, engineDiscoveryFor(ph.name, ph.hosts...))
		t.Logf("%s ready=%d withheld=%d", ph.name, len(selected.Ready), len(selected.Withheld))
		if c := conditionOf(conditions, conditionGroupNeedsReview, "dom1"); c != nil && !c.Clearing() {
			reviews++
		}
		if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
			t.Errorf("%s: conditions = %+v, want no insufficient_nodes for dom1 over stranded n3", ph.name, conditions)
		}
	}
	if reviews != 1 {
		t.Errorf("stranded n3 raised %d group_needs_review across A/B/C, want exactly 1", reviews)
	}
}

// a fresh pass at the owed phase clears an owing node's standing
// group_needs_review: once n3, dom1's last member at SNST, passes too, nothing
// names dom1 live at SNST, so the orphaned-condition sweep must emit an
// explicit clear, not just go silent
func TestSelectReadyFreshPassClearsStrandedReview(t *testing.T) {
	root := map[string]any{
		"name":     pipeline.E2ETouchlessPipelineTag,
		"bindings": testBindings([]string{"r1", "r2"}, []string{"healthy"}),
		"suites": map[string]any{
			"a": map[string]any{"script_name": "st", "workflow_name": "a"},
			"b": map[string]any{"script_name": "st", "workflow_name": "b"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "r1", "suites": []any{"a"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
			},
			map[string]any{
				"name": "MNST", "role": "r2", "suites": []any{"b"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	cluster := newFakeCluster().
		withTestStatus("st/a", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
	}
	// tick 1's outcome: SNST already raised the park naming n3
	cluster.seedStanding(raiseCondition(conditionGroupNeedsReview, "SNST", "dom1", []string{"n3"}, "x"))
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	// tick 2 (the lever): n3 now passes SNST too and moves on like its peers,
	// so nothing discovers or nominates dom1 at SNST anymore
	cluster.statusesByTest["st/a"]["d-n3"] = nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}
	_, _, flushed := runSelectFlushInWorkflow(t, module, spec, cluster,
		map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1"}, "SNST", engineDiscoveryFor("SNST"))
	if !slices.Equal(flushed.Cleared, []string{"group_needs_review/SNST/dom1"}) {
		t.Errorf("flushed = %+v, want dom1's standing review explicitly cleared once n3 passes SNST too", flushed)
	}
}

// discoveryForGroups builds a DiscoverResult stamping each hostname with its
// own group label: engineDiscoveryFor hardcodes "dom1" for every hostname,
// which a two-domain fixture cannot use without merging both into one group
func discoveryForGroups(phase pipeline.PhaseType, groupByHostname map[string]string, hostnames ...string) *DiscoverResult {
	result := &DiscoverResult{Phase: phase}
	for _, hostname := range hostnames {
		result.Nodes = append(result.Nodes, NodeClassification{
			NodeRef:       NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: groupByHostname[hostname]},
			Group:         groupByHostname[hostname],
			Launchability: Launchable,
		})
	}
	return result
}

// newStrandedTwoDomainFixture strands dom1's n3 and dom2's n6 at SNST the same
// way, each via a real select call (not a seeded standing row), so the
// raise is proven to come from blockedGroupPark before either lever is
// pulled on it
func newStrandedTwoDomainFixture(t *testing.T) (*fakeCluster, *Module, *pipelineSpec) {
	t.Helper()
	root := map[string]any{
		"name":     pipeline.E2ETouchlessPipelineTag,
		"bindings": testBindings([]string{"r1", "r2"}, []string{"healthy"}),
		"suites": map[string]any{
			"a": map[string]any{"script_name": "st", "workflow_name": "a"},
			"b": map[string]any{"script_name": "st", "workflow_name": "b"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "r1", "suites": []any{"a"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
			},
			map[string]any{
				"name": "MNST", "role": "r2", "suites": []any{"b"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	cluster := newFakeCluster().
		withRole("r1", "n3", "n6").
		withRole("r2", "n1", "n2", "n4", "n5").
		withTestStatus("st/a", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n4", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n5", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/a", "d-n6", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
	}
	for _, hostname := range []string{"n4", "n5", "n6"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom2"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	participants := map[string]string{
		"n1": "dom1", "n2": "dom1", "n3": "dom1",
		"n4": "dom2", "n5": "dom2", "n6": "dom2",
	}
	// tick 1: n1/n2 and n4/n5 already passed SNST and left discovery; n3 and n6
	// are each the sole member left at SNST in their own domain, so both park
	_, conditions := runSelectInWorkflow(t, module, spec, cluster, participants, "SNST", discoveryForGroups("SNST", participants, "n3", "n6"))
	for _, group := range []string{"dom1", "dom2"} {
		review := conditionOf(conditions, conditionGroupNeedsReview, group)
		if review == nil || review.Clearing() {
			t.Fatalf("tick 1 conditions = %+v, want %s's review raised", conditions, group)
		}
		// stands the raise up the way a real flush would, so tick 2 reads it
		// back from Standing() instead of starting from nothing
		cluster.seedStanding(*review)
	}
	return cluster, module, spec
}

// the operator menu's "exclude from eligible nodes" lever also clears a
// standing group_needs_review, scoped to the group it names: the node
// drops from both the eligible population and discovery, the shape
// PlacementCapability.NodesInRoles produces for a scoped-out node
func TestSelectReadyEligibleRemovalClearsStrandedReview(t *testing.T) {
	t.Run("excluding the named owing node clears its own group's review", func(t *testing.T) {
		cluster, module, spec := newStrandedTwoDomainFixture(t)
		// the lever: n3 drops out of the eligible population, so it is absent
		// from both the occupant census and this tick's discovery
		cluster.roleMembers["r1"] = []string{"n6"}
		participants := map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1", "n4": "dom2", "n5": "dom2", "n6": "dom2"}
		_, _, flushed := runSelectFlushInWorkflow(t, module, spec, cluster, participants,
			"SNST", discoveryForGroups("SNST", participants, "n6"))
		if !slices.Contains(flushed.Cleared, "group_needs_review/SNST/dom1") {
			t.Errorf("flushed = %+v, want dom1's standing review cleared once n3 is excluded from eligible nodes", flushed)
		}
	})

	t.Run("excluding an unrelated node leaves the review standing", func(t *testing.T) {
		cluster, module, spec := newStrandedTwoDomainFixture(t)
		// the lever pulled on dom2's owing node instead: dom1's own n3 is
		// untouched, still discovered and still owing SNST
		cluster.roleMembers["r1"] = []string{"n3"}
		participants := map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1", "n4": "dom2", "n5": "dom2", "n6": "dom2"}
		_, conditions := runSelectInWorkflow(t, module, spec, cluster, participants,
			"SNST", discoveryForGroups("SNST", participants, "n3"))
		review := conditionOf(conditions, conditionGroupNeedsReview, "dom1")
		if review == nil || review.Clearing() {
			t.Errorf("conditions = %+v, want dom1's standing review to stay raised: its own owing n3 was never excluded", conditions)
		}
	})
}

// a node-grouped prerequisite relaunch is not stranded: n3 relaunches SNST
// alone (quorum 1, its own unit), so it really is coming back on its own
// schedule. MNST must still wait for it — launching n1/n2 without it would
// strand n3 the other direction once it does pass SNST
func TestSelectReadyNodeGroupedPrerequisiteRelaunchStillHoldsMNST(t *testing.T) {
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
				"grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "min_nodes": 1, "max_test_runs": 2,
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
	cluster := newFakeCluster().
		withRole("screening", "n3").withRole("multirack", "n1", "n2").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	selected, conditions := runSelectInWorkflow(t, module, spec, cluster,
		map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1"}, "MNST", engineDiscoveryFor("MNST", "n1", "n2"))
	if len(selected.Withheld) != 1 {
		t.Errorf("selected.Withheld = %+v, want dom1 withheld on n3's own node-grouped SNST relaunch", selected.Withheld)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("conditions = %+v, want insufficient_nodes silent: n3 is coming, not review-parked: %q", conditions, c.Reason)
	}
}

// a peer running our own test is out of cohort for quorum, but it is not
// gone: a due peer short of quorum only because of it must stay silent,
// never insufficient_nodes mid-test
func TestSelectReadyRunningPeerCountsAsComingNotScarce(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	selected, conditions := runSelectInWorkflow(t, module, spec, cluster,
		map[string]string{"n1": "dom1", "n2": "dom1"}, "SNST", engineDiscoveryFor("SNST", "n1", "n2"))
	t.Logf("ready=%d withheld=%+v", len(selected.Ready), selected.Withheld)
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("conditions = %+v, want insufficient_nodes silent while n1 runs our own test: %q", conditions, c.Reason)
	}
}

// the entry phase has no prerequisite to nominate against, but a member
// under in-window repair after exhausting the entry phase itself owes that
// phase too: a due peer short of quorum only because of it must stay silent
func TestSelectReadyEntryPhaseHoldsInWindowRepair(t *testing.T) {
	cluster := newFakeCluster().withRole("breakfix", "n2").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.groups["n2"] = "dom1"
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	selected, conditions := runSelectInWorkflow(t, module, spec, cluster,
		map[string]string{"n1": "dom1", "n2": "dom1"}, "SNST", engineDiscoveryFor("SNST", "n1"))
	t.Logf("ready=%d withheld=%+v", len(selected.Ready), selected.Withheld)
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("conditions = %+v, want insufficient_nodes silent while n2 repairs SNST in-window: %q", conditions, c.Reason)
	}
}

// runSelectInWorkflow seeds participants fresh under the workflow clock and
// runs selectReady inside a real workflow context, which it reads
// unconditionally
func runSelectInWorkflow(t *testing.T, module *Module, spec *pipelineSpec, cluster *fakeCluster, participants map[string]string, phase pipeline.PhaseType, discovered *DiscoverResult) (*SelectResult, []NotificationCondition) {
	t.Helper()
	selected, conditions, _ := runSelectFlushInWorkflow(t, module, spec, cluster, participants, phase, discovered)
	return selected, conditions
}

// runSelectFlushInWorkflow is runSelectInWorkflow plus the tick's flush over
// the gate's conditions, for tests that pin what is actually sent
func runSelectFlushInWorkflow(t *testing.T, module *Module, spec *pipelineSpec, cluster *fakeCluster, participants map[string]string, phase pipeline.PhaseType, discovered *DiscoverResult) (*SelectResult, []NotificationCondition, *FlushResult) {
	t.Helper()
	p, err := spec.phaseByName(phase)
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	var selected *SelectResult
	var conditions []NotificationCondition
	var flushed *FlushResult
	testWf := func(ctx workflow.Context) error {
		cluster.participation = nil
		for _, hostname := range slices.Sorted(maps.Keys(participants)) {
			cluster.seedParticipant(hostname, participants[hostname], workflow.Now(ctx))
		}
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		var selErr error
		if selected, conditions, selErr = module.selectReady(ctx, tick, p, discovered); selErr != nil {
			return selErr
		}
		flushed, selErr = module.flushNotifications(ctx, tick, []*ConditionSet{{Conditions: conditions}})
		return selErr
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	return selected, conditions, flushed
}

// at a non-entry phase, a hold text names the phase the member actually
// owes, not the gate's prerequisite parameter: n2 exhausted MNST itself and
// repairs in breakfix, so the hold must say MNST, never SNST
func TestSelectReadyRepairHoldNamesOwedPhaseNotPrerequisite(t *testing.T) {
	cluster := newFakeCluster().withRole("breakfix", "n2").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.groups["n2"] = "dom1"
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	selected, _ := runSelectInWorkflow(t, module, spec, cluster, map[string]string{"n1": "dom1", "n2": "dom1"}, "MNST", engineDiscoveryFor("MNST", "n1"))
	if len(selected.Withheld) != 1 {
		t.Fatalf("selected = %+v, want dom1 withheld on n2's repair hold", selected)
	}
	reason := selected.Withheld[0].HoldReasons["n2"]
	if !strings.Contains(reason, "MNST participant under repair") {
		t.Errorf("hold reason = %q, want it to name MNST, not the SNST prerequisite", reason)
	}
}

// a standing raise whose group the tick no longer judges clears, and so does
// one whose subject a coming member resolved: a member under repair still
// coming means nothing is short
func TestSelectReadyClearsOrphanedConditions(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withRole("breakfix", "repairing")
	cluster.groups["repairing"] = "dom2"
	// dom9 left MNST without settling: nothing discovers it and nothing awaits
	// it, so its raise has no entry point left to re-derive a clear
	cluster.seedStanding(raiseCondition(conditionGroupNeedsReview, "MNST", "dom9", []string{"gone1"}, ""))
	// dom2 is short only while its in-window repair is still coming
	cluster.seedStanding(raiseCondition(conditionInsufficientNodes, "MNST", "dom2", []string{"repairing"}, ""))
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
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
		cluster.participation = nil
		cluster.seedParticipant("repairing", "dom2", workflow.Now(ctx))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		_, conditions, selectErr := module.selectReady(ctx, tick, mnst, engineDiscoveryFor("MNST", "n1", "n2"))
		if selectErr != nil {
			return selectErr
		}
		flushed, flushErr := module.flushNotifications(ctx, tick, []*ConditionSet{{Conditions: conditions}})
		if flushErr != nil {
			return flushErr
		}
		if want := []string{"group_needs_review/MNST/dom9", "insufficient_nodes/MNST/dom2"}; !slices.Equal(flushed.Cleared, want) {
			return fmt.Errorf("flushed = %+v, want cleared %v", flushed, want)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// a group present only through an upstream-coming member owes this phase
// nothing, so nothing here is short: its standing insufficient_nodes clears
func TestSelectReadyClearsAnUpstreamComingGroupsStandingShortfall(t *testing.T) {
	dict := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"bindings":    testBindings([]string{"screening"}, []string{"breakfix", "healthy"}),
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}},
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suites": []any{"snst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "history"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "MNST", "role": "screening",
				"suites": []any{"mnst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "history"},
			},
			map[string]any{
				"name": "WLST", "role": "screening",
				"suites": []any{"wlst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	// floater is located, in repair within its window — a vanished
	// participant (no role) is ignored everywhere, including here
	cluster := newFakeCluster().withRole("breakfix", "floater")
	cluster.groups["floater"] = "dom5"
	cluster.seedStanding(raiseCondition(conditionInsufficientNodes, "WLST", "dom5", []string{"floater"}, ""))
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	wlst, err := spec.phaseByName("WLST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		cluster.participation = nil
		cluster.seedParticipant("floater", "dom5", workflow.Now(ctx))
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		_, conditions, err := module.selectReady(ctx, tick, wlst, engineDiscoveryFor("WLST"))
		if err != nil {
			return err
		}
		flushed, err := module.flushNotifications(ctx, tick, []*ConditionSet{{Conditions: conditions}})
		if err != nil {
			return err
		}
		if !slices.Equal(flushed.Cleared, []string{"insufficient_nodes/WLST/dom5"}) {
			return fmt.Errorf("flushed = %+v, want dom5's standing insufficient_nodes cleared: its only member is coming through an earlier phase", flushed)
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Error(err)
	}
}

// a threshold override lowers the quorum number only: it releases no
// absence hold, so a group with an absent repairing member stays withheld
// even under a governing override
func TestSelectReadyKeepsAbsenceHoldUnderThresholdOverride(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withRole("breakfix", "repairing")
	cluster.groups["repairing"] = "dom1"
	cluster.thresholdOverridesByPhase = map[pipeline.PhaseType]map[string]thresholdOverride{
		"MNST": {"dom1": {ID: 1, MinNodes: 1}},
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscoveryFor("MNST", "n1", "n2")

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		cluster.seedParticipant("repairing", "dom1", workflow.Now(ctx))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		selected, _, selectErr := module.selectReady(ctx, tick, mnst, discovered)
		if selectErr != nil {
			return selectErr
		}
		if len(selected.Withheld) != 1 || len(selected.Ready) != 0 {
			return fmt.Errorf("selected = %+v, want the group still withheld: the override lowers the quorum, not the repair hold", selected)
		}
		if selected.Withheld[0].EffectiveQuorum != 1 {
			return fmt.Errorf("withheld = %+v, want the override's quorum of 1 in force", selected.Withheld[0])
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// a group running its own test in prod reads Resolving (ALLOCATED), not
// Launchable; its own evidence is WAIT_RUNNING, so the hold counts as
// coming and insufficient_nodes stays silent
func TestSelectReadyMemberRunningOwnTestCountsAsComing(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	module, tick, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Resolving, PlatformState: "ALLOCATED"},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: Resolving, PlatformState: "ALLOCATED"},
	}}
	_, conditions, err := module.selectReady(nil, tick, phase, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("insufficient_nodes RAISED while the group runs its own test: %q", c.Reason)
	}
}

// a held branch -- one resolving hold unrelated to this run -- must not raise
// insufficient_nodes when every member, counted or held, already settled a
// pass at this phase: nothing is due, so there is no shortfall to report
func TestSelectReadyHeldBranchSilentWhenNothingDue(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatal(err)
	}
	snst, _ := spec.phaseByName("SNST")
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: Resolving, PlatformState: "IDLE+DRAIN"},
	}}
	_, conditions, err := module.selectReady(nil, mustTick(t, module, spec), snst, discovered)
	if err != nil {
		t.Fatal(err)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("insufficient_nodes RAISED at SNST though n1 passed SNST and nothing is due: %q", c.Reason)
	}
}

// a shared role with nothing counted and nothing due at this phase -- both
// members already passed SNST and are NonLaunchable in the shared role --
// must stay silent, not raise insufficient_nodes off the zero-counted arm
func TestSelectReadyZeroCountedSilentWhenPhaseAlreadyPassed(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatal(err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatal(err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable, Reason: "state DOWN"},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable, Reason: "state DOWN"},
	}}
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), snst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("SNST insufficient_nodes RAISED (withheld=%d) though both members passed SNST: %q", len(selected.Withheld), c.Reason)
	}
}

// a group that can never compose (a peer settled past) whose only
// remaining member is excluded does not park: an excluded member answers
// no "owes" question, so it never joins the compose park's owing set
func TestSelectReadyExcludedMemberDoesNotParkWhenGroupCanNeverCompose(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatal(err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatal(err)
	}
	cluster.seedParticipant("n1", "dom1", time.Now().Add(-time.Hour))
	discovered := &DiscoverResult{Phase: "MNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable, Reason: "state DOWN"},
	}}
	_, conditions, err := module.selectReady(nil, mustTick(t, module, spec), mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	review := conditionOf(conditions, conditionGroupNeedsReview, "dom1")
	insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1")
	if review != nil && !review.Clearing() {
		t.Errorf("review = %+v, want no compose park: n2 is excluded and owes MNST nothing", review)
	}
	if insufficient != nil && !insufficient.Clearing() {
		t.Errorf("insufficient = %+v, want no raise: n2 is excluded and owes MNST nothing", insufficient)
	}
}

// a repairing peer whose failure is two phases upstream of the gate must be
// located and classified the same way a nearer peer is: in-window repair
// counts as coming, so insufficient_nodes stays silent
func TestSelectReadyUpstreamRepairWithinWindowCountsAsComing(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withRole("breakfix", "n2")
	cluster.groups["n2"] = "dom1"
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatal(err)
	}
	wlst, err := spec.phaseByName("WLST")
	if err != nil {
		t.Fatal(err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		cluster.participation = nil
		cluster.seedParticipant("n2", "dom1", workflow.Now(ctx).Add(-10*time.Minute))
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		selected, conditions, err := module.selectReady(ctx, tick, wlst, engineDiscoveryFor("WLST", "n1"))
		if err != nil {
			return err
		}
		if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
			return fmt.Errorf("insufficient_nodes RAISED while n2 is in repair within its window (withheld=%d): %q", len(selected.Withheld), c.Reason)
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Error(err)
	}
}

// a participant vanished from every role (no location at all) must not
// count as coming off its bare walk disposition alone -- the shortfall it
// leaves behind must not be silenced forever
func TestSelectReadyVanishedUpstreamParticipantDoesNotSilenceShortfall(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	dict := engineThreePhaseDict()
	dict["phases"].([]any)[2].(map[string]any)["min_nodes"] = 3
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatal(err)
	}
	wlst, err := spec.phaseByName("WLST")
	if err != nil {
		t.Fatal(err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		cluster.participation = nil
		cluster.seedParticipant("n3", "dom1", workflow.Now(ctx).Add(-48*time.Hour))
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		selected, conditions, err := module.selectReady(ctx, tick, wlst, engineDiscoveryFor("WLST", "n1", "n2"))
		if err != nil {
			return err
		}
		c := conditionOf(conditions, conditionInsufficientNodes, "dom1")
		if len(selected.Withheld) == 1 && (c == nil || c.Clearing()) {
			return fmt.Errorf("dom1 withheld silently (insufficient_nodes=%+v) on n3, which sits in no role", c)
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Error(err)
	}
}

// one overdue repair must raise participant_overdue once, at the phase it
// actually owes -- not again at a later phase whose prerequisite happens to
// be the same owed phase
func TestSelectReadyParticipantOverdueRaisesOnlyAtOwedPhase(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withRole("breakfix", "n2")
	cluster.groups["n2"] = "dom1"
	module := New(cluster.deps())
	dict := engineThreePhaseDict()
	dict["phases"].([]any)[1].(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}}
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatal(err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		cluster.participation = nil
		cluster.seedParticipant("n2", "dom1", workflow.Now(ctx).Add(-2*time.Hour))
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		raisedAt := []string{}
		for _, name := range []pipeline.PhaseType{"MNST", "WLST"} {
			phase, _ := spec.phaseByName(name)
			_, conditions, err := module.selectReady(ctx, tick, phase, engineDiscoveryFor(name, "n1"))
			if err != nil {
				return err
			}
			if c := conditionOf(conditions, conditionParticipantOverdue, "dom1"); c != nil && !c.Clearing() {
				raisedAt = append(raisedAt, string(name))
			}
		}
		if len(raisedAt) > 1 {
			return fmt.Errorf("participant_overdue for n2 raised at %v: one overdue repair posts twice", raisedAt)
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Error(err)
	}
}

// the readiness gate must see supersession through the engine's own wire,
// not just the pure function: SNST is exhausted, but WLST — a phase beyond
// MNST's own gate — already holds a settled pass, and that waves the SNST
// exhaustion through rather than parking n1 on it
func TestSelectReadyPrerequisiteGateSeesSupersessionThroughTheEngine(t *testing.T) {
	dict := engineThreePhaseDict()
	dict["phases"].([]any)[1].(map[string]any)["min_nodes"] = 1
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/wlst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName MNST: %v", err)
	}
	tick := mustTick(t, module, spec)

	selected, conditions, err := module.selectReady(nil, tick, mnst, engineDiscoveryFor("MNST", "n1"))
	if err != nil {
		t.Fatalf("selectReady MNST: %v", err)
	}
	// n1 is moved on: a later pass superseded SNST's exhaustion, so it never
	// parks on it
	for _, group := range selected.Withheld {
		if _, held := group.HoldReasons["n1"]; held {
			t.Fatalf("withheld = %+v, want n1's superseded SNST exhaustion waved through, not parked", selected.Withheld)
		}
	}
	// MNST itself is also superseded — the walk already carried n1 past it
	// to WLST's pass — so MNST owes it no launch either; nothing counted
	// owes a launch here, so the shortfall of one does not withhold the
	// group, but n1 stays out of the active cohort a real dispatch would read
	if len(selected.Withheld) != 0 {
		t.Fatalf("select = %+v, want dom1 not withheld: MNST owes n1 nothing, so its own shortfall cannot withhold the group", selected)
	}
	var judged bool
	for _, group := range selected.Ready {
		judged = judged || slices.Contains(group.Members, "n1")
	}
	if !judged {
		t.Fatalf("select = %+v, want n1 still judged in the ready group", selected)
	}
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: nothing counted owes MNST a launch", conditions)
	}
}

// a group whose every member the walk already carried past this phase must
// not stall on it: the gate's shortfall is not a scarcity to wait out, so
// the tick that judges it must depart the group and clear the raise rather
// than repeat an unresolvable insufficient_nodes forever. Run over two
// ticks, matching TestSelectReadyPrerequisiteGateSeesSupersessionThroughTheEngine's
// scenario, since a single tick cannot distinguish a resolved condition from
// one that merely hasn't repeated yet
func TestPrerequisiteGateSupersessionDoesNotStallTheGroup(t *testing.T) {
	dict := engineThreePhaseDict()
	dict["phases"].([]any)[1].(map[string]any)["min_nodes"] = 1
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/wlst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName MNST: %v", err)
	}

	for round := 1; round <= 2; round++ {
		tick := mustTick(t, module, spec)
		discovered := engineDiscoveryFor("MNST", "n1")
		selected, selectConditions, selectErr := module.selectReady(nil, tick, mnst, discovered)
		if selectErr != nil {
			t.Fatalf("round %d: selectReady MNST: %v", round, selectErr)
		}
		outcome, execConditions, execErr := module.executeTestRounds(nil, tick, mnst, discovered, selected)
		if execErr != nil {
			t.Fatalf("round %d: executeTestRounds MNST: %v", round, execErr)
		}
		// the flush merges same-key raises within a tick, so the group's true
		// state is what the merge of select's and execute's conditions sends
		flat := append(append([]NotificationCondition{}, selectConditions...), execConditions...)
		if insufficient := conditionsByKind(mergeConditionsByKey(flat), conditionInsufficientNodes); len(insufficient) != 0 {
			t.Errorf("round %d: merged insufficient_nodes = %+v, want no raise for a group with nothing left to launch here", round, insufficient)
		}
		if len(outcome.Launched) != 0 {
			t.Errorf("round %d: launched = %v, want nothing launched for a superseded member", round, outcome.Launched)
		}
		if len(selected.HoldRecords) != 0 {
			t.Errorf("round %d: hold records = %+v, want no repeated wait record for a member owed nothing here", round, selected.HoldRecords)
		}
	}
}

// a gate-Ready group whose counted membership includes a member already
// settled here (canceled, or exhausted and routed away) can starve a due
// peer silently: the launch planner's cohort never counts the settled
// member either, so the launch quietly falls short of quorum with no hold
// to explain it. The gate must not count that member toward quorum either
func TestSelectReadyWithholdsGroupWhoseCountedMemberHasLeftThisPhasesPopulation(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	selected, conditions, err := module.selectReady(nil, tick, snst, engineDiscoveryFor("SNST", "n1", "n2"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Ready) != 0 {
		t.Errorf("ready = %+v, want dom1 withheld: n2's own SNST evidence is already canceled and parked, and cannot stand in for a due peer at quorum", selected.Ready)
	}
	var withheld bool
	for _, group := range selected.Withheld {
		if group.Group != "dom1" {
			continue
		}
		withheld = true
		// n2 is still carried in Members — its own park record still needs
		// to land — but it must not count toward quorum
		if !slices.Contains(group.Members, "n1") || !slices.Contains(group.Members, "n2") {
			t.Errorf("withheld members = %v, want both n1 and n2 still judged", group.Members)
		}
	}
	if !withheld {
		t.Fatalf("select = %+v, want dom1 withheld: only n1 counts toward quorum 2 with n2 already departed", selected)
	}
	if raised := conditionOf(conditions, conditionInsufficientNodes, "dom1"); raised != nil && !raised.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes beside n2's park: its review is the one notice", conditions)
	}
}

// a group withheld only because a canceled member no longer counts toward
// quorum must not also carry that member in the gate's own wait record: the
// canceled park is the member's whole story, and a wait row restated over it
// every tick would alternate PHASE_CANCELED and PHASE_SKIPPED forever
func TestSelectReadyExcludesOutOfCohortMemberFromWaitRecords(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	cluster.nodeIDs["n2"] = "d-n2"
	cluster.groups["n1"] = "dom1"
	cluster.groups["n2"] = "dom1"
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	var n1Transitions []pipeline.NodeTransitionType
	for i := 1; i <= 3; i++ {
		tick := mustTick(t, module, spec)
		discovered, _, discErr := module.discoverAndClassify(nil, tick, snst)
		if discErr != nil {
			t.Fatalf("tick %d discoverAndClassify: %v", i, discErr)
		}
		selected, _, selErr := module.selectReady(nil, tick, snst, discovered)
		if selErr != nil {
			t.Fatalf("tick %d selectReady: %v", i, selErr)
		}
		if _, _, reconErr := module.reconcilePlacement(nil, tick, snst, discovered); reconErr != nil {
			t.Fatalf("tick %d reconcilePlacement: %v", i, reconErr)
		}
		if _, _, execErr := module.executeTestRounds(nil, tick, snst, discovered, selected); execErr != nil {
			t.Fatalf("tick %d executeTestRounds: %v", i, execErr)
		}
		for _, record := range cluster.recorded {
			for _, node := range record.Nodes {
				if node.Hostname == "n1" {
					n1Transitions = append(n1Transitions, record.TransitionType)
				}
			}
		}
		cluster.recorded = nil
	}
	for i, transition := range n1Transitions {
		if i > 0 && transition != n1Transitions[0] {
			t.Errorf("n1's recorded transitions across ticks = %v, want a stable story (%s throughout), not alternating", n1Transitions, n1Transitions[0])
			break
		}
	}
}

// the gate and the launch planner must agree on who is due here, not just
// who is present: a member the walk already carried past this phase (a
// later phase's pass superseding an earlier exhaustion) cannot inflate the
// gate's quorum count while the planner's own cohort build drops it —
// that combination is a silently-Ready group that launches nothing
func TestSelectReadyDoesNotCountAMemberTheWalkAlreadyCarriedPastThisPhase(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2")
	for _, host := range []string{"n1", "n2"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered, _, err := module.discoverAndClassify(nil, tick, snst)
	if err != nil {
		t.Fatalf("discoverAndClassify: %v", err)
	}
	selected, _, err := module.selectReady(nil, tick, snst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Ready) != 0 {
		t.Fatalf("ready = %+v, want dom1 withheld: n2's own SNST exhaustion is superseded by its MNST pass and cannot stand in for n1 at quorum 2", selected.Ready)
	}
	outcome, _, err := module.executeTestRounds(nil, tick, snst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Launched) != 0 {
		t.Errorf("launched = %v, want none: the gate correctly withheld instead of silently stranding n1's due launch", outcome.Launched)
	}
}

// owner example: a-b-c-d all already passed SNST and d is excluded, which
// is its removal from the eligible list; with no member still owed a launch
// here, the group's shortfall of one cannot withhold it and raises no
// insufficient_nodes
func TestSelectReadyNoMemberDueDoesNotWithholdForShortfall(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-c", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-d", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	root := engineRootDict()
	root["phases"].([]any)[0].(map[string]any)["min_nodes"] = 4
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "a", DatacenterNodeID: "d-a", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "b", DatacenterNodeID: "d-b", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "c", DatacenterNodeID: "d-c", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
	}}
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), snst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 0 {
		t.Fatalf("select = %+v, want dom1 not withheld: a, b, c, and d already passed and owe SNST nothing", selected)
	}
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: no member owes SNST a launch", conditions)
	}
}

// a settled member rides along in its group's relaunch, so one that is down
// holds the group as a drained one does, raising no shortfall
func TestSelectReadyDownPasserHoldsItsGroup(t *testing.T) {
	cluster := newFakeCluster()
	for _, hostname := range []string{"a", "b", "c", "d"} {
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	}
	root := engineRootDict()
	root["phases"].([]any)[0].(map[string]any)["min_nodes"] = 4
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscoveryFor("SNST", "a", "b", "c", "d")
	discovered.Nodes[3].Launchability, discovered.Nodes[3].Reason = NonLaunchable, "state DOWN"
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), snst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 || !slices.Equal(selected.Withheld[0].Blockers, []string{"d"}) {
		t.Fatalf("select = %+v, want dom1 withheld on d", selected)
	}
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes: nothing is owed a launch", conditions)
	}
}

// the same shape with d excluded: an excluded member answers no "owes"
// question, so its own due-ness never withholds the group or raises
// insufficient_nodes once every counted member already passed
func TestSelectReadyExcludedDueMemberDoesNotWithholdOrRaise(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-c", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	root := engineRootDict()
	root["phases"].([]any)[0].(map[string]any)["min_nodes"] = 4
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "a", DatacenterNodeID: "d-a", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "b", DatacenterNodeID: "d-b", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "c", DatacenterNodeID: "d-c", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "d", DatacenterNodeID: "d-d", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable, Reason: "state DOWN"},
	}}
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), snst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Ready) != 1 || len(selected.Withheld) != 0 {
		t.Fatalf("select = %+v, want dom1 ready: a, b, and c already passed, and d's exclusion owes nothing", selected)
	}
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: an excluded member never raises it", conditions)
	}
}

// owner sanity check: the same shape as the no-member-due pin, but a
// member is genuinely due — the exclusion's shortfall still withholds and
// raises when somebody counted still owes the phase a launch
func TestSelectReadyDueMemberExcludedByAnyCauseStillRaises(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	dict := engineTwoPhaseDict()
	dict["phases"].([]any)[1].(map[string]any)["min_nodes"] = 4
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "MNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n3", DatacenterNodeID: "d-n3", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		// the missing member's exclusion cause is incidental — any cause
		// leaves n1..n3 due at MNST and short of quorum 4
		{NodeRef: NodeRef{Hostname: "n4", DatacenterNodeID: "d-n4", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable, Reason: "excluded"},
	}}
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 {
		t.Fatalf("select = %+v, want dom1 withheld: n1..n3 are all still due at MNST", selected)
	}
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient == nil || insufficient.Clearing() {
		t.Errorf("conditions = %+v, want insufficient_nodes raised: due members short with nothing coming", conditions)
	}
}

// the raise above clears when the group's shortfall past the excluded
// member is covered by a peer still in remediation within its repair
// window — coming, not gone
func TestSelectReadyDueMemberExcludedClearsWithAPeerInRemediation(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withRole("breakfix", "repairing")
	cluster.groups["repairing"] = "dom1"
	module := New(cluster.deps())
	dict := engineTwoPhaseDict()
	dict["phases"].([]any)[1].(map[string]any)["min_nodes"] = 4
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "MNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		// n3's exclusion cause is incidental to the rule; any cause applies
		{NodeRef: NodeRef{Hostname: "n3", DatacenterNodeID: "d-n3", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable, Reason: "excluded"},
	}}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		cluster.participation = nil
		cluster.seedParticipant("repairing", "dom1", workflow.Now(ctx).Add(-30*time.Minute))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		selected, conditions, selectErr := module.selectReady(ctx, tick, mnst, discovered)
		if selectErr != nil {
			return selectErr
		}
		if len(selected.Withheld) != 1 {
			return fmt.Errorf("select = %+v, want dom1 withheld waiting on the repair window", selected)
		}
		if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
			return fmt.Errorf("conditions = %+v, want no insufficient_nodes raise: repairing is still coming within its window", conditions)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// a prototype found insufficient_nodes firing every tick a group spent
// mid-run: every counted member is WAIT_RUNNING here, which is not due, so
// the gate must not read an in-flight test as a shortfall
func TestSelectReadyDoesNotWithholdAGroupMidRun(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	module, tick, phase := engineFixture(t, cluster)
	selected, conditions, err := module.selectReady(nil, tick, phase, engineDiscoveryFor("SNST", "n1", "n2"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Ready) != 1 || len(selected.Withheld) != 0 {
		t.Fatalf("select = %+v, want dom1 ready: both members are running SNST, nothing is due", selected)
	}
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: nothing counted owes SNST a launch while it runs", conditions)
	}
}

// a member parked at the prerequisite gate for a needs-review reason —
// canceled, or exhausted and never routed away — already owns the group's
// operator surface through group_needs_review; a second, standing
// insufficient_nodes over the same shortfall would duplicate that ask.
// Once the park resolves (the peer leaves the eligible list or moves), the
// ordinary shortfall rule reads the remaining due member on its own
func TestSelectReadyNeedsReviewParkSuppressesInsufficientNodesUntilResolved(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}

	// tick 1: n2's SNST run was canceled, which always needs review; SNST owns
	// that review, so MNST raises neither it nor a shortfall
	parkedTick := mustTick(t, module, spec)
	parked, parkedConditions, err := module.selectReady(nil, parkedTick, mnst, engineDiscoveryFor("MNST", "n1", "n2"))
	if err != nil {
		t.Fatalf("selectReady tick 1: %v", err)
	}
	if len(parked.Withheld) != 1 {
		t.Fatalf("select = %+v, want dom1 withheld on n2's canceled park", parked)
	}
	if review := conditionOf(parkedConditions, conditionGroupNeedsReview, "dom1"); review != nil && !review.Clearing() {
		t.Errorf("conditions = %+v, want no second review at MNST: SNST owns n2's park", parkedConditions)
	}
	if insufficient := conditionOf(parkedConditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: the park already owns the operator surface", parkedConditions)
	}

	// tick 2: an operator removes n2 from the eligible list; n1 alone is
	// still due at MNST, so the ordinary shortfall rule raises
	// insufficient_nodes again. A non-launchable n2 would stay parked: the
	// park outranks live state
	goneTick := mustTick(t, module, spec)
	gone, goneConditions, err := module.selectReady(nil, goneTick, mnst, engineDiscoveryFor("MNST", "n1"))
	if err != nil {
		t.Fatalf("selectReady tick 2: %v", err)
	}
	if len(gone.Withheld) != 1 {
		t.Fatalf("select = %+v, want dom1 still withheld: n1 is still due at MNST", gone)
	}
	if insufficient := conditionOf(goneConditions, conditionInsufficientNodes, "dom1"); insufficient == nil || insufficient.Clearing() {
		t.Errorf("conditions = %+v, want insufficient_nodes raised: n2 is gone, and n1's due shortfall is now the whole story", goneConditions)
	}
}

// an out-of-cohort member parked for review at this very phase — not the
// prerequisite — owns the same operator surface: n2's own MNST exhaustion
// has no declared route, so it stays parked rather than routing itself out,
// and a due n1 short of quorum must not also raise insufficient_nodes over it
func TestSelectReadyUnroutedExhaustionAtThisPhaseSuppressesInsufficientNodes(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module := New(cluster.deps())
	// engineTwoPhaseDict's MNST declares no on_fail edge, so an exhausted
	// MNST evidence never routes on its own — it stays parked for review
	dict := engineTwoPhaseDict()
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), mnst, engineDiscoveryFor("MNST", "n1", "n2"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 {
		t.Fatalf("select = %+v, want dom1 withheld: n1 is still due at MNST", selected)
	}
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: n2's unrouted exhaustion already owns the operator surface", conditions)
	}
}

// the same shape with n2 canceled at this phase instead of exhausted: a
// cancel always parks for review regardless of any declared route
func TestSelectReadyCanceledAtThisPhaseSuppressesInsufficientNodes(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), mnst, engineDiscoveryFor("MNST", "n1", "n2"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 {
		t.Fatalf("select = %+v, want dom1 withheld: n1 is still due at MNST", selected)
	}
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: n2's cancel park already owns the operator surface", conditions)
	}
}

// a resolving member whose run is in flight at an earlier phase is mid-launch
// the same as one running this phase: the walk's running read, not this
// phase's own evidence, is what counts it coming
func TestSelectReadyResolvingMemberRunningPrerequisiteCountsAsComing(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatal(err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatal(err)
	}
	discovered := &DiscoverResult{Phase: "MNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: Resolving, PlatformState: "ALLOCATED"},
	}}
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 {
		t.Fatalf("withheld = %+v, want dom1 held on n2", selected.Withheld)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("insufficient_nodes RAISED while n2 runs SNST: %q", c.Reason)
	}
}

// an exhaustion with a route to an awaited repair is coming once routed: a
// due peer short of quorum only because of it waits, its shortfall cleared
func TestSelectReadyRoutedExhaustionCountsAsComing(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	selected, conditions, err := module.selectReady(nil, mustTick(t, module, spec), snst, engineDiscoveryFor("SNST", "n1", "n2"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 {
		t.Fatalf("select = %+v, want dom1 withheld: n1 alone is short of quorum 2", selected)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise while n2 is routed to repair", conditions)
	}
}

// a drain does not silence a park: n2 canceled at SNST while someone else
// drains it there still gets SNST's one review, and MNST stays silent
func TestSelectReadyDrainedParkStillRaisesOneReview(t *testing.T) {
	root := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{},
		"bindings":    testBindings([]string{"screening", "multirack"}, []string{"healthy"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening", "suites": []any{"snst"},
				"grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "min_nodes": 1, "max_test_runs": 2,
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
	cluster := newFakeCluster().
		withRole("screening", "n2").withRole("multirack", "n1").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	cluster.launchabilityByHost["n2"] = Resolving
	for _, hostname := range []string{"n1", "n2"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
		cluster.groups[hostname] = "dom1"
		cluster.seedParticipant(hostname, "dom1", time.Time{})
	}
	result, err := runPipelineDict(New(cluster.deps()), nil, root, liveScope(t), false)
	if err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	if len(result.PhaseErrors) > 0 {
		t.Fatalf("PhaseErrors = %v, want none", result.PhaseErrors)
	}
	assertOneNoticePerIssue(t, cluster.sentConditions, "SNST", "n2")
}

// a drained member whose exhaustion routing is about to take is coming, not
// held by others: the shortfall must stay silent while routing acts
func TestSelectReadyDrainedRoutedExhaustionStaysSilent(t *testing.T) {
	cluster := newFakeCluster().withRole("snst_role", "n1", "n2").
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	for _, h := range []string{"n1", "n2"} {
		cluster.nodeIDs[h] = "d-" + h
		cluster.groups[h] = "dom1"
	}
	module, tick, snst, _ := twoRoleFixture(t, cluster)
	discovered := engineDiscoveryFor("SNST", "n1", "n2")
	discovered.Nodes[1].Launchability = Resolving
	_, conditions, err := module.selectReady(nil, tick, snst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("insufficient_nodes raised over n2's routed exhaustion: %+v", c)
	}
}

// the gate judges a stray owing this phase by the same live read reconcile
// takes in the same tick: broken or someone else's drain lets the shortfall
// raise, our lock or a move home keeps the group's quorum whole
func TestSelectReadyJudgesAStrayByItsLiveState(t *testing.T) {
	tests := []struct {
		name      string
		mark      func(*fakeCluster)
		wantHold  memberState
		wantRaise bool
	}{
		{"broken", func(f *fakeCluster) { f.bcmDown = map[string]string{"strayA": "manager reports the node down"} }, "", true},
		{"drained by others", func(f *fakeCluster) { f.launchabilityByHost["strayA"] = Resolving }, stateHeldByOthers, true},
		{"under our lock", func(f *fakeCluster) { f.lockedByHost["strayA"] = lockHolder{WorkflowID: "wf-1"} }, stateComing, false},
		{"due and launchable", func(*fakeCluster) {}, stateDue, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cluster := newFakeCluster().withRole("snst_role", "n1").withRole("mnst_role", "strayA")
			for _, h := range []string{"n1", "strayA"} {
				cluster.nodeIDs[h] = "d-" + h
				cluster.groups[h] = "dom1"
			}
			test.mark(cluster)
			module, tick, snst, _ := twoRoleFixture(t, cluster)
			selected, conditions, err := module.selectReady(nil, tick, snst, engineDiscoveryFor("SNST", "n1"))
			if err != nil {
				t.Fatalf("selectReady: %v", err)
			}
			held := len(selected.Withheld) == 1 && slices.Contains(selected.Withheld[0].Blockers, "strayA")
			if held != (test.wantHold != "") {
				t.Errorf("withheld = %+v, want strayA holding: %v", selected.Withheld, test.wantHold != "")
			}
			c := conditionOf(conditions, conditionInsufficientNodes, "dom1")
			if raised := c != nil && !c.Clearing(); raised != test.wantRaise {
				t.Errorf("insufficient_nodes = %+v, want raised: %v", c, test.wantRaise)
			}
			reconciled, _, err := module.reconcilePlacement(nil, tick, snst, engineDiscoveryFor("SNST", "n1"))
			if err != nil {
				t.Fatalf("reconcilePlacement: %v", err)
			}
			if test.wantHold == stateComing && (len(reconciled.Held) != 0 || len(reconciled.Moved) != 0) {
				t.Errorf("reconcile = %+v, want strayA left to our lock", reconciled)
			}
		})
	}
}

// one parked stray, one notice: the gate's group review at the phase it
// owes names it, and reconcile's stray review stays reserved for strays no
// group files
func TestParkedGroupedStrayRaisesOneReview(t *testing.T) {
	cluster := newFakeCluster().withRole("snst_role", "n1").withRole("mnst_role", "strayA").
		withTestStatus("st/snst", "d-strayA", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	for _, h := range []string{"n1", "strayA"} {
		cluster.nodeIDs[h] = "d-" + h
		cluster.groups[h] = "dom1"
	}
	module, tick, snst, _ := twoRoleFixture(t, cluster)
	_, gateConditions, err := module.selectReady(nil, tick, snst, engineDiscoveryFor("SNST", "n1"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	_, reconcileConditions, err := module.reconcilePlacement(nil, tick, snst, engineDiscoveryFor("SNST", "n1"))
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	var keys []string
	for _, c := range append(gateConditions, reconcileConditions...) {
		if c.Kind == conditionGroupNeedsReview && !c.Clearing() && slices.Contains(c.Hostnames, "strayA") {
			keys = append(keys, c.Group)
		}
	}
	if !slices.Equal(keys, []string{"dom1"}) {
		t.Errorf("strayA reviews raised on %v, want exactly the gate's dom1 review", keys)
	}
}

// stranded keeps every later phase silent at any depth: n3 owing SNST or MNST, with
// peers n1 and n2 already at WLST, is that phase's to name, so WLST raises no
// insufficient_nodes beside it either way
func TestSelectReadyStrandedAtAnyDepthKeepsLaterPhasesSilent(t *testing.T) {
	for _, owes := range []string{"SNST", "MNST"} {
		t.Run("owes "+owes, func(t *testing.T) {
			root := map[string]any{
				"name":     pipeline.E2ETouchlessPipelineTag,
				"bindings": testBindings([]string{"r1", "r2", "r3"}, []string{"healthy"}),
				"suites": map[string]any{
					"a": map[string]any{"script_name": "st", "workflow_name": "a"},
					"b": map[string]any{"script_name": "st", "workflow_name": "b"},
					"c": map[string]any{"script_name": "st", "workflow_name": "c"},
				},
				"phases": []any{
					map[string]any{
						"name": "SNST", "role": "r1", "suites": []any{"a"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 3, "max_test_runs": 2,
						"on_pass": map[string]any{"to": "MNST", "via": "move"},
					},
					map[string]any{
						"name": "MNST", "role": "r2", "suites": []any{"b"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 3, "max_test_runs": 2,
						"on_pass": map[string]any{"to": "WLST", "via": "move"},
					},
					map[string]any{
						"name": "WLST", "role": "r3", "suites": []any{"c"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 3, "max_test_runs": 2,
						"on_pass": map[string]any{"to_role": "healthy"},
					},
				},
			}
			cluster := newFakeCluster().withRole("r3", "n1", "n2")
			for _, h := range []string{"n1", "n2"} {
				cluster.withTestStatus("st/a", "d-"+h, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
				cluster.withTestStatus("st/b", "d-"+h, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
			}
			if owes == "SNST" {
				cluster.withRole("r1", "n3")
				cluster.withTestStatus("st/a", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
			} else {
				cluster.withRole("r2", "n3")
				cluster.withTestStatus("st/a", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
				cluster.withTestStatus("st/b", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
			}
			for _, h := range []string{"n1", "n2", "n3"} {
				cluster.nodeIDs[h] = "d-" + h
				cluster.groups[h] = "dom1"
			}
			module := New(cluster.deps())
			spec, err := module.resolveSpec(root)
			if err != nil {
				t.Fatalf("resolveSpec: %v", err)
			}
			selected, conditions := runSelectInWorkflow(t, module, spec, cluster,
				map[string]string{"n1": "dom1", "n2": "dom1", "n3": "dom1"}, "WLST", engineDiscoveryFor("WLST", "n1", "n2"))
			if len(selected.Withheld) != 1 {
				t.Errorf("withheld = %+v, want dom1 withheld at WLST", selected.Withheld)
			}
			if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
				t.Errorf("insufficient_nodes = %+v, want C silent while n3's own phase names it", c)
			}
		})
	}
}

// a member an operator moved to the graduation target while its walk still
// owes is handed off: never owed here, so the gate holds nothing on it and
// reconcile neither moves it nor writes or lists a hold for it
func TestHandedOffMemberIsNeitherHeldNorRecorded(t *testing.T) {
	cluster := newFakeCluster().withRole("snst_role", "n1").withRole("healthy", "n9")
	for _, h := range []string{"n1", "n9"} {
		cluster.nodeIDs[h] = "d-" + h
		cluster.groups[h] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(twoRoleDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	selected, _ := runSelectInWorkflow(t, module, spec, cluster, map[string]string{"n1": "dom1", "n9": "dom1"}, "SNST", engineDiscoveryFor("SNST", "n1"))
	for _, group := range selected.Withheld {
		if slices.Contains(group.Blockers, "n9") {
			t.Errorf("gate holds %s on n9: %+v", group.Group, group)
		}
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	result, _, err := module.reconcilePlacement(nil, mustTick(t, module, spec), snst, engineDiscoveryFor("SNST", "n1"))
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved)+len(result.Held)+len(cluster.recorded) != 0 {
		t.Errorf("reconcile = %+v recorded %+v, want n9 untouched", result, cluster.recorded)
	}
}

// the group review is a grouped parked stray's one notice, so it carries the
// operator's resolution menu, override_run included: the park has a run here
func TestParkedGroupedStrayReviewCarriesTheResolutionMenu(t *testing.T) {
	cluster := newFakeCluster().withRole("snst_role", "n1").withRole("mnst_role", "strayA").
		withTestStatus("st/snst", "d-strayA", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	for _, h := range []string{"n1", "strayA"} {
		cluster.nodeIDs[h] = "d-" + h
		cluster.groups[h] = "dom1"
	}
	module, tick, snst, _ := twoRoleFixture(t, cluster)
	_, conditions, err := module.selectReady(nil, tick, snst, engineDiscoveryFor("SNST", "n1"))
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	review := conditionOf(conditions, conditionGroupNeedsReview, "dom1")
	if review == nil || review.Clearing() {
		t.Fatalf("review = %+v, want dom1's review raised for strayA", review)
	}
	for _, want := range []string{
		"strayA (in role mnst_role) away from the phase's role",
		"• move strayA physically to the declared failure destination — its intake takes over",
		strings.TrimPrefix(operatorResolutionMenu(snst, "dom1", "strayA", true), "resolve by one of:\n"),
	} {
		if !strings.Contains(review.Reason, want) {
			t.Errorf("review reason = %q, want it to say %q", review.Reason, want)
		}
	}
	if strings.Contains(review.Reason, "no failure route") {
		t.Errorf("review reason = %q, want no claim of a missing failure route for a node outside the role", review.Reason)
	}
}

// a member that passed here and went unlaunchable owes the next phase, so
// its exclusion is that phase's fact: this gate thins nothing over it
func TestSelectReadyKeysASettledMembersExclusionAtThePhaseItOwes(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2", "n3").
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
		cluster.groups[hostname] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscoveryFor("MNST", "n1", "n2", "n3")
	discovered.Nodes[0].Launchability = NonLaunchable
	_, conditions, err := module.selectReady(nil, mustTick(t, module, spec), mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if thinned := conditionOf(conditions, conditionCohortThinned, "dom1"); thinned != nil {
		t.Errorf("conditions = %+v, want no cohort_thinned at MNST over n1, which owes WLST", conditions)
	}
}

// a member parked here that live state bars from the launch is still the
// group's one review subject, so the gate names it and raises no shortfall
// beside it
func TestSelectReadyReviewsAnExcludedParkInsteadOfAShortfall(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2", "n3").
		withTestStatus("st/mnst", "d-n3", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
		cluster.groups[hostname] = "dom1"
	}
	dict := engineThreePhaseDict()
	dict["phases"].([]any)[1].(map[string]any)["min_nodes"] = 3
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscoveryFor("MNST", "n1", "n2", "n3")
	discovered.Nodes[2].Launchability = NonLaunchable
	_, conditions, err := module.selectReady(nil, mustTick(t, module, spec), mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if review := reviewConditionFor(conditions, "dom1"); review == nil || review.Clearing() || !slices.Equal(review.Hostnames, []string{"n3"}) {
		t.Errorf("conditions = %+v, want the gate's review naming n3", conditions)
	}
	if scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes beside n3's park", conditions)
	}
}

// a member back from breakfix after its wait ran out stays ignored as
// overdue: it is never taken back, launched or counted, its return records
// once, and its participant_overdue stands until it leaves the eligible list
func TestRunPipelineLateReturnStaysOverdue(t *testing.T) {
	const late = "excluded: returned late, not taken back"
	// n2 is a due peer at SNST's quorum of 2, so dom1's count shows n1 is never counted
	cluster := newFakeCluster().
		withRole("breakfix", "n1").withRole("screening", "n2").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.groups["n1"], cluster.groups["n2"], cluster.nodeIDs["n2"] = "dom1", "dom1", "d-n2"
	module := New(cluster.deps())
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		now := workflow.Now(ctx)
		cluster.seedParticipant("n1", "dom1", now.Add(-3*time.Hour))
		entered := now.Add(-3*time.Hour + time.Minute)
		cluster.remediationByHostname = map[string]remediationEvents{"n1": {EnteredAt: entered}}
		tick := func(name string) error {
			result, err := runPipelineDict(module, ctx, engineTwoPhaseDict(), liveScope(t), false)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			if len(result.PhaseErrors) > 0 {
				return fmt.Errorf("%s: phase errors %v", name, result.PhaseErrors)
			}
			return nil
		}
		standing := func() bool {
			return slices.ContainsFunc(cluster.notifyStore.raisedNotifications, func(row pipeline.RaisedPipelineNotification) bool {
				return row.NotificationKey == "participant_overdue/SNST/dom1"
			})
		}
		if err := tick("in repair"); err != nil {
			return err
		}
		if !standing() {
			return fmt.Errorf("in repair: raised = %+v, want participant_overdue standing for dom1", cluster.notifyStore.raisedNotifications)
		}

		// n1 comes back to screening an hour and more past its wait
		cluster.roleMembers["breakfix"] = nil
		cluster.withRole("screening", "n1")
		cluster.remediationByHostname = map[string]remediationEvents{"n1": {EnteredAt: entered, ExitedAt: now}}
		posted, written := len(cluster.sentConditions), len(cluster.recorded)
		for _, name := range []string{"returned", "returned again"} {
			if err := tick(name); err != nil {
				return err
			}
			if !standing() {
				return fmt.Errorf("%s: raised = %+v, want participant_overdue still standing", name, cluster.notifyStore.raisedNotifications)
			}
		}
		for _, condition := range cluster.sentConditions[posted:] {
			if condition.Kind != conditionParticipantOverdue && slices.Contains(condition.Hostnames, "n1") {
				return fmt.Errorf("sent %+v, want no notice naming n1 for a late return", condition)
			}
			if condition.Kind == conditionInsufficientNodes && !condition.Clearing() && !slices.Equal(condition.Hostnames, []string{"n2"}) {
				return fmt.Errorf("sent %+v, want dom1 short on n2 alone", condition)
			}
		}
		if !slices.ContainsFunc(cluster.sentConditions[posted:], func(c NotificationCondition) bool { return c.Kind == conditionInsufficientNodes }) {
			return fmt.Errorf("sent %+v, want dom1 short: n1 back in screening must not count", cluster.sentConditions[posted:])
		}
		if launched := cluster.launched(); len(launched) != 0 || len(cluster.moved) != 0 {
			return fmt.Errorf("launched = %v moved = %+v, want n1 neither launched nor routed", launched, cluster.moved)
		}
		returned := slices.DeleteFunc(slices.Clone(cluster.recorded[written:]), func(record PlannedAction) bool {
			return !slices.ContainsFunc(record.Nodes, func(node NodeRef) bool { return node.Hostname == "n1" })
		})
		if len(returned) != 1 || returned[0].Reason != late {
			return fmt.Errorf("recorded %+v for n1 across two ticks, want one %q row", returned, late)
		}

		// an operator removes n1 from the eligible list: the notice clears
		cluster.roleMembers["screening"] = nil
		if err := tick("removed"); err != nil {
			return err
		}
		if standing() {
			return fmt.Errorf("removed: raised = %+v, want participant_overdue cleared", cluster.notifyStore.raisedNotifications)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// removalShape is one standing notice about n2 and the cluster that raises it
type removalShape struct {
	key   string
	setup func(cluster *fakeCluster) map[string]any
}

// removalShapes stand up each posted kind naming n2 beside a settled n1;
// both carry run rows, which nominate a member whatever its placement
func removalShapes() map[string]removalShape {
	passed := nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}
	return map[string]removalShape{
		"group_needs_review": {key: "group_needs_review/SNST/dom1", setup: func(cluster *fakeCluster) map[string]any {
			cluster.withRole("screening", "n1", "n2").
				withTestStatus("st/snst", "d-n1", passed).
				withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
			return engineTwoPhaseDict()
		}},
		"insufficient_nodes": {key: "insufficient_nodes/SNST/dom1", setup: func(cluster *fakeCluster) map[string]any {
			cluster.withRole("screening", "n1", "n2").
				withTestStatus("st/snst", "d-n1", passed).
				withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
			dict := engineTwoPhaseDict()
			dict["phases"].([]any)[0].(map[string]any)["min_nodes"] = 3
			return dict
		}},
		"participant_overdue": {key: "participant_overdue/SNST/dom1", setup: func(cluster *fakeCluster) map[string]any {
			cluster.withRole("screening", "n1").withRole("breakfix", "n2").
				withTestStatus("st/snst", "d-n1", passed).
				withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
			return engineTwoPhaseDict()
		}},
	}
}

// runRemovals stands each shape's notice up, removes n2 the given way, and
// wants the notice cleared by the next tick
func runRemovals(t *testing.T, remove func(cluster *fakeCluster)) {
	t.Helper()
	shapes := removalShapes()
	for _, kind := range slices.Sorted(maps.Keys(shapes)) {
		t.Run(kind, func(t *testing.T) {
			shape := shapes[kind]
			cluster := newFakeCluster()
			cluster.groups["n1"], cluster.groups["n2"] = "dom1", "dom1"
			dict := shape.setup(cluster)
			module := New(cluster.deps())
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()
			testWf := func(ctx workflow.Context) error {
				cluster.seedParticipant("n1", "dom1", workflow.Now(ctx).Add(-3*time.Hour))
				cluster.seedParticipant("n2", "dom1", workflow.Now(ctx).Add(-3*time.Hour))
				standing := func() bool {
					return slices.ContainsFunc(cluster.notifyStore.raisedNotifications, func(row pipeline.RaisedPipelineNotification) bool {
						return row.NotificationKey == shape.key
					})
				}
				for _, stage := range []string{"standing", "removed"} {
					if stage == "removed" {
						remove(cluster)
					}
					result, err := runPipelineDict(module, ctx, dict, liveScope(t), false)
					if err != nil {
						return fmt.Errorf("%s: %w", stage, err)
					}
					if len(result.PhaseErrors) > 0 {
						return fmt.Errorf("%s: phase errors %v", stage, result.PhaseErrors)
					}
					if want := stage == "standing"; standing() != want {
						return fmt.Errorf("%s: raised = %+v, want %s standing %v", stage, cluster.notifyStore.raisedNotifications, shape.key, want)
					}
				}
				return nil
			}
			env.RegisterWorkflow(testWf)
			env.ExecuteWorkflow(testWf)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// dropFromPlacement takes n2 out of every role's placement
func dropFromPlacement(cluster *fakeCluster) {
	for role, members := range cluster.roleMembers {
		cluster.roleMembers[role] = slices.DeleteFunc(members, func(h string) bool { return h == "n2" })
	}
}

// a node leaving the eligible list is no longer placed, however many runs
// name it, so every notice about it clears through its decider going quiet
func TestRunPipelineEligibleRemovalClearsNotices(t *testing.T) {
	runRemovals(t, dropFromPlacement)
}

// a node leaving the cluster drops out of placement and the registry alike,
// and its notices clear the same way
func TestRunPipelineClusterDepartureClearsNotices(t *testing.T) {
	runRemovals(t, func(cluster *fakeCluster) {
		dropFromPlacement(cluster)
		delete(cluster.nodeIDs, "n2")
	})
}

// the group index files every member under its label once, in hostname order
func TestPhaseMembersIndexFilesEveryGroup(t *testing.T) {
	const domains, perDomain = 555, 18
	members := &phaseMembers{facts: map[string]memberFacts{}, refs: map[string]NodeRef{}}
	for i := range domains * perDomain {
		hostname := fmt.Sprintf("node-%05d", i)
		// filed in reverse so sorted order cannot come from insertion order
		group := fmt.Sprintf("dom%03d", domains-1-i/perDomain)
		members.facts[hostname] = memberFacts{Hostname: hostname, Group: group}
	}
	members.facts["bare"] = memberFacts{Hostname: "bare"}
	all := members.all()
	if len(all) != domains*perDomain+1 || !slices.IsSortedFunc(all, func(a, b memberFacts) int { return strings.Compare(a.Hostname, b.Hostname) }) {
		t.Fatalf("all() = %d members, want every member in hostname order", len(all))
	}
	for d := range domains {
		group := fmt.Sprintf("dom%03d", d)
		got := members.inGroup(group)
		if len(got) != perDomain || !slices.IsSorted(got) {
			t.Fatalf("inGroup(%s) = %v, want %d sorted members", group, got, perDomain)
		}
		for _, hostname := range got {
			if members.facts[hostname].Group != group {
				t.Fatalf("inGroup(%s) holds %s filed under %s", group, hostname, members.facts[hostname].Group)
			}
		}
	}
	if got := members.inGroup("absent"); got == nil || len(got) != 0 {
		t.Errorf("inGroup(absent) = %#v, want an empty list", got)
	}
	if got := members.inGroup(""); !slices.Equal(got, []string{"bare"}) {
		t.Errorf("inGroup(\"\") = %v, want the unlabeled member", got)
	}
	// a caller owns its copy
	first := members.inGroup("dom000")
	first[0] = "mutated"
	if again := members.inGroup("dom000"); again[0] == "mutated" {
		t.Errorf("inGroup handed out the index's own slice")
	}
}

// a write to a member the build never located would add a key that no scan
// of the sorted hostnames visits
func TestPhaseMembersSetFactsRefusesAnUnlocatedMember(t *testing.T) {
	t.Parallel()
	members := &phaseMembers{facts: map[string]memberFacts{"a": {Hostname: "a"}}}
	if err := members.setFacts("ghost", memberFacts{Hostname: "ghost"}); err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Errorf("setFacts(ghost) = %v, want a refusal naming the member", err)
	}
	if _, added := members.facts["ghost"]; added {
		t.Errorf("facts hold ghost after the refusal, want it left out")
	}
}

// the peer mark lands after the build judged the member, so the verdict
// cached before it must give way to one judged on the marked facts
func TestPhaseMembersSetFactsDropsTheCachedVerdict(t *testing.T) {
	t.Parallel()
	spec := memberStateSpec(t)
	a, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	b, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	r1, err := spec.roleFor("r1")
	if err != nil {
		t.Fatalf("roleFor: %v", err)
	}
	behind := memberFacts{Hostname: "n3", Group: "dom1", Located: &r1, Walk: owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}}
	members := &phaseMembers{phase: b, facts: map[string]memberFacts{"n3": behind}}
	before, err := members.verdict(spec, "n3")
	if err != nil {
		t.Fatalf("verdict: %v", err)
	}
	if before.State == stateStranded {
		t.Fatalf("verdict before the mark = %+v, want anything but stranded", before)
	}
	behind.PeerPassedOn = true
	if err = members.setFacts("n3", behind); err != nil {
		t.Fatalf("setFacts: %v", err)
	}
	after, err := members.verdict(spec, "n3")
	if err != nil {
		t.Fatalf("verdict: %v", err)
	}
	if after.State != stateStranded {
		t.Errorf("verdict after the mark = %+v, want stranded behind its group", after)
	}
}

// a writer that moves a member between groups drops the index, so the next
// reader sees the new filing
func TestPhaseMembersReindexAfterRegrouping(t *testing.T) {
	members := &phaseMembers{facts: map[string]memberFacts{
		"a": {Hostname: "a", Group: "g1"},
		"b": {Hostname: "b", Group: "g1"},
	}}
	if got := members.inGroup("g1"); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("inGroup(g1) = %v, want a and b", got)
	}
	f := members.facts["b"]
	f.Group = "g2"
	members.facts["b"] = f
	members.reindex()
	if got := members.inGroup("g1"); !slices.Equal(got, []string{"a"}) {
		t.Errorf("inGroup(g1) = %v after regrouping, want a", got)
	}
	if got := members.inGroup("g2"); !slices.Equal(got, []string{"b"}) {
		t.Errorf("inGroup(g2) = %v after regrouping, want b", got)
	}
}
