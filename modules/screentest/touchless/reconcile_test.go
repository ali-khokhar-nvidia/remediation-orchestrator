// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// planStray classifies with nomination's own answerer, so a test can never
// plan a stray from a verdict nomination would not reach
func planStray(spec *pipelineSpec, phase phaseSpec, stray strayFacts, now time.Time) ([]PlannedAction, []NotificationCondition, strayVerdict, error) {
	verdict, err := classifyMember(spec, phase, stray.Member, now)
	if err != nil {
		return nil, nil, "", err
	}
	stray.Verdict = verdict
	return planStrayActions(phase, stray)
}

func reconcileRootDict() map[string]any {
	return map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}},
		"bindings":    testBindings([]string{"screening", "multirack"}, []string{"breakfix", "healthy"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suites": []any{"snst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "move"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "WLST", "role": "multirack",
				"suites": []any{"wlst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
}

func reconcileFixture(t *testing.T, cluster *fakeCluster) (*Module, *TickContext, phaseSpec) {
	t.Helper()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(reconcileRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	return module, mustTick(t, module, spec), phase
}

// strayOf registers a node in another role with run participation
// nominating it; what the stray owes re-derives from its status evidence
func (f *fakeCluster) strayOf(hostname, role string) *fakeCluster {
	f.withRole(role, hostname)
	f.nodeIDs[hostname] = "d-" + hostname
	return f.seedParticipant(hostname, "dom1", time.Time{})
}

// grouplessStrayOf is strayOf with no group on its run row or its live
// classification, so no gate files it and reconcile owns its review
func (f *fakeCluster) grouplessStrayOf(hostname, role string) *fakeCluster {
	f.withRole(role, hostname)
	f.nodeIDs[hostname] = "d-" + hostname
	f.groups[hostname] = ""
	return f.seedParticipant(hostname, "", time.Time{})
}

func TestReconcilePlacementMovesStrandedStrays(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module, spec, phase := reconcileFixture(t, cluster)

	result, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 1 || result.Moved[0] != "n9" || len(result.Held) != 0 {
		t.Fatalf("result = %+v, want n9 moved: its story claims SNST work and nothing owns it elsewhere", result)
	}
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "screening" || cluster.moved[0].Hostnames[0] != "n9" {
		t.Errorf("moves = %+v, want n9 relocated to the phase's role", cluster.moved)
	}
	movedRecords := 0
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionMovedToNextPhaseReservation {
			movedRecords++
			if record.Nodes[0].DatacenterNodeID != "d-n9" || record.NextPhase != "SNST" {
				t.Errorf("moved record = %+v, want it keyed on n9 toward SNST", record)
			}
		}
	}
	if movedRecords != 1 {
		t.Errorf("moved records = %d, want exactly one: the record follows the move it proves", movedRecords)
	}
}

func TestReconcilePlacementHoldsOccupiedStrays(t *testing.T) {
	tests := []struct {
		name   string
		mark   func(*fakeCluster)
		reason string
	}{
		{"resolving stray", func(f *fakeCluster) { f.launchabilityByHost["n9"] = Resolving }, "held elsewhere"},
		{"locked stray its platform also holds", func(f *fakeCluster) {
			f.launchabilityByHost["n9"] = Resolving
			f.lockedByHost["n9"] = lockHolder{WorkflowID: "wf-1"}
		}, "locked by run wf-1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := newFakeCluster().
				strayOf("n9", "multirack")
			tt.mark(cluster)
			module, spec, phase := reconcileFixture(t, cluster)

			result, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"})
			if err != nil {
				t.Fatalf("reconcilePlacement: %v", err)
			}
			if len(result.Held) != 1 || result.Held[0] != "n9" || len(result.Moved) != 0 {
				t.Fatalf("result = %+v, want n9 held: its occupant owns it right now", result)
			}
			if len(cluster.moved) != 0 {
				t.Errorf("moves = %+v, want none: a held stray is never moved", cluster.moved)
			}
			if len(cluster.recorded) != 1 || cluster.recorded[0].TransitionType != pipeline.NodeTransitionPhaseSkipped ||
				!strings.Contains(cluster.recorded[0].Reason, tt.reason) {
				t.Fatalf("records = %+v, want one hold observation naming the cause", cluster.recorded)
			}
			// the observation is delta-thinned: restating it next tick writes nothing
			if _, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"}); err != nil {
				t.Fatalf("second reconcilePlacement: %v", err)
			}
			if len(cluster.recorded) != 1 {
				t.Errorf("records after restatement = %d, want still one: one fact, one row", len(cluster.recorded))
			}
		})
	}
}

func TestReconcilePlacementLeavesMidTestStrays(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	module, spec, phase := reconcileFixture(t, cluster)
	// begin_tick's own mint already logged; only the primitive's effects matter here
	cluster.calls = nil

	result, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 0 || len(result.Held) != 0 || len(cluster.calls) != 0 {
		t.Errorf("result = %+v calls = %v, want nothing: the run owns the node until it settles", result, cluster.calls)
	}
}

// a handoff role the hold policy never waits for: occupants record as
// written off, promising no return — the class the template keys on its
// unhealthy reservation
func TestReconcilePlacementRecordsUnhealthyHandoffOccupants(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "breakfix")
	module, spec, phase := reconcileFixture(t, cluster)
	spec.spec.roles["breakfix"] = role{class: roleClassUnhealthyFailure}

	result, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Held) != 0 || len(cluster.moved) != 0 {
		t.Fatalf("result = %+v, want n9 neither held nor moved: nothing here waits on a write-off", result)
	}
	if len(cluster.recorded) != 1 || cluster.recorded[0].TransitionType != pipeline.NodeTransitionRoutedToUnhealthy {
		t.Errorf("recorded = %+v, want the unhealthy class, not a generic hold", cluster.recorded)
	}
}

// reconcileInWorkflow runs one reconcile pass inside a workflow, so a repair
// occupant's wait reads a real clock; every participant's repair window
// opens at the workflow's start, as participation stamps it
func reconcileInWorkflow(t *testing.T, module *Module, tick *TickContext, cluster *fakeCluster, phase phaseSpec) *ReconcileResult {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	var result *ReconcileResult
	testWf := func(ctx workflow.Context) error {
		for hostname, participant := range tick.participation {
			participant.RepairWindowStart = workflow.Now(ctx)
			tick.participation[hostname] = participant
		}
		var err error
		result, _, err = module.reconcilePlacement(ctx, tick, phase, &DiscoverResult{Phase: phase.Name})
		return err
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	return result
}

// a repair role's occupant inside its wait is coming: reconcile never moves
// it, and its transit stays on the record while work here remains
func TestReconcilePlacementRecordsRepairOccupantsInsideTheirWait(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "breakfix").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module, tick, phase := reconcileFixture(t, cluster)

	result := reconcileInWorkflow(t, module, tick, cluster, phase)
	if len(result.Moved)+len(cluster.moved) != 0 {
		t.Errorf("result = %+v, want n9 never moved out of its repair", result)
	}
	if len(cluster.recorded) != 1 || !strings.Contains(cluster.recorded[0].Reason, "held elsewhere: in role breakfix") {
		t.Errorf("records = %+v, want the transit row naming the repair role", cluster.recorded)
	}
}

func TestReconcilePlacementIgnoresAccountedStrays(t *testing.T) {
	// settled evidence in a repair handoff role is exactly where routing
	// puts it — accounted, nothing to observe; an unregistered stray is dropped
	cluster := newFakeCluster().
		strayOf("n9", "breakfix").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withRole("multirack", "ghost")
	module, tick, phase := reconcileFixture(t, cluster)

	result := reconcileInWorkflow(t, module, tick, cluster, phase)
	if len(result.Moved)+len(result.Held)+len(result.Actions) != 0 {
		t.Errorf("result = %+v, want nothing: both absences are accounted for", result)
	}
}

// an exhausted group-less stray in a testing role gets its owed phase's
// failure record and a needs-review raise of its own, and no hold row beside
// it: the settled verdict is the node's one story, and a hold row would
// alternate with it
func TestReconcilePlacementExhaustedTestingRoleStrayFailsInPlace(t *testing.T) {
	cluster := newFakeCluster().
		grouplessStrayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2, RunsByEvent: map[history.EventType]int{EventFailed: 2}})
	module, spec, phase := reconcileFixture(t, cluster)

	result, conditions, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Held) != 1 || result.Held[0] != "n9" || len(cluster.moved) != 0 {
		t.Fatalf("result = %+v, want n9 held in place: reconcile records, an operator routes", result)
	}
	if len(cluster.recorded) != 1 ||
		cluster.recorded[0].TransitionType != pipeline.NodeTransitionPhaseFailed ||
		cluster.recorded[0].Reason != "failed SNST; exhausted: 2 failures in 2 runs (cap 2)" {
		t.Fatalf("records = %+v, want exactly the failure verdict, no hold row beside it", cluster.recorded)
	}
	if story := cluster.stories["d-n9"]; story.Transition != pipeline.NodeTransitionPhaseFailed {
		t.Errorf("story = %+v, want the failure as the node's lasting story", story)
	}
	// action_failed is data-only and never clears: a clean pass raises nothing;
	// the merge is what the flush sends, the raise outranking the label's clear
	conditions = mergeConditionsByKey(conditions)
	if len(conditions) != 1 || conditions[0].Kind != conditionGroupNeedsReview ||
		conditions[0].Group != strayReviewLabel ||
		conditions[0].Phase != "SNST" || len(conditions[0].Hostnames) != 1 || conditions[0].Hostnames[0] != "n9" {
		t.Errorf("conditions = %+v, want one review raise on the reserved stray label naming the node and its failing phase", conditions)
	}

	// second tick: the failure restates and the delta rule thins it — one
	// fact, one row, nothing to ping-pong with
	if _, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"}); err != nil {
		t.Fatalf("second reconcilePlacement: %v", err)
	}
	if len(cluster.recorded) != 1 {
		t.Errorf("records after restatement = %d, want still one: one fact, one row", len(cluster.recorded))
	}
}

// two group-less exhausted strays in the same tick share the reserved review
// key: the flush is the one owner that merges same-key conditions, so both
// reasons must survive to the sent condition, not just the first stray's
func TestReconcilePlacementTwoStraysPreserveBothReasonsThroughFlush(t *testing.T) {
	cluster := newFakeCluster().
		grouplessStrayOf("n8", "multirack").
		grouplessStrayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n8", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module, tick, phase := reconcileFixture(t, cluster)

	_, conditions, err := module.reconcilePlacement(nil, tick, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	result, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: conditions}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Raised) != 1 {
		t.Fatalf("raised = %+v, want the two strays merged onto one sent key", result.Raised)
	}
	sent := cluster.sentConditions[0]
	if !slices.Contains(sent.Hostnames, "n8") || !slices.Contains(sent.Hostnames, "n9") {
		t.Fatalf("sent = %+v, want both strays' hostnames merged", sent)
	}
	if !strings.Contains(sent.Reason, "n8") || !strings.Contains(sent.Reason, "n9") {
		t.Errorf("reason = %q, want both strays' reasons preserved, not just the first stray's", sent.Reason)
	}
}

// the failure verdict lands even when the node's recorded story sits at a
// later phase's hold: a hold says where the node waits, not how far it got,
// so it must not swallow the verdict the owed phase writes
func TestReconcilePlacementExhaustedStrayFailureNotSupersededByLaterHold(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.stories["d-n9"] = RecordedStory{
		Transition: pipeline.NodeTransitionPhaseSkipped,
		Phase:      "WLST",
		Status:     pipeline.PhaseStatusSkipped,
		Reason:     "waiting on 1 member(s)",
	}
	module, spec, phase := reconcileFixture(t, cluster)

	if _, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"}); err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	failures := 0
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionPhaseFailed {
			failures++
		}
	}
	if failures != 1 {
		t.Errorf("failure records = %d (%+v), want the verdict recorded past the later-phase hold", failures, cluster.recorded)
	}
}

// a registered occupant of a later testing role with no pipeline history at
// all is the entry phase's to pull back: left alone it would hold its found
// role's domain on an unrun prerequisite forever. A reset node reads the
// same way and belongs at entry for the same reason
func TestReconcilePlacementPullsHistorylessOccupantsToEntry(t *testing.T) {
	cluster := newFakeCluster().withRole("multirack", "n9")
	cluster.nodeIDs["n9"] = "d-n9"
	module, spec, phase := reconcileFixture(t, cluster)

	result, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 1 || result.Moved[0] != "n9" {
		t.Fatalf("result = %+v, want n9 pulled back to where first runs start", result)
	}
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "screening" {
		t.Errorf("moves = %+v, want n9 relocated to the entry phase's role", cluster.moved)
	}
}

// only the entry phase claims history-less occupants, and handoff roles are
// never reclaimed: a later phase's reconcile leaves both alone
func TestReconcilePlacementHistorylessOccupantsAreEntryPhaseBusiness(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n9").withRole("breakfix", "n8")
	cluster.nodeIDs["n9"] = "d-n9"
	cluster.nodeIDs["n8"] = "d-n8"
	module, spec, _ := reconcileFixture(t, cluster)
	later, err := spec.spec.phaseByName("WLST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	// begin_tick's own mint already logged; only the primitive's effects matter here
	cluster.calls = nil

	result, _, err := module.reconcilePlacement(nil, spec, later, &DiscoverResult{Phase: "WLST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved)+len(result.Held)+len(cluster.calls) != 0 {
		t.Errorf("result = %+v calls = %v, want nothing: WLST owns neither occupant", result, cluster.calls)
	}

	entry, err := spec.spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	if _, _, err := module.reconcilePlacement(nil, spec, entry, &DiscoverResult{Phase: "SNST"}); err != nil {
		t.Fatalf("entry reconcilePlacement: %v", err)
	}
	for _, call := range cluster.calls {
		if strings.Contains(call, "n8") {
			t.Errorf("call %q touches the handoff occupant; handoff roles are never reclaimed", call)
		}
	}
}

func TestReconcilePlacementResumesStaleOwnedQuiesces(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	cluster.engineQuiesced = []string{"n1", "n2"}
	cluster.engineQuiescedTo = map[string]string{"n1": "screening", "n2": "screening"}
	module, spec, phase := reconcileFixture(t, cluster)
	discovered := engineDiscovery("n1", "n2")

	result, _, err := module.reconcilePlacement(nil, spec, phase, discovered)
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	resumed := 0
	for _, call := range cluster.calls {
		if call == "resume:n1" {
			resumed++
		}
		if strings.Contains(call, "n2") {
			t.Errorf("call %q touches n2, whose test still runs; its quiesce is not stale", call)
		}
	}
	if resumed != 1 {
		t.Errorf("calls = %v, want n1's stale quiesce lifted exactly once", cluster.calls)
	}
	if len(result.Actions) == 0 {
		t.Errorf("actions = %+v, want the resume in the reconcile plan", result.Actions)
	}
}

// RunningAnywhere gates the resume by any phase in the chain, not the owed
// phase alone: MNST is unrouted-exhausted here (what n1 owes), but WLST's
// run still owns the node, so the stale-looking quiesce is not stale
func TestReconcilePlacementDefersOwnQuiesceResumeForALaterPhaseRun(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/wlst", "d-n1", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	cluster.engineQuiesced = []string{"n1"}
	cluster.engineQuiescedTo = map[string]string{"n1": "screening"}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName SNST: %v", err)
	}
	tick := mustTick(t, module, spec)

	if _, _, err := module.reconcilePlacement(nil, tick, snst, engineDiscoveryFor("SNST", "n1")); err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	for _, call := range cluster.calls {
		if call == "resume:n1" {
			t.Errorf("calls = %v, want the resume deferred while WLST's run is in flight", cluster.calls)
		}
	}
}

func TestReconcilePlacementDryRunPlansWithoutActing(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module, spec, phase := reconcileFixture(t, cluster)
	// begin_tick's own mint already logged; only the primitive's effects matter here
	cluster.calls = nil

	result, _, err := module.reconcilePlacement(nil, dryTick(t, module, spec.spec), phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Actions) == 0 || len(result.Moved) != 1 {
		t.Fatalf("result = %+v, want the move planned and reported", result)
	}
	if len(cluster.calls) != 0 || len(cluster.recorded) != 0 {
		t.Errorf("calls = %v records = %v, want zero mutations on a dry run", cluster.calls, cluster.recorded)
	}
}

// two phases sharing one role never reconcile each other's cohorts: the
// shared role is not "beyond" either of them
func TestScanRoleOccupantsSplitsTestingAndHandoffs(t *testing.T) {
	cluster := newFakeCluster()
	cluster.roleMembers = map[string][]string{
		"screening": {"s1"}, "multirack": {"m1"}, "breakfix": {"b1"}, "healthy": {"h1"},
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(reconcileRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	occupants, handoffs, err := scanRoleOccupants(spec, "screening", cluster.roleMembers)
	if err != nil {
		t.Fatalf("scanRoleOccupants: %v", err)
	}
	if occupants["m1"] != "multirack" || handoffs["m1"] {
		t.Errorf("occupants = %v handoffs = %v, want the other phase's role scanned as testing", occupants, handoffs)
	}
	if occupants["b1"] != "breakfix" || !handoffs["b1"] || occupants["h1"] != "healthy" || !handoffs["h1"] {
		t.Errorf("occupants = %v handoffs = %v, want the routing destinations marked handoffs", occupants, handoffs)
	}
	if _, claimed := occupants["s1"]; claimed {
		t.Errorf("occupants = %v, want the phase's own role never scanned", occupants)
	}

	engineSpec, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	shared, sharedHandoffs, err := scanRoleOccupants(engineSpec, "screening", cluster.roleMembers)
	if err != nil {
		t.Fatalf("scanRoleOccupants: %v", err)
	}
	// the finish-in-place terminal keeps screening a testing role: the
	// shared role is never beyond itself, so its occupant stays unclaimed
	if _, claimed := shared["s1"]; claimed || sharedHandoffs["s1"] {
		t.Errorf("occupants = %v, want the shared role absent", shared)
	}
}

// records cannot affect decisions: participation (run evidence) nominates
// the stray, and the evidence walk finds it advanced past this phase, so
// nothing moves it back regardless of what any lost or lagging record said
func TestReconcilePlacementEvidenceAdvancedStrayLeftAlone(t *testing.T) {
	// the node passed SNST and sits in a later role; a lost MOVED record is
	// invisible here by construction
	cluster := newFakeCluster().
		strayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module, spec, phase := reconcileFixture(t, cluster)

	result, _, err := module.reconcilePlacement(nil, spec, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 0 || len(cluster.moved) != 0 {
		t.Errorf("result = %+v moved = %v, want nothing: the record lags, the evidence leads", result, cluster.moved)
	}
}

// a rejected stale-drain lift quarantines its batch like any effect failure;
// the next tick replans it — no special-casing for resumes. The rejection is
// result data, never the primitive's error: erroring would drop the
// conditions the rest of the reconcile still owes the flush
func TestReconcilePlacementRejectedResumeQuarantines(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	cluster.engineQuiesced = []string{"n1"}
	cluster.engineQuiescedTo = map[string]string{"n1": "screening"}
	cluster.resumeErr = &rejectedNodes{op: "resume", rejected: []string{"n1"}, reasons: map[string]string{"n1": "state unchanged (IDLE+DRAIN)"}}
	module, spec, phase := reconcileFixture(t, cluster)

	result, _, err := module.reconcilePlacement(nil, spec, phase, engineDiscovery("n1"))
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Errors) != 1 || !strings.Contains(result.Errors[0], "rejected") {
		t.Fatalf("result errors = %v, want the rejection surfaced as reconcile data", result.Errors)
	}
}

// the stray review raises on the reserved label and clears once the stray
// resolved, though a resolved stray leaves the scan and raises nothing; the
// reserved label never collides with a gate's group-keyed review
func TestReconcileStrayReviewRaisesThenClearsOnReservedLabel(t *testing.T) {
	cluster := newFakeCluster().
		grouplessStrayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module, tick, phase := reconcileFixture(t, cluster)

	_, conditions, err := module.reconcilePlacement(nil, tick, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	// action_failed is data-only, so a clean reconcile pass raises nothing
	// beside the review; the merge is what the flush sends
	conditions = mergeConditionsByKey(conditions)
	if len(conditions) != 1 || conditions[0].Group != strayReviewLabel || conditions[0].Clearing() {
		t.Fatalf("conditions = %+v, want one raise on the reserved stray label", conditions)
	}
	if gateKey := reviewCondition(phase, "dom1", []string{"n9"}, "short of quorum").key(); conditions[0].key() == gateKey {
		t.Errorf("stray review key %q collides with the gate's group-keyed review", gateKey)
	}

	// resolved: the stray left the scanned roles, so the next tick clears it
	cluster.roleMembers["multirack"] = nil
	cluster.seedStanding(conditions[0])
	tick = retick(t, module, tick)
	_, conditions, err = module.reconcilePlacement(nil, tick, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("second reconcilePlacement: %v", err)
	}
	flushed, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: conditions}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if want := []string{"group_needs_review/SNST/" + strayReviewLabel}; !slices.Equal(flushed.Cleared, want) {
		t.Errorf("flushed = %+v, want the stray review label's clear once the stray resolved", flushed)
	}
}

// via-move edge: a pass whose group-scoped prerequisite still owes runs is
// deferred, not graduated, and the successor's reconcile must not front-run
// that deferral in the same tick — the node stays in the prerequisite's role
// until its group settles
func TestReconcilePlacementLeavesDeferredPassForGroupRerun(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "screening").
		withRole("screening", "n8").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n8", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	cluster.nodeIDs["n8"] = "d-n8"
	cluster.groups["n9"] = "dom1"
	cluster.groups["n8"] = "dom1"
	module, tick, _ := reconcileFixture(t, cluster)
	successor, err := tick.spec.phaseByName("WLST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}

	result, _, err := module.reconcilePlacement(nil, tick, successor, &DiscoverResult{Phase: "WLST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved)+len(result.Held)+len(cluster.moved) != 0 {
		t.Errorf("result = %+v moved = %v, want the deferred pass left with its group", result, cluster.moved)
	}

	// the group settles, the deferral lifts: the same reconcile now corrects
	// the placement its owed phase's judgment no longer defers. n8 was never
	// nominated either, but now owes WLST too, so it moves home alongside n9
	// instead of being left stuck at screening forever
	cluster.withTestStatus("st/snst", "d-n8", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	settledTick := mustTick(t, module, tick.spec)
	result, _, err = module.reconcilePlacement(nil, settledTick, successor, &DiscoverResult{Phase: "WLST"})
	if err != nil {
		t.Fatalf("second reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 2 || !slices.Contains(result.Moved, "n9") || !slices.Contains(result.Moved, "n8") {
		t.Errorf("result = %+v, want both n9 and n8 moved once their group owes no runs", result)
	}
}

func reconcilePhase() phaseSpec {
	return phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 2, MaxTestRuns: 3}
}

func strayNode(hostname string) NodeRef {
	return NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname}
}

// only a launchable phase-role stray with no run in flight is the pipeline's
// to move; the record follows the move so the story never claims a move that
// did not happen
func TestPlanStrayActionsMovesOwedLaunchableStray(t *testing.T) {
	phase := reconcilePhase()
	actions, conditions, verdict, err := planStray(&pipelineSpec{}, phase, strayFacts{
		NodeRef: strayNode("n1"),
		Member:  memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{NodeRef: strayNode("n1"), Launchability: Launchable}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}},
	}, time.Time{})
	if err != nil || verdict != strayMoved || len(conditions) != 0 {
		t.Fatalf("verdict = %v (%v, %v), want a plain move", verdict, conditions, err)
	}
	if len(actions) != 2 || actions[0].Kind != ActionMove || actions[0].ToRole != phase.Role {
		t.Fatalf("actions = %+v, want the move to the phase's role leading", actions)
	}
	if actions[1].Kind != ActionRecord || actions[1].NextPhase != phase.Name {
		t.Errorf("actions = %+v, want the move's record trailing with next step at the phase", actions)
	}
}

// exhaustion away from the phase's role is the shape routing never sees: the
// failure is recorded byte-identically to routing's own record, and the raise
// keys on the reserved stray label so it cannot collide with a group review
func TestPlanStrayActionsRecordsExhaustionAwayFromRole(t *testing.T) {
	phase := reconcilePhase()
	actions, conditions, verdict, err := planStray(&pipelineSpec{}, phase, strayFacts{
		NodeRef: strayNode("n1"),
		Member: memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Walk: owedWork{
			Phase:    reconcilePhase(),
			Snapshot: nodePhaseSnapshot{NodeRef: strayNode("n1"), LatestEvent: EventFailed, NumberOfRuns: 3, Disposition: dispositionSettledExhausted},
		}},
	}, time.Time{})
	if err != nil || verdict != strayHeld {
		t.Fatalf("verdict = %v (%v), want the stray held with its failure recorded", verdict, err)
	}
	if len(actions) != 1 || actions[0].TransitionType != pipeline.NodeTransitionPhaseFailed {
		t.Fatalf("actions = %+v, want exactly the settled failure record", actions)
	}
	if actions[0].NextPhase != phase.Name {
		t.Errorf("unrouted stray exhaustion record next_step = %q, want the phase (%q) so the node stays visible for review", actions[0].NextPhase, phase.Name)
	}
	shape, err := exhaustedFailureShape(phase, nodePhaseSnapshot{NodeRef: strayNode("n1"), LatestEvent: EventFailed, NumberOfRuns: 3})
	if err != nil || actions[0].Reason != shape.reason {
		t.Errorf("reason = %q, want routing's own %q so the delta rule collapses the two", actions[0].Reason, shape.reason)
	}
	if len(conditions) != 1 || conditions[0].Group != strayReviewLabel || len(conditions[0].Hostnames) != 1 {
		t.Errorf("conditions = %+v, want one review raise on the reserved stray label", conditions)
	}
}

// stray planning fails closed on every axis — including the handoff and
// unhealthy arms, which never read the disposition and must not inherit
// garbage silently
func TestPlanStrayActionsRefusesProducerBugs(t *testing.T) {
	base := strayFacts{
		NodeRef: strayNode("n1"),
		Member:  memberFacts{Located: &role{name: "elsewhere", class: roleClassTesting}, Live: &NodeClassification{NodeRef: strayNode("n1"), Launchability: Launchable}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}},
	}
	cases := map[string]func(*strayFacts){
		"garbage disposition in a handoff role": func(f *strayFacts) {
			f.Member.Located = &role{class: roleClassAwaitedFailure}
			f.Member.Walk = owedWork{Snapshot: nodePhaseSnapshot{Disposition: "GARBAGE"}}
		},
		"garbage disposition in an unhealthy role": func(f *strayFacts) {
			f.Member.Located = &role{class: roleClassUnhealthyFailure}
			f.Member.Walk = owedWork{Snapshot: nodePhaseSnapshot{Disposition: "GARBAGE"}}
		},
		"zero-value disposition": func(f *strayFacts) {
			f.Member.Walk = owedWork{}
		},
		"unmapped role class": func(f *strayFacts) {
			f.Member.Located = &role{class: "SOMETHING_NEW"}
		},
		"unknown launchability": func(f *strayFacts) {
			f.Member.Live = &NodeClassification{NodeRef: strayNode("n1"), Launchability: "WEIRD"}
		},
		"settled pass cannot owe the phase": func(f *strayFacts) {
			f.Member.Walk = owedWork{Snapshot: nodePhaseSnapshot{Disposition: dispositionSettledPass}}
		},
		"settled credit cannot owe the phase": func(f *strayFacts) {
			f.Member.Walk = owedWork{Snapshot: nodePhaseSnapshot{Disposition: dispositionSettledCredited}}
		},
	}
	for name, mutate := range cases {
		facts := base
		mutate(&facts)
		if _, _, _, err := planStray(&pipelineSpec{}, reconcilePhase(), facts, time.Time{}); err == nil {
			t.Errorf("%s: planned instead of refused", name)
		}
	}
}

// the lift is one resume over the nodes the classifier freed
func TestPlanStaleQuiesceResumes(t *testing.T) {
	phase := reconcilePhase()
	actions := planStaleQuiesceResumes(phase, []NodeRef{strayNode("n1"), strayNode("n2")})
	if len(actions) != 1 || actions[0].Kind != ActionResume || len(actions[0].Nodes) != 2 {
		t.Fatalf("actions = %+v, want one resume lifting both", actions)
	}
	if actions := planStaleQuiesceResumes(phase, nil); actions != nil {
		t.Errorf("actions = %+v, want none without freed nodes", actions)
	}
}

// one decision per marked node: only the phase its walk sits at acts, a run
// holds it, a testing destination lifts, a routed one replays its plan or
// stays drained
func TestClassifyMarker(t *testing.T) {
	tests := []struct {
		name  string
		facts markerFacts
		want  markerVerdict
	}{
		{"owned by another phase", markerFacts{destination: roleClassTesting}, markerWait},
		{"running", markerFacts{destination: roleClassTesting, ownedHere: true, running: true}, markerWait},
		{"testing destination", markerFacts{destination: roleClassTesting, ownedHere: true}, markerLift},
		{"in-role testing destination", markerFacts{destination: roleClassTesting, ownedHere: true, inRole: true}, markerLift},
		{"in-role routed destination", markerFacts{destination: roleClassAwaitedFailure, ownedHere: true, inRole: true, planned: true}, markerWait},
		{"in-role routed destination without a plan", markerFacts{destination: roleClassAwaitedFailure, ownedHere: true, inRole: true}, markerLift},
		{"in-role graduation target", markerFacts{destination: roleClassGraduationTarget, ownedHere: true, inRole: true, planned: true}, markerLift},
		{"in-role unknown destination", markerFacts{ownedHere: true, inRole: true}, markerLift},
		{"routed destination with a plan", markerFacts{destination: roleClassAwaitedFailure, ownedHere: true, planned: true}, markerReplay},
		{"routed destination without a plan", markerFacts{destination: roleClassUnhealthyFailure, ownedHere: true}, markerWait},
		{"unknown destination", markerFacts{ownedHere: true}, markerLift},
	}
	for _, test := range tests {
		if got := classifyMarker(test.facts); got != test.want {
			t.Errorf("%s: classifyMarker = %q, want %q", test.name, got, test.want)
		}
	}
}

// a discovery handle is consumed only by the phase it was stamped for — the
// reconcile spine refuses a foreign cohort the same way the readiness gate does
func TestReconcilePlacementRefusesForeignDiscoveryHandle(t *testing.T) {
	module, tick, phase := engineFixture(t, newFakeCluster())
	foreign := engineDiscovery("n1")
	foreign.Phase = "MNST"
	if _, _, err := module.reconcilePlacement(nil, tick, phase, foreign); err == nil || !strings.Contains(err.Error(), "MNST") {
		t.Errorf("err = %v, want the mis-stamped handle refused by name", err)
	}
}

// discovery's precedence applied to strays, one owner: broken outranks
// locked, and the exclusion carries the classification's own reason code —
// untyped when the producer named none
func TestPlanStrayActionsBrokenOutranksLocked(t *testing.T) {
	phase := phaseSpec{Name: "SNST", Role: "screening"}
	node := NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9"}

	// the disposition is real: stray planning validates it on every path,
	// so a zero-value disposition is a refused producer bug, not a shortcut
	broken := strayFacts{
		NodeRef: node,
		Member: memberFacts{Lock: &lockHolder{WorkflowID: "wf-1"}, Located: &role{name: "multirack", class: roleClassTesting}, Walk: owedWork{Phase: phase, Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}, Live: &NodeClassification{
			NodeRef: node, Launchability: NonLaunchable,
			Reason: "BCM status is DOWN", ReasonCode: pipeline.ReasonCodeNodeNotEligible,
		}},
	}
	actions, _, verdict, err := planStray(&pipelineSpec{}, phase, broken, time.Time{})
	if err != nil {
		t.Fatalf("planStrayActions: %v", err)
	}
	if verdict != strayHeld || len(actions) != 1 || actions[0].TransitionType != pipeline.NodeTransitionExcluded {
		t.Fatalf("actions = %+v verdict = %s, want the broken stray excluded despite its lock: a lock resolves, broken does not", actions, verdict)
	}
	if actions[0].ReasonCode != pipeline.ReasonCodeNodeNotEligible {
		t.Errorf("reason code = %s, want the classification's own code honored like discovery's exclusions", actions[0].ReasonCode)
	}

	// a classification that names no code records untyped; the platform
	// wrapper stamps its own code before facts reach this planner
	broken.Member.Live.ReasonCode = ""
	actions, _, _, err = planStray(&pipelineSpec{}, phase, broken, time.Time{})
	if err != nil || actions[0].ReasonCode != pipeline.ReasonCodeNone {
		t.Errorf("actions = %+v (%v), want the untyped code when the producer named none", actions, err)
	}

	// an unbroken locked stray its platform also holds still holds on its lock
	locked := strayFacts{
		NodeRef: node,
		Member:  memberFacts{Lock: &lockHolder{WorkflowID: "wf-1"}, Located: &role{name: "multirack", class: roleClassTesting}, Walk: owedWork{Phase: phase, Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}, Live: &NodeClassification{NodeRef: node, Launchability: Resolving}},
	}
	actions, _, verdict, err = planStray(&pipelineSpec{}, phase, locked, time.Time{})
	if err != nil || verdict != strayHeld || len(actions) != 1 ||
		actions[0].ReasonCode != pipeline.ReasonCodeNodeLocked || !strings.Contains(actions[0].Reason, "wf-1") {
		t.Errorf("actions = %+v verdict = %s (%v), want the lock hold naming its holder", actions, verdict, err)
	}
}

// a DOWN node mid-retry (its recorded story a same-phase under-cap failure)
// gets its EXCLUDED row — the operator must see why the cohort dropped it —
// and across ticks the pair cannot flap: nothing restates the failure while
// the node stays unlaunchable. judgeUnlaunchablePass is this record's one
// writer now, so execute alone must produce and thin it
func TestExecuteTestRoundsExclusionLandsOverUnsettledFailedStory(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module, spec, phase := reconcileFixture(t, cluster)
	cluster.stories["d-n3"] = RecordedStory{
		Transition: pipeline.NodeTransitionPhaseFailed, Phase: "SNST",
		Status: pipeline.PhaseStatusFailed, ReasonCode: pipeline.ReasonCodeNone, Reason: "failed SNST",
	}
	discovered := engineDiscovery("n3")
	discovered.Nodes[0].Launchability = NonLaunchable
	discovered.Nodes[0].PlatformState = "DOWN"

	for tickRound := int64(1); tickRound <= 2; tickRound++ {
		tick := retick(t, module, spec)
		if _, _, err := module.executeTestRounds(nil, tick, phase, discovered, &SelectResult{Phase: "SNST"}); err != nil {
			t.Fatalf("executeTestRounds tick %d: %v", tickRound, err)
		}
		if len(cluster.recorded) != 1 || cluster.recorded[0].TransitionType != pipeline.NodeTransitionExcluded {
			t.Fatalf("records after tick %d = %+v, want exactly the exclusion over the unsettled failure", tickRound, cluster.recorded)
		}
	}
}

// a canceled non-launchable node's story belongs to the canceled park alone:
// the exclusion sweep must not also write EXCLUDED for the same node, or it
// carries two stories every tick
func TestExecuteTestRoundsSkipsExclusionForCanceledNode(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	module, spec, phase := reconcileFixture(t, cluster)
	discovered := engineDiscovery("n1")
	discovered.Nodes[0].Launchability = NonLaunchable
	discovered.Nodes[0].PlatformState = "DOWN"

	if _, _, err := module.executeTestRounds(nil, spec, phase, discovered, &SelectResult{Phase: "SNST"}); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionExcluded {
			t.Errorf("recorded = %+v, want no EXCLUDED row: the canceled park already owns this node's story", cluster.recorded)
		}
	}
}

// verdict table over the shapes the pipeline observes and leaves for their
// owners; each held shape writes the observation that explains the wait
func TestPlanStrayActionsHeldAndLeftShapes(t *testing.T) {
	phase := reconcilePhase()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	repairStart := now.Add(-30 * time.Minute)
	tests := []struct {
		name       string
		stray      strayFacts
		verdict    strayVerdict
		wantAction int
		transition pipeline.NodeTransitionType
		status     pipeline.PhaseStatusType
		reasonCode pipeline.ReasonCodeType
		toRole     string
	}{
		{
			name: "settled evidence in a repair handoff role is left",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member: memberFacts{
					Located: &role{name: "breakfix", class: roleClassAwaitedFailure, wait: time.Hour}, RepairWindowStart: repairStart,
					Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionSettledExhausted}},
				},
			},
			verdict: strayLeft,
		},
		{
			name: "an occupant of a repair role past its wait is left to the overdue notice",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member: memberFacts{
					Located: &role{name: "breakfix", class: roleClassAwaitedFailure, wait: time.Minute}, RepairWindowStart: repairStart,
					Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}},
				},
			},
			verdict: strayLeft,
		},
		{
			name: "an occupant handed off to a graduation target is left untouched",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Located: &role{name: "healthy_out", class: roleClassGraduationTarget}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}},
			},
			verdict: strayLeft,
		},
		{
			name: "unhealthy handoff occupant is written off, never listed held",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Located: &role{name: "quarantine", class: roleClassUnhealthyFailure}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}},
			},
			// the record names the role it sits in, not a route it never took
			verdict: strayLeft, wantAction: 1, transition: pipeline.NodeTransitionRoutedToUnhealthy, toRole: "quarantine",
		},
		{
			name: "mid-test stray stays with its run",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{Launchability: Launchable}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionWaitRunning}, RunningAnywhere: true}},
			},
			verdict: strayLeft,
		},
		{
			// the owed phase itself reads due (a relaunch), but a run is in
			// flight at a different, superseded phase — RunningAnywhere must
			// still keep this stray in place, not move it out from under
			// that run to plan the relaunch
			name: "a run elsewhere keeps a due-at-owed-phase stray in place",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{Launchability: Launchable}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}, RunningAnywhere: true}},
			},
			verdict: strayLeft,
		},
		{
			name: "non-launchable stray records its exclusion with the classifier's code",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{Launchability: NonLaunchable, Reason: "state DOWN", ReasonCode: pipeline.ReasonCodeSlurmUnhealthy}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}},
			},
			verdict: strayHeld, wantAction: 1, transition: pipeline.NodeTransitionExcluded, reasonCode: pipeline.ReasonCodeSlurmUnhealthy,
		},
		{
			name: "stray under lock custody alone is left to the lock",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Lock: &lockHolder{WorkflowID: "wf/1"}, Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{Launchability: Resolving, LockCustody: true}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}},
			},
			verdict: strayLeft,
		},
		{
			name: "locked stray its platform also holds is held under the lock's code",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Lock: &lockHolder{WorkflowID: "wf/1"}, Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{Launchability: Resolving}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}},
			},
			verdict: strayHeld, wantAction: 1, transition: pipeline.NodeTransitionPhaseSkipped, reasonCode: pipeline.ReasonCodeNodeLocked,
		},
		{
			name: "resolving stray is held where it resolves",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{Launchability: Resolving, Reason: "job finishing"}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}},
			},
			verdict: strayHeld, wantAction: 1, transition: pipeline.NodeTransitionPhaseSkipped,
		},
		{
			name: "canceled-run stray parks for review",
			stray: strayFacts{
				NodeRef: strayNode("n1"),
				Member:  memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{Launchability: Launchable}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionSkipCanceled}}},
			},
			verdict: strayHeld, wantAction: 1, transition: pipeline.NodeTransitionPhaseCanceled, status: pipeline.PhaseStatusCanceled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actions, _, verdict, err := planStray(&pipelineSpec{}, phase, tt.stray, now)
			if err != nil || verdict != tt.verdict {
				t.Fatalf("verdict = %v (%v), want %v", verdict, err, tt.verdict)
			}
			if len(actions) != tt.wantAction {
				t.Fatalf("actions = %+v, want %d", actions, tt.wantAction)
			}
			if tt.wantAction == 1 {
				if actions[0].TransitionType != tt.transition {
					t.Errorf("transition = %v, want %v", actions[0].TransitionType, tt.transition)
				}
				if tt.status != "" && actions[0].PhaseStatus != tt.status {
					t.Errorf("status = %v, want %v", actions[0].PhaseStatus, tt.status)
				}
				if tt.reasonCode != "" && actions[0].ReasonCode != tt.reasonCode {
					t.Errorf("reason code = %v, want %v", actions[0].ReasonCode, tt.reasonCode)
				}
				if tt.toRole != "" && actions[0].ToRole != tt.toRole {
					t.Errorf("to role = %q, want %q", actions[0].ToRole, tt.toRole)
				}
				// a park keeps its phase as next step, so the node stays visible there
				if tt.transition == pipeline.NodeTransitionPhaseCanceled && actions[0].NextPhase != phase.Name {
					t.Errorf("next step = %q, want the park's phase %s", actions[0].NextPhase, phase.Name)
				}
			}
		})
	}
}

func TestPlanStrayActionsRefusesUnknownShapes(t *testing.T) {
	phase := reconcilePhase()
	if _, _, _, err := planStray(&pipelineSpec{}, phase, strayFacts{
		NodeRef: strayNode("n1"),
		Member:  memberFacts{Located: &role{class: roleClassTesting}, Live: &NodeClassification{Launchability: "SORT_OF"}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}},
	}, time.Time{}); err == nil || !strings.Contains(err.Error(), "SORT_OF") {
		t.Errorf("err = %v, want the unknown launchability refused by name", err)
	}
	if _, _, _, err := planStray(&pipelineSpec{}, phase, strayFacts{
		NodeRef: strayNode("n1"),
		Member:  memberFacts{Located: &role{class: roleClassTesting}, Live: &NodeClassification{Launchability: Launchable}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionSettledPass}}},
	}, time.Time{}); err == nil {
		t.Error("a settled pass owing the phase must be refused as a producer bug")
	}
	if _, _, _, err := planStray(&pipelineSpec{}, phase, strayFacts{
		NodeRef: strayNode("n1"),
		Member:  memberFacts{Located: &role{name: "limbo", class: "quarantined"}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}},
	}, time.Time{}); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Errorf("err = %v, want the unmapped role class refused by name", err)
	}
	if _, _, _, err := planStray(&pipelineSpec{}, phase, strayFacts{
		NodeRef: strayNode("n1"),
		Member: memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Walk: owedWork{
			Snapshot: nodePhaseSnapshot{NodeRef: strayNode("n1"), LatestEvent: EventPassed, NumberOfRuns: 3, Disposition: dispositionSettledExhausted},
		}},
	}, time.Time{}); err == nil {
		t.Error("an exhausted disposition over a non-settlement event must propagate the shape refusal")
	}
}

// a canceled park found away from the phase's role still waits on an
// operator; the raise keys on the reserved stray label like the exhausted
// stray's
func TestPlanStrayActionsCanceledStrayRaisesReview(t *testing.T) {
	phase := reconcilePhase()
	actions, conditions, verdict, err := planStray(&pipelineSpec{}, phase, strayFacts{
		NodeRef: strayNode("n1"),
		Member:  memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{NodeRef: strayNode("n1"), Launchability: Launchable}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionSkipCanceled}}},
	}, time.Time{})
	if err != nil || verdict != strayHeld || len(actions) != 1 {
		t.Fatalf("verdict = %v (%v, %v), want the park recorded and held", verdict, actions, err)
	}
	if len(conditions) != 1 || conditions[0].Group != strayReviewLabel ||
		conditions[0].Clearing() || conditions[0].Hostnames[0] != "n1" {
		t.Errorf("conditions = %+v, want one review raise on the reserved stray label", conditions)
	}
}

// a resolving stray whose classification names no reason still holds
// with a stated one
func TestPlanStrayActionsResolvingDefaultsItsReason(t *testing.T) {
	phase := reconcilePhase()
	actions, _, verdict, err := planStray(&pipelineSpec{}, phase, strayFacts{
		NodeRef: strayNode("n1"),
		Member:  memberFacts{Located: &role{name: "healthy", class: roleClassTesting}, Live: &NodeClassification{Launchability: Resolving}, Walk: owedWork{Phase: reconcilePhase(), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}},
	}, time.Time{})
	if err != nil || verdict != strayHeld || len(actions) != 1 {
		t.Fatalf("verdict = %v (%v, %v), want the reasonless resolving stray held", verdict, actions, err)
	}
	if !strings.Contains(actions[0].Reason, "temporarily unavailable") {
		t.Errorf("reason = %q, want the stated default when the producer named none", actions[0].Reason)
	}
}

// the exclusion wording prefers the producer's reason, then the raw
// platform state, then the stated fallback
func TestNonLaunchableReason(t *testing.T) {
	if got := nonLaunchableReason(NodeClassification{Reason: "cordoned"}); got != "cordoned" {
		t.Errorf("reason = %q, want the producer's own", got)
	}
	if got := nonLaunchableReason(NodeClassification{PlatformState: "DOWN"}); got != "state DOWN" {
		t.Errorf("reason = %q, want the platform state named", got)
	}
	if got := nonLaunchableReason(NodeClassification{}); got != "not launchable" {
		t.Errorf("reason = %q, want the stated fallback", got)
	}
}

// an exclusion's typed code is the producer's to name; a producer that named
// none records untyped rather than borrowing a platform's code
func TestExclusionReasonCodeStaysProducerOwned(t *testing.T) {
	if code := exclusionReasonCode(NodeClassification{ReasonCode: pipeline.ReasonCodeNodeNotEligible}); code != pipeline.ReasonCodeNodeNotEligible {
		t.Errorf("code = %v, want the classification's own code", code)
	}
	if code := exclusionReasonCode(NodeClassification{}); code != pipeline.ReasonCodeNone {
		t.Errorf("code = %v, want untyped when the producer named none", code)
	}
}

func metricWith(metrics []metricCall, name string, labels map[string]string) bool {
	for _, metric := range metrics {
		if metric.Name != name {
			continue
		}
		match := true
		for key, value := range labels {
			if metric.Labels[key] != value {
				match = false
			}
		}
		if match {
			return true
		}
	}
	return false
}

// a reconcile effect failure gets the tick path's two outcomes: the
// action_failed raise names the stopped effect's nodes, the degraded
// verdict counts, and the next tick replans the same effect whole
func TestReconcileEffectFailureRaisesCountsAndRetries(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	cluster.moveErr = scriptFailure("add to resv_screening failed")
	module, tick, phase := reconcileFixture(t, cluster)

	result, conditions, err := module.reconcilePlacement(nil, tick, phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Errors) != 1 {
		t.Fatalf("errors = %v, want the failed move surfaced as reconcile data", result.Errors)
	}
	raised := conditionOf(conditions, conditionMoveFailed, reconcileBatchLabel)
	if raised == nil || raised.Clearing() || len(raised.Hostnames) != 1 || raised.Hostnames[0] != "n9" ||
		!strings.Contains(raised.Reason, "move to screening could not be performed") {
		t.Fatalf("conditions = %+v, want the failure raised on the reconcile label naming n9", conditions)
	}
	if !metricWith(cluster.metrics, "touchless_reconcile_actions", map[string]string{"phase": "SNST", "action": "move", "outcome": "failed"}) {
		t.Errorf("metrics = %+v, want the failed move counted", cluster.metrics)
	}
	if !metricWith(cluster.metrics, "touchless_reconcile_ticks", map[string]string{"phase": "SNST", "outcome": "degraded"}) {
		t.Errorf("metrics = %+v, want the degraded reconcile tick counted", cluster.metrics)
	}

	// the platform recovers: the next tick replans the same move and a clean
	// pass raises nothing
	cluster.moveErr = nil
	_, conditions, err = module.reconcilePlacement(nil, retick(t, module, tick), phase, &DiscoverResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("second reconcilePlacement: %v", err)
	}
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "screening" {
		t.Fatalf("moved = %+v, want the replanned move performed", cluster.moved)
	}
	if leaked := conditionOf(conditions, conditionMoveFailed, reconcileBatchLabel); leaked != nil {
		t.Errorf("conditions = %+v, want no move_failed condition once the move performed", conditions)
	}
	if !metricWith(cluster.metrics, "touchless_reconcile_actions", map[string]string{"phase": "SNST", "action": "move", "outcome": "performed"}) {
		t.Errorf("metrics = %+v, want the performed move counted", cluster.metrics)
	}
	if !metricWith(cluster.metrics, "touchless_reconcile_ticks", map[string]string{"phase": "SNST", "outcome": "ok"}) {
		t.Errorf("metrics = %+v, want the recovered tick counted ok", cluster.metrics)
	}
}

// an interrupted handoff completes statelessly: a node already delivered to
// the awaited destination but still carrying the pipeline's transient quiesce
// gets its routing replayed — the move and its receipt, both idempotent — while a
// mid-run occupant and an unmarked occupant stay untouched
func TestReconcileCompletesInterruptedHandoff(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "breakfix").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.engineQuiesced = []string{"n9"}
	cluster.engineQuiescedTo = map[string]string{"n9": "breakfix"}
	module, tick, phase := reconcileFixture(t, cluster)

	result := reconcileInWorkflow(t, module, tick, cluster, phase)
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "breakfix" {
		t.Fatalf("moved = %+v, want the stranded delivery completed into its destination", cluster.moved)
	}
	if !recordedTransition(cluster, pipeline.NodeTransitionRoutedToBreakfix) {
		t.Fatalf("recorded = %+v, want the receipt the interrupted delivery withheld", cluster.recorded)
	}
	if len(result.Moved) != 1 || result.Moved[0] != "n9" {
		t.Errorf("result = %+v, want the completion reported as a move", result)
	}
}

func TestReconcileLeavesHealthyHandoffOccupants(t *testing.T) {
	// mid-run: the run owns the node wherever it sits
	running := newFakeCluster().
		strayOf("n9", "breakfix").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	running.engineQuiesced = []string{"n9"}
	module, tick, phase := reconcileFixture(t, running)
	reconcileInWorkflow(t, module, tick, running, phase)
	if len(running.moved) != 0 {
		t.Errorf("moved = %+v, want a mid-run occupant left to its run", running.moved)
	}

	// no transient marker: the delivery finished and the occupant is the
	// destination owner's
	delivered := newFakeCluster().
		strayOf("n8", "breakfix").
		withTestStatus("st/snst", "d-n8", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module, tick, phase = reconcileFixture(t, delivered)
	reconcileInWorkflow(t, module, tick, delivered, phase)
	if len(delivered.moved) != 0 {
		t.Errorf("moved = %+v, want a settled delivery left alone", delivered.moved)
	}
}

// RunningAnywhere gates the marker replay by any phase in the chain:
// SNST is exhausted and routed here (what n9 owes), but WLST's run still
// owns the node, so the stranded delivery is not yet the replay's to make
func TestReconcileMarkerReplayDefersForALaterPhaseRun(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "breakfix").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/wlst", "d-n9", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	cluster.engineQuiesced = []string{"n9"}
	module, tick, phase := reconcileFixture(t, cluster)

	reconcileInWorkflow(t, module, tick, cluster, phase)
	if len(cluster.moved) != 0 {
		t.Errorf("moved = %+v, want the replay deferred while WLST's run is in flight", cluster.moved)
	}
}

// a graduated node's handoff still defers to an earlier phase's run: passing
// a later phase never releases a node an earlier phase's test still holds
func TestReconcileHandoffDefersForGraduatedNodeWithAnEarlierPhaseRun(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "healthy").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/wlst", "d-n9", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.engineQuiesced = []string{"n9"}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(reconcileRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	wlst, err := spec.phaseByName("WLST")
	if err != nil {
		t.Fatalf("phaseByName WLST: %v", err)
	}
	tick := mustTick(t, module, spec)

	if _, _, err := module.reconcilePlacement(nil, tick, wlst, &DiscoverResult{Phase: "WLST"}); err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(cluster.moved) != 0 {
		t.Errorf("moved = %+v, want the replay deferred while SNST's run is in flight", cluster.moved)
	}
}

// the deferred-pass fold runs once per group per reconciliation: two deferred
// candidates in one group share one peer classification and one settlement
// fold instead of refolding the cohort per candidate
func TestStrayPassDeferredFoldsOncePerGroup(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n9", "screening").
		strayOf("n7", "screening").
		withRole("screening", "n8").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n7", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n8", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	for _, hostname := range []string{"n9", "n7", "n8"} {
		cluster.groups[hostname] = "dom1"
	}
	module, tick, _ := reconcileFixture(t, cluster)
	wlst, err := tick.spec.phaseByName("WLST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}

	// the phase's own member read classifies the strays once; the deferral's
	// read under the prerequisite's unit is the one counted here
	if _, err = module.members(nil, tick, wlst, &DiscoverResult{Phase: "WLST"}); err != nil {
		t.Fatalf("phaseMembers: %v", err)
	}
	before := cluster.classifyCalls
	result, _, err := module.reconcilePlacement(nil, tick, wlst, &DiscoverResult{Phase: "WLST"})
	if err != nil {
		t.Fatalf("reconcilePlacement: %v", err)
	}
	if len(result.Moved) != 0 || len(cluster.moved) != 0 {
		t.Fatalf("result = %+v, want both passes deferred to their group's rerun", result)
	}
	if got := cluster.classifyCalls - before; got != 1 {
		t.Errorf("classification reads = %d, want the one shared peer read for both candidates", got)
	}
}

// the engine-owned quiesce read is reconcile's input for stranded-move
// resumption; its failure propagates whole — resuming over a partial read
// could resume a node another run still drains
func TestReconcilePlacementEngineQuiescedNodesErrorFailsTick(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1")
	cluster.nodeIDs["n1"] = "d-n1"
	cluster.ownedQuiesceErr = errBoom
	module, spec, phase := reconcileFixture(t, cluster)

	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1"}, Group: "dom1", Launchability: Launchable},
	}}
	if _, _, err := module.reconcilePlacement(nil, spec, phase, discovered); !errors.Is(err, errBoom) {
		t.Errorf("engine-quiesce read error did not fail the tick: %v", err)
	}
}

// a stray whose unit's rerun is pending is left alone: the reset owns its
// story, so reconcile neither moves nor holds it
func TestPlanStrayActionsLeavesAStrayPendingARetest(t *testing.T) {
	stray := strayFacts{
		NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9"},
		Member:  memberFacts{Hostname: "n9", Located: &role{name: "multirack", class: roleClassTesting}},
		Verdict: memberVerdict{State: stateComing, Coming: comingRetest, Owed: pipeline.PhaseSNST},
	}
	actions, conditions, verdict, err := planStrayActions(phaseSpec{Name: pipeline.PhaseSNST}, stray)
	if err != nil || verdict != strayLeft || len(actions) != 0 || len(conditions) != 0 {
		t.Errorf("planStrayActions = %+v %+v %s, %v, want the stray left untouched", actions, conditions, verdict, err)
	}
}

// an operator-moved stray whose retest failed records its park and raises its
// review like any exhausted stray, and never fails the tick
func TestPlanStrayActionsRecordsAStrayThatFailedItsRetest(t *testing.T) {
	stray := strayFacts{
		NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9"},
		Member: memberFacts{Hostname: "n9", Located: &role{name: "multirack", class: roleClassTesting}, Walk: owedWork{
			Phase:    phaseSpec{Name: pipeline.PhaseSNST},
			Snapshot: nodePhaseSnapshot{NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9"}, LatestEvent: EventFailed, NumberOfRuns: 2, Disposition: dispositionRetestFailed},
		}},
		Verdict: memberVerdict{State: stateParked, Parked: parkedRetestFailed, Owed: pipeline.PhaseSNST},
	}
	actions, conditions, verdict, err := planStrayActions(phaseSpec{Name: pipeline.PhaseSNST}, stray)
	if err != nil || verdict != strayHeld || len(actions) != 1 || len(conditions) != 1 {
		t.Fatalf("planStrayActions = %+v %+v %s, %v, want the park recorded and reviewed", actions, conditions, verdict, err)
	}
	if !strings.Contains(conditions[0].Reason, "n9 failed its rerun at SNST") || !strings.Contains(conditions[0].Reason, "resolve by one of") {
		t.Errorf("review = %q, want the failed-retest sentence and the operator menu", conditions[0].Reason)
	}
}

// a returnee in another role, in a group with no discovered member, brings
// its group's unit back once through the gate's own group, though the group's
// first stray is no returnee
func TestReconcileStraysPlansTheResetOfAnUnjudgedGroupOnce(t *testing.T) {
	cluster := newFakeCluster().
		strayOf("n8", "multirack").
		strayOf("n9", "multirack").
		withTestStatus("st/snst", "d-n8", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.groups["n8"], cluster.groups["n9"] = "dom1", "dom1"
	cluster.remediationByHostname = map[string]remediationEvents{"n9": {EnteredAt: time.Unix(1000, 0), ExitedAt: time.Unix(2000, 0)}}
	dict := reconcileRootDict()
	dict["phases"].([]any)[0].(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "retest_phase"}}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := &DiscoverResult{Phase: "SNST"}
	selected, _, err := module.selectReady(nil, tick, phase, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if _, _, err := module.executeTestRounds(nil, tick, phase, discovered, selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(cluster.resetCalls) != 1 || !slices.Equal(hostnamesOf(cluster.resetCalls[0].Nodes), []string{"n8", "n9"}) {
		t.Errorf("resets = %+v, want one reset over the group's two strays", cluster.resetCalls)
	}
}

// a stray parked on exhaustion says where it sits and offers the physical
// move, and never claims the phase has no failure route
func TestStrayReviewNamesWhereTheStraySitsAndTheMove(t *testing.T) {
	stray := strayFacts{
		NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9"},
		Member:  memberFacts{Hostname: "n9", Located: &role{name: "multirack", class: roleClassTesting}},
		Verdict: memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: pipeline.PhaseSNST},
	}
	conditions, err := strayReview(phaseSpec{Name: pipeline.PhaseSNST, OnFailEdges: map[string]onFailEdge{"node": {ToRole: "breakfix"}}}, stray)
	if err != nil || len(conditions) != 1 {
		t.Fatalf("strayReview = %+v, %v, want one review", conditions, err)
	}
	for _, want := range []string{"n9 (in role multirack) away from the phase's role", "• move n9 physically to the declared failure destination — its intake takes over", "resolve by one of:"} {
		if !strings.Contains(conditions[0].Reason, want) {
			t.Errorf("review = %q, want it to say %q", conditions[0].Reason, want)
		}
	}
	if strings.Contains(conditions[0].Reason, "no failure route") {
		t.Errorf("review = %q, want no claim of a missing failure route", conditions[0].Reason)
	}
}

// a stray away from the role on a phase that declares no failure route is
// offered no move: there is no destination to name
func TestStrayReviewOffersNoMoveWithoutAFailureRoute(t *testing.T) {
	stray := strayFacts{
		NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9"},
		Member:  memberFacts{Hostname: "n9", Located: &role{name: "multirack", class: roleClassTesting}},
		Verdict: memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: pipeline.PhaseSNST},
	}
	conditions, err := strayReview(phaseSpec{Name: pipeline.PhaseSNST}, stray)
	if err != nil || len(conditions) != 1 {
		t.Fatalf("strayReview = %+v, %v, want one review", conditions, err)
	}
	reason := conditions[0].Reason
	if strings.Contains(reason, "move n9 physically") || strings.Contains(reason, "declared failure destination") || !strings.Contains(reason, "n9 (in role multirack) away from the phase's role") {
		t.Errorf("review = %q, want where it sits and no destination or move", reason)
	}
}

// a credited terminal graduation settled without a pass, so it is not
// replayed as one
func TestReplayDeliveryDoesNotReplayACreditAsAPass(t *testing.T) {
	phase := phaseSpec{Name: "WLST", Role: "screening", OnPassToGraduationRole: "healthy"}
	node := NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1"}
	owed := func(d disposition, event history.EventType) owedWork {
		return owedWork{Phase: phase, Graduated: true, Snapshot: nodePhaseSnapshot{NodeRef: node, LatestEvent: event, Disposition: d}}
	}
	if got, err := replayDelivery(phase, failureRoute{}, owed(dispositionSettledCredited, EventFailed), "", "healthy"); err != nil || len(got) != 0 {
		t.Errorf("credited replay = %+v, %v, want nothing", got, err)
	}
}

// a parked stray in no placement, such as a routed node returned to no
// reservation, still raises its review and reads as away from the role
func TestStrayReviewNamesAnUnplacedStrayWithoutPanicking(t *testing.T) {
	stray := strayFacts{
		NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9"},
		Member:  memberFacts{Hostname: "n9", Unplaced: true},
		Verdict: memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: pipeline.PhaseSNST},
	}
	conditions, err := strayReview(phaseSpec{Name: pipeline.PhaseSNST}, stray)
	if err != nil || len(conditions) != 1 {
		t.Fatalf("strayReview = %+v, %v, want one review", conditions, err)
	}
	if want := "n9 (outside every pipeline role) away from the phase's role"; !strings.Contains(conditions[0].Reason, want) {
		t.Errorf("review = %q, want it to say %q", conditions[0].Reason, want)
	}
}
