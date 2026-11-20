// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the readiness gate: the member taxonomy, quorum, and which holds
// notify versus wait
package touchless

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

func gatePhase() phaseSpec {
	return phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 2, MaxTestRuns: 3, PrerequisitePhase: "SNST"}
}

// gateSpec is gatePhase's pipeline through the real load path: a node-grouped
// SNST with no failure route feeding MNST in the same role
func gateSpec(t *testing.T) *pipelineSpec {
	t.Helper()
	dict := engineTwoPhaseDict()
	phases := dict["phases"].([]any)
	snst := phases[0].(map[string]any)
	delete(snst, "on_fail")
	dict["hold_policy"] = map[string]any{}
	dict["bindings"] = testBindings([]string{"screening"}, []string{"healthy"})
	snst["grouping"] = map[string]any{"unit": "node"}
	snst["min_nodes"] = 1
	phases[1].(map[string]any)["max_test_runs"] = 3
	spec, err := New(newFakeCluster().deps()).resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	return spec
}

// gateInput classifies each discovered member at gateSpec's MNST, walking it
// from the prerequisite evidence fixture; a member the fixture omits owes
// SNST a first launch, and launched names this tick's dispatches
func gateInput(t *testing.T, discovered *DiscoverResult, evidence map[string]nodePhaseSnapshot, launched ...string) selectReadyNodesInput {
	t.Helper()
	spec := gateSpec(t)
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	snst, err := spec.prerequisiteOf(mnst)
	if err != nil {
		t.Fatalf("prerequisiteOf: %v", err)
	}
	walked := walkedFromEvidence(*snst, mnst, evidence)
	in := selectReadyNodesInput{phase: mnst, discovered: discovered, verdicts: map[string]memberVerdict{}, owedReasons: map[string]string{}}
	for _, node := range discovered.Nodes {
		walk, known := walked[node.Hostname]
		if !known {
			walk = owedWork{Phase: *snst, Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}
		}
		verdict, err := classifyMember(spec, mnst, memberFacts{
			Hostname: node.Hostname, Walk: walk, Evidence: dispositionFirstLaunch,
			Discovered: true, Live: &node,
			Launched: slices.Contains(launched, node.Hostname),
		}, time.Time{})
		if err != nil {
			t.Fatalf("classifyMember(%s): %v", node.Hostname, err)
		}
		in.verdicts[node.Hostname] = verdict
		if !verdict.owedHere(mnst) {
			in.owedReasons[node.Hostname] = owedWorkReason(walk, *snst)
		}
	}
	return in
}

// withPlainVerdicts gives every discovered member the state an unrun member
// owing this phase gets: due, held by others when resolving, coming under
// lock custody, excluded when non-launchable
func withPlainVerdicts(in selectReadyNodesInput) selectReadyNodesInput {
	if in.discovered == nil {
		return in
	}
	in.verdicts = map[string]memberVerdict{}
	for _, node := range in.discovered.Nodes {
		verdict := memberVerdict{State: stateDue, Owed: in.phase.Name}
		switch {
		case node.Launchability == Resolving && node.LockCustody:
			verdict.State = stateComing
		case node.Launchability == Resolving:
			verdict.State = stateHeldByOthers
		case node.Launchability == NonLaunchable:
			verdict.State, verdict.Ignored = stateIgnored, ignoredExcluded
		}
		in.verdicts[node.Hostname] = verdict
	}
	return in
}

func gatePrerequisite() *phaseSpec {
	return &phaseSpec{Name: "SNST", Role: "screening", GroupingUnit: groupingUnitNode, MinNodes: 1, MaxTestRuns: 2}
}

func classified(hostname, group string, launchability Launchability) NodeClassification {
	return NodeClassification{
		NodeRef:       NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: group},
		Group:         group,
		Launchability: launchability,
	}
}

func passedSNST(t *testing.T, hostnames ...string) map[string]nodePhaseSnapshot {
	t.Helper()
	evidence := make(map[string]nodePhaseSnapshot, len(hostnames))
	for _, hostname := range hostnames {
		evidence[hostname] = nodePhaseSnapshot{
			NodeRef:      NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname},
			LatestEvent:  EventPassed,
			NumberOfRuns: 1,
		}
	}
	return stamped(t, evidence)
}

// stamped classifies fixtures at the prerequisite's cap the way the fold
// does; a hand-written stamp could drift from the classifier
func stamped(t *testing.T, evidence map[string]nodePhaseSnapshot) map[string]nodePhaseSnapshot {
	t.Helper()
	for hostname, snapshot := range evidence {
		decided, err := decideDisposition(snapshot, gatePrerequisite().MaxTestRuns)
		if err != nil {
			t.Fatalf("stamp fixture %s: %v", hostname, err)
		}
		snapshot.Disposition = decided
		evidence[hostname] = snapshot
	}
	return evidence
}

// walkedFromEvidence turns the prerequisite-evidence fixtures into the walk
// the classifier reads: each hostname owes the prerequisite with its stamped
// disposition, and a pass or credit owes the judged phase's first launch
// instead, since a real walk never owes a settlement
func walkedFromEvidence(prerequisite, judged phaseSpec, evidence map[string]nodePhaseSnapshot) map[string]owedWork {
	walked := make(map[string]owedWork, len(evidence))
	for hostname, snapshot := range evidence {
		if snapshot.Disposition == dispositionSettledPass || snapshot.Disposition == dispositionSettledCredited {
			walked[hostname] = owedWork{Phase: judged, Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}
			continue
		}
		walked[hostname] = owedWork{Phase: prerequisite, Snapshot: snapshot}
	}
	return walked
}

// walkedSuperseded builds a walk verdict for a member the walk has already
// carried past the prerequisite entirely
func walkedSuperseded(hostnames ...string) map[string]owedWork {
	walked := make(map[string]owedWork, len(hostnames))
	for _, hostname := range hostnames {
		walked[hostname] = owedWork{Graduated: true}
	}
	return walked
}

func conditionOf(conditions []NotificationCondition, kind notificationConditionKind, group string) *NotificationCondition {
	for i, condition := range conditions {
		if condition.Kind == kind && condition.Group == group {
			return &conditions[i]
		}
	}
	return nil
}

func reviewConditionFor(conditions []NotificationCondition, group string) *NotificationCondition {
	return conditionOf(conditions, conditionGroupNeedsReview, group)
}

func TestSelectReadyNodesReadyGroup(t *testing.T) {
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Launchable),
		classified("n2", "dom1", Launchable),
	}}
	result, conditions, err := selectReadyNodes(gateInput(t, discovered, passedSNST(t, "n1", "n2")))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Ready) != 1 || len(result.Withheld) != 0 {
		t.Fatalf("verdicts = %+v, want dom1 ready", result)
	}
	if got := result.Candidates; len(got) != 2 {
		t.Errorf("candidates = %v, want both members", got)
	}
	review := reviewConditionFor(conditions, "dom1")
	if review != nil && !review.Clearing() {
		t.Errorf("condition = %+v, want no review raised by a ready group", review)
	}
	// nor does it raise a shortfall
	if insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1"); insufficient != nil && !insufficient.Clearing() {
		t.Errorf("condition = %+v, want no insufficient_nodes raise for the full-strength group", insufficient)
	}
	// cohort_thinned is data-only and never clears: nothing was excluded, so
	// nothing is said about it either way
	if thinned := conditionOf(conditions, conditionCohortThinned, "dom1"); thinned != nil {
		t.Errorf("condition = %+v, want no cohort_thinned condition for a full-strength group", thinned)
	}
	if len(result.HoldRecords) != 0 {
		t.Errorf("actions = %+v, want none: a ready group has no hold to record", result.HoldRecords)
	}
}

func TestSelectReadyNodesMemberHolds(t *testing.T) {
	tests := []struct {
		name       string
		peer       []NodeClassification
		evidence   map[string]nodePhaseSnapshot
		wantReason string
		// parked at SNST: SNST raises the one review, MNST stays silent
		parked bool
	}{
		{
			name: "resolving member holds the group",
			peer: []NodeClassification{func() NodeClassification {
				peer := classified("n2", "dom1", Resolving)
				peer.PlatformState = "ALLOCATED"
				return peer
			}()},
			evidence:   passedSNST(t, "n1", "n2"),
			wantReason: "temporarily unavailable (ALLOCATED)",
		},
		{
			name: "member still running the prerequisite holds the group",
			peer: []NodeClassification{classified("n2", "dom1", Launchable)},
			evidence: stamped(t, map[string]nodePhaseSnapshot{
				"n1": passedSNST(t, "n1")["n1"],
				"n2": {NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2"}, LatestEvent: EventRunning, NumberOfRuns: 1},
			}),
			wantReason: "still running SNST",
		},
		{
			name: "member failed the prerequisite at cap holds the group and notifies",
			peer: []NodeClassification{classified("n2", "dom1", Launchable)},
			evidence: stamped(t, map[string]nodePhaseSnapshot{
				"n1": passedSNST(t, "n1")["n1"],
				"n2": {NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2"}, LatestEvent: EventFailed, NumberOfRuns: 2},
			}),
			wantReason: "exhausted SNST attempts without passing",
			parked:     true,
		},
		{
			name: "member whose prerequisite run vanished retries before the cap",
			peer: []NodeClassification{classified("n2", "dom1", Launchable)},
			evidence: stamped(t, map[string]nodePhaseSnapshot{
				"n1": passedSNST(t, "n1")["n1"],
				"n2": {NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2"}, LatestEvent: EventUnknown, NumberOfRuns: 1},
			}),
			wantReason: "has not settled SNST",
		},
		{
			name: "member exhausted on no-verdict runs holds the group and notifies",
			peer: []NodeClassification{classified("n2", "dom1", Launchable)},
			evidence: stamped(t, map[string]nodePhaseSnapshot{
				"n1": passedSNST(t, "n1")["n1"],
				"n2": {NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2"}, LatestEvent: EventUnknown, NumberOfRuns: 2},
			}),
			wantReason: "exhausted SNST attempts without passing",
			parked:     true,
		},
		{
			name: "member with a canceled prerequisite run holds the group and notifies",
			peer: []NodeClassification{classified("n2", "dom1", Launchable)},
			evidence: stamped(t, map[string]nodePhaseSnapshot{
				"n1": passedSNST(t, "n1")["n1"],
				"n2": {NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2"}, LatestEvent: EventCanceled, NumberOfRuns: 1},
			}),
			wantReason: "SNST run canceled, awaiting review",
			parked:     true,
		},
		{
			name: "member with prerequisite attempts left holds the group",
			peer: []NodeClassification{classified("n2", "dom1", Launchable)},
			evidence: stamped(t, map[string]nodePhaseSnapshot{
				"n1": passedSNST(t, "n1")["n1"],
				"n2": {NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2"}, LatestEvent: EventFailed, NumberOfRuns: 1},
			}),
			wantReason: "has not settled SNST",
		},
		{
			name:       "member without prerequisite evidence holds the group",
			peer:       []NodeClassification{classified("n2", "dom1", Launchable)},
			evidence:   passedSNST(t, "n1"),
			wantReason: "has not run SNST",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodes := append([]NodeClassification{classified("n1", "dom1", Launchable)}, tt.peer...)
			result, conditions, err := selectReadyNodes(gateInput(t, &DiscoverResult{Nodes: nodes}, tt.evidence))
			if err != nil {
				t.Fatalf("selectReadyNodes: %v", err)
			}
			if len(result.Withheld) != 1 || len(result.Ready) != 0 {
				t.Fatalf("verdicts = %+v, want dom1 withheld", result)
			}
			withheld := result.Withheld[0]
			if len(withheld.Blockers) != 1 || withheld.Blockers[0] != "n2" {
				t.Errorf("blockers = %v, want n2 named", withheld.Blockers)
			}
			if !strings.Contains(withheld.Summary, tt.wantReason) {
				t.Errorf("reason = %q, want it to say %q", withheld.Summary, tt.wantReason)
			}
			if !strings.Contains(withheld.HoldReasons["n2"], tt.wantReason) {
				t.Errorf("hold reasons = %v, want n2's full reason: prose may truncate, this must not", withheld.HoldReasons)
			}
			// nothing parked here raises, so a standing raise clears in the flush
			if review := reviewConditionFor(conditions, "dom1"); review != nil && !review.Clearing() {
				t.Errorf("condition = %+v, want no review raise: no hold here is parked at MNST", review)
			}
			if tt.parked {
				if scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
					t.Errorf("conditions = %+v, want insufficient_nodes silent beside a member parked at SNST", conditions)
				}
			}
			record := recordWith(result.HoldRecords, pipeline.NodeTransitionPhaseSkipped)
			if record == nil || len(record.Nodes) != 1 || record.Nodes[0].Hostname != "n1" {
				t.Fatalf("actions = %+v, want a hold record on waiting n1: the log answers why the domain sits", result.HoldRecords)
			}
			if record.PhaseStatus != pipeline.PhaseStatusSkipped || !strings.Contains(record.Reason, tt.wantReason) || record.NextPhase != "MNST" {
				t.Errorf("hold record = %+v, want SKIPPED at MNST with the group's reason", record)
			}
		})
	}
}

// the notified review reason must stay stable across a transient peer's own
// state changes: it is built from the needs-review holds alone, so n3's
// due/running churn beside n2's standing park never touches it
func TestDecideGroupReadinessReviewReasonStableAcrossTransientPeer(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
	group := groupMembership{Group: "dom1", Members: []string{"n1", "n2", "n3"}}
	parked := memberHold{Hostname: "n2", Verdict: memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "MNST"}, Reason: "x"}
	reasons := make([]string, 0, 2)
	for _, transient := range []memberHold{
		{Hostname: "n3", Verdict: memberVerdict{State: stateHeldByOthers, Owed: "MNST"}, Reason: "drained"},
		{Hostname: "n3", Verdict: memberVerdict{State: stateHeldByOthers, Owed: "MNST"}, Reason: "locked"},
	} {
		facts := groupTally{counted: []string{"n1"}, dueRefs: []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}}, holds: []memberHold{parked, transient}, reviewed: []memberHold{parked}, owesWork: true}
		out, err := decideGroupReadiness(phase, group, facts, nil, 0, nil)
		if err != nil {
			t.Fatalf("decideGroupReadiness: %v", err)
		}
		reasons = append(reasons, reviewConditionFor(out.conditions, "dom1").Reason)
	}
	if reasons[0] != reasons[1] {
		t.Errorf("reasons = %q, want the notified review reason stable across a transient peer's own state change", reasons)
	}
}

// a hold branch with no needs-review member raises no review, so a standing
// raise an operator already resolved (e.g. override_run on a canceled peer)
// clears behind an unrelated, self-resolving hold
func TestDecideGroupReadinessHoldBranchClearsReviewWhenNothingNeedsReview(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 2, MaxTestRuns: 2}
	group := groupMembership{Group: "dom1", Members: []string{"n1", "n2"}}
	facts := groupTally{
		counted: []string{"n1"}, dueRefs: []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}},
		holds: []memberHold{{Hostname: "n2", Verdict: memberVerdict{State: stateHeldByOthers, Owed: "MNST"}, Reason: "drained"}}, owesWork: true,
	}
	out, err := decideGroupReadiness(phase, group, facts, nil, 0, nil)
	if err != nil {
		t.Fatalf("decideGroupReadiness: %v", err)
	}
	if review := reviewConditionFor(out.conditions, "dom1"); review != nil && !review.Clearing() {
		t.Errorf("conditions = %+v, want no review raise from a non-review hold branch", out.conditions)
	}
}

// a member owing an earlier phase, with peers already past this one, is
// that phase's to name: this gate's compose park must not name it at a
// phase it does not owe
func TestDecideGroupReadinessComposeParkNamesOnlyMembersOwingThisPhase(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "r2", GroupingUnit: groupingUnitDomain, MinNodes: 2, MaxTestRuns: 2}
	group := groupMembership{Group: "dom1", Members: []string{"n3"}}
	facts := groupTally{
		holds: []memberHold{
			{Hostname: "n3", Verdict: memberVerdict{State: stateComing, Owed: "SNST"}, Reason: "still at SNST in role r1"},
		},
		owesWork: true,
	}
	out, err := decideGroupReadiness(phase, group, facts, []string{"n1", "n2"}, 0, nil)
	if err != nil {
		t.Fatalf("decideGroupReadiness: %v", err)
	}
	if review := reviewConditionFor(out.conditions, "dom1"); review != nil && !review.Clearing() {
		t.Errorf("conditions = %+v, want no review naming n3 at MNST: the prerequisite gate already owns it", out.conditions)
	}
}

// a compose park must never name a running peer, and its quorum math must
// never count that peer twice (once counted, again as coming):
// a held peer plus one running counted peer, at quorum 3 with one peer
// already past, must not park on the running one
func TestDecideGroupReadinessParkNeverDoubleCountsOrNamesARunningPeer(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "r2", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
	group := groupMembership{Group: "dom1", Members: []string{"running", "gone2"}}
	facts := groupTally{
		counted:     []string{"running"},
		dueRefs:     []NodeRef{{Hostname: "running", DatacenterNodeID: "d1"}},
		outOfCohort: []string{"running"},
		coming:      1,
		holds: []memberHold{
			{Hostname: "gone2", Verdict: memberVerdict{State: stateHeldByOthers, Owed: "MNST"}, Reason: "drained elsewhere"},
		},
		owesWork: true,
	}
	// quorum 3: running counted once plus its own coming is 2,
	// short of 3 — if running folds in twice (once counted, once as
	// coming) the shortfall vanishes and the real park never fires
	out, err := decideGroupReadiness(phase, group, facts, []string{"gone1"}, 0, nil)
	if err != nil {
		t.Fatalf("decideGroupReadiness: %v", err)
	}
	// the park fires, so its review stands held while running is coming
	if park := conditionOf(out.conditions, conditionGroupNeedsReview, "dom1"); park == nil || park.action != actionKeep {
		t.Fatalf("conditions = %+v, want the compose park to fire: running (counted once) is short of quorum 3", out.conditions)
	}
	if park := blockedGroupPark(phase, "dom1", nil, 0, 3, facts.holds, 1, []string{"gone1"}); park == nil || slices.Contains(park.Hostnames, "running") {
		t.Errorf("park = %+v, want the compose park never naming the running peer", park)
	}
}

// the parked scarcity suppression is a below-quorum lever: an at-quorum
// group carrying a review hold beside an unrelated resolving hold still
// needs its own insufficient_nodes verdict, so a stale raise from a
// thinner tick does not persist behind the review
func TestDecideGroupReadinessAtQuorumWithReviewHoldStillClearsScarcity(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 2, MaxTestRuns: 2}
	group := groupMembership{Group: "dom1", Members: []string{"n1", "n2", "n3", "n4"}}
	facts := groupTally{
		counted: []string{"n1", "n2"}, dueRefs: []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}, {Hostname: "n2", DatacenterNodeID: "d2"}},
		holds: []memberHold{
			{Hostname: "n3", Verdict: memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "SNST"}, Reason: "parked"},
			{Hostname: "n4", Verdict: memberVerdict{State: stateComing, Owed: "SNST"}, Reason: "running"},
		},
		owesWork: true,
	}
	out, err := decideGroupReadiness(phase, group, facts, nil, 0, nil)
	if err != nil {
		t.Fatalf("decideGroupReadiness: %v", err)
	}
	if scarcity := conditionOf(out.conditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: counted already meets quorum", out.conditions)
	}
}

func TestSelectReadyNodesExcludesNonLaunchable(t *testing.T) {
	// a broken member never blocks: the group is judged on what remains
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Launchable),
		classified("n2", "dom1", Launchable),
		classified("n3", "dom1", NonLaunchable),
	}}
	// n3 owes MNST, so MNST is where its exclusion is named
	result, conditions, err := selectReadyNodes(gateInput(t, discovered, passedSNST(t, "n1", "n2", "n3")))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Ready) != 1 || len(result.Ready[0].Members) != 2 {
		t.Errorf("verdicts = %+v, want dom1 ready on the 2 remaining members", result)
	}
	// the thinned launch is visible: the excluded member rides the raise
	thinned := conditionOf(conditions, conditionCohortThinned, "dom1")
	if thinned == nil || thinned.Clearing() || len(thinned.Hostnames) != 1 || thinned.Hostnames[0] != "n3" {
		t.Errorf("condition = %+v, want a cohort_thinned raise naming the excluded member", thinned)
	}
	if !strings.Contains(thinned.Reason, "2 launchable member(s) of 3") {
		t.Errorf("reason = %q, want the thinned counts", thinned.Reason)
	}
}

func TestSelectReadyNodesBelowQuorumNotifies(t *testing.T) {
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Launchable),
		classified("n2", "dom1", NonLaunchable),
	}}
	result, conditions, err := selectReadyNodes(gateInput(t, discovered, passedSNST(t, "n1")))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Withheld) != 1 {
		t.Fatalf("verdicts = %+v, want dom1 withheld below quorum", result)
	}
	if !strings.Contains(result.Withheld[0].Summary, "quorum 2") {
		t.Errorf("reason = %q, want the quorum named", result.Withheld[0].Summary)
	}
	insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1")
	if insufficient == nil || insufficient.Clearing() || len(insufficient.Hostnames) != 1 || insufficient.Hostnames[0] != "n1" {
		t.Errorf("condition = %+v, want a raise carrying the waiting member: an empty node list is the clear", insufficient)
	}
	// the insufficient_nodes reason carries the counts an override approval needs
	if !strings.Contains(insufficient.Reason, "1 launchable member(s) of required quorum 2") {
		t.Errorf("reason = %q, want the launchable/required counts", insufficient.Reason)
	}
	// insufficient owns the scarcity verdict, so the review stays silent
	if review := reviewConditionFor(conditions, "dom1"); review != nil && !review.Clearing() {
		t.Errorf("condition = %+v, want no review raise beside the scarcity raise", review)
	}
	// cohort_thinned is data-only and never clears; below quorum is
	// insufficient_nodes' verdict alone
	if thinned := conditionOf(conditions, conditionCohortThinned, "dom1"); thinned != nil {
		t.Errorf("condition = %+v, want no cohort_thinned condition below quorum", thinned)
	}
	record := recordWith(result.HoldRecords, pipeline.NodeTransitionPhaseSkipped)
	if record == nil || len(record.Nodes) != 1 || record.Nodes[0].Hostname != "n1" {
		t.Errorf("actions = %+v, want a hold record on the waiting member", result.HoldRecords)
	}
}

// a raise beside an active approval means the group thinned below even the
// approved bar; the reason says so, so the operator weighing a new override
// sees the standing one
func TestSelectReadyNodesBelowQuorumNamesActiveOverride(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 3}
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Launchable),
	}}
	_, conditions, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, thresholdOverrides: map[string]int{"dom1": 2}}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1")
	if insufficient == nil || insufficient.Clearing() {
		t.Fatalf("condition = %+v, want the scarcity raise below the approved bar", insufficient)
	}
	if !strings.Contains(insufficient.Reason, "quorum 2") ||
		!strings.Contains(insufficient.Reason, "an approved override lowers the quorum to 2 and the group is still short") {
		t.Errorf("reason = %q, want the approved override named beside the counts", insufficient.Reason)
	}

	// a present but non-governing override never lowered the bar, so the
	// raise must not narrate it as an approval in force
	_, conditions, err = selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, thresholdOverrides: map[string]int{"dom1": 5}}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	insufficient = conditionOf(conditions, conditionInsufficientNodes, "dom1")
	if insufficient == nil || insufficient.Clearing() {
		t.Fatalf("condition = %+v, want the scarcity raise below the phase quorum", insufficient)
	}
	if strings.Contains(insufficient.Reason, "approved override") {
		t.Errorf("reason = %q, want no approval narrated for a non-governing override", insufficient.Reason)
	}
}

func TestSelectReadyNodesOverrideLowersQuorum(t *testing.T) {
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Launchable),
	}}
	result, _, err := selectReadyNodes(func() selectReadyNodesInput {
		in := gateInput(t, discovered, passedSNST(t, "n1"))
		in.thresholdOverrides = map[string]int{"dom1": 1}
		return in
	}())
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Ready) != 1 || result.Ready[0].EffectiveQuorum != 1 {
		t.Errorf("verdicts = %+v, want dom1 ready at the overridden quorum", result)
	}
}

func TestSelectReadyNodesFirstPhaseHasNoPrerequisite(t *testing.T) {
	phase := *gatePrerequisite()
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "n1", Launchable),
	}}
	result, _, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Ready) != 1 {
		t.Errorf("verdicts = %+v, want the lone node ready: no incoming edge means no prerequisite accounting", result)
	}
}

func TestSelectReadyNodesNotifiesEveryStuckMemberPastProseBudget(t *testing.T) {
	// the prose budget bounds display only: operators acting on stuck members
	// get the complete list on the condition and the complete per-member
	// reasons on the verdict
	participants := make(map[string]string, 40)
	holds := make(map[string]memberHold, 40)
	for i := 0; i < 40; i++ {
		hostname := fmt.Sprintf("node-%03d", i)
		participants[hostname] = "dom1"
		holds[hostname] = memberHold{Hostname: hostname, Verdict: memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "MNST"}, Reason: "MNST run canceled, found in role r9"}
	}
	result, conditions, err := selectReadyNodes(selectReadyNodesInput{phase: gatePhase(), discovered: &DiscoverResult{}, participants: participants, absentHolds: holds})
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Withheld) != 1 || len(result.Withheld[0].HoldReasons) != 40 {
		t.Fatalf("verdicts = %+v, want dom1 withheld with all 40 hold reasons", result.Withheld)
	}
	review := reviewConditionFor(conditions, "dom1")
	if review == nil || review.Clearing() || len(review.Hostnames) != 40 {
		t.Errorf("condition = %+v, want a raise naming all 40 stuck members", review)
	}
	if len(result.Withheld[0].Summary) > describedHoldsBudget+64 {
		t.Errorf("reason is %d bytes, want the prose bounded while the lists stay complete", len(result.Withheld[0].Summary))
	}
}

// an excluded member answers no "owes" question: a group with nothing but
// excluded members owes nobody a launch and proceeds silently, visible only
// through its EXCLUDED records, not through insufficient_nodes
func TestSelectReadyNodesFullyExcludedGroupStaysSilent(t *testing.T) {
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", NonLaunchable),
		classified("n2", "dom1", NonLaunchable),
	}}
	result, conditions, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: gatePhase(), discovered: discovered}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Ready) != 1 || len(result.Withheld) != 0 {
		t.Fatalf("result = %+v, want dom1 ready: excluded members owe nothing", result)
	}
	insufficient := conditionOf(conditions, conditionInsufficientNodes, "dom1")
	if insufficient != nil && !insufficient.Clearing() {
		t.Errorf("condition = %+v, want no insufficient_nodes raise: excluded members never raise it", insufficient)
	}
}

func TestSelectReadyNodesAllBlockedGroupRecordsNothing(t *testing.T) {
	// with nobody waiting there is no row to write: the blockers keep their
	// own stories, and the hold stays visible through the verdict
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Resolving),
	}}
	result, _, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: gatePhase(), discovered: discovered}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Withheld) != 1 || len(result.HoldRecords) != 0 {
		t.Errorf("result = %+v, want dom1 withheld with no hold record", result)
	}
}

func TestDescribeHoldsStaysWithinBudget(t *testing.T) {
	holds := make([]memberHold, 0, 100)
	for i := 0; i < 100; i++ {
		holds = append(holds, memberHold{Hostname: fmt.Sprintf("node-%03d", i), Reason: "temporarily unavailable"})
	}
	described := describeHolds(holds)
	if len(described) > describedHoldsBudget+len(", and 100 more") {
		t.Errorf("described %d bytes, want the budget respected", len(described))
	}
	if !strings.Contains(described, "more") {
		t.Errorf("described = %q, want the omitted count named", described)
	}
	if !strings.HasPrefix(described, "node-000 (temporarily unavailable)") {
		t.Errorf("described = %q, want the first holds named before the budget", described)
	}
}

func TestSelectReadyNodesRefusesProducerBugs(t *testing.T) {
	if _, _, err := selectReadyNodes(selectReadyNodesInput{phase: gatePhase()}); err == nil {
		t.Error("nil discovery was accepted")
	}
	broken := &DiscoverResult{Nodes: []NodeClassification{classified("n1", "dom1", Launchability("HMM"))}}
	if _, _, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: gatePhase(), discovered: broken})); err == nil {
		t.Error("unknown launchability was accepted")
	}
	// an absent member nobody accounted is a producer bug, never a quiet hold
	healthy := &DiscoverResult{Nodes: []NodeClassification{classified("n1", "dom1", Launchable)}}
	if _, _, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: gatePhase(), discovered: healthy, participants: map[string]string{"gone": "dom1"}})); err == nil {
		t.Error("an unaccounted absence was accepted")
	}
	if _, _, err := selectReadyNodes(selectReadyNodesInput{phase: gatePhase(), discovered: healthy}); err == nil {
		t.Error("a discovered member with no state was accepted")
	}
}

// a threshold override only lowers the quorum number: it releases no
// absence hold, so an absent repairing member still blocks the group even
// under a governing override
func TestSelectReadyNodesThresholdOverrideReleasesNoHold(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d2"}, Group: "dom1", Launchability: Launchable},
	}}
	participants := map[string]string{"gone": "dom1"}
	absent := map[string]memberHold{"gone": {Hostname: "gone", Verdict: memberVerdict{State: stateComing, Owed: "MNST"}, Reason: "under repair in role breakfix"}}

	held, _, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, participants: participants, absentHolds: absent}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(held.Withheld) != 1 || len(held.Ready) != 0 {
		t.Fatalf("without a threshold override = %+v, want the group withheld on the absent member", held)
	}

	overridden, _, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, participants: participants, absentHolds: absent, thresholdOverrides: map[string]int{"dom1": 2}}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(overridden.Ready) != 0 || len(overridden.Withheld) != 1 {
		t.Fatalf("with a lowering threshold override = %+v, want the group still withheld: the override lowers the quorum, not the hold", overridden)
	}
	withheld := overridden.Withheld[0]
	if withheld.EffectiveQuorum != 2 {
		t.Errorf("effective quorum = %d, want the override's lowered count recorded even while withheld", withheld.EffectiveQuorum)
	}
	if !slices.Contains(withheld.Blockers, "gone") {
		t.Errorf("blockers = %v, want the absent member still blocking", withheld.Blockers)
	}
	if reason := withheld.HoldReasons["gone"]; reason != "under repair in role breakfix" {
		t.Errorf("hold reason = %q, want the member's own reason, never an admitted-by-override rewrite", reason)
	}
}

// a no-op override — zero, or at or above the phase's own minimum — lowers
// no quorum
func TestSelectReadyNodesNoOpOverrideGovernsNothing(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
	discovered := &DiscoverResult{Phase: "MNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d2"}, Group: "dom1", Launchability: Launchable},
	}}
	for name, noop := range map[string]int{"zero": 0, "at the minimum": 3, "above the minimum": 4} {
		result, _, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, thresholdOverrides: map[string]int{"dom1": noop}}))
		if err != nil {
			t.Fatalf("selectReadyNodes: %v", err)
		}
		if len(result.Withheld) != 1 || len(result.Ready) != 0 {
			t.Errorf("no-op override (%s) = %+v, want the group still short of quorum", name, result)
			continue
		}
		if result.Withheld[0].EffectiveQuorum != 3 {
			t.Errorf("no-op override (%s) quorum = %d, want the phase's own minimum kept", name, result.Withheld[0].EffectiveQuorum)
		}
	}
}

// a hold must not silence scarcity: the count-based verdict is hold-cause-
// blind, so a group thinned below its bar raises insufficient_nodes even
// while a member holds it — and the raise's reason names who is holding
func TestSelectReadyNodesHoldsBranchStillJudgesScarcity(t *testing.T) {
	// a foreign drain is external state with no guaranteed clear, so the
	// shortfall it causes raises (only the pipeline's own coming work,
	// bounded lock custody, and declared repair waits stay silent)
	drained := classified("n2", "dom1", Resolving)
	drained.Reason = "drained outside the pipeline"
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Launchable),
		drained,
		classified("n3", "dom1", NonLaunchable),
	}}
	result, conditions, err := selectReadyNodes(gateInput(t, discovered, passedSNST(t, "n1")))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Withheld) != 1 {
		t.Fatalf("verdicts = %+v, want dom1 withheld on its hold", result)
	}
	scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1")
	if scarcity == nil || scarcity.Clearing() {
		t.Fatalf("conditions = %+v, want the scarcity raise despite the hold", conditions)
	}
	// the notified reason names the holding node by state, not by the
	// classifier's own prose: a live platform-state change must not change
	// what gets sent
	if !strings.Contains(scarcity.Reason, "1 launchable member(s) of required quorum 2") ||
		!strings.Contains(scarcity.Reason, "n2 (held_by_others)") {
		t.Errorf("reason = %q, want the counts and the holding node named by state", scarcity.Reason)
	}
	// cohort_thinned is data-only and never clears; insufficient_nodes owns
	// the verdict alone
	if thinned := conditionOf(conditions, conditionCohortThinned, "dom1"); thinned != nil {
		t.Errorf("conditions = %+v, want no cohort_thinned condition while insufficient_nodes owns the verdict", conditions)
	}
}

// a shortfall is news only while a counted member is due: a lone node held
// by someone else's job has nothing of ours waiting on it
func TestSelectReadyNodesShortfallNeedsACountedDueMember(t *testing.T) {
	t.Run("node-grouped lone member held by others raises nothing", func(t *testing.T) {
		held := classified("n1", "n1", Resolving)
		held.PlatformState = "ALLOCATED"
		in := withPlainVerdicts(selectReadyNodesInput{phase: *gatePrerequisite(), discovered: &DiscoverResult{Nodes: []NodeClassification{held}}})
		result, conditions, err := selectReadyNodes(in)
		if err != nil {
			t.Fatalf("selectReadyNodes: %v", err)
		}
		if len(result.Withheld) != 1 || len(result.Ready) != 0 {
			t.Fatalf("verdicts = %+v, want n1 withheld while held", result)
		}
		if scarcity := conditionOf(conditions, conditionInsufficientNodes, "n1"); scarcity != nil && !scarcity.Clearing() {
			t.Errorf("scarcity = %+v, want no insufficient_nodes: no counted member is due", scarcity)
		}
	})
	t.Run("domain group with due counted members below quorum raises naming them", func(t *testing.T) {
		phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
		in := withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: &DiscoverResult{Nodes: []NodeClassification{
			classified("n1", "dom1", Launchable),
			classified("n2", "dom1", Launchable),
			classified("n3", "dom1", Resolving),
		}}})
		_, conditions, err := selectReadyNodes(in)
		if err != nil {
			t.Fatalf("selectReadyNodes: %v", err)
		}
		scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1")
		if scarcity == nil || scarcity.Clearing() || !slices.Equal(scarcity.Hostnames, []string{"n1", "n2"}) {
			t.Errorf("scarcity = %+v, want insufficient_nodes naming the due n1 and n2", scarcity)
		}
	})
	// a raise naming nobody is read as a clear, so the due members away from
	// the role are the ones named
	t.Run("domain group whose due members sit away raises naming them", func(t *testing.T) {
		phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
		participants := map[string]string{"n1": "dom1", "n2": "dom1"}
		absent := map[string]memberHold{
			"n1": {Hostname: "n1", Verdict: memberVerdict{State: stateDue, Owed: "MNST"}},
			"n2": {Hostname: "n2", Verdict: memberVerdict{State: stateDue, Owed: "MNST"}},
		}
		in := withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: &DiscoverResult{Nodes: []NodeClassification{
			classified("n3", "dom1", Resolving),
		}}, participants: participants, absentHolds: absent})
		_, conditions, err := selectReadyNodes(in)
		if err != nil {
			t.Fatalf("selectReadyNodes: %v", err)
		}
		scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1")
		if scarcity == nil || scarcity.Clearing() || !slices.Equal(scarcity.Hostnames, []string{"n1", "n2"}) {
			t.Errorf("scarcity = %+v, want insufficient_nodes naming the due n1 and n2", scarcity)
		}
	})
}

// the scarcity verdict's silent side: a shortfall entirely from the
// pipeline's own coming work raises nothing; someone else's drain is not
// coming, so it still raises
func TestSelectReadyNodesComingShortfallClears(t *testing.T) {
	lockHeld := classified("n3", "dom1", Resolving)
	lockHeld.Reason = "locked by screen test wf-9/run-9"
	lockHeld.LockCustody = true
	drained := classified("n3", "dom1", Resolving)
	tests := []struct {
		name     string
		peer     NodeClassification
		evidence map[string]nodePhaseSnapshot
		launched []string
		raises   bool
	}{
		{
			name: "prerequisite in flight is coming",
			peer: classified("n3", "dom1", Launchable),
			evidence: stamped(t, map[string]nodePhaseSnapshot{
				"n1": passedSNST(t, "n1")["n1"],
				"n3": {NodeRef: NodeRef{Hostname: "n3", DatacenterNodeID: "d-n3"}, LatestEvent: EventRunning, NumberOfRuns: 1},
			}),
		},
		{
			name:     "lock custody is bounded and coming",
			peer:     lockHeld,
			evidence: passedSNST(t, "n1", "n3"),
		},
		{
			name:     "a prerequisite still owed its first launch is coming",
			peer:     classified("n3", "dom1", Launchable),
			evidence: passedSNST(t, "n1"),
		},
		{
			name:     "someone else's drain raises",
			peer:     drained,
			evidence: passedSNST(t, "n1", "n3"),
			raises:   true,
		},
		{
			// the dispatch itself keys the verdict, not the evidence read: a
			// run dispatched earlier this tick is coming before any read shows it
			name:     "a drained member dispatched this tick is coming",
			peer:     drained,
			evidence: passedSNST(t, "n1", "n3"),
			launched: []string{"n3"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			discovered := &DiscoverResult{Nodes: []NodeClassification{
				classified("n1", "dom1", Launchable),
				test.peer,
			}}
			result, conditions, err := selectReadyNodes(gateInput(t, discovered, test.evidence, test.launched...))
			if err != nil {
				t.Fatalf("selectReadyNodes: %v", err)
			}
			if len(result.Withheld) != 1 {
				t.Fatalf("verdicts = %+v, want dom1 withheld on its hold either way", result)
			}
			scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1")
			if test.raises {
				if scarcity == nil || scarcity.Clearing() {
					t.Errorf("scarcity = %+v, want raises=true for this shortfall", scarcity)
				}
			} else if scarcity != nil && !scarcity.Clearing() {
				t.Errorf("scarcity = %+v, want no raise while a member is coming: it may yet fill the count", scarcity)
			}
		})
	}
}

// an in-window repair's shortfall never raises: the spec itself declared the
// wait, so raising insufficient_nodes about it would page an operator over
// the pipeline's own plan, and the member may yet fill the count
func TestSelectReadyNodesInWindowRepairShortfallStaysSilent(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d2"}, Group: "dom1", Launchability: Launchable},
	}}
	participants := map[string]string{"gone": "dom1"}
	absent := map[string]memberHold{"gone": {Hostname: "gone", Verdict: memberVerdict{State: stateComing, Owed: "MNST"}, Reason: "under repair in role breakfix"}}

	result, conditions, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, participants: participants, absentHolds: absent}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Withheld) != 1 || len(result.Ready) != 0 {
		t.Fatalf("verdicts = %+v, want the group withheld on its repair wait", result)
	}
	if scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: the repair wait is the spec's own declared plan", conditions)
	}
}

// a located absence is judged by the member's owed work, wherever in the
// chain it sits: a member the pipeline is actively working never creates a
// human decision
func TestSelectReadyNodesLocatedAbsenceFollowsOwedWork(t *testing.T) {
	phase := phaseSpec{Name: "WLST", Role: "multirack", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
	tests := []struct {
		name string
		hold memberHold
		due  bool
	}{
		{
			name: "owed work in flight along the chain is coming",
			hold: memberHold{Hostname: "gone", Verdict: memberVerdict{State: stateComing, Owed: "MNST"}, Reason: "still at MNST in role screening"},
		},
		{
			// reconcile moves it home, so it counts toward quorum: no
			// shortfall raises
			name: "a member due here in another role",
			hold: memberHold{Hostname: "gone", Verdict: memberVerdict{State: stateDue, Owed: "WLST"}, Reason: "owes WLST but is held by role screening"},
			due:  true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			discovered := &DiscoverResult{Nodes: []NodeClassification{
				{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}, Group: "dom1", Launchability: Launchable},
				{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d2"}, Group: "dom1", Launchability: Launchable},
			}}
			participants := map[string]string{"gone": "dom1"}
			absent := map[string]memberHold{"gone": test.hold}
			result, conditions, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, participants: participants, absentHolds: absent}))
			if err != nil {
				t.Fatalf("selectReadyNodes: %v", err)
			}
			if len(result.Withheld) != 1 || len(result.Ready) != 0 {
				t.Fatalf("verdicts = %+v, want the group withheld on its absence either way", result)
			}
			scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1")
			if test.due && (scarcity != nil && !scarcity.Clearing()) {
				t.Errorf("scarcity = %+v, want no raise: the due member counts toward quorum", scarcity)
			}
			if !test.due && (scarcity != nil && !scarcity.Clearing()) {
				t.Errorf("scarcity = %+v, want no raise while the owed work is coming", scarcity)
			}
		})
	}
}

// a rack-grouped review with no real rack label offers the whole domain,
// never a rack_name the cluster cannot resolve
func TestOperatorMenuFallsBackToTheDomainWithoutARackLabel(t *testing.T) {
	phase := phaseSpec{Name: "SRST", Role: "screening", GroupingUnit: groupingUnitRack}
	menu := operatorResolutionMenu(phase, strayReviewLabel, "n1", false)
	if !strings.Contains(menu, "• screentest.pipeline_reset_domain hostname=<any of n1> — rerun the whole domain together") || strings.Contains(menu, "rack_name") {
		t.Errorf("menu = %q, want the domain-wide reset and no rack_name", menu)
	}
}

// a rack-grouped phase's review names the pipeline reset call narrowed to the rack
func TestComposeParkNamesTheRackReset(t *testing.T) {
	phase := phaseSpec{Name: "SRST", Role: "screening", GroupingUnit: groupingUnitRack, MinNodes: 2, MaxTestRuns: 2}
	park := composeParkCondition(phase, "dom1-r1", []string{"n1"}, []string{"n2"})
	if park == nil {
		t.Fatal("park = nil, want the cannot-compose review")
	}
	want := "• screentest.pipeline_reset_domain hostname=<any of n1> rack_name=dom1-r1 — rerun the rack together (nodes already moved to the graduation target must be moved back by you first; the pipeline never moves nodes out of a graduation target or a failure destination)"
	if !strings.Contains(park.Reason, want) {
		t.Errorf("park reason %q missing %q", park.Reason, want)
	}
}

// the cannot-compose park: a multi-node group short because its peers
// settled past the phase parks under group_needs_review, since drafting
// those peers would plan a launch the platform cannot allocate. A
// node-grouped phase never parks this way
func TestSelectReadyNodesPeersPastParksInsteadOfScarcityVerdict(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 4, MaxTestRuns: 2}
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}, Group: "dom1", Launchability: Launchable},
	}}
	peersPast := map[string][]string{"dom1": {"n2", "n3", "n4"}}

	result, conditions, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, peersPast: peersPast}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Withheld) != 1 || len(result.Ready) != 0 {
		t.Fatalf("verdicts = %+v, want the group withheld parked", result)
	}
	park := conditionOf(conditions, conditionGroupNeedsReview, "dom1")
	if park == nil || park.Clearing() || !reflect.DeepEqual(park.Hostnames, []string{"n1"}) {
		t.Fatalf("park = %+v, want the review raised naming the stranded member", park)
	}
	// operator vocabulary only: the reason says what the multi-node test
	// needs, never "compose" or "unit"; the reset lever states the
	// move-back precondition in role terms, never a reservation name
	for _, want := range []string{
		"dom1 held at MNST: n1 owes MNST and some members have already passed beyond this phase — the multi-node test needs the whole domain to run together",
		"resolve by one of:",
		"• screentest.pipeline_reset_domain hostname=<any of n1> — rerun the whole domain together (nodes already moved to the graduation target must be moved back by you first; the pipeline never moves nodes out of a graduation target or a failure destination)",
		"• exclude n1 from eligible nodes — group proceeds (approve the threshold override if it thins below minimum)",
		"• rerun n1 manually with the e2e tag",
	} {
		if !strings.Contains(park.Reason, want) {
			t.Errorf("park reason %q missing %q", park.Reason, want)
		}
	}
	if scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
		t.Errorf("scarcity = %+v, want no insufficient_nodes raise: the park's menu is the resolution", scarcity)
	}

	// a node-grouped phase never composes a unit, so the shape stays plain scarcity
	nodePhase := phaseSpec{Name: "SNST", Role: "screening", GroupingUnit: groupingUnitNode, MinNodes: 2, MaxTestRuns: 2}
	_, nodeConditions, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: nodePhase, discovered: discovered, peersPast: peersPast}))
	if err != nil {
		t.Fatalf("selectReadyNodes(node unit): %v", err)
	}
	if scarcity := conditionOf(nodeConditions, conditionInsufficientNodes, "dom1"); scarcity == nil || scarcity.Clearing() {
		t.Errorf("node-unit scarcity = %+v, want the plain under-quorum raise", scarcity)
	}

	// an exclusion in the parked shortfall is still ignored for owes: the
	// park's menu already covers it, so scarcity stays clear beside it
	thinned := &DiscoverResult{Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n5", DatacenterNodeID: "d5"}, Group: "dom1", Launchability: NonLaunchable},
	}}
	_, thinnedConditions, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: thinned, peersPast: peersPast}))
	if err != nil {
		t.Fatalf("selectReadyNodes(thinned): %v", err)
	}
	if park := conditionOf(thinnedConditions, conditionGroupNeedsReview, "dom1"); park == nil || park.Clearing() {
		t.Errorf("thinned park = %+v, want the review still raised", park)
	}
	if scarcity := conditionOf(thinnedConditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
		t.Errorf("thinned scarcity = %+v, want no insufficient_nodes raise: exclusions are ignored beside the park", scarcity)
	}
}

// the quorum rung's park asks the same cannot-compose question the hold
// rung's park asks: an upstream-coming member can still fill the gap, so a
// group with settled-past peers must not park ahead of that member settling
func TestDecideGroupReadinessQuorumRungHonorsUpstreamComing(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 3, MaxTestRuns: 2}
	group := groupMembership{Group: "dom1", Members: []string{"n1", "n2", "n3"}}
	facts := groupTally{counted: []string{"n1"}, dueRefs: []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}}, owesWork: true}
	out, err := decideGroupReadiness(phase, group, facts, []string{"p1"}, 2, nil)
	if err != nil {
		t.Fatalf("decideGroupReadiness: %v", err)
	}
	if park := reviewConditionFor(out.conditions, "dom1"); park != nil && !park.Clearing() {
		t.Errorf("conditions = %+v, want no park: 1 counted + 2 upstream-coming reaches quorum 3", out.conditions)
	}
}

// any member still coming clears the scarcity verdict even when the
// shortfall past that one coming member would still miss
// quorum — a still-coming group is not yet a human decision
func TestScarcityConditionsComingBelowReachableQuorumClears(t *testing.T) {
	conditions, err := scarcityConditions(scarcityConditionsInput{phase: gatePhase(), groupLabel: "dom1", members: []string{"n1", "gone"}, counted: []string{"n1"}, quorum: 3, holds: []memberHold{{Hostname: "gone", Verdict: memberVerdict{State: stateComing, Owed: "MNST"}, Reason: "under repair in role breakfix"}}, coming: 1, parked: false})
	if err != nil {
		t.Fatalf("scarcityConditions: %v", err)
	}
	if len(conditions) != 0 {
		t.Errorf("conditions = %+v, want no raise: a member still coming resolves the shortfall, even short of quorum", conditions)
	}
}

// once the coming member settles — overdue, released, or its hold clears —
// with the group still short, insufficient_nodes raises
func TestScarcityConditionsSettledStillShortRaises(t *testing.T) {
	conditions, err := scarcityConditions(scarcityConditionsInput{phase: gatePhase(), groupLabel: "dom1", members: []string{"n1", "gone"}, counted: []string{"n1"}, due: 1, quorum: 3, parked: false})
	if err != nil {
		t.Fatalf("scarcityConditions: %v", err)
	}
	if len(conditions) != 1 || conditions[0].Clearing() {
		t.Errorf("conditions = %+v, want insufficient_nodes raised: nothing coming and still short", conditions)
	}
}

// the scarcity cause names what actually thinned the group: exclusions only
// when members were excluded, otherwise a plain member shortfall — never
// "exclusions" when nothing was excluded
func TestScarcityConditionsCauseNamesTheActualShortfall(t *testing.T) {
	tests := []struct {
		name     string
		holds    []memberHold
		excluded []string
		want     string
	}{
		{name: "no holds, no exclusions: a plain shortfall", want: "the group is short of members"},
		{name: "no holds, an exclusion: exclusions withheld the group", excluded: []string{"ex1"}, want: "exclusions withheld the group"},
		{
			name:     "a hold outranks an exclusion in the same verdict",
			holds:    []memberHold{{Hostname: "stuck", Verdict: memberVerdict{State: stateHeldByOthers, Owed: "MNST"}, Reason: "temporarily unavailable"}},
			excluded: []string{"ex1"}, want: "waiting on",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conditions, err := scarcityConditions(scarcityConditionsInput{
				phase: gatePhase(), groupLabel: "dom1", members: []string{"n1", "gone"}, counted: []string{"n1"}, due: 1,
				excluded: test.excluded, quorum: 3, holds: test.holds, parked: false,
			})
			if err != nil {
				t.Fatalf("scarcityConditions: %v", err)
			}
			if len(conditions) != 1 || !strings.Contains(conditions[0].Reason, test.want) {
				t.Errorf("conditions = %+v, want the reason to contain %q", conditions, test.want)
			}
		})
	}
}

// an excluded member alongside in-repair members that would fill quorum
// only clears: coming reads ahead of exclusions
func TestScarcityConditionsExcludedPlusComingFillingQuorumOnlyClears(t *testing.T) {
	conditions, err := scarcityConditions(scarcityConditionsInput{phase: gatePhase(), groupLabel: "dom1", members: []string{"n1", "gone1", "gone2", "ex1"}, counted: []string{"n1"}, excluded: []string{"ex1"}, quorum: 3, holds: []memberHold{
		{Hostname: "gone1", Verdict: memberVerdict{State: stateComing, Owed: "MNST"}, Reason: "under repair in role breakfix"},
		{Hostname: "gone2", Verdict: memberVerdict{State: stateComing, Owed: "MNST"}, Reason: "under repair in role breakfix"},
	}, coming: 2, parked: false})
	if err != nil {
		t.Fatalf("scarcityConditions: %v", err)
	}
	if len(conditions) != 0 {
		t.Errorf("conditions = %+v, want no raise despite the exclusion: coming members resolve the scarcity verdict regardless", conditions)
	}
}

// resolving-only holds never count as coming, so a group short on nothing
// but external resolving state still raises
func TestScarcityConditionsResolvingOnlyHoldsRaises(t *testing.T) {
	conditions, err := scarcityConditions(scarcityConditionsInput{phase: gatePhase(), groupLabel: "dom1", members: []string{"n1", "stuck"}, counted: []string{"n1"}, due: 1, quorum: 2, holds: []memberHold{{Hostname: "stuck", Verdict: memberVerdict{State: stateHeldByOthers, Owed: "MNST"}, Reason: "temporarily unavailable"}}, parked: false})
	if err != nil {
		t.Fatalf("scarcityConditions: %v", err)
	}
	if len(conditions) != 1 || conditions[0].Clearing() {
		t.Errorf("conditions = %+v, want insufficient_nodes raised: resolving holds never count as coming", conditions)
	}
}

// a live platform-state change on the same held peer must not change the
// notified reason: the dedupe hash is keyed on that text, and a raise that
// reposts on every poll of a volatile field is not a new fact
func TestScarcityConditionsNotifiedReasonStableAcrossPlatformStateChange(t *testing.T) {
	input := func(state string) scarcityConditionsInput {
		return scarcityConditionsInput{
			phase: gatePhase(), groupLabel: "dom1", members: []string{"n1", "stuck"},
			counted: []string{"n1"}, due: 1, quorum: 2,
			holds: []memberHold{{Hostname: "stuck", Verdict: memberVerdict{State: stateHeldByOthers, Owed: "MNST"}, Reason: fmt.Sprintf("temporarily unavailable (%s)", state)}},
		}
	}
	allocated, err := scarcityConditions(input("ALLOCATED"))
	if err != nil {
		t.Fatalf("scarcityConditions: %v", err)
	}
	draining, err := scarcityConditions(input("DRAINING"))
	if err != nil {
		t.Fatalf("scarcityConditions: %v", err)
	}
	if len(allocated) != 1 || len(draining) != 1 {
		t.Fatalf("conditions = %+v / %+v, want one insufficient_nodes raise each", allocated, draining)
	}
	if allocated[0].Reason != draining[0].Reason {
		t.Errorf("reason changed with the hold's platform state: %q vs %q", allocated[0].Reason, draining[0].Reason)
	}
}

// a parked, unthinned group clears insufficient_nodes outright: the
// cannot-compose park already names the shortfall, coming hold or not
func TestScarcityConditionsParked(t *testing.T) {
	tests := []struct {
		name     string
		members  []string
		counted  []string
		excluded []string
		quorum   int
		holds    []memberHold
		coming   int
	}{
		{
			name:    "unthinned below quorum with nothing coming",
			members: []string{"n1", "gone"},
			counted: []string{"n1"},
			quorum:  3,
		},
		{
			name:    "unthinned below quorum with a coming hold",
			members: []string{"n1", "gone"},
			counted: []string{"n1"},
			quorum:  3,
			holds:   []memberHold{{Hostname: "gone", Verdict: memberVerdict{State: stateComing, Owed: "MNST"}, Reason: "under repair in role breakfix"}},
			coming:  1,
		},
		{
			name:    "unthinned at quorum",
			members: []string{"n1", "n2"},
			counted: []string{"n1", "n2"},
			quorum:  2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conditions, err := scarcityConditions(scarcityConditionsInput{phase: gatePhase(), groupLabel: "dom1", members: test.members, counted: test.counted, excluded: test.excluded, quorum: test.quorum, holds: test.holds, coming: test.coming, parked: true})
			if err != nil {
				t.Fatalf("scarcityConditions: %v", err)
			}
			if len(conditions) != 0 {
				t.Errorf("conditions = %+v, want no raise: a parked, unthinned group raises nothing", conditions)
			}
		})
	}

	thinnedTests := []struct {
		name     string
		members  []string
		counted  []string
		excluded []string
		quorum   int
		holds    []memberHold
		coming   int
	}{
		{
			name:     "thinned below quorum with nothing coming",
			members:  []string{"n1", "ex1"},
			counted:  []string{"n1"},
			excluded: []string{"ex1"},
			quorum:   2,
		},
		{
			name:     "thinned at quorum",
			members:  []string{"n1", "n2", "ex1"},
			counted:  []string{"n1", "n2"},
			excluded: []string{"ex1"},
			quorum:   2,
		},
	}
	// a park ignores exclusions for every owes question: unlike the unparked
	// shortfall (which still raises insufficient_nodes over the exclusion),
	// a parked group's menu already owns the resolution, so scarcity raises nothing
	for _, test := range thinnedTests {
		t.Run(test.name, func(t *testing.T) {
			parked, err := scarcityConditions(scarcityConditionsInput{phase: gatePhase(), groupLabel: "dom1", members: test.members, counted: test.counted, excluded: test.excluded, quorum: test.quorum, holds: test.holds, coming: test.coming, parked: true})
			if err != nil {
				t.Fatalf("scarcityConditions parked: %v", err)
			}
			if len(parked) != 0 {
				t.Errorf("parked = %+v, want no insufficient_nodes raise despite the exclusion", parked)
			}
		})
	}
}

// a blocked group parks even with an exclusion present: a shortfall past
// every coming hold, with settled-past peers in it, can never compose by
// waiting. The park's menu owns the resolution, so insufficient_nodes
// clears beside it — exclusions are ignored for every owes question
func TestSelectReadyNodesBlockedParkAppliesWithExclusion(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 2, MaxTestRuns: 2}
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Launchable),
		classified("n2", "dom1", NonLaunchable),
		classified("n3", "dom1", Resolving),
	}}
	peersPast := map[string][]string{"dom1": {"p1"}}

	result, conditions, err := selectReadyNodes(withPlainVerdicts(selectReadyNodesInput{phase: phase, discovered: discovered, peersPast: peersPast}))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Withheld) != 1 || len(result.Ready) != 0 {
		t.Fatalf("verdicts = %+v, want dom1 withheld on n3's resolving hold", result)
	}
	park := conditionOf(conditions, conditionGroupNeedsReview, "dom1")
	if park == nil || park.Clearing() || !slices.Contains(park.Hostnames, "n1") || !slices.Contains(park.Hostnames, "n3") {
		t.Errorf("conditions = %+v, want the cannot-compose park raised naming n1 and n3", conditions)
	}
	if scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise: the park's menu is the resolution", conditions)
	}
	if thinned := conditionOf(conditions, conditionCohortThinned, "dom1"); thinned != nil {
		t.Errorf("conditions = %+v, want cohort_thinned silent: the group never reached quorum", conditions)
	}
	// n3's hold needs no review, so the gate's own review clear rides beside
	// the park on the same key, and the park's raise must win the flush merge
	merged := mergeConditionsByKey(conditions)
	if park := conditionOf(merged, conditionGroupNeedsReview, "dom1"); park == nil || park.Clearing() {
		t.Errorf("merged conditions = %+v, want the cannot-compose park to survive the flush merge", merged)
	}
}

// the inverse guard: a hold interlude on a group whose counts still clear the
// bar raises no shortfall, so a stale raise from a thinner tick cannot stand
// behind the hold
func TestSelectReadyNodesHoldInterludeClearsStaleScarcity(t *testing.T) {
	waiting := classified("n3", "dom1", Resolving)
	discovered := &DiscoverResult{Nodes: []NodeClassification{
		classified("n1", "dom1", Launchable),
		classified("n2", "dom1", Launchable),
		waiting,
	}}
	result, conditions, err := selectReadyNodes(gateInput(t, discovered, passedSNST(t, "n1", "n2")))
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(result.Withheld) != 1 {
		t.Fatalf("verdicts = %+v, want dom1 withheld on its hold", result)
	}
	if scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
		t.Errorf("conditions = %+v, want no insufficient_nodes raise from the at-quorum hold", conditions)
	}
	if thinned := conditionOf(conditions, conditionCohortThinned, "dom1"); thinned != nil {
		t.Errorf("conditions = %+v, want no cohort_thinned condition with no exclusions", conditions)
	}
}

// the apply rule: a raise posts, a keep leaves its standing notice alone, and
// a standing posted key no decider spoke for clears once its phase was judged
// or left the spec, engine labels included
func TestSettleNotices(t *testing.T) {
	spec := gateSpec(t)
	judged := map[membersKey]*phaseMembers{{judged: "MNST", at: "MNST"}: {}}
	standing := []NotificationCondition{
		raiseCondition(conditionGroupNeedsReview, "MNST", "dom1", nil, ""),
		raiseCondition(conditionInsufficientNodes, "MNST", "dom2", nil, ""),
		raiseCondition(conditionGroupNeedsReview, "MNST", "dom3", nil, ""),
		raiseCondition(conditionGroupNeedsReview, "MNST", strayReviewLabel, nil, ""),
		raiseCondition(conditionParticipantOverdue, "SNST", "dom1", nil, ""),
		raiseCondition(conditionGroupNeedsReview, "WLST", "dom1", nil, ""),
		raiseCondition("kind_this_vocabulary_never_named", "MNST", "dom1", nil, ""),
	}
	merged := []NotificationCondition{
		raiseCondition(conditionInsufficientNodes, "MNST", "dom2", []string{"n2"}, "short"),
		keepCondition(conditionGroupNeedsReview, "MNST", "dom3"),
		raiseCondition(conditionCohortThinned, "SNST", "dom1", []string{"n1"}, "thinned"),
	}
	var got []string
	for _, condition := range settleNotices(spec, merged, standing, judged) {
		got = append(got, fmt.Sprintf("%s %t", condition.key(), condition.Clearing()))
	}
	want := []string{
		"insufficient_nodes/MNST/dom2 false",
		"group_needs_review/MNST/dom1 true",
		"group_needs_review/MNST/" + strayReviewLabel + " true",
		"group_needs_review/WLST/dom1 true",
	}
	if !slices.Equal(got, want) {
		t.Errorf("settled = %v, want %v", got, want)
	}
}

// a kind only an operator clears stands when no decider speaks for it, in a
// judged phase or a removed one, while a kind the engine owns clears
func TestSettleNoticesLeavesOperatorClearedKindStanding(t *testing.T) {
	t.Parallel()
	spec := gateSpec(t)
	judged := map[membersKey]*phaseMembers{{judged: "MNST", at: "MNST"}: {}}
	tests := []struct {
		name     string
		standing NotificationCondition
		wantKey  string
	}{
		{"judged phase, operator-cleared kind", raiseCondition(conditionMoveFailed, "MNST", "dom1", nil, ""), ""},
		{"removed phase, operator-cleared kind", raiseCondition(conditionMoveFailed, "WLST", "dom1", nil, ""), ""},
		{"judged phase, engine-cleared kind", raiseCondition(conditionGroupNeedsReview, "MNST", "dom1", nil, ""), "group_needs_review/MNST/dom1"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			settled := settleNotices(spec, nil, []NotificationCondition{tt.standing}, judged)
			if tt.wantKey == "" {
				if len(settled) != 0 {
					t.Errorf("settled = %+v, want the standing notice left alone", settled)
				}
				return
			}
			if len(settled) != 1 || settled[0].key() != tt.wantKey || !settled[0].Clearing() {
				t.Errorf("settled = %+v, want a clear of %s", settled, tt.wantKey)
			}
		})
	}
}

// the group's one review decision: every member parked here, by its park
// reason, plus a cannot-compose park, in one raise; a coming member leaves a
// standing review as it stands; nothing parked raises nothing
func TestGroupReviewDecidesOnceForEveryParkedMember(t *testing.T) {
	phase := gatePhase()
	parked := []memberHold{
		{Hostname: "n2", Verdict: memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "MNST"}},
		{Hostname: "n1", Verdict: memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "MNST"}},
	}
	compose := composeParkCondition(phase, "dom1", []string{"n3"}, []string{"p1"})
	review, err := groupReview(phase, "dom1", parked, compose, 0)
	if err != nil {
		t.Fatalf("groupReview: %v", err)
	}
	if len(review) != 1 || review[0].Clearing() || !slices.Equal(review[0].Hostnames, []string{"n1", "n2", "n3"}) {
		t.Fatalf("review = %+v, want one raise naming n1, n2 and n3", review)
	}
	for _, want := range []string{"run canceled at phase MNST on n1", "attempts exhausted on n2 with no failure route", "screentest.override_run n2 at MNST", "n3 owes MNST"} {
		if !strings.Contains(review[0].Reason, want) {
			t.Errorf("reason %q missing %q", review[0].Reason, want)
		}
	}
	kept, err := groupReview(phase, "dom1", parked, nil, 1)
	if err != nil || len(kept) != 1 || kept[0].action != actionKeep {
		t.Errorf("review with a member coming = %+v, %v, want the standing review kept", kept, err)
	}
	none, err := groupReview(phase, "dom1", nil, nil, 1)
	if err != nil || len(none) != 0 {
		t.Errorf("review with nothing parked = %+v, %v, want nothing", none, err)
	}
}

// TestConditionKindVocabularyIsComplete is the same hole for
// notificationConditionKind: a const declared but never added to
// allConditionKinds would sail past every test that only ranges the list
func TestConditionKindVocabularyIsComplete(t *testing.T) {
	assertVocabularyComplete(t, "notificationConditionKind", "allConditionKinds")
}

// assertVocabularyComplete is the AST scan both vocabulary completeness
// tests share: every const of typeName declared in the package must appear
// in the canonical list varName, and the list must name nothing else
func assertVocabularyComplete(t *testing.T, typeName, varName string) {
	t.Helper()
	sources := productionSources(t)
	declared := constNamesOfType(t, sources, typeName)
	listed := sliceLiteralIdentNames(t, sources, varName)
	for _, name := range declared {
		if !slices.Contains(listed, name) {
			t.Errorf("%s const %s is not in %s; a new kind must join the canonical list", typeName, name, varName)
		}
	}
	for _, name := range listed {
		if !slices.Contains(declared, name) {
			t.Errorf("%s lists %s, which is not a declared %s const", varName, name, typeName)
		}
	}
}

// constNamesOfType collects every const identifier across the package's
// production sources whose declared type is typeName
func constNamesOfType(t *testing.T, sources map[string][]byte, typeName string) []string {
	t.Helper()
	var names []string
	for name, source := range sources {
		parsed, err := parser.ParseFile(token.NewFileSet(), name, source, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range parsed.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.CONST {
				continue
			}
			for _, spec := range genDecl.Specs {
				valueSpec, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				ident, ok := valueSpec.Type.(*ast.Ident)
				if !ok || ident.Name != typeName {
					continue
				}
				for _, n := range valueSpec.Names {
					names = append(names, n.Name)
				}
			}
		}
	}
	return names
}

// sliceLiteralIdentNames reads the identifier elements of a package-level
// var's slice literal, e.g. `var allConditionKinds = []T{a, b, c}`
func sliceLiteralIdentNames(t *testing.T, sources map[string][]byte, varName string) []string {
	t.Helper()
	var names []string
	found := false
	for name, source := range sources {
		parsed, err := parser.ParseFile(token.NewFileSet(), name, source, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range parsed.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.VAR {
				continue
			}
			for _, spec := range genDecl.Specs {
				valueSpec, ok := spec.(*ast.ValueSpec)
				if !ok || len(valueSpec.Names) != 1 || valueSpec.Names[0].Name != varName {
					continue
				}
				if len(valueSpec.Values) != 1 {
					continue
				}
				literal, ok := valueSpec.Values[0].(*ast.CompositeLit)
				if !ok {
					continue
				}
				found = true
				for _, elt := range literal.Elts {
					if ident, ok := elt.(*ast.Ident); ok {
						names = append(names, ident.Name)
					}
				}
			}
		}
	}
	if !found {
		t.Fatalf("var %s not found as a slice literal in the package sources", varName)
	}
	return names
}

// the absent accounting files every member by its state: holds for members
// still owed here, the overdue list at the owed phase, peers past for the
// compose park, and nothing for the ignored
func TestPlanParticipantAccounting(t *testing.T) {
	spec := memberStateSpec(t)
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	a, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	b, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	located := func(name string) *role {
		record, roleErr := spec.roleFor(name)
		if roleErr != nil {
			t.Fatalf("roleFor: %v", roleErr)
		}
		return &record
	}
	member := func(hostname, group, where string, owed phaseSpec, d disposition, anchor time.Time) memberFacts {
		facts := memberFacts{Hostname: hostname, Group: group, Walk: owedWork{Phase: owed, Snapshot: nodePhaseSnapshot{Disposition: d}}, RepairWindowStart: anchor, Participated: !anchor.IsZero()}
		if where != "" {
			facts.Located = located(where)
		}
		return facts
	}
	absent := []memberFacts{
		member("repairing", "dom1", "breakfix", a, dispositionSettledExhausted, now.Add(-30*time.Minute)),
		member("overdue", "dom1", "breakfix", a, dispositionSettledExhausted, now.Add(-2*time.Hour)),
		member("moving", "dom1", "r2", a, dispositionRelaunch, time.Time{}),
		member("vanished", "", "", a, dispositionRelaunch, time.Time{}),
		member("unhealthy", "dom1", "quarantine", a, dispositionSettledExhausted, time.Time{}),
		member("past", "dom1", "r2", b, dispositionFirstLaunch, time.Time{}),
	}
	accounting, err := planParticipantAccounting(spec, a, nil, absent, now)
	if err != nil {
		t.Fatalf("planParticipantAccounting: %v", err)
	}
	if !reflect.DeepEqual(accounting.participants, map[string]string{"repairing": "dom1", "moving": "dom1"}) {
		t.Errorf("participants = %v, want only the members still owed here", accounting.participants)
	}
	if hold := accounting.holds["repairing"]; hold.Verdict.State != stateComing || hold.Reason != "SNST participant under repair in role breakfix" {
		t.Errorf("repairing hold = %+v, want a coming repair carrying its prose", hold)
	}
	if hold := accounting.holds["moving"]; hold.Verdict.State != stateDue {
		t.Errorf("moving hold = %+v, want due wherever it sits", hold)
	}
	// a node released to an awaited failure role sits outside every pipeline role, and is still repairing
	released := member("released", "dom1", "", a, dispositionSettledExhausted, now.Add(-30*time.Minute))
	released.Unplaced = true
	releasedAccounting, err := planParticipantAccounting(spec, a, nil, []memberFacts{released}, now)
	if err != nil {
		t.Fatalf("planParticipantAccounting released: %v", err)
	}
	if hold := releasedAccounting.holds["released"]; hold.Reason != "SNST participant under repair outside every pipeline role" {
		t.Errorf("released hold = %+v, want the repair prose", hold)
	}
	// a member that never ran here and is repairing reads as under repair, not as merely held
	neverRan := member("never-ran", "dom1", "breakfix", a, dispositionFirstLaunch, now.Add(-30*time.Minute))
	neverRan.Participated = false
	neverRanAccounting, err := planParticipantAccounting(spec, a, nil, []memberFacts{neverRan}, now)
	if err != nil {
		t.Fatalf("planParticipantAccounting never ran: %v", err)
	}
	if hold := neverRanAccounting.holds["never-ran"]; hold.Verdict.Coming != comingRepairing || hold.Reason != "owes SNST, under repair in role breakfix" {
		t.Errorf("never-ran hold = %+v, want a coming repair carrying the under-repair prose", hold)
	}
	overdue, err := planOverdue(spec, a, absent, now)
	if err != nil {
		t.Fatalf("planOverdue: %v", err)
	}
	if !reflect.DeepEqual(overdue["dom1"], []overdueParticipant{{Hostname: "overdue", WindowStart: now.Add(-2 * time.Hour), WindowEnd: now.Add(-time.Hour)}}) {
		t.Errorf("overdue = %v, want the missed window named", overdue)
	}
	// outside every pipeline role the window is the route's wait, whether the
	// member is still away or came back after it
	away := member("away", "dom1", "", a, dispositionSettledExhausted, now.Add(-3*time.Hour))
	away.Unplaced = true
	back := away
	back.Hostname, back.ReturnedAt = "back", now.Add(-time.Minute)
	unplacedOverdue, err := planOverdue(spec, a, []memberFacts{away, back}, now)
	if err != nil {
		t.Fatalf("planOverdue unplaced: %v", err)
	}
	if !reflect.DeepEqual(unplacedOverdue["dom1"], []overdueParticipant{
		{Hostname: "away", WindowStart: now.Add(-3 * time.Hour), WindowEnd: now.Add(-2 * time.Hour)},
		{Hostname: "back", WindowStart: now.Add(-3 * time.Hour), WindowEnd: now.Add(-2 * time.Hour)},
	}) {
		t.Errorf("unplaced overdue = %v, want both windows ending at the route's wait", unplacedOverdue)
	}
	if !reflect.DeepEqual(accounting.peersPast, map[string][]string{"dom1": {"past"}}) {
		t.Errorf("peersPast = %v, want the member already past SNST", accounting.peersPast)
	}

	// overdue raises only at the phase the member owes
	atB, err := planOverdue(spec, b, absent[1:2], now)
	if err != nil {
		t.Fatalf("planOverdue: %v", err)
	}
	if len(atB) != 0 {
		t.Errorf("overdue at MNST = %v, want the raise left to SNST", atB)
	}

	// a member its group would file is refused when nothing names the group;
	// an ignored one files nowhere, so its blank label is no fault
	if _, err := planParticipantAccounting(spec, a, nil, []memberFacts{member("due", "", "r2", a, dispositionRelaunch, time.Time{})}, now); err == nil {
		t.Error("unlabeled due member accepted; want a named refusal")
	}
	if _, err := planOverdue(spec, a, []memberFacts{member("overdue", "", "breakfix", a, dispositionSettledExhausted, now.Add(-2*time.Hour))}, now); err == nil {
		t.Error("unlabeled overdue member accepted; want a named refusal")
	}
}

// membersOf is a hand-built phase record with markPeerPassedOn applied
func membersOf(t *testing.T, spec *pipelineSpec, phase phaseSpec, now time.Time, facts ...memberFacts) *phaseMembers {
	t.Helper()
	members := &phaseMembers{phase: phase, facts: map[string]memberFacts{}, refs: map[string]NodeRef{}, now: now}
	for _, f := range facts {
		members.facts[f.Hostname] = f
	}
	if err := markPeerPassedOn(spec, members); err != nil {
		t.Fatalf("markPeerPassedOn: %v", err)
	}
	return members
}

// a member owing a wider-than-node prerequisite strands once a peer of its
// group passed on past it, and holds nobody here; uncovered, it is coming
func TestPlanParticipantAccountingStrandsBehindItsGroup(t *testing.T) {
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
	r2, err := spec.roleFor("r2")
	if err != nil {
		t.Fatalf("roleFor: %v", err)
	}
	behind := memberFacts{Hostname: "n3", Group: "dom1", Located: &r1, Walk: owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}}
	peerAtB := memberFacts{
		Hostname: "n1", Group: "dom1", Located: &r2, Discovered: true, Live: &NodeClassification{Launchability: Launchable},
		Evidence: dispositionFirstLaunch, Walk: owedWork{Phase: b, Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}},
	}
	for name, peers := range map[string][]memberFacts{"covered": {peerAtB}, "uncovered": nil} {
		members := membersOf(t, spec, b, time.Time{}, append([]memberFacts{behind}, peers...)...)
		accounting, err := planParticipantAccounting(spec, b, &a, members.absent(), time.Time{})
		if err != nil {
			t.Fatalf("%s: planParticipantAccounting: %v", name, err)
		}
		hold, held := accounting.holds["n3"]
		if peers == nil && (!held || hold.Verdict.State != stateComing) {
			t.Errorf("%s: n3 = %+v, want a coming hold", name, hold)
		}
		if peers != nil && (held || accounting.parkedUpstream["dom1"] != 1) {
			t.Errorf("%s: n3 = %+v, parked upstream %v, want stranded: no hold, the group silent here", name, hold, accounting.parkedUpstream)
		}
	}
}

// a peer past the prerequisite but still in its role, with the next phase not
// begun, shares the member's group run: the member failing beside it is
// coming back to that run, never stranded
func TestMarkPeerPassedOnNeedsThePeerPast(t *testing.T) {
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
	owingA := owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}
	tests := []struct {
		name string
		peer owedWork
		want bool
	}{
		{"passed and waiting in the prerequisite's role", owedWork{Phase: b, Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}}, false},
		{"passed and already running the next phase", owedWork{Phase: b, Snapshot: nodePhaseSnapshot{Disposition: dispositionWaitRunning}, RunningAnywhere: true}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			members := membersOf(t, spec, b, time.Time{},
				memberFacts{Hostname: "n3", Group: "dom1", Located: &r1, Walk: owingA},
				memberFacts{Hostname: "n1", Group: "dom1", Located: &r1, Live: &NodeClassification{Launchability: Launchable}, Walk: test.peer})
			if got := members.facts["n3"].PeerPassedOn; got != test.want {
				t.Errorf("peer passed on = %v, want %v", got, test.want)
			}
		})
	}
}

// a former member standing in the graduation target while its walk still
// owes the prerequisite is not past it, so its peers owing the same
// prerequisite stay coming and the compose park never counts it
func TestPlanParticipantAccountingGraduateByLocationStrandsNobody(t *testing.T) {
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
	healthy, err := spec.roleFor("healthy")
	if err != nil {
		t.Fatalf("roleFor: %v", err)
	}
	owingA := owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}
	members := membersOf(t, spec, b, time.Time{},
		memberFacts{Hostname: "graduate", Group: "dom1", Located: &healthy, Walk: owingA},
		memberFacts{Hostname: "n3", Group: "dom1", Located: &r1, Walk: owingA})
	accounting, err := planParticipantAccounting(spec, b, &a, members.absent(), time.Time{})
	if err != nil {
		t.Fatalf("planParticipantAccounting: %v", err)
	}
	if got := accounting.holds["n3"].Verdict.State; got != stateComing {
		t.Errorf("n3 = %s, want coming: a located graduate is not a peer past SNST", got)
	}
	if len(accounting.peersPast) != 0 {
		t.Errorf("peersPast = %v, want none: only the walk carries a member past", accounting.peersPast)
	}
}

// a member written off at a phase that shares this phase's role is ignored
// here, not a hold: the gate must judge the group, never refuse the tick
func TestSelectReadyWrittenOffMemberInASharedRoleNeverHolds(t *testing.T) {
	root := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{"quarantine": "never"},
		"bindings":    testBindings([]string{"screening"}, []string{"quarantine", "healthy"}),
		"suites": map[string]any{
			"a": map[string]any{"script_name": "st", "workflow_name": "a"},
			"b": map[string]any{"script_name": "st", "workflow_name": "b"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening", "suites": []any{"a"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "history"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "quarantine"}},
			},
			map[string]any{
				"name": "MNST", "role": "screening", "suites": []any{"b"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
	cluster := newFakeCluster().withRole("screening", "n1", "n2").
		withTestStatus("st/a", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/a", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	for _, h := range []string{"n1", "n2"} {
		cluster.nodeIDs[h] = "d-" + h
		cluster.groups[h] = "dom1"
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	b, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	selected, _, err := module.selectReady(nil, mustTick(t, module, spec), b, engineDiscoveryFor("MNST", "n1", "n2"))
	if err != nil {
		t.Fatalf("selectReady at MNST: %v", err)
	}
	for _, group := range selected.Withheld {
		if slices.Contains(group.Blockers, "n1") {
			t.Errorf("written-off n1 holds %s at MNST: %+v", group.Group, group)
		}
	}
}

// a drained member a later settlement carried past this phase never reruns
// here, so it must not hold the launch its peers are due
func TestSelectReadyDrainedMovedOnMemberNeverHolds(t *testing.T) {
	in := selectReadyNodesInput{
		phase: gatePhase(),
		discovered: &DiscoverResult{Nodes: []NodeClassification{
			classified("n1", "dom1", Launchable), classified("n2", "dom1", Launchable), classified("n3", "dom1", Resolving),
		}},
		verdicts: map[string]memberVerdict{
			"n1": {State: stateDue, Owed: "MNST"}, "n2": {State: stateDue, Owed: "MNST"},
			"n3": {State: stateMovedOn, Owed: "MNST"},
		},
	}
	selected, _, err := selectReadyNodes(in)
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(selected.Ready) != 1 {
		t.Errorf("withheld = %+v, want dom1 ready without its moved-on member", selected.Withheld)
	}
}

// an unlaunchable member with our run in flight holds as coming: it is not
// excluded, so no shortfall or thinning raises over it
func TestSelectReadyUnlaunchableWithOurRunInFlightHoldsSilently(t *testing.T) {
	in := selectReadyNodesInput{
		phase: gatePhase(),
		discovered: &DiscoverResult{Nodes: []NodeClassification{
			classified("n1", "dom1", Launchable), classified("n2", "dom1", NonLaunchable),
		}},
		verdicts: map[string]memberVerdict{
			"n1": {State: stateDue, Owed: "MNST"}, "n2": {State: stateComing, Owed: "MNST"},
		},
	}
	selected, conditions, err := selectReadyNodes(in)
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if len(selected.Withheld) != 1 || !slices.Contains(selected.Withheld[0].Blockers, "n2") {
		t.Fatalf("withheld = %+v, want dom1 waiting on n2", selected.Withheld)
	}
	if c := conditionOf(conditions, conditionInsufficientNodes, "dom1"); c != nil && !c.Clearing() {
		t.Errorf("insufficient_nodes raised over a coming member: %+v", c)
	}
}

// whether a group still owes a phase reads each member's one state, live
// facts included: an excluded peer owes nothing, and an exhaustion, routed or
// parked away from its role, keeps the campaign open
func TestPlanGroupOwesPhaseReadsOneStatePerMember(t *testing.T) {
	spec := memberStateSpec(t)
	a, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	role := func(name string) *role {
		record, roleErr := spec.roleFor(name)
		if roleErr != nil {
			t.Fatalf("roleFor: %v", roleErr)
		}
		return &record
	}
	tests := []struct {
		name  string
		owed  disposition
		facts memberFacts
		want  bool
	}{
		{"excluded peer in the owed role", dispositionRelaunch, memberFacts{Located: role("r1"), Live: &NodeClassification{Launchability: NonLaunchable}}, false},
		{"due peer in the owed role", dispositionRelaunch, memberFacts{Located: role("r1"), Live: &NodeClassification{Launchability: Launchable}}, true},
		{"routed exhaustion in the owed role", dispositionSettledExhausted, memberFacts{Located: role("r1"), Live: &NodeClassification{Launchability: Launchable}}, true},
		{"routed exhaustion away from the owed role", dispositionSettledExhausted, memberFacts{Located: role("r2"), Live: &NodeClassification{Launchability: Launchable}}, true},
		// our dispatch still in flight returns it to the park, which keeps the campaign open
		{"unrouted exhaustion with our dispatch in flight", dispositionSettledExhausted, memberFacts{Located: role("r2"), Live: &NodeClassification{Launchability: Launchable}, Launched: true}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := test.facts
			f.Hostname, f.Walk = "n1", owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: test.owed}}
			owes, err := planGroupOwesPhase(spec, membersOf(t, spec, a, time.Time{}, f), []string{"n1"}, "SNST")
			if err != nil {
				t.Fatalf("planGroupOwesPhase: %v", err)
			}
			if owes != test.want {
				t.Errorf("owes = %v, want %v", owes, test.want)
			}
		})
	}
}

// an ignored peer is out of the group's story: an overdue or vanished peer
// whose walk passed SNST never strands a member still owing SNST
func TestPlanParticipantAccountingIgnoredPeersStrandNobody(t *testing.T) {
	spec := memberStateSpec(t)
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	a, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	b, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	role := func(name string) *role {
		record, roleErr := spec.roleFor(name)
		if roleErr != nil {
			t.Fatalf("roleFor: %v", roleErr)
		}
		return &record
	}
	owingB := owedWork{Phase: b, Snapshot: nodePhaseSnapshot{Disposition: dispositionSettledExhausted}}
	members := membersOf(t, spec, b, now,
		memberFacts{Hostname: "overdue", Group: "dom1", Located: role("breakfix"), Walk: owingB, RepairWindowStart: now.Add(-2 * time.Hour)},
		memberFacts{Hostname: "vanished", Group: "dom1", Walk: owingB},
		memberFacts{Hostname: "n3", Group: "dom1", Located: role("r1"), Walk: owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}})
	accounting, err := planParticipantAccounting(spec, b, &a, members.absent(), now)
	if err != nil {
		t.Fatalf("planParticipantAccounting: %v", err)
	}
	if hold, held := accounting.holds["n3"]; !held || hold.Verdict.State != stateComing {
		t.Errorf("n3 = %+v (held %v), want a coming hold: no live peer is past SNST", hold, held)
	}
	if accounting.parkedUpstream["dom1"] != 0 {
		t.Errorf("parked upstream = %v, want nothing stranded", accounting.parkedUpstream)
	}
}

// a parked member holds its group whatever the count: at a domain phase and
// at a pair-mode phase the group is withheld even with quorum met beside the
// park, so its peers never launch or pair around it
func TestSelectReadyNodesParkHoldsTheGroupAboveQuorum(t *testing.T) {
	pairPhase := gatePhase()
	pairPhase.LaunchCombine = 2
	for name, phase := range map[string]phaseSpec{"domain": gatePhase(), "pair": pairPhase} {
		t.Run(name, func(t *testing.T) {
			discovered := &DiscoverResult{Nodes: []NodeClassification{
				classified("n1", "dom1", Launchable), classified("n2", "dom1", Launchable), classified("n3", "dom1", Launchable),
			}}
			verdicts := map[string]memberVerdict{
				"n1": {State: stateParked, Parked: parkedUnrouted, Owed: phase.Name},
				"n2": {State: stateDue, Owed: phase.Name},
				"n3": {State: stateDue, Owed: phase.Name},
			}
			result, conditions, err := selectReadyNodes(selectReadyNodesInput{phase: phase, discovered: discovered, verdicts: verdicts})
			if err != nil {
				t.Fatalf("selectReadyNodes: %v", err)
			}
			if len(result.Ready) != 0 || len(result.Withheld) != 1 || !slices.Equal(result.Withheld[0].Blockers, []string{"n1"}) {
				t.Fatalf("result = %+v, want dom1 withheld on n1 with quorum met beside it", result)
			}
			if scarcity := conditionOf(conditions, conditionInsufficientNodes, "dom1"); scarcity != nil && !scarcity.Clearing() {
				t.Errorf("insufficient_nodes raised over a park: %+v", scarcity)
			}
		})
	}
}

// the gate is the review's one decider: while n2 runs here it leaves the
// parks' standing review as it stands rather than raise it
func TestSelectReadyNodesKeepsTheReviewBesideAComingMember(t *testing.T) {
	in := selectReadyNodesInput{
		phase: gatePhase(),
		discovered: &DiscoverResult{Nodes: []NodeClassification{
			classified("n1", "dom1", Launchable), classified("n2", "dom1", Launchable), classified("n3", "dom1", Launchable),
		}},
		verdicts: map[string]memberVerdict{
			"n1": {State: stateParked, Parked: parkedUnrouted, Owed: "MNST"},
			"n2": {State: stateComing, Coming: comingRunning, Owed: "MNST"},
			"n3": {State: stateDue, Owed: "MNST"},
		},
		participants: map[string]string{"n4": "dom1"},
		absentHolds:  map[string]memberHold{"n4": {Hostname: "n4", Verdict: memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "MNST"}}},
	}
	_, conditions, err := selectReadyNodes(in)
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if review := reviewConditionFor(conditions, "dom1"); review == nil || review.action != actionKeep {
		t.Errorf("conditions = %+v, want the parks' review kept while n2 runs", conditions)
	}
}

// an exclusion is data about the phase the member owes: n1, broken while it
// still owes SNST, is named in no cohort_thinned at MNST
func TestSelectReadyNodesNamesAnExclusionOnlyAtTheOwedPhase(t *testing.T) {
	in := selectReadyNodesInput{
		phase: gatePhase(),
		discovered: &DiscoverResult{Nodes: []NodeClassification{
			classified("n1", "dom1", NonLaunchable), classified("n2", "dom1", Launchable), classified("n3", "dom1", Launchable),
		}},
		verdicts: map[string]memberVerdict{
			"n1": {State: stateIgnored, Ignored: ignoredExcluded, Owed: "SNST"},
			"n2": {State: stateDue, Owed: "MNST"}, "n3": {State: stateDue, Owed: "MNST"},
		},
	}
	_, conditions, err := selectReadyNodes(in)
	if err != nil {
		t.Fatalf("selectReadyNodes: %v", err)
	}
	if thinned := conditionOf(conditions, conditionCohortThinned, "dom1"); thinned != nil {
		t.Errorf("cohort_thinned = %+v, want n1 named only at SNST", thinned)
	}
}

// the failed retest's own review wording states the rule with the reset and
// return times it compares, and offers the operator menu
func TestGroupReviewWordsAFailedRetestApart(t *testing.T) {
	phase := phaseSpec{Name: pipeline.PhaseSNST}
	parked := []memberHold{
		{Hostname: "n1", Verdict: memberVerdict{
			State: stateParked, Parked: parkedRetestFailed,
			RetestResetAt: time.Date(2026, 1, 2, 11, 50, 0, 0, time.UTC), RetestReturnedAt: time.Date(2026, 1, 2, 11, 40, 0, 0, time.UTC),
		}},
		{Hostname: "n2", Verdict: memberVerdict{State: stateParked, Parked: parkedUnrouted}},
	}
	conditions, err := groupReview(phase, "dom1", parked, nil, 0)
	if err != nil {
		t.Fatalf("groupReview: %v", err)
	}
	if len(conditions) != 1 || !slices.Equal(conditions[0].Hostnames, []string{"n1", "n2"}) {
		t.Fatalf("conditions = %+v, want one review over both members", conditions)
	}
	for _, want := range []string{"n1 failed its rerun at SNST after the reset at 2026-01-02T11:50:00Z following its return at 2026-01-02T11:40:00Z; it waits for review instead of another remediation trip", "attempts exhausted on n2", "resolve by one of"} {
		if !strings.Contains(conditions[0].Reason, want) {
			t.Errorf("reason = %q, want %q", conditions[0].Reason, want)
		}
	}
}

// a peer that owes the prerequisite because its unit is rerunning it says so
func TestOwedWorkReasonNamesAPendingRetest(t *testing.T) {
	snst := phaseSpec{Name: pipeline.PhaseSNST}
	owing := owedWork{Phase: snst, Snapshot: nodePhaseSnapshot{Disposition: dispositionRetestPending}}
	if got := owedWorkReason(owing, snst); got != "returned from repair; SNST reruns for its unit" {
		t.Errorf("reason = %q, want the pending retest named", got)
	}
}

// a member whose retest is pending at an earlier phase is waited on at a later
// one: only a rerun owed at this phase is the reset being planned, so the group
// at MNST waits on it while a returnee owed MNST itself does not count
func TestGroupWaitsOnARetestPendingAtAnEarlierPhase(t *testing.T) {
	waiting := func(owed pipeline.PhaseType) int {
		in := selectReadyNodesInput{
			phase: gatePhase(),
			discovered: &DiscoverResult{Nodes: []NodeClassification{
				classified("n1", "dom1", Launchable), classified("n2", "dom1", Launchable),
			}},
			verdicts: map[string]memberVerdict{
				"n1": {State: stateComing, Coming: comingRetest, Owed: owed},
				"n2": {State: stateDue, Owed: "MNST"},
			},
		}
		result, _, err := selectReadyNodes(in)
		if err != nil {
			t.Fatalf("selectReadyNodes: %v", err)
		}
		groups := append(slices.Clone(result.Ready), result.Withheld...)
		if len(groups) != 1 {
			t.Fatalf("groups = %+v, want one", groups)
		}
		return groups[0].Waiting
	}
	if got := waiting("SNST"); got != 1 {
		t.Errorf("waiting with a retest pending at SNST = %d, want 1", got)
	}
	if got := waiting("MNST"); got != 0 {
		t.Errorf("waiting with a retest owed at MNST itself = %d, want 0", got)
	}
}

// an unplaced member parked in a group reads as away from the role in the
// group's review, and the sentence does not need a role record
func TestParkReviewReasonNamesAnUnplacedAwayMember(t *testing.T) {
	facts := memberFacts{Hostname: "n9", Unplaced: true}
	holds := []memberHold{{Hostname: "n9", Verdict: memberVerdict{State: stateParked, Parked: parkedCanceled}, Where: facts.where()}}
	reason, err := parkReviewReason(phaseSpec{Name: pipeline.PhaseSNST}, "dom1", parkedCanceled, holds)
	if err != nil {
		t.Fatalf("parkReviewReason: %v", err)
	}
	if want := "n9 (outside every pipeline role) away from the phase's role"; !strings.Contains(reason, want) {
		t.Errorf("reason = %q, want it to say %q", reason, want)
	}
}
