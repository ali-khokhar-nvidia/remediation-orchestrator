// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the tick's one send owner
package touchless

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// judged stands in for the tick having read a phase's members
func judged(tick *TickContext, phase phaseSpec) *TickContext {
	tick.memo.membersByPhase[membersKey{judged: phase.Name, at: phase.Name}] = &phaseMembers{phase: phase}
	return tick
}

// a group with no members has no launch unit to re-key to, so its notice
// keeps its own key: an engine-minted label, or a real group whose nodes left
func TestNewConditionSetKeepsTheKeyOfAGroupWithNoMembers(t *testing.T) {
	cluster := newFakeCluster()
	_, tick, phase := engineFixture(t, cluster)
	phase.GroupingUnit, phase.LaunchUnit = groupingUnitNode, groupingUnitDomain
	set, err := newConditionSet(judged(tick, phase), []NotificationCondition{
		raiseCondition(conditionGroupNeedsReview, phase.Name, strayReviewLabel, []string{"n1"}, "stuck"),
		raiseCondition(conditionParticipantOverdue, phase.Name, "n9", []string{"n9"}, "away"),
	})
	if err != nil {
		t.Fatalf("newConditionSet: %v", err)
	}
	if got := []string{set.Conditions[0].Group, set.Conditions[1].Group}; got[0] != strayReviewLabel || got[1] != "n9" {
		t.Errorf("groups = %v, want each memberless group's own key kept", got)
	}
}

// within-tick netting: a clear never nets a same-tick raise on its key,
// duplicates send once, and a send failure never fails the tick

func TestFlushNotificationsNetsWithinTick(t *testing.T) {
	cluster := newFakeCluster()
	module, spec, phase := engineFixture(t, cluster)
	raise := func(group string) NotificationCondition {
		return raiseCondition(conditionGroupNeedsReview, phase.Name, group, []string{"n1"}, "stuck")
	}
	clear := func(group string) NotificationCondition {
		return clearCondition(conditionGroupNeedsReview, phase.Name, group)
	}
	result, err := module.flushNotifications(nil, spec, []*ConditionSet{
		{Conditions: []NotificationCondition{raise("netted"), raise("dup"), raise("dup")}},
		{Conditions: []NotificationCondition{clear("netted"), clear("resolved")}},
	})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	// the netted key's raise outranks its clear, and the resolved key stood
	// raised nowhere, so its clear has nothing to resolve
	if len(result.Raised) != 2 || len(result.Cleared) != 0 {
		t.Errorf("flushed = %+v, want the netted and dup keys raised once each and no clears", result)
	}
	if len(cluster.sentConditions) != 2 {
		t.Errorf("sent = %+v, want the netted and dup raises sent", cluster.sentConditions)
	}

	failing := newFakeCluster()
	failing.notifySendErr = errBoom
	module, spec, _ = engineFixture(t, failing)
	result, err = module.flushNotifications(nil, spec, []*ConditionSet{{Conditions: []NotificationCondition{raise("dom1")}}})
	if err != nil || len(result.Errors) != 1 {
		t.Errorf("flush with failing sender = (%+v, %v), want the error collected, never the tick failed", result, err)
	}
}

// a clear for a key that was never raised and never stood raised has nothing
// to resolve: it sends nothing and never appears in Cleared
func TestFlushNotificationsSkipsClearForNeverRaisedKey(t *testing.T) {
	cluster := newFakeCluster()
	module, tick, phase := engineFixture(t, cluster)
	clear := clearCondition(conditionGroupNeedsReview, phase.Name, "dom1")
	result, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: []NotificationCondition{clear}}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Cleared) != 0 || len(result.Raised) != 0 {
		t.Errorf("flushed = %+v, want nothing reported for a never-raised clear", result)
	}
	if len(cluster.sentConditions) != 0 {
		t.Errorf("sent = %+v, want the never-raised clear skipped", cluster.sentConditions)
	}
}

// a key that stood raised at tick start and no producer raised resolves once
// its phase was judged: exactly one clear sends. Unjudged, it stands
func TestFlushNotificationsSendsClearForStandingKey(t *testing.T) {
	cluster := newFakeCluster()
	cluster.seedStanding(raiseCondition(conditionGroupNeedsReview, "SNST", "dom1", []string{"n1"}, "stuck"))
	module, tick, phase := engineFixture(t, cluster)
	result, err := module.flushNotifications(nil, tick, nil)
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Cleared) != 0 || len(cluster.sentConditions) != 0 {
		t.Errorf("flushed = %+v, want nothing cleared at a phase the tick never judged", result)
	}
	result, err = module.flushNotifications(nil, judged(tick, phase), nil)
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Cleared) != 1 || len(result.Raised) != 0 {
		t.Errorf("flushed = %+v, want exactly one clear for the standing key", result)
	}
	if len(cluster.sentConditions) != 1 {
		t.Errorf("sent = %+v, want the standing key's clear sent", cluster.sentConditions)
	}
}

// whatever no producer raised clears, wherever it was raised from: the
// reserved stray label clears with no reconcile pass this tick, and a key at
// a phase the spec no longer declares clears instead of failing the flush
func TestFlushClearsWhatNoProducerRaised(t *testing.T) {
	cluster := newFakeCluster()
	cluster.seedStanding(raiseCondition(conditionGroupNeedsReview, "SNST", strayReviewLabel, []string{"n9"}, "stray"))
	cluster.seedStanding(raiseCondition(conditionInsufficientNodes, "GONE", "dom1", []string{"n1"}, "short"))
	module, tick, phase := engineFixture(t, cluster)
	result, err := module.flushNotifications(nil, judged(tick, phase), nil)
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	want := []string{"group_needs_review/SNST/" + strayReviewLabel, "insufficient_nodes/GONE/dom1"}
	if !slices.Equal(result.Cleared, want) || len(result.Errors) != 0 {
		t.Errorf("flushed = %+v, want cleared %v", result, want)
	}
}

// a keep leaves its standing notice alone: no send, no clear, and no
// clear for the key from the absence rule either
func TestFlushKeepLeavesTheStandingNoticeAlone(t *testing.T) {
	cluster := newFakeCluster()
	cluster.seedStanding(raiseCondition(conditionGroupNeedsReview, "SNST", "dom1", []string{"n1"}, "parked"))
	module, tick, phase := engineFixture(t, cluster)
	result, err := module.flushNotifications(nil, judged(tick, phase), []*ConditionSet{{Conditions: []NotificationCondition{
		keepCondition(conditionGroupNeedsReview, phase.Name, "dom1"),
	}}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Raised) != 0 || len(result.Cleared) != 0 || len(cluster.sentConditions) != 0 {
		t.Errorf("flushed = %+v, sent = %+v, want the standing review left as it stands", result, cluster.sentConditions)
	}
}

// a raise is unaffected by the standing check: it sends and reports as raised
// regardless of what stood at tick start
func TestFlushNotificationsRaiseStaysRaise(t *testing.T) {
	cluster := newFakeCluster()
	module, tick, phase := engineFixture(t, cluster)
	raise := raiseCondition(conditionGroupNeedsReview, phase.Name, "dom1", []string{"n1"}, "stuck")
	result, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: []NotificationCondition{raise}}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Raised) != 1 || len(result.Cleared) != 0 {
		t.Errorf("flushed = %+v, want the raise reported and nothing cleared", result)
	}
	if len(cluster.sentConditions) != 1 {
		t.Errorf("sent = %+v, want the raise sent", cluster.sentConditions)
	}
}

// a clear between two raises on one key nets neither: a clear says only that
// its producer raises nothing, so both raises union into the one send
func TestFlushMergesEveryRaiseOverAClear(t *testing.T) {
	cluster := newFakeCluster()
	module, tick, phase := engineFixture(t, cluster)
	first := raiseCondition(conditionGroupNeedsReview, phase.Name, "dom1", []string{"n1"}, "first")
	clear := clearCondition(conditionGroupNeedsReview, phase.Name, "dom1")
	second := raiseCondition(conditionGroupNeedsReview, phase.Name, "dom1", []string{"n2"}, "second")
	result, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: []NotificationCondition{first, clear, second}}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Raised) != 1 {
		t.Fatalf("flushed = %+v, want exactly one raise sent", result)
	}
	if len(cluster.sentConditions) != 1 {
		t.Fatalf("sent = %+v, want exactly one condition sent", cluster.sentConditions)
	}
	sent := cluster.sentConditions[0]
	if !slices.Equal(sent.Hostnames, []string{"n1", "n2"}) || sent.Reason != "first; second" {
		t.Errorf("sent = %+v, want both raises unioned over the clear between them", sent)
	}
}

// a data-only kind is tick data, never a sent message: it reports in neither
// Raised nor Cleared, reaches the notifier's Send never, and stands nowhere
// for a later tick to find and clear
func TestFlushNotificationsSkipsDataOnlyKind(t *testing.T) {
	cluster := newFakeCluster()
	module, tick, phase := engineFixture(t, cluster)
	raise := raiseCondition(conditionCohortThinned, phase.Name, "dom1", []string{"n1"}, "thinned")
	result, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: []NotificationCondition{raise}}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Raised) != 0 || len(result.Cleared) != 0 {
		t.Errorf("flushed = %+v, want a data-only raise reported nowhere in the sent lists", result)
	}
	if len(cluster.sentConditions) != 0 {
		t.Errorf("sent = %+v, want nothing sent for a data-only kind", cluster.sentConditions)
	}
	if len(cluster.notifyStore.raisedNotifications) != 0 {
		t.Errorf("standing = %+v, want nothing standing for a data-only kind", cluster.notifyStore.raisedNotifications)
	}
}

// a dry tick flushes nothing: no send, no raised/cleared keys, but the memo
// still reports what the tick judged. A live tick with run id 0 still refuses
func TestFlushNotificationsDryTick(t *testing.T) {
	cluster := newFakeCluster()
	module, spec, phase := engineFixture(t, cluster)
	raise := raiseCondition(conditionGroupNeedsReview, phase.Name, "dom1", []string{"n1"}, "stuck")

	dry := dryTick(t, module, spec.spec)
	result, err := module.flushNotifications(nil, dry, []*ConditionSet{{Conditions: []NotificationCondition{raise}}})
	if err != nil {
		t.Fatalf("flushNotifications(dry): %v", err)
	}
	if len(result.Raised) != 0 || len(result.Cleared) != 0 {
		t.Errorf("dry flush = %+v, want no raised or cleared keys", result)
	}
	if len(cluster.sentConditions) != 0 {
		t.Errorf("sent = %+v, want a dry tick to record no send", cluster.sentConditions)
	}

	liveTick := mustTick(t, module, spec.spec)
	liveTick.pipelineRunID = 0
	if _, err := module.flushNotifications(nil, liveTick, nil); err == nil {
		t.Error("flushNotifications(live, run id 0) = nil error, want the producer-bug refusal")
	}
}

// the flush's Memo counts are the tick memo's size, not a re-derivation: a
// tick that drove one owed walk, one phase's occupant scan, and one
// classification reports exactly those counts at flush
func TestFlushResultReportsMemoCounts(t *testing.T) {
	cluster := newFakeCluster().withRole("breakfix", "n-occ")
	cluster.groups["n1"] = "dom1"
	module, tick, phase := engineFixture(t, cluster)

	if _, err := module.walkedByHostname(nil, tick, []NodeRef{{Hostname: "n1", DatacenterNodeID: "d-n1"}}); err != nil {
		t.Fatalf("walkedByHostname: %v", err)
	}
	if _, err := module.phaseOccupants(nil, tick, phase, engineDiscovery()); err != nil {
		t.Fatalf("phaseOccupants: %v", err)
	}
	if _, err := module.classifyMemo(nil, tick, []string{"n1"}, phase.Name, phase.GroupingUnit); err != nil {
		t.Fatalf("classifyMemo: %v", err)
	}

	result, err := module.flushNotifications(nil, tick, nil)
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	want := MemoCounts{Owed: 1, Occupants: 1, Classified: 1}
	if result.Memo != want {
		t.Errorf("memo counts = %+v, want %+v", result.Memo, want)
	}
}

// a raise naming nobody is a producer bug the flush refuses; a literal
// outside the constructors would read as a clear, which the ownership pin
// below forbids
func TestFlushRefusesRaiseNamingNobody(t *testing.T) {
	cluster := newFakeCluster()
	module, spec, phase := engineFixture(t, cluster)
	nobody := raiseCondition(conditionGroupNeedsReview, phase.Name, "dom1", nil, "stuck")
	tick := retick(t, module, spec)
	if _, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: []NotificationCondition{nobody}}}); err == nil {
		t.Fatal("flush accepted a raise naming no hostnames")
	}
	if len(cluster.sentConditions) != 0 {
		t.Fatalf("sent = %+v, want none", cluster.sentConditions)
	}
}

var conditionLiteral = regexp.MustCompile(`(^|[^\]])NotificationCondition\{|\{Kind: condition[A-Z]`)

// TestConditionsMintedOnlyByConstructors pins raise-or-clear to the two
// constructors: a struct literal elsewhere would carry no intent and be
// sent as a clear
func TestConditionsMintedOnlyByConstructors(t *testing.T) {
	entries, err := packageSources.ReadDir(".")
	if err != nil {
		t.Fatalf("read embedded sources: %v", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "types.go" {
			continue
		}
		source, readErr := packageSources.ReadFile(name)
		if readErr != nil {
			t.Fatalf("read %s: %v", name, readErr)
		}
		// a slice literal of constructed conditions is fine; a struct literal is not
		if conditionLiteral.Match(source) {
			t.Errorf("%s builds a NotificationCondition literal; use raiseCondition or clearCondition", name)
		}
	}
}

// the flush is the one owner stamping domain association: a real label on a
// domain-grouped phase rides to the store as a domain, an engine-minted label
// or a finer grouping unit's label never does
func TestFlushNotificationsStampsDomainAssociation(t *testing.T) {
	cluster := newFakeCluster()
	module, tick, phase := engineFixture(t, cluster)
	if _, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: []NotificationCondition{
		raiseCondition(conditionGroupNeedsReview, phase.Name, "dom1", []string{"n1"}, "stuck"),
		raiseCondition(conditionGroupNeedsReview, phase.Name, strayReviewLabel, []string{"n2"}, "stray"),
	}}}); err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	stamped := map[string]bool{}
	for _, condition := range cluster.sentConditions {
		stamped[condition.Group] = condition.groupIsDomain
	}
	if !stamped["dom1"] || stamped[strayReviewLabel] {
		t.Errorf("stamps = %v, want a domain label read as a domain with no member read this tick, never an engine-minted one", stamped)
	}

	nodeGrouped := newFakeCluster()
	nodeDict := engineRootDict()
	phaseDict := nodeDict["phases"].([]any)[0].(map[string]any)
	phaseDict["grouping"] = map[string]any{"unit": "node"}
	phaseDict["launch"] = map[string]any{"unit": "node"}
	phaseDict["min_nodes"] = 1
	module = New(nodeGrouped.deps())
	spec, err := module.resolveSpec(nodeDict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	if _, flushErr := module.flushNotifications(nil, mustTick(t, module, spec), []*ConditionSet{{Conditions: []NotificationCondition{
		raiseCondition(conditionGroupNeedsReview, "SNST", "n1", []string{"n1"}, "stuck"),
	}}}); flushErr != nil {
		t.Fatalf("flushNotifications: %v", flushErr)
	}
	if len(nodeGrouped.sentConditions) != 1 || nodeGrouped.sentConditions[0].groupIsDomain {
		t.Errorf("sent = %+v, want a node-grouped phase's label never stamped as a domain", nodeGrouped.sentConditions)
	}

	rackGrouped := newFakeCluster()
	rackDict := engineRootDict()
	rackPhase := rackDict["phases"].([]any)[0].(map[string]any)
	rackPhase["grouping"] = map[string]any{"unit": "rack"}
	rackPhase["launch"] = map[string]any{"unit": "rack"}
	module = New(rackGrouped.deps())
	spec, err = module.resolveSpec(rackDict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	if _, flushErr := module.flushNotifications(nil, mustTick(t, module, spec), []*ConditionSet{{Conditions: []NotificationCondition{
		raiseCondition(conditionGroupNeedsReview, "SNST", "dom1-r1", []string{"n1"}, "stuck"),
	}}}); flushErr != nil {
		t.Fatalf("flushNotifications: %v", flushErr)
	}
	if len(rackGrouped.sentConditions) != 1 || rackGrouped.sentConditions[0].groupIsDomain {
		t.Errorf("sent = %+v, want a rack-grouped phase's label never stamped as a domain", rackGrouped.sentConditions)
	}

	// a rack-grouped phase launching by domain still labels racks, so the
	// grouping unit decides, not the launch unit
	rackByDomain := newFakeCluster()
	mixedDict := engineRootDict()
	mixedPhase := mixedDict["phases"].([]any)[0].(map[string]any)
	mixedPhase["grouping"] = map[string]any{"unit": "rack"}
	mixedPhase["launch"] = map[string]any{"unit": "domain"}
	module = New(rackByDomain.deps())
	spec, err = module.resolveSpec(mixedDict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	if _, flushErr := module.flushNotifications(nil, mustTick(t, module, spec), []*ConditionSet{{Conditions: []NotificationCondition{
		raiseCondition(conditionGroupNeedsReview, "SNST", "dom1-r1", []string{"n1"}, "stuck"),
	}}}); flushErr != nil {
		t.Fatalf("flushNotifications: %v", flushErr)
	}
	if len(rackByDomain.sentConditions) != 1 || rackByDomain.sentConditions[0].groupIsDomain {
		t.Errorf("sent = %+v, want a rack-grouped phase's label never stamped as a domain whatever its launch unit", rackByDomain.sentConditions)
	}
}

// a failed notification send counts in its own metric: the flush's errors are
// tick data a script may tolerate, and the counter is the standing signal
func TestFlushNotificationsFailureCountsMetric(t *testing.T) {
	cluster := newFakeCluster()
	cluster.notifySendErr = errBoom
	module, tick, phase := engineFixture(t, cluster)
	sets := []*ConditionSet{{Conditions: []NotificationCondition{
		raiseCondition(conditionGroupNeedsReview, phase.Name, "dom1", []string{"n1"}, ""),
	}}}
	result, err := module.flushNotifications(nil, tick, sets)
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Errors) != 1 {
		t.Fatalf("errors = %v, want the failed send surfaced", result.Errors)
	}
	counted := false
	for _, metric := range cluster.metrics {
		if metric.Name == "touchless_notification_sends_failed" && metric.Labels["phase"] == string(phase.Name) {
			counted = true
		}
	}
	if !counted {
		t.Errorf("metrics = %+v, want the failed send counted", cluster.metrics)
	}
}

// a real tick where one group holds two review subjects — n1 owing MNST
// behind a graduated peer is a cannot-compose park, n3's settled cancel is a
// cancel park — sends the gate's one review naming both nodes and reasons
func TestFlushSendsTheGatesOneReviewForEveryParkOnAKey(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n3", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-p1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-p1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withRole("healthy", "p1").
		seedParticipant("p1", "dom1", time.Time{})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := engineDiscoveryFor("MNST", "n1", "n3")
	selected, sconds, err := module.selectReady(nil, tick, mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	_, oconds, err := module.executeTestRounds(nil, tick, mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if execReview := conditionOf(oconds, conditionGroupNeedsReview, "dom1"); execReview != nil {
		t.Fatalf("execute conditions = %+v, want no review of execute's own: the gate decides it", oconds)
	}
	result, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: sconds}, {Conditions: oconds}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if len(result.Errors) != 0 {
		t.Fatalf("flush errors = %v, want none", result.Errors)
	}
	var sent *NotificationCondition
	for i := range cluster.sentConditions {
		if cluster.sentConditions[i].Kind == conditionGroupNeedsReview && cluster.sentConditions[i].Group == "dom1" {
			sent = &cluster.sentConditions[i]
		}
	}
	if sent == nil {
		t.Fatalf("sent = %+v, want one group_needs_review raise for dom1", cluster.sentConditions)
	}
	if !slices.Contains(sent.Hostnames, "n1") || !slices.Contains(sent.Hostnames, "n3") {
		t.Errorf("sent hostnames = %v, want both the gate's n1 and execute's n3, neither erasing the other", sent.Hostnames)
	}
	if !strings.Contains(sent.Reason, "n1") || !strings.Contains(sent.Reason, "canceled") {
		t.Errorf("sent reason = %q, want both producers' reasons joined", sent.Reason)
	}
}

// a notice clears the tick its subject resolves, a coming member or not:
// n1's compose park stands behind n3, passed on past MNST, n1 is excluded
// this tick, and while n2 runs here the review still clears
func TestFlushClearsAResolvedReviewBesideAComingMember(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2").withRole("healthy", "n3").
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/wlst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		seedParticipant("n3", "dom1", time.Now()).
		seedStanding(raiseCondition(conditionGroupNeedsReview, "MNST", "dom1", []string{"n1"}, "held at MNST"))
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
		cluster.groups[hostname] = "dom1"
	}
	module := New(cluster.deps())
	dict := engineThreePhaseDict()
	dict["phases"].([]any)[1].(map[string]any)["min_nodes"] = 3
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := engineDiscoveryFor("MNST", "n1", "n2")
	discovered.Nodes[0].Launchability = NonLaunchable
	_, conditions, err := module.selectReady(nil, tick, mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	flushed, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: conditions}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	if review := reviewCondition(mnst, "dom1", nil, "").key(); !slices.Contains(flushed.Cleared, review) {
		t.Errorf("flushed = %+v, want the resolved review cleared while n2 is coming", flushed)
	}
}

// a domain-grouped phase keys its notices on the domain: six overdue nodes in
// one domain post one participant_overdue naming all six, and it clears only
// once none of them still raises it
func TestFlushKeysNoticesOnTheGroupingUnit(t *testing.T) {
	overdue := []string{"n1", "n2", "n3", "n4", "n5", "n6"}
	cluster := newFakeCluster().withRole("breakfix", overdue...)
	for _, host := range overdue {
		cluster.withTestStatus("st/snst", "d-"+host, nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
		cluster.groups[host] = "dom1"
	}
	dict := engineTwoPhaseDict()
	module := New(cluster.deps())
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		for _, host := range overdue {
			cluster.seedParticipant(host, "dom1", workflow.Now(ctx).Add(-2*time.Hour))
		}
		overdueSent := func() []NotificationCondition {
			return slices.DeleteFunc(slices.Clone(cluster.sentConditions), func(c NotificationCondition) bool {
				return c.Kind != conditionParticipantOverdue
			})
		}
		if _, err := runPipelineDict(module, ctx, dict, liveScope(t), false); err != nil {
			return err
		}
		if sent := overdueSent(); len(sent) != 1 || sent[0].Group != "dom1" || sent[0].Clearing() || !slices.Equal(sent[0].Hostnames, overdue) || !sent[0].groupIsDomain {
			return fmt.Errorf("sent = %+v, want one participant_overdue on dom1 naming all six", sent)
		}
		// five leave the cluster: the one still overdue keeps the notice standing
		cluster.roleMembers["breakfix"] = []string{"n6"}
		if _, err := runPipelineDict(module, ctx, dict, liveScope(t), false); err != nil {
			return err
		}
		if slices.ContainsFunc(overdueSent(), NotificationCondition.Clearing) {
			return fmt.Errorf("sent = %+v, want no clear while n6 still raises", overdueSent())
		}
		cluster.roleMembers["breakfix"] = nil
		if _, err := runPipelineDict(module, ctx, dict, liveScope(t), false); err != nil {
			return err
		}
		if sent := overdueSent(); !sent[len(sent)-1].Clearing() || sent[len(sent)-1].Group != "dom1" {
			return fmt.Errorf("sent = %+v, want dom1's notice cleared once none raises", sent)
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Error(err)
	}
}
