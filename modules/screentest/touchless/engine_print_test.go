// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// printTickCluster: dom1 waits on a3, dom2 is fresh, dom3 is short a member
// to exclusion, and dom4 passed both phases and graduates
func printTickCluster() *fakeCluster {
	cluster := newFakeCluster()
	place := func(group string, hosts ...string) {
		cluster.withRole("screening", hosts...)
		for _, host := range hosts {
			cluster.groups[host] = group
			cluster.nodeIDs[host] = "d-" + host
		}
	}
	place("dom1", "a1", "a2", "a3")
	place("dom2", "b1", "b2")
	place("dom3", "c1", "c2")
	place("dom4", "e1", "e2")
	for _, host := range []string{"a1", "a2", "e1", "e2"} {
		cluster.withTestStatus("st/snst", "d-"+host, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	}
	for _, host := range []string{"e1", "e2"} {
		cluster.withTestStatus("st/mnst", "d-"+host, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	}
	cluster.withTestStatus("st/snst", "d-a3", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	cluster.launchabilityByHost["a3"] = Resolving
	cluster.launchabilityByHost["c1"] = NonLaunchable
	cluster.seedStanding(raiseCondition(conditionGroupNeedsReview, "MNST", "dom9", []string{"z1"}, "stuck"))
	return cluster
}

func runPrintTick(t *testing.T, cluster *fakeCluster, dict map[string]any, dry bool) *PipelineRunResult {
	t.Helper()
	var result *PipelineRunResult
	scope := liveScope(t)
	inWorkflow(t, func(ctx workflow.Context) error {
		var err error
		result, err = runPipelineDict(New(cluster.deps()), ctx, dict, scope, dry)
		return err
	})
	return result
}

func requirePrints(t *testing.T, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, "\n----\n") != strings.Join(want, "\n----\n") {
		t.Errorf("prints =\n%s\n\nwant\n%s", strings.Join(got, "\n----\n"), strings.Join(want, "\n----\n"))
	}
}

func TestPrintLiveTickWithHeldGroups(t *testing.T) {
	cluster := printTickCluster()
	runPrintTick(t, cluster, engineTwoPhaseDict(), false)
	requirePrints(t, cluster.prints,
		`touchless tick for e2e_touchless_pipeline.star/pipeline_main_live, run 7
phases: SNST (role screening) -> MNST (role screening)
nodes known from past runs: 0; standing notices: 1`,
		`SNST: 9 node(s) in role screening: 7 launchable, 1 resolving, 1 excluded
  excluded (1): c1 (not launchable)
  groups: 2 ready, 2 held
  dom1 held at SNST: 2/3 launchable, quorum 2; a3 [resolving] temporarily unavailable
  dom3 held at SNST: 1/2 launchable, quorum 2; 1 launchable member(s) of quorum 2
  launched snst on dom2: 2 node(s)
  graduated 2 on to MNST: e1, e2
  tests: 4 passed, 1 running
  raises unhealthy_nodes: c1
  raises insufficient_nodes dom3: c2`,
		`MNST: 9 node(s) in role screening: 7 launchable, 1 resolving, 1 excluded
  excluded (1): c1 (not launchable)
  groups: 1 ready, 3 held
  dom1 held at MNST: 2/3 launchable, quorum 2; a3 [resolving] temporarily unavailable
  dom2 held at MNST: 2/2 launchable, quorum 2; b1 [launchable] has not run SNST; b2 [launchable] has not run SNST
  dom3 held at MNST: 1/2 launchable, quorum 2; c2 [launchable] has not run SNST
  graduated 2 to role healthy: e1, e2
  tests: 2 passed`,
		`touchless tick done, run 7
  raised insufficient_nodes/SNST/dom3: c2
  cleared group_needs_review/MNST/dom9`,
	)
}

// the dry run's footer previews the flush it never sends
func TestPrintDryRunSaysWouldAndPreviewsNotices(t *testing.T) {
	cluster := printTickCluster()
	runPrintTick(t, cluster, engineTwoPhaseDict(), true)
	requirePrints(t, cluster.prints,
		`touchless tick for e2e_touchless_pipeline.star/pipeline_main_live, dry run: nothing is moved, drained, launched, reset, recorded or sent
phases: SNST (role screening) -> MNST (role screening)
nodes known from past runs: 0; standing notices: 1`,
		`SNST: 9 node(s) in role screening: 7 launchable, 1 resolving, 1 excluded
  excluded (1): c1 (not launchable)
  groups: 2 ready, 2 held
  dom1 held at SNST: 2/3 launchable, quorum 2; a3 [resolving] temporarily unavailable
  dom3 held at SNST: 1/2 launchable, quorum 2; 1 launchable member(s) of quorum 2
  would launch snst on dom2: 2 node(s)
  would graduate 2 on to MNST: e1, e2
  tests: 4 passed, 1 running
  would raise unhealthy_nodes: c1
  would raise insufficient_nodes dom3: c2`,
		`MNST: 9 node(s) in role screening: 7 launchable, 1 resolving, 1 excluded
  excluded (1): c1 (not launchable)
  groups: 1 ready, 3 held
  dom1 held at MNST: 2/3 launchable, quorum 2; a3 [resolving] temporarily unavailable
  dom2 held at MNST: 2/2 launchable, quorum 2; b1 [launchable] has not run SNST; b2 [launchable] has not run SNST
  dom3 held at MNST: 1/2 launchable, quorum 2; c2 [launchable] has not run SNST
  would graduate 2 to role healthy: e1, e2
  tests: 2 passed`,
		`touchless dry run done: nothing was written or sent
  would raise insufficient_nodes/SNST/dom3: c2
  would clear group_needs_review/MNST/dom9`,
	)
	if len(cluster.calls)+len(cluster.recorded)+len(cluster.moved)+len(cluster.sentConditions) > 0 {
		t.Errorf("calls=%v recorded=%v moved=%v sent=%v, want a dry tick to write nothing", cluster.calls, cluster.recorded, cluster.moved, cluster.sentConditions)
	}
}

func TestPrintIdlePhaseIsOneLine(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2")
	for _, host := range []string{"n1", "n2"} {
		cluster.groups[host] = "dom1"
		cluster.withTestStatus("st/snst", "d-"+host, nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	}
	runPrintTick(t, cluster, engineRootDict(), false)
	requirePrints(t, cluster.prints,
		`touchless tick for e2e_touchless_pipeline.star/pipeline_main_live, run 7
phases: SNST (role screening)
nodes known from past runs: 0; standing notices: 0`,
		`SNST: nothing to do: nothing due; 2 node(s) in role screening: 2 launchable; tests: 2 running`,
		`touchless tick done, run 7
  no notices raised or cleared`,
	)
}

// prints are observability: a printer that always fails changes no launch,
// move, record or notice, and its failures surface only as result errors
func TestPrintFailureNeverChangesTheTick(t *testing.T) {
	working := printTickCluster()
	runPrintTick(t, working, engineTwoPhaseDict(), false)
	failing := printTickCluster()
	failing.printErr = errors.New("print activity timed out")
	result := runPrintTick(t, failing, engineTwoPhaseDict(), false)

	if len(working.calls) == 0 || len(working.recorded) == 0 || len(working.moved) == 0 || len(working.sentConditions) == 0 {
		t.Fatalf("fixture exercises too little: calls=%d recorded=%d moved=%d sent=%d", len(working.calls), len(working.recorded), len(working.moved), len(working.sentConditions))
	}
	if !reflect.DeepEqual(failing.calls, working.calls) {
		t.Errorf("calls = %v, want %v", failing.calls, working.calls)
	}
	if !reflect.DeepEqual(failing.recorded, working.recorded) {
		t.Errorf("recorded = %+v, want %+v", failing.recorded, working.recorded)
	}
	if !reflect.DeepEqual(failing.moved, working.moved) {
		t.Errorf("moved = %+v, want %+v", failing.moved, working.moved)
	}
	if !reflect.DeepEqual(failing.sentConditions, working.sentConditions) {
		t.Errorf("sent = %+v, want %+v", failing.sentConditions, working.sentConditions)
	}
	var phaseErrors []string
	for _, phase := range result.PhaseErrors {
		phaseErrors = append(phaseErrors, phase.ExecuteErrors...)
	}
	wantPhase := []string{"print phase SNST: print activity timed out", "print phase MNST: print activity timed out"}
	if !reflect.DeepEqual(phaseErrors, wantPhase) {
		t.Errorf("phase errors = %v, want %v", phaseErrors, wantPhase)
	}
	wantFlush := []string{"print tick header: print activity timed out", "print tick footer: print activity timed out"}
	if !reflect.DeepEqual(result.Flush.Errors, wantFlush) {
		t.Errorf("flush errors = %v, want %v", result.Flush.Errors, wantFlush)
	}
}

// a node-unit phase has a group per node, so a 1000-node cohort is where an
// unbounded per-group line would show
func TestPrintStaysBoundedAtCohortScale(t *testing.T) {
	nodeUnit := engineTwoPhaseDict()
	snst := nodeUnit["phases"].([]any)[0].(map[string]any)
	snst["grouping"] = map[string]any{"unit": "node"}
	snst["launch"] = map[string]any{"unit": "node"}
	snst["min_nodes"] = 1
	for _, name := range []string{"domain", "node"} {
		dict := engineTwoPhaseDict()
		if name == "node" {
			dict = nodeUnit
		}
		for _, dry := range []bool{false, true} {
			cluster := newFakeCluster()
			for i := range 1000 {
				host := fmt.Sprintf("node-%04d", i)
				cluster.withRole("screening", host)
				cluster.groups[host] = fmt.Sprintf("dom%02d", i/18)
				cluster.nodeIDs[host] = "d-" + host
				switch i % 4 {
				case 0:
					cluster.withTestStatus("st/snst", "d-"+host, nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
					cluster.launchabilityByHost[host] = Resolving
				case 1:
					cluster.launchabilityByHost[host] = NonLaunchable
				case 2:
					cluster.withTestStatus("st/snst", "d-"+host, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
				}
			}
			runPrintTick(t, cluster, dict, dry)
			if want := len(dict["phases"].([]any)) + 2; len(cluster.prints) != want {
				t.Errorf("%s dry=%v: %d prints, want %d", name, dry, len(cluster.prints), want)
			}
			for i, print := range cluster.prints {
				if len(print) > printByteCap {
					t.Errorf("%s dry=%v: print %d is %d bytes, over %d", name, dry, i, len(print), printByteCap)
				}
			}
		}
	}
}

func TestCapPrintCutsAtALineUnderTheCap(t *testing.T) {
	lines := []string{strings.Repeat("x", 3*printLineCap)}
	for i := range 2000 {
		lines = append(lines, fmt.Sprintf("  line %04d of a long print", i))
	}
	out := capPrint(lines)
	if len(out) > printByteCap {
		t.Fatalf("capped print is %d bytes, over %d", len(out), printByteCap)
	}
	if !strings.HasPrefix(out, strings.Repeat("x", printLineCap)+" ...\n") {
		t.Errorf("an oversized line was not clipped: %q", out[:80])
	}
	if !strings.HasSuffix(out, fmt.Sprintf("more line(s) cut to keep this print under %d bytes", printByteCap)) {
		t.Errorf("cut print does not say lines were cut: %q", out[len(out)-120:])
	}
}

// a refusal is neither an error nor a sent notice, so the footer is the one
// place a tick's refused launches add up
func TestPrintFooterListsRefusedLaunches(t *testing.T) {
	cluster := printTickCluster()
	cluster.refuseLaunches = true
	runPrintTick(t, cluster, engineTwoPhaseDict(), false)
	footer := cluster.prints[len(cluster.prints)-1]
	want := `touchless tick done, run 7
  raised insufficient_nodes/SNST/dom3: c2
  cleared group_needs_review/MNST/dom9
  launches refused (1):
    SNST dom2: b1, b2 (gate refused)`
	if footer != want {
		t.Errorf("footer =\n%s\n\nwant\n%s", footer, want)
	}
}

// runRetestPipeline runs one whole tick over the retest unit
func runRetestPipeline(t *testing.T, cluster *fakeCluster, dry bool) {
	t.Helper()
	module := New(cluster.deps())
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		retestUnit(cluster, workflow.Now(ctx))
		_, err := runPipelineDict(module, ctx, engineRetestDict(), liveScope(t), dry)
		return err
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// the reset line names the node, rack or domain it reran
func TestResetUnitLabelNamesTheUnit(t *testing.T) {
	for want, action := range map[string]PlannedAction{
		"rack dom1-r1": {Unit: groupingUnitRack, RackName: "dom1-r1", DomainName: "dom1"},
		"domain dom1":  {Unit: groupingUnitDomain, DomainName: "dom1"},
		"node n1":      {Unit: groupingUnitNode, Nodes: []NodeRef{{Hostname: "n1"}}, RackName: "r1", DomainName: "dom1"},
	} {
		if got, ok := resetUnitLabel(action); !ok || got != want {
			t.Errorf("resetUnitLabel(%+v) = %q, %v, want %q", action, got, ok, want)
		}
	}
}

// a unit missing its name is worded by the line, not by the label
func TestResetLineWordsAnUnnamedUnit(t *testing.T) {
	for want, action := range map[string]PlannedAction{
		"  reset snst for an unnamed rack: 0 node(s), earlier results cleared":   {Unit: groupingUnitRack, DomainName: "dom1"},
		"  reset snst for an unnamed domain: 0 node(s), earlier results cleared": {Unit: groupingUnitDomain},
		"  reset snst for rack dom1-r1: 0 node(s), earlier results cleared":      {Unit: groupingUnitRack, RackName: "dom1-r1"},
	} {
		if got := resetLine("reset", []string{"snst"}, action); got != want {
			t.Errorf("resetLine(%+v) = %q, want %q", action, got, want)
		}
	}
}

// a unit's reset is printed beside the launches, so an operator can see why
// its earlier passes stopped counting
func TestPrintNamesTheRetestReset(t *testing.T) {
	working := newFakeCluster()
	runRetestPipeline(t, working, false)
	found := false
	for _, print := range working.prints {
		found = found || strings.Contains(print, "  reset snst for domain dom1: 4 node(s), earlier results cleared")
	}
	if !found {
		t.Errorf("prints = %v, want the reset named", working.prints)
	}
}

func TestPrintFailureNeverStopsTheRetestReset(t *testing.T) {
	working := newFakeCluster()
	runRetestPipeline(t, working, false)
	failing := newFakeCluster()
	failing.printErr = errors.New("print activity timed out")
	runRetestPipeline(t, failing, false)
	if len(failing.resetCalls) != len(working.resetCalls) || len(failing.resetCalls) == 0 {
		t.Errorf("resets = %+v, want the reset performed whatever the print does", failing.resetCalls)
	}
}

// a dry tick previews the reset it would plan, from the same place the live
// print reads it
func TestPrintPreviewsTheRetestResetInADryRun(t *testing.T) {
	cluster := newFakeCluster()
	runRetestPipeline(t, cluster, true)
	found := false
	for _, print := range cluster.prints {
		found = found || strings.Contains(print, "  would reset snst for domain dom1: 4 node(s), earlier results cleared")
	}
	if !found || len(cluster.resetCalls) != 0 {
		t.Errorf("prints = %v resets = %+v, want the reset previewed and not performed", cluster.prints, cluster.resetCalls)
	}
}
