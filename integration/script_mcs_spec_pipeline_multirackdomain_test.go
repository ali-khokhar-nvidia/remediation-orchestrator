// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// MCS scenarios for a multi-rack domain driven through the spec-driven
// touchless engine: node, rack, domain, cross-domain pair and workload phases
// over a topology of two domains, each made of several racks. Rack-sized runs
// are real; domain-sized runs are recorded by the launch gate and settled by
// the scenario, so a scenario states each domain wave's outcome directly.

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// the shape: two domains of mrdRacksPerDomain racks of mrdNodesPerRack nodes
const (
	mrdDomains        = 2
	mrdRacksPerDomain = 4
	mrdNodesPerRack   = 3
	mrdDomainSize     = mrdRacksPerDomain * mrdNodesPerRack
	mrdScript         = "domain_suite.star"
)

var (
	mrdSNST  = specSimTest{script: mrdScript, workflow: "screen_snst_phase"}
	mrdRack  = specSimTest{script: mrdScript, workflow: "screen_fast_in_rack_phase"}
	mrdDom   = specSimTest{script: mrdScript, workflow: "screen_fast_in_domain_phase"}
	mrdCross = specSimTest{script: mrdScript, workflow: "screen_fast_cross_domain_phase"}
	mrdWLST  = specSimTest{script: mrdScript, workflow: "screen_wlst_phase"}
)

// mrdSpecTemplate is a node, rack, domain, cross-domain pair and workload
// chain; the bindings block and the two quorum sizes are the insert points
const mrdSpecTemplate = `
SPEC = {
    "name": "e2e_touchless_spec_pipeline",
%s
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "domain_suite.star", "workflow_name": "screen_snst_phase"},
        "fast_in_rack": {"script_name": "domain_suite.star", "workflow_name": "screen_fast_in_rack_phase"},
        "fast_in_domain": {"script_name": "domain_suite.star", "workflow_name": "screen_fast_in_domain_phase"},
        "fast_cross_domain": {"script_name": "domain_suite.star", "workflow_name": "screen_fast_cross_domain_phase"},
        "wlst": {"script_name": "domain_suite.star", "workflow_name": "screen_wlst_phase"},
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
            "stagger_seconds": 180,
            "on_pass": {"to": "FAST_IN_RACK", "via": "history"},
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
        },
        {
            "name": "FAST_IN_RACK",
            "role": "screening",
            "suites": ["fast_in_rack"],
            "grouping": {"unit": "rack"},
            "launch": {"unit": "rack", "mode": "all_or_nothing"},
            "min_nodes": __RACK_MIN__,
            "max_test_runs": 3,
            "stagger_seconds": 180,
            "on_pass": {"to": "FAST_IN_DOMAIN", "via": "history"},
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "retest_phase"}},
        },
        {
            "name": "FAST_IN_DOMAIN",
            "role": "screening",
            "suites": ["fast_in_domain"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": __DOMAIN_MIN__,
            "max_test_runs": 3,
            "stagger_seconds": 180,
            "on_pass": {"to": "FAST_CROSS_DOMAIN", "via": "history"},
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "retest_phase"}},
        },
        {
            "name": "FAST_CROSS_DOMAIN",
            "role": "screening",
            "suites": ["fast_cross_domain"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
            "min_nodes": __DOMAIN_MIN__,
            "max_test_runs": 3,
            "stagger_seconds": 180,
            "on_pass": {"to": "WLST", "via": "history"},
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "retest_phase"}},
        },
        {
            "name": "WLST",
            "role": "screening",
            "suites": ["wlst"],
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
            "min_nodes": __DOMAIN_MIN__,
            "max_test_runs": 1,
            "stagger_seconds": 180,
            "on_pass": {"to_role": "healthy"},
        },
    ],
}

def run_tick():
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

def tick_check(expected_launched, expected_raised):
    """Run the workflow.

    Args:
        expected_launched: list[string], expected launched.
        expected_raised: list[string], expected raised.
    """
    summary = run_tick()
    exp = sorted(expected_launched)
    act = sorted(summary["launched"])
    missing = [h for h in exp if h not in act]
    extra = [h for h in act if h not in exp]
    testing.assert({"missing": 0, "extra": 0, "m": [], "x": []}, {"missing": len(missing), "extra": len(extra), "m": missing[:6], "x": extra[:6]})
    posted_kinds = ["group_needs_review", "insufficient_nodes", "participant_overdue"]
    raised = sorted(summary["raised"])
    missing_r = [k for k in expected_raised if k not in raised]
    extra_posted = [k for k in raised if k not in expected_raised and any([k.startswith(p) for p in posted_kinds])]
    testing.assert({"missing": [], "extra_posted": []}, {"missing": missing_r, "extra_posted": extra_posted})
    testing.assert([], summary["errors"])

def tick_loose():
    run_tick()

register_workflow(tick_check)
register_workflow(tick_loose)
`

// mrdSuite renders the suite script; bad maps a workflow name to hostnames
// whose group run reports them as known-bad
func mrdSuite(bad map[string][]string) string {
	var b strings.Builder
	for _, wf := range []string{"screen_snst_phase", "screen_fast_in_rack_phase", "screen_fast_in_domain_phase", "screen_fast_cross_domain_phase", "screen_wlst_phase"} {
		quoted := make([]string, 0)
		for _, h := range bad[wf] {
			quoted = append(quoted, fmt.Sprintf("%q", h))
		}
		fmt.Fprintf(&b, `
BAD_%[1]s = [%[2]s]

def %[1]s(node_group):
    """
    Validate a group of nodes.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    bad = {}
    for node in node_group.nodes:
        if node in BAD_%[1]s:
            bad[node] = "synthetic fault"
    if bad:
        return {"result": False, "failure_reason": "synthetic fault", "failed_test": "%[1]s", "repro_cmd": "", "log_path": "", "known_bad_nodes": bad}
    return {"result": True, "failure_reason": "", "failed_test": "", "repro_cmd": "", "log_path": "", "known_bad_nodes": {}}

screentest.validator(register_workflow(%[1]s))
`, wf, strings.Join(quoted, ", "))
	}
	return b.String()
}

type mrdTopo struct {
	all     []string
	domains map[string][]string
	racks   map[string][]string
}

func mrdDomainName(d int) string  { return fmt.Sprintf("dom%d00", d) }
func mrdRackName(d, r int) string { return fmt.Sprintf("dom%d00-R%02d", d, r) }
func mrdNodeName(d, r, n int) string {
	return fmt.Sprintf("dom%d00-R%02d-T%02d", d, r, n)
}

// specMrdNaming is this family's hostname rule: domNNN-RNN-TNN, whose rack
// label carries its domain prefix
var specMrdNaming = specSimNaming{
	pattern:     `^((dom[0-9]+)-R[0-9]+)-T([0-9]+)$`,
	domainGroup: 2, rackGroup: 1, nodeGroup: 3,
}

func mrdBuild(t *testing.T, sim *specSimCluster, domains int) mrdTopo {
	t.Helper()
	sim.naming = specMrdNaming
	topo := mrdTopo{domains: map[string][]string{}, racks: map[string][]string{}}
	for d := 1; d <= domains; d++ {
		for r := 1; r <= mrdRacksPerDomain; r++ {
			for n := 1; n <= mrdNodesPerRack; n++ {
				id := mrdNodeName(d, r, n)
				sim.addNodeWithRack(t, id, mrdDomainName(d), mrdRackName(d, r), specSimResScreening)
				topo.all = append(topo.all, id)
				topo.domains[mrdDomainName(d)] = append(topo.domains[mrdDomainName(d)], id)
				topo.racks[mrdRackName(d, r)] = append(topo.racks[mrdRackName(d, r)], id)
			}
		}
	}
	return topo
}

// mrdSpec renders the spec with a one second stagger: every launch after the
// tick's first is spaced out, so launches of one test never share a workflow id
func mrdSpec(t *testing.T) string {
	t.Helper()
	source := fmt.Sprintf(mrdSpecTemplate, specSimBindingsBlock(t, "screening", "breakfix", "healthy"))
	return strings.NewReplacer(
		`"stagger_seconds": 180`, `"stagger_seconds": 1`,
		"__RACK_MIN__", fmt.Sprint(mrdNodesPerRack),
		"__DOMAIN_MIN__", fmt.Sprint(mrdDomainSize),
	).Replace(source)
}

func mrdEnv(t *testing.T, bad map[string][]string) (*specSimCluster, mrdTopo, *TestEnvironment, *specSimNotificationRecorder) {
	t.Helper()
	sim := newSpecSimCluster(t, specSimResScreening, specSimResBreakfix, specSimResHealthy)
	sim.fakeLaunchOver = mrdNodesPerRack // rack-size runs are real; domain-size runs are recorded and settled by the test
	topo := mrdBuild(t, sim, mrdDomains)
	recorder := &specSimNotificationRecorder{}
	env := setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: specRackEngineScript, source: mrdSpec(t)},
			{name: mrdScript, source: mrdSuite(bad)},
		},
		notifications: recorder,
	})
	SeedRegistryNodes(t, env, topo.all...)
	scopeSpecSimPipelineForScope(t, env, specRackScope, pipeline.PipelineEligibleNodesFilterAllObserved)
	return sim, topo, env, recorder
}

func mrdEntry(t *testing.T, env *TestEnvironment, entry string, args map[string]any) {
	t.Helper()
	run := env.RunWorkflow(pipeline.TouchlessPipelineScriptName, pipeline.TouchlessPipelineSpecEntrypointName,
		map[string]any{"entry": entry, "args": args})
	if run == nil {
		t.Fatalf("%s run was nil", entry)
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("%s: %v", entry, err)
	}
}

func mrdTick(t *testing.T, env *TestEnvironment, launched, raised []string) {
	t.Helper()
	mrdEntry(t, env, "tick_check", map[string]any{
		"expected_launched": append([]string{}, launched...),
		"expected_raised":   append([]string{}, raised...),
	})
}

func mrdLoose(t *testing.T, env *TestEnvironment) {
	t.Helper()
	mrdEntry(t, env, "tick_loose", map[string]any{})
}

func mrdUnion(sets ...[]string) []string {
	out := []string{}
	for _, s := range sets {
		out = append(out, s...)
	}
	slices.Sort(out)
	return out
}

func mrdWithout(all []string, drop ...string) []string {
	out := []string{}
	for _, n := range all {
		if !slices.Contains(drop, n) {
			out = append(out, n)
		}
	}
	return out
}

// mrdTransitionNodes lists the distinct nodes holding a (type, phase) row
func mrdTransitionNodes(t *testing.T, env *TestEnvironment, tt pipeline.NodeTransitionType, phase string) []string {
	t.Helper()
	scope := specRackScope
	rows, err := env.Pool.Query(specSimTenantContext(t), `
		SELECT DISTINCT datacenter_node_id FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3 AND transition_type = $4 AND phase = $5
		ORDER BY 1`, tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, string(tt), phase)
	if err != nil {
		t.Fatalf("transition nodes: %v", err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}

type mrdReset struct{ node, domain, rack string }

func mrdResets(t *testing.T, env *TestEnvironment, phase string) []mrdReset {
	t.Helper()
	scope := specRackScope
	rows, err := env.Pool.Query(specSimTenantContext(t), `
		SELECT datacenter_node_id, COALESCE(domain_name, ''), COALESCE(rack_name, '')
		FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3
		  AND transition_type = 'RESET' AND phase = $4 ORDER BY datacenter_node_id`,
		tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, phase)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []mrdReset
	for rows.Next() {
		var r mrdReset
		if err := rows.Scan(&r.node, &r.domain, &r.rack); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func mrdReturn(t *testing.T, sim *specSimCluster, env *TestEnvironment, host string) {
	t.Helper()
	sim.moveNode(t, host, specSimResScreening)
	sim.resumeNode(t, host)
	specSimSeedRemediationEvent(t, env, host, history.EXITED_BREAKFIX, time.Now())
}

// mrdSeedThrough seeds passes for every node through the named phases
func mrdSeedThrough(t *testing.T, env *TestEnvironment, topo mrdTopo, base time.Time, rack, domain, cross bool) {
	t.Helper()
	mrdSeedSNST(t, env, topo.all, base)
	if rack {
		for name, nodes := range topo.racks {
			seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, mrdRack, nodes, name, screentesthistory.EventTypePassed, base.Add(time.Minute), 1)
		}
	}
	if domain {
		for name, nodes := range topo.domains {
			seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, mrdDom, nodes, name, screentesthistory.EventTypePassed, base.Add(2*time.Minute), 1)
		}
	}
	if cross {
		for name, nodes := range topo.domains {
			seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, mrdCross, nodes, name, screentesthistory.EventTypePassed, base.Add(3*time.Minute), 1)
		}
	}
}

func mrdAwait(t *testing.T, env *TestEnvironment, test specSimTest, nodes []string, want screentesthistory.EventType) {
	t.Helper()
	awaitSpecSimVerdictsForScope(t, env, specRackScope, []string{pipeline.E2ETouchlessSpecPipelineTag}, test, nodes, want)
}

func mrdDispatchSets(t *testing.T, env *TestEnvironment, test specSimTest, seen map[string]bool) []string {
	t.Helper()
	out := []string{}
	for _, set := range specSimDispatchSets(specSimNewDispatches(t, env, test, specSeedRunPrefix, seen)) {
		out = append(out, fmt.Sprintf("%d:%s..%s", len(set), set[0], set[len(set)-1]))
	}
	slices.Sort(out)
	return out
}

func mrdRackSets(topo mrdTopo, racks ...string) []string {
	out := []string{}
	for _, r := range racks {
		n := topo.racks[r]
		out = append(out, fmt.Sprintf("%d:%s..%s", len(n), n[0], n[len(n)-1]))
	}
	slices.Sort(out)
	return out
}

func mrdDomainSets(topo mrdTopo, domains ...string) []string {
	out := []string{}
	for _, d := range domains {
		n := topo.domains[d]
		out = append(out, fmt.Sprintf("%d:%s..%s", len(n), n[0], n[len(n)-1]))
	}
	slices.Sort(out)
	return out
}

func mrdEqual(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

func mrdCount(t *testing.T, what string, got []string, want int) {
	t.Helper()
	if len(got) != want {
		t.Errorf("%s = %d nodes, want %d", what, len(got), want)
	}
}

func mrdPosted(rec *specSimNotificationRecorder, prefix string) []string {
	out := []string{}
	for _, s := range rec.raisesWithPrefix(prefix) {
		out = append(out, s.Key)
	}
	slices.Sort(out)
	return out
}

var mrdTestByWorkflow = map[string]specSimTest{
	"screen_snst_phase": mrdSNST, "screen_fast_in_rack_phase": mrdRack, "screen_fast_in_domain_phase": mrdDom,
	"screen_fast_cross_domain_phase": mrdCross, "screen_wlst_phase": mrdWLST,
}

// mrdSettle takes the recorded (faked) launches since the last call and seeds
// each one's outcome: nodes in bad[workflow] fail, the rest pass
func mrdSettle(t *testing.T, sim *specSimCluster, env *TestEnvironment, bad map[string][]string) []specSimFakeLaunch {
	t.Helper()
	launches := sim.takeFakeLaunches()
	for _, fl := range launches {
		test := mrdTestByWorkflow[fl.Workflow]
		byGroup := map[string][]string{}
		for _, n := range fl.Nodes {
			g := specSimDomainOf(n)
			if fl.Workflow == "screen_snst_phase" {
				g = n
			}
			byGroup[g] = append(byGroup[g], n)
		}
		for g, nodes := range byGroup {
			var failed, passed []string
			for _, n := range nodes {
				if slices.Contains(bad[fl.Workflow], n) {
					failed = append(failed, n)
				} else {
					passed = append(passed, n)
				}
			}
			if fl.Workflow == "screen_snst_phase" {
				for _, n := range passed {
					seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, test, []string{n}, n, screentesthistory.EventTypePassed, time.Now(), 1)
				}
				continue
			}
			if len(passed) > 0 {
				seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, test, passed, g, screentesthistory.EventTypePassed, time.Now(), 1)
			}
			if len(failed) > 0 {
				seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, test, failed, g, screentesthistory.EventTypeFailed, time.Now(), 1)
			}
		}
	}
	return launches
}

func mrdLaunchShape(ls []specSimFakeLaunch, workflow string) []int {
	out := []int{}
	for _, l := range ls {
		if l.Workflow == workflow {
			out = append(out, len(l.Nodes))
		}
	}
	slices.Sort(out)
	return out
}

func mrdInts(t *testing.T, what string, got, want []int) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

func mrdNotIn(nodes []string, prefix string) []string {
	return slices.DeleteFunc(slices.Clone(nodes), func(n string) bool { return strings.HasPrefix(n, prefix) })
}

// TestMCSSpecPipelineMultiRackDomainHappyPath runs every node through the
// whole chain with no faults: each rack runs its own phase, each domain its
// own wave, the pair runs across both domains, and every node ends in the
// healthy reservation with no notice posted
func TestMCSSpecPipelineMultiRackDomainHappyPath(t *testing.T) {
	t.Parallel()
	sim, topo, env, rec := mrdEnv(t, nil)
	d1, d2 := mrdDomainName(1), mrdDomainName(2)
	rackNames := []string{}
	for d := 1; d <= mrdDomains; d++ {
		for r := 1; r <= mrdRacksPerDomain; r++ {
			rackNames = append(rackNames, mrdRackName(d, r))
		}
	}
	seen := map[string]bool{}

	mrdTick(t, env, topo.all, nil)
	mrdInts(t, "SNST launches", mrdLaunchShape(mrdSettle(t, sim, env, nil), "screen_snst_phase"), []int{mrdDomainSize, mrdDomainSize})

	mrdTick(t, env, topo.all, nil)
	mrdEqual(t, "FAST_IN_RACK dispatches", mrdDispatchSets(t, env, mrdRack, seen), mrdRackSets(topo, rackNames...))
	mrdAwait(t, env, mrdRack, topo.all, screentesthistory.EventTypePassed)

	mrdTick(t, env, topo.all, nil)
	mrdInts(t, "FAST_IN_DOMAIN launches", mrdLaunchShape(mrdSettle(t, sim, env, nil), "screen_fast_in_domain_phase"), []int{mrdDomainSize, mrdDomainSize})
	_, _ = d1, d2

	mrdTick(t, env, topo.all, nil)
	mrdInts(t, "FAST_CROSS_DOMAIN launches", mrdLaunchShape(mrdSettle(t, sim, env, nil), "screen_fast_cross_domain_phase"), []int{len(topo.all)})
	for _, n := range topo.all {
		sim.requireOnlyReservation(t, n, specSimResScreening)
	}

	mrdTick(t, env, topo.all, nil)
	mrdInts(t, "WLST launches", mrdLaunchShape(mrdSettle(t, sim, env, nil), "screen_wlst_phase"), []int{len(topo.all)})

	mrdTick(t, env, nil, nil)
	mrdResCounts(t, sim, topo.all, "after WLST pass")
	if got := mrdInReservation(sim, topo.all, specSimResHealthy); got != len(topo.all) {
		t.Errorf("nodes in healthy = %d, want %d", got, len(topo.all))
	}
	for _, p := range []string{"SNST", "FAST_IN_RACK", "FAST_IN_DOMAIN", "FAST_CROSS_DOMAIN", "WLST"} {
		mrdCount(t, p+" PHASE_STARTED", mrdTransitionNodes(t, env, pipeline.NodeTransitionPhaseStarted, p), len(topo.all))
	}
	mrdCount(t, "MOVED_TO_HEALTHY (any phase)", mrdTransitionNodesAny(t, env, pipeline.NodeTransitionMovedToHealthy), len(topo.all))
	mrdCount(t, "MOVED_TO_NEXT_PHASE_RESERVATION", mrdTransitionNodes(t, env, pipeline.NodeTransitionMovedToNextPhaseReservation, "FAST_IN_DOMAIN"), 0)
	mrdCount(t, "ROUTED_TO_BREAKFIX", mrdTransitionNodes(t, env, pipeline.NodeTransitionRoutedToBreakfix, "FAST_IN_RACK"), 0)
	mrdEqual(t, "posted notices", mrdPosted(rec, ""), []string{})
}

// TestMCSSpecPipelineMultiRackDomainRackFaultReturnsInTime pins a whole rack
// exhausting FAST_IN_RACK: only that rack routes to breakfix, the other
// domain proceeds, and the returned rack's reset covers the rack alone
func TestMCSSpecPipelineMultiRackDomainRackFaultReturnsInTime(t *testing.T) {
	t.Parallel()
	sim, topo, env, rec := mrdEnv(t, nil)
	d1, d2 := mrdDomainName(1), mrdDomainName(2)
	badRack := mrdRackName(1, 1)
	dead := topo.racks[badRack]
	base := specSimEvidenceBase()
	mrdSeedSNST(t, env, topo.all, base)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, mrdRack, dead, badRack, screentesthistory.EventTypeFailed, base.Add(10*time.Minute), 3)
	rest := mrdWithout(topo.all, dead...)
	seen := map[string]bool{}

	mrdTick(t, env, rest, nil)
	mrdCount(t, "ROUTED_TO_BREAKFIX FAST_IN_RACK", mrdTransitionNodes(t, env, pipeline.NodeTransitionRoutedToBreakfix, "FAST_IN_RACK"), mrdNodesPerRack)
	for _, n := range dead {
		sim.requireOnlyReservation(t, n, specSimResBreakfix)
	}
	mrdEqual(t, "tick1 racks", mrdDispatchSets(t, env, mrdRack, seen), mrdRackSets(topo, mrdWithoutRack(topo, badRack)...))
	mrdAwait(t, env, mrdRack, rest, screentesthistory.EventTypePassed)

	mrdTick(t, env, topo.domains[d2], nil)
	mrdInts(t, "FAST_IN_DOMAIN launches", mrdLaunchShape(mrdSettle(t, sim, env, nil), "screen_fast_in_domain_phase"), []int{mrdDomainSize})
	mrdLoose(t, env)
	mrdEqual(t, "posted any notice", mrdPosted(rec, ""), []string{})
	mrdCount(t, "d1 FAST_IN_DOMAIN PHASE_STARTED", mrdNotIn(mrdTransitionNodes(t, env, pipeline.NodeTransitionPhaseStarted, "FAST_IN_DOMAIN"), mrdDomainName(2)), 0)

	for _, n := range dead {
		mrdReturn(t, sim, env, n)
	}
	mrdLoose(t, env)
	resets := mrdResets(t, env, "FAST_IN_RACK")
	if len(resets) != mrdNodesPerRack {
		t.Fatalf("resets = %+v, want %d", resets, mrdNodesPerRack)
	}
	for _, r := range resets {
		if !slices.Contains(dead, r.node) || r.rack != badRack || r.domain != d1 {
			t.Errorf("reset marker %+v, want a member of %s in %s", r, badRack, d1)
		}
	}
	mrdCount(t, "FAST_IN_DOMAIN resets", mrdResets2(t, env, "FAST_IN_DOMAIN"), 0)

	mrdTick(t, env, dead, nil)
	mrdAwait(t, env, mrdRack, dead, screentesthistory.EventTypePassed)

	mrdTick(t, env, topo.domains[d1], nil)
	mrdInts(t, "d1 FAST_IN_DOMAIN launches", mrdLaunchShape(mrdSettle(t, sim, env, nil), "screen_fast_in_domain_phase"), []int{mrdDomainSize})
	mrdEqual(t, "posted any notice", mrdPosted(rec, ""), []string{})
}

func mrdWithoutRack(topo mrdTopo, rack string) []string {
	out := []string{}
	for d := 1; d <= mrdDomains; d++ {
		for r := 1; r <= mrdRacksPerDomain; r++ {
			if n := mrdRackName(d, r); n != rack {
				out = append(out, n)
			}
		}
	}
	return out
}

func mrdResets2(t *testing.T, env *TestEnvironment, phase string) []string {
	out := []string{}
	for _, r := range mrdResets(t, env, phase) {
		out = append(out, r.node)
	}
	return out
}

// TestMCSSpecPipelineMultiRackDomainNodeFaultInRack pins a single known-bad
// node inside a rack under the validator's real contract
func TestMCSSpecPipelineMultiRackDomainNodeFaultInRack(t *testing.T) {
	t.Parallel()
	badRack := mrdRackName(1, 1)
	badNode := mrdNodeName(1, 1, 1)
	sim, topo, env, rec := mrdEnv(t, map[string][]string{"screen_fast_in_rack_phase": {badNode}})
	d2 := mrdDomainName(2)
	peers := mrdWithout(topo.racks[badRack], badNode)
	mrdSeedSNST(t, env, topo.all, specSimEvidenceBase())
	seen := map[string]bool{}

	mrdTick(t, env, topo.all, nil)
	mrdAwait(t, env, mrdRack, []string{badNode}, screentesthistory.EventTypeFailed)
	mrdAwait(t, env, mrdRack, mrdWithout(topo.all, append(slices.Clone(peers), badNode)...), screentesthistory.EventTypePassed)
	mrdAwait(t, env, mrdRack, peers, screentesthistory.EventTypeUnknown)
	if got := len(mrdDispatchSets(t, env, mrdRack, seen)); got != mrdDomains*mrdRacksPerDomain {
		t.Errorf("attempt 1 rack dispatches = %d, want %d", got, mrdDomains*mrdRacksPerDomain)
	}

	mrdTick(t, env, mrdUnion(topo.racks[badRack], topo.domains[d2]), nil)
	mrdEqual(t, "attempt2 rack", mrdDispatchSets(t, env, mrdRack, seen), mrdRackSets(topo, badRack))
	mrdInts(t, "d2 FAST_IN_DOMAIN launches", mrdLaunchShape(mrdSettle(t, sim, env, nil), "screen_fast_in_domain_phase"), []int{mrdDomainSize})
	mrdAwait(t, env, mrdRack, []string{badNode}, screentesthistory.EventTypeFailed)

	mrdTick(t, env, topo.racks[badRack], nil)
	mrdEqual(t, "attempt3 rack", mrdDispatchSets(t, env, mrdRack, seen), mrdRackSets(topo, badRack))
	mrdAwait(t, env, mrdRack, []string{badNode}, screentesthistory.EventTypeFailed)

	mrdTick(t, env, nil, nil)
	// observed under the real validator contract: the peers of a known-bad node record
	// UNKNOWN each whole-rack run, so they exhaust the cap too and the whole
	// rack routes, not just the bad node
	mrdEqual(t, "ROUTED_TO_BREAKFIX", mrdTransitionNodes(t, env, pipeline.NodeTransitionRoutedToBreakfix, "FAST_IN_RACK"), topo.racks[badRack])
	if got := mrdInReservation(sim, topo.racks[badRack], specSimResBreakfix); got != mrdNodesPerRack {
		t.Errorf("rack nodes in breakfix = %d, want %d", got, mrdNodesPerRack)
	}
	mrdTick(t, env, nil, nil)
	mrdCount(t, "d1 FAST_IN_DOMAIN started", mrdNotIn(mrdTransitionNodes(t, env, pipeline.NodeTransitionPhaseStarted, "FAST_IN_DOMAIN"), mrdDomainName(2)), 0)
	mrdEqual(t, "posted any notice", mrdPosted(rec, ""), []string{})
}

// TestMCSSpecPipelineMultiRackDomainWLSTFailureParks pins a final-phase
// failure: the failing domain parks on a review notice and routes nowhere
func TestMCSSpecPipelineMultiRackDomainWLSTFailureParks(t *testing.T) {
	t.Parallel()
	badNode := mrdNodeName(2, 3, 2)
	bad := map[string][]string{"screen_wlst_phase": {badNode}}
	sim, topo, env, rec := mrdEnv(t, nil)
	mrdSeedThrough(t, env, topo, specSimEvidenceBase(), true, true, true)

	mrdTick(t, env, topo.all, nil)
	mrdInts(t, "WLST launches", mrdLaunchShape(mrdSettle(t, sim, env, bad), "screen_wlst_phase"), []int{len(topo.all)})

	review := []string{"group_needs_review/WLST/" + mrdDomainName(2)}
	mrdTick(t, env, nil, review)
	mrdTick(t, env, nil, review)
	mrdResCounts(t, sim, topo.all, "after WLST failure")
	t.Logf("healthy: d1=%d d2=%d (d2 holds the failed node)", mrdInReservation(sim, topo.domains[mrdDomainName(1)], specSimResHealthy), mrdInReservation(sim, topo.domains[mrdDomainName(2)], specSimResHealthy))
	// observed: the passing domain graduates on its own while its pair partner parks
	if got := mrdInReservation(sim, topo.domains[mrdDomainName(1)], specSimResHealthy); got != mrdDomainSize {
		t.Errorf("d1 nodes in healthy = %d, want %d (observed: the passed domain graduates alone)", got, mrdDomainSize)
	}
	if got := mrdInReservation(sim, topo.domains[mrdDomainName(2)], specSimResHealthy); got != 0 {
		t.Errorf("d2 nodes in healthy = %d, want 0", got)
	}
	mrdCount(t, "MOVED_TO_HEALTHY (any phase)", mrdTransitionNodesAny(t, env, pipeline.NodeTransitionMovedToHealthy), mrdDomainSize)
	mrdCount(t, "ROUTED_TO_BREAKFIX (any phase)", mrdTransitionNodesAny(t, env, pipeline.NodeTransitionRoutedToBreakfix), 0)
	mrdEqual(t, "posted group_needs_review", mrdPosted(rec, "group_needs_review"), []string{"group_needs_review/WLST/" + mrdDomainName(2)})
}

func mrdSeedSNST(t *testing.T, env *TestEnvironment, nodes []string, at time.Time) {
	t.Helper()
	for _, n := range nodes {
		seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, mrdSNST, []string{n}, n, screentesthistory.EventTypePassed, at, 1)
	}
}

func mrdTransitionNodesAny(t *testing.T, env *TestEnvironment, tt pipeline.NodeTransitionType) []string {
	t.Helper()
	scope := specRackScope
	rows, err := env.Pool.Query(specSimTenantContext(t), `
		SELECT DISTINCT datacenter_node_id FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3 AND transition_type = $4 ORDER BY 1`,
		tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, string(tt))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}

func mrdInReservation(sim *specSimCluster, nodes []string, res string) int {
	c := 0
	for _, n := range nodes {
		if node, ok := sim.cluster.GetNode(n); ok && node.Reservations[res] {
			c++
		}
	}
	return c
}

func mrdResCounts(t *testing.T, sim *specSimCluster, nodes []string, label string) {
	t.Helper()
	t.Logf("%s: screening=%d breakfix=%d healthy=%d", label,
		mrdInReservation(sim, nodes, specSimResScreening), mrdInReservation(sim, nodes, specSimResBreakfix), mrdInReservation(sim, nodes, specSimResHealthy))
}

// TestMCSSpecPipelineMultiRackDomainNodeFaultPeersPassed pins the node-level
// fault with seeded verdicts: the failed node exhausted while its rack peers
// passed. The real validator records UNKNOWN for the peers instead, which
// NodeFaultInRack covers
func TestMCSSpecPipelineMultiRackDomainNodeFaultPeersPassed(t *testing.T) {
	t.Parallel()
	badRack := mrdRackName(1, 1)
	badNode := mrdNodeName(1, 1, 1)
	sim, topo, env, rec := mrdEnv(t, nil)
	d1, d2 := mrdDomainName(1), mrdDomainName(2)
	peers := mrdWithout(topo.racks[badRack], badNode)
	base := specSimEvidenceBase()
	mrdSeedSNST(t, env, topo.all, base)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, mrdRack, []string{badNode}, badRack, screentesthistory.EventTypeFailed, base.Add(10*time.Minute), 3)
	seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, mrdRack, peers, badRack, screentesthistory.EventTypePassed, base.Add(10*time.Minute), 1)
	rest := mrdWithout(topo.all, topo.racks[badRack]...)
	seen := map[string]bool{}

	mrdTick(t, env, rest, nil)
	mrdEqual(t, "ROUTED_TO_BREAKFIX", mrdTransitionNodes(t, env, pipeline.NodeTransitionRoutedToBreakfix, "FAST_IN_RACK"), []string{badNode})
	sim.requireOnlyReservation(t, badNode, specSimResBreakfix)
	if got := mrdInReservation(sim, peers, specSimResScreening); got != mrdNodesPerRack-1 {
		t.Errorf("peers in screening = %d, want %d", got, mrdNodesPerRack-1)
	}
	mrdEqual(t, "tick1 racks", mrdDispatchSets(t, env, mrdRack, seen), mrdRackSets(topo, mrdWithoutRack(topo, badRack)...))
	mrdAwait(t, env, mrdRack, rest, screentesthistory.EventTypePassed)

	mrdTick(t, env, topo.domains[d2], nil)
	mrdInts(t, "d2 FAST_IN_DOMAIN launches", mrdLaunchShape(mrdSettle(t, sim, env, nil), "screen_fast_in_domain_phase"), []int{mrdDomainSize})
	mrdTick(t, env, nil, nil)
	mrdCount(t, "d1 FAST_IN_DOMAIN started", mrdNotIn(mrdTransitionNodes(t, env, pipeline.NodeTransitionPhaseStarted, "FAST_IN_DOMAIN"), mrdDomainName(2)), 0)
	mrdCount(t, "FAST_IN_RACK started outside the bad rack", mrdTransitionNodes(t, env, pipeline.NodeTransitionPhaseStarted, "FAST_IN_RACK"), len(topo.all)-mrdNodesPerRack)
	mrdEqual(t, "posted notices", mrdPosted(rec, ""), []string{})
	_ = d1
}
