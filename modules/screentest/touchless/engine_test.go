// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the engine preamble — assembly completeness and identity-checked
// spec loading — plus the fixtures the engine tests share
package touchless

import (
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// testBindings covers every testing and handoff role with inert "res-<role>"
// placements plus the universal knobs every spec must declare. Handoff roles
// take IntakeNone: no fixture here exercises the quiesced intake path
func testBindings(testingRoles, handoffRoles []string) map[string]any {
	roleBindings := map[string]any{}
	for _, role := range testingRoles {
		roleBindings[role] = "res-" + role
	}
	for _, role := range handoffRoles {
		roleBindings[role] = "res-" + role
	}
	intake := map[string]any{}
	for _, role := range handoffRoles {
		intake[role] = string(IntakeNone)
	}
	return map[string]any{
		"role_bindings":        roleBindings,
		"role_intake_policy":   intake,
		"notification_channel": "#pipeline-alerts",
	}
}

// engineRootDict is a one-phase, terminal spec: credit is refused on a
// terminal phase's edge (nothing re-verifies a credited graduation), so its
// failure destination is unhealthy, not awaited — a terminal phase has no
// return policy to declare at all
func engineRootDict() map[string]any {
	return map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{"breakfix": "never"},
		"bindings":    testBindings([]string{"screening"}, []string{"breakfix"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suites": []any{"snst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "screening"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix"}},
			},
		},
	}
}

// engineFixture loads the one-phase spec through the real load path, so every
// engine test also exercises parse, graph checks, and identity resolution

func engineFixture(t *testing.T, cluster *fakeCluster) (*Module, *TickContext, phaseSpec) {
	t.Helper()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	return module, mustTick(t, module, spec), phase
}

// retick rebuilds a fresh tick from an existing one's spec: each engine call
// in these tests is its own tick, so fake mutations between calls are seen

func retick(t *testing.T, module *Module, tick *TickContext) *TickContext {
	t.Helper()
	return mustTick(t, module, tick.spec)
}

// mustTick snapshots a fresh tick context; tests spanning ticks rebuild it,
// since a tick's evidence memo deliberately outlives fake mutations

// bareTick stands in for a resolved tick where a test drives one primitive
// straight off a module's deps-direct capabilities, with no spec or scope to
// resolve; New's build reads neither
func bareTick(module *Module) *TickContext {
	deps, _ := module.build(nil, pipeline.ResolvedScope{})
	return &TickContext{deps: deps, exec: newExecutor(deps)}
}

func mustTick(t *testing.T, module *Module, spec *pipelineSpec) *TickContext {
	t.Helper()
	tick, err := module.beginTick(nil, spec, liveScope(t), false)
	if err != nil {
		t.Fatalf("beginTick: %v", err)
	}
	return tick
}

// inWorkflow runs body under a Temporal test environment: the stagger between
// launches sleeps on the workflow clock, which a nil context cannot provide
func inWorkflow(t *testing.T, body func(ctx workflow.Context) error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterWorkflow(body)
	env.ExecuteWorkflow(body)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// walkedOne runs the evidence walk for one node, the single-node call tests
// use in place of the deleted owedPhase convenience wrapper
func walkedOne(t *testing.T, module *Module, tick *TickContext, node NodeRef) owedWork {
	t.Helper()
	walked, err := module.walkedByHostname(nil, tick, []NodeRef{node})
	if err != nil {
		t.Fatalf("walkedByHostname: %v", err)
	}
	return walked[node.Hostname]
}

// dryTick snapshots a fresh dry-run tick: dry_run now lives on the tick
// context, so a test asserting a primitive's plan-only behavior builds one
// of these instead of passing its own dry_run argument
func dryTick(t *testing.T, module *Module, spec *pipelineSpec) *TickContext {
	t.Helper()
	tick, err := module.beginTick(nil, spec, liveScope(t), true)
	if err != nil {
		t.Fatalf("beginTick: %v", err)
	}
	return tick
}

func engineDiscovery(hostnames ...string) *DiscoverResult {
	return engineDiscoveryFor("SNST", hostnames...)
}

func engineDiscoveryFor(phase pipeline.PhaseType, hostnames ...string) *DiscoverResult {
	result := &DiscoverResult{Phase: phase}
	for _, hostname := range hostnames {
		result.Nodes = append(result.Nodes, NodeClassification{
			NodeRef:       NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: "dom1"},
			Group:         "dom1",
			Launchability: Launchable,
		})
	}
	return result
}

func engineSelect(quorum int, hostnames ...string) *SelectResult {
	return &SelectResult{
		Phase:      "SNST",
		Ready:      []GroupReadiness{{Group: "dom1", Ready: true, EffectiveQuorum: quorum, Members: hostnames}},
		Candidates: hostnames,
	}
}

func (f *fakeCluster) withTestStatus(test string, dcn string, status nodeTestStatus) *fakeCluster {
	if f.statusesByTest[test] == nil {
		f.statusesByTest[test] = map[string]nodeTestStatus{}
	}
	f.statusesByTest[test][dcn] = status
	// the fixtures' identity convention: seeding a status registers the node,
	// since the evidence read answers only for registered requested hostnames
	if hostname, ok := strings.CutPrefix(dcn, "d-"); ok && f.nodeIDs[hostname] == "" {
		f.nodeIDs[hostname] = dcn
	}
	return f
}

func conditionsByKind(conditions []NotificationCondition, kind notificationConditionKind) []NotificationCondition {
	matched := make([]NotificationCondition, 0)
	for _, condition := range conditions {
		if condition.Kind == kind {
			matched = append(matched, condition)
		}
	}
	return matched
}

func TestDepsCompleteNamesMissingCapabilities(t *testing.T) {
	if err := newFakeCluster().deps().complete(); err != nil {
		t.Errorf("complete deps = %v, want nil", err)
	}

	err := Deps{}.complete()
	if err == nil {
		t.Fatal("an empty capability set was accepted; a tick over it would nil-panic")
	}
	fields := reflect.TypeOf(Deps{})
	for i := 0; i < fields.NumField(); i++ {
		if !strings.Contains(err.Error(), fields.Field(i).Name) {
			t.Errorf("error %v does not name missing capability %s", err, fields.Field(i).Name)
		}
	}

	oneHole := newFakeCluster().deps()
	oneHole.Locks = nil
	if err := oneHole.complete(); err == nil || !strings.Contains(err.Error(), "Locks") || strings.Contains(err.Error(), "Placement") {
		t.Errorf("error = %v, want exactly the one missing capability named", err)
	}
}

// resolve_spec parses only: a spec's name is a label, and the run's
// (script, entrypoint) pair and its capabilities both arrive at begin_tick
func TestResolveSpecParsesTheSpec(t *testing.T) {
	module := New(newFakeCluster().deps())
	spec, err := module.resolveSpec(engineRootDict())
	if err != nil || spec == nil {
		t.Fatalf("resolveSpec: %v", err)
	}

	// a spec a script rewrote a phase's suite reference into gibberish is
	// still a parse-time refusal, not an identity one
	broken := engineRootDict()
	broken["phases"].([]any)[0].(map[string]any)["suites"] = []any{"no_such_suite"}
	if _, err := module.resolveSpec(broken); err == nil || !strings.Contains(err.Error(), "no_such_suite") {
		t.Errorf("unresolvable suite reference = %v, want a parse-time refusal naming it", err)
	}
}

// engineThreePhaseDict declares SNST -> MNST -> WLST with MNST unrouted, the
// shape the supersession scenarios need: a dead middle phase an operator can
// only exit through a later tagged pass
func engineThreePhaseDict() map[string]any {
	return map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}},
		"bindings":    testBindings([]string{"screening"}, []string{"breakfix", "healthy"}),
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
				"suites": []any{"wlst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 1,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
}

// engineCreditDict is engineThreePhaseDict with SNST's breakfix edge on
// credit: a routed SNST failure settles on the exit attestation
func engineCreditDict() map[string]any {
	raw := engineThreePhaseDict()
	raw["phases"].([]any)[0].(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}}
	return raw
}

// engineRetestDict is engineThreePhaseDict with SNST's breakfix edge on
// retest_phase: a returnee reruns its unit's SNST instead of settling
func engineRetestDict() map[string]any {
	raw := engineThreePhaseDict()
	raw["phases"].([]any)[0].(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "retest_phase"}}
	return raw
}
