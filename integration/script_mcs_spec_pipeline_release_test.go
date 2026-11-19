// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// Release-bound graduation targets and the release_roles load rules in
// touchless/bindings.go, with the binding-kind branch in slurm_placement.go's
// MoveNodes.
//
// Each script_mcs_spec_pipeline_*_test.go file is gazelle's own go_test
// target embedding only the shared integration library
// (spec_pipeline_sim.go), so a sibling file's unexported helpers are not
// visible here and this file carries its own minimal spec templates and
// drivers. The screentest module and its store are real; the platform half
// runs against MCS cluster state.

import (
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
)

const specReleaseEngineScript = "e2e_spec_pipeline_release_engine.star"

// specReleaseTemplate binds "screening" (testing) and "unhealthy" (a "never"
// failure destination, which must be a reservation someone owns) and releases
// "healthy" (the terminal graduation target): delivery to it strips every
// reservation a node holds
const specReleaseTemplate = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "screening_reservation", "unhealthy": "unhealthy_reservation"},
        "release_roles": ["healthy"],
        "role_intake_policy": {"unhealthy": "quiesced", "healthy": "none"},
        "notification_channel": "#screentest-spec-harness",
    },
    "hold_policy": {"unhealthy": "never"},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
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
            "on_fail": {"node": {"to_role": "unhealthy"}},
            "on_pass": {"to_role": "healthy"},
        },
    ],
}

def run_tick():
    """
    Run one spec-driven engine tick over the phase.

    Returns:
        dict: launched hostnames and the tick's netted raised condition keys.
    """
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    condition_sets = []
    launched = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        condition_sets.extend([dconds, sconds, rconds, oconds])
        launched.extend(outcome.launched)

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
    return {"launched": launched, "raised": raised}

def tick_loose():
    """
    Run one live tick without asserting its summary; durable effects are
    asserted Go-side against the store.
    """
    run_tick()

register_workflow(tick_loose)
`

const specReleaseSuiteStarlark = `
def snst_phase(node_group):
    """
    Validate a group of nodes for the SNST phase; "-bad" nodes always fail.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    bad = {}
    for node in node_group.nodes:
        if "-bad" in node:
            bad[node] = "synthetic screening failure"
    if bad:
        return {
            "result": False,
            "failure_reason": "synthetic screening failure",
            "failed_test": "snst_synthetic",
            "repro_cmd": "",
            "log_path": "",
            "known_bad_nodes": bad,
        }
    return {"result": True, "failure_reason": "", "failed_test": "", "repro_cmd": "", "log_path": "", "known_bad_nodes": {}}

screentest.validator(register_workflow(snst_phase))
`

func newSpecReleaseSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResUnhealthy)
}

func setupSpecReleaseEnv(t *testing.T, sim *specSimCluster) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening"),
		scripts: []specSimScript{
			{name: specReleaseEngineScript, source: specReleaseTemplate},
			{name: specSimNodeSuiteScript, source: specReleaseSuiteStarlark},
		},
	})
}

func specReleaseLooseTick(t *testing.T, env *TestEnvironment) {
	t.Helper()
	run := runSpecSimEntry(env, "tick_loose", nil)
	if run == nil {
		t.Fatal("tick_loose run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_loose: %v", err)
	}
}

// TestMCSSpecPipelineReleaseGraduationStrippedNotDrained pins that a
// release-bound graduation target with no intake policy strips reservations
// and quiesces nothing: ReleaseNodes with no quiesce
func TestMCSSpecPipelineReleaseGraduationStrippedNotDrained(t *testing.T) {
	t.Parallel()

	sim := newSpecReleaseSim(t)
	node := "gradutedom-node1"
	sim.addNode(t, node, "gradutedom", specSimResScreening)
	env := setupSpecReleaseEnv(t, sim)
	SeedRegistryNodes(t, env, node)
	scopeSpecSimPipeline(t, env, node)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{node}, "gradutedom", screentesthistory.EventTypePassed, time.Now().Add(-time.Minute), 1)

	specReleaseLooseTick(t, env)

	if got := sim.reservationsOf(t, node); len(got) != 0 {
		t.Errorf("node %s: reservations = %v, want stripped to none", node, got)
	}
	if sim.isDrained(t, node) {
		t.Errorf("node %s: drained, want no quiesce on a graduation release", node)
	}
}

// specReleaseLoadRefusal renders a minimal load-only spec (no phases run)
// whose bindings section a case mutates, and asserts resolve_spec refuses it
func specReleaseLoadRefusal(bindingsBlock string) string {
	return `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": ` + bindingsBlock + `,
    "hold_policy": {"unhealthy": "never"},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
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
            "on_fail": {"node": {"to_role": "unhealthy"}},
            "on_pass": {"to_role": "screening"},
        },
    ],
}

def resolve_only():
    """
    Resolve the spec and nothing else — a load-time-only check.
    """
    touchless.resolve_spec(SPEC)

register_workflow(resolve_only)
`
}

// TestMCSSpecPipelineReleaseLoadRefusals pins that role_bindings and
// release_roles coverage is exactly one entry per role, and that a testing
// role can never be release-bound
func TestMCSSpecPipelineReleaseLoadRefusals(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		bindingsBlock string
		want          string
	}{
		{
			name: "role in neither role_bindings nor release_roles",
			bindingsBlock: `{
				"role_bindings": {"screening": "screening_reservation"},
				"notification_channel": "#screentest-spec-harness",
			}`,
			want: "no entry in bindings.role_bindings or bindings.release_roles",
		},
		{
			name: "testing role as release-bound failure destination",
			bindingsBlock: `{
				"role_bindings": {},
				"release_roles": ["screening", "unhealthy"],
				"notification_channel": "#screentest-spec-harness",
			}`,
			want: "owns a placement",
		},
	}
	for _, tt := range cases {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sim := newSpecReleaseSim(t)
			env := setupSpecSimEnv(t, sim, specSimHarness{
				config: specSimPipelineConfig(t, "screening"),
				scripts: []specSimScript{
					{name: "e2e_spec_pipeline_release_refusal.star", source: specReleaseLoadRefusal(tt.bindingsBlock)},
				},
			})
			run := env.RunWorkflow("e2e_spec_pipeline_release_refusal.star", "resolve_only", nil)
			if run == nil {
				t.Fatal("resolve_only run was nil")
			}
			err := run.Get(env.Context(), nil)
			if err == nil {
				t.Fatalf("resolve_spec accepted a spec that should be refused (%s)", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want it naming %q", err, tt.want)
			}
		})
	}
}
