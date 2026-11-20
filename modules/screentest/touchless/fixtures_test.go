// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Shared test fixtures: the phase specs and assertion helpers the domain test
// files build on. No tests live here
package touchless

import (
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// detachedCtx parents a context built outside any workflow; resolving a
// scope asks it only for values, and it holds none
type detachedCtx struct{ workflow.Context }

func (detachedCtx) Value(any) any { return nil }

// testScriptID is the script version every test tick runs
var testScriptID = uuid.MustParse("00000000-0000-0000-0000-0000000000a1")

// runningWorkflowCtx is parent running script/workflowName the way a script
// workflow records its run
func runningWorkflowCtx(parent workflow.Context, script, workflowName string) workflow.Context {
	tls := scriptrt.NewThreadLocalStorage("", "")
	tls.SetRunningWorkflow(scriptrt.RunningWorkflow{ScriptID: testScriptID, ScriptName: script, Workflow: workflowName})
	return scriptrt.WithThreadLocalStorageInContext(parent, tls)
}

// runPipelineDict loads dict the way run_pipeline does and runs one tick of it
func runPipelineDict(module *Module, ctx workflow.Context, dict map[string]any, scope pipeline.ResolvedScope, dryRun bool) (*PipelineRunResult, error) {
	spec, err := module.resolveSpec(dict)
	if err != nil {
		return nil, err
	}
	return module.runPipeline(ctx, spec, scope, dryRun)
}

// liveScope is the live pipeline's scope, resolved the only way one exists:
// from a context running that pipeline's registered workflow
func liveScope(t *testing.T) pipeline.ResolvedScope {
	t.Helper()
	ctx := runningWorkflowCtx(detachedCtx{}, pipeline.TouchlessPipelineScriptName, pipeline.TouchlessPipelineEntrypointName)
	scope, err := pipeline.ResolveRunningScope(ctx, pipeline.E2ETouchlessPipelineTag)
	if err != nil {
		t.Fatalf("resolve the live pipeline's scope: %v", err)
	}
	return scope
}

func testPhases() []phaseSpec {
	return []phaseSpec{
		{
			Name: "SNST", Role: "screening", OnPassTo: "MNST", OnPassMechanism: passMechanismHistory,
			OnFailEdges: map[string]onFailEdge{string(groupingUnitNode): {ToRole: "breakfix", OnReturn: returnCredit}},
			MaxTestRuns: 3,
		},
		{Name: "MNST", Role: "screening", OnPassTo: "MRST", OnPassMechanism: passMechanismMove, MaxTestRuns: 3},
		{Name: "MRST", Role: "multirack", OnPassToGraduationRole: "healthy", MaxTestRuns: 3},
	}
}

func resolvedTestPhases(t *testing.T) []phaseSpec {
	t.Helper()
	resolved, err := resolveNextPhaseRoles(testPhases())
	if err != nil {
		t.Fatalf("resolveNextPhaseRoles: %v", err)
	}
	return resolved
}

func phaseByName(t *testing.T, phases []phaseSpec, name pipeline.PhaseType) phaseSpec {
	t.Helper()
	for _, phase := range phases {
		if phase.Name == name {
			return phase
		}
	}
	t.Fatalf("no phase %q in test spec", name)
	return phaseSpec{}
}

func moveIn(actions []PlannedAction) *PlannedAction {
	for i, action := range actions {
		if action.Kind == ActionMove {
			return &actions[i]
		}
	}
	return nil
}

func hasAction(actions []PlannedAction, kind ActionKind) bool {
	for _, action := range actions {
		if action.Kind == kind {
			return true
		}
	}
	return false
}

func recordWith(actions []PlannedAction, transition pipeline.NodeTransitionType) *PlannedAction {
	for i, action := range actions {
		if action.Kind == ActionRecord && action.TransitionType == transition {
			return &actions[i]
		}
	}
	return nil
}

// the two production shapes, driven through the whole load path: parse each
// phase dict, invert the edges, resolve next-phase roles, validate pass
func parseAllPhases(t *testing.T, raws []map[string]any) []phaseSpec {
	t.Helper()
	phases := make([]phaseSpec, 0, len(raws))
	for _, raw := range raws {
		spec, _, err := parsePhaseSpec(raw)
		if err != nil {
			t.Fatalf("parsePhaseSpec(%v): %v", raw["name"], err)
		}
		phases = append(phases, spec)
	}
	return phases
}

// nvl72Phases parses the production NVL72 shape:
// only an SNST failure routes to breakfix, and every phase staggers its
// launches by three minutes
func nvl72Phases(t *testing.T) []phaseSpec {
	t.Helper()
	return parseAllPhases(t, []map[string]any{
		{
			"name": "snst", "role": "screening",
			"suites":          []any{"snst"},
			"grouping":        map[string]any{"unit": "node"},
			"launch":          map[string]any{"unit": "domain", "mode": "available"},
			"stagger_seconds": 180,
			"max_test_runs":   1,
			"on_pass":         map[string]any{"to": "mnst", "via": "history"},
			"on_fail":         map[string]any{"node": map[string]any{"to_role": "breakfix"}},
		},
		{
			"name": "mnst", "role": "screening",
			"suites":          []any{"mnst"},
			"launch":          map[string]any{"unit": "domain", "mode": "all_or_nothing"},
			"min_nodes":       12,
			"stagger_seconds": 180,
			"max_test_runs":   3,
			"on_pass":         map[string]any{"to": "mrst", "via": "move"},
		},
		{
			"name": "mrst", "role": "multi_rack",
			"suites":          []any{"mrst"},
			"launch":          map[string]any{"unit": "domain", "mode": "all_or_nothing", "combine": 2},
			"min_nodes":       12,
			"stagger_seconds": 180,
			"max_test_runs":   3,
			"on_pass":         map[string]any{"to": "wlst", "via": "history"},
		},
		{
			"name": "wlst", "role": "multi_rack",
			"suites":          []any{"wlst"},
			"launch":          map[string]any{"unit": "domain", "mode": "all_or_nothing", "combine": 2},
			"min_nodes":       12,
			"stagger_seconds": 180,
			"max_test_runs":   1,
			"on_pass":         map[string]any{"to_role": "healthy"},
		},
	})
}
