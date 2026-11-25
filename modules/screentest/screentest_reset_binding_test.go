// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type resetBindingRun struct {
	domainReads []getHostnamesInDomainArgs
	domainReset []pipeline.ResetPipelineDomainArgs
	testsReset  []pipeline.ResetPipelineTestsArgs
	phasesReset []pipeline.ResetDomainToPhaseArgs
	err         error
}

// runResetStarlark drives the real reset bindings against stubbed activities
// over a domain d1 whose only rack is r1. Like the real read, the stub
// names racks only when asked
func runResetStarlark(t *testing.T, starBody string) resetBindingRun {
	t.Helper()
	return runResetWithStore(t, starBody, nil, "")
}

func runResetWithStore(t *testing.T, starBody string, pool *pgxpool.Pool, tenant string) resetBindingRun {
	t.Helper()
	var run resetBindingRun

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registry := newMockNodeRegistryProvider().AddNode("", "h1", "dcn-1").AddNode("", "h2", "dcn-2")
	members := []string{"h1", "h2", "overlap", "unregistered"}
	for i := 1; i <= 18; i++ {
		host := fmt.Sprintf("d1r1T-%02d", i)
		members = append(members, host)
		registry.AddNode("", host, "id-"+host)
	}
	readFn := func(_ context.Context, args getHostnamesInDomainArgs) (*getHostnamesInDomainResult, error) {
		run.domainReads = append(run.domainReads, args)
		result := &getHostnamesInDomainResult{Hostnames: members, DomainName: "d1"}
		if args.ResolveRacks {
			result.RackNames = []string{"r1"}
		}
		return result, nil
	}
	resetDomainFn := func(_ context.Context, args pipeline.ResetPipelineDomainArgs) (*pipeline.ResetPipelineDomainResult, error) {
		run.domainReset = append(run.domainReset, args)
		return &pipeline.ResetPipelineDomainResult{}, nil
	}
	resetTestsFn := func(_ context.Context, args pipeline.ResetPipelineTestsArgs) (*pipeline.ResetPipelineTestsResult, error) {
		run.testsReset = append(run.testsReset, args)
		return &pipeline.ResetPipelineTestsResult{}, nil
	}

	m := &Module{config: &ModuleConfig{}, nodeRegistryProvider: registry}
	lookup := func(_ context.Context, args phaseResetLookup) (*pipeline.PhaseResetDefinition, error) {
		if args.PipelineName != "test" || args.Phase != "MNST" {
			return nil, fmt.Errorf("unexpected lookup: %+v", args)
		}
		return &pipeline.PhaseResetDefinition{Scope: pipeline.PipelineScope{ScriptName: "test.star", EntrypointName: "main"}, Phases: []pipeline.PhaseResetTests{{Phase: "MNST"}, {Phase: "MRST"}}}, nil
	}
	write := func(_ context.Context, args pipeline.ResetDomainToPhaseArgs) (*pipeline.ResetPipelineDomainResult, error) {
		run.phasesReset = append(run.phasesReset, args)
		return &pipeline.ResetPipelineDomainResult{}, nil
	}
	if pool != nil {
		m.pool = pool
		activities := &screentestActivities{module: m}
		writer := pipeline.NewActivities(pool, nil, nil)
		lookup = func(ctx context.Context, args phaseResetLookup) (*pipeline.PhaseResetDefinition, error) {
			return activities.resolvePhaseReset(tenantcontext.WithTenantUUIDInContext(ctx, tenant), args)
		}
		write = func(ctx context.Context, args pipeline.ResetDomainToPhaseArgs) (*pipeline.ResetPipelineDomainResult, error) {
			return writer.ResetDomainToPhase(tenantcontext.WithTenantUUIDInContext(ctx, tenant), args)
		}
	}
	locations := func(_ context.Context, args getNodeLocationsArgs) (*getNodeLocationsResult, error) {
		res := &getNodeLocationsResult{Locations: map[string]topology.NodeLocation{}}
		for _, h := range args.Hostnames {
			domain := "d1"
			if h == "overlap" {
				domain = "d2"
			}
			res.Locations[h] = topology.NodeLocation{DomainName: domain}
		}
		return res, nil
	}
	m.getNodeLocationsFn = temporalutil.NewExecuteActivityFunc("screentest", "locations", locations, temporalutil.DefaultFastTimeout)
	env.RegisterActivityWithOptions(locations, activity.RegisterOptions{Name: "screentest/locations"})
	m.resolvePhaseResetFn = temporalutil.NewExecuteActivityFunc("screentest", "lookup", lookup, temporalutil.DefaultFastTimeout)
	m.resetDomainToPhaseFn = temporalutil.NewExecuteActivityFunc("screentest", "restart", write, temporalutil.DefaultFastTimeout)
	env.RegisterActivityWithOptions(lookup, activity.RegisterOptions{Name: "screentest/lookup"})
	env.RegisterActivityWithOptions(write, activity.RegisterOptions{Name: "screentest/restart"})
	m.getHostnamesInDomainFn = temporalutil.NewExecuteActivityFunc("screentest", "get_hostnames_in_domain", readFn, temporalutil.DefaultFastTimeout)
	m.resetPipelineDomainFn = temporalutil.NewExecuteActivityFunc("screentest", "reset_pipeline_domain", resetDomainFn, temporalutil.DefaultFastTimeout)
	m.resetPipelineTestsFn = temporalutil.NewExecuteActivityFunc("screentest", "reset_pipeline_domain_test", resetTestsFn, temporalutil.DefaultFastTimeout)
	env.RegisterActivityWithOptions(readFn, activity.RegisterOptions{Name: "screentest/get_hostnames_in_domain"})
	env.RegisterActivityWithOptions(resetDomainFn, activity.RegisterOptions{Name: "screentest/reset_pipeline_domain"})
	env.RegisterActivityWithOptions(resetTestsFn, activity.RegisterOptions{Name: "screentest/reset_pipeline_domain_test"})

	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(
			m.Doc(),
			func(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
				return m.ToStarDict(s, logger)
			},
			m.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: starBody})
	if err != nil {
		t.Fatalf("load script: %v", err)
	}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return errors.New("main is not a Starlark function")
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, rt, mainFn, nil)
		return executeErr
	})
	run.err = env.GetWorkflowError()
	return run
}

func resetBody(scope pipeline.PipelineScope, call string) string {
	return fmt.Sprintf("def main():\n    screentest.%s\n", fmt.Sprintf(call, scope.ScriptName, scope.EntrypointName))
}

func TestPipelineResetDomainBindingWiresTheRack(t *testing.T) {
	registered := pipeline.TouchlessPipelineScope()
	unregistered := pipeline.PipelineScope{ScriptName: "adhoc.star", EntrypointName: "main"}
	call := `pipeline_reset_domain("%s", "%s", "h1", rack_name = "r1")`

	run := runResetStarlark(t, resetBody(registered, call))
	if run.err != nil {
		t.Fatalf("workflow failed: %v", run.err)
	}
	if len(run.domainReads) != 1 || run.domainReads[0].RackName != "r1" || !run.domainReads[0].ResolveRacks || !run.domainReads[0].RequireDomainName {
		t.Fatalf("topology reads = %+v, want one read for rack r1 resolving racks under a registered scope", run.domainReads)
	}
	if len(run.domainReset) != 1 || run.domainReset[0].RackName != "r1" || run.domainReset[0].DomainName != "d1" ||
		!slices.Equal(run.domainReset[0].OverrideRacks, []string{"r1"}) {
		t.Errorf("reset = %+v, want rack r1 of d1 with the resolved racks carried as override racks", run.domainReset)
	}

	run = runResetStarlark(t, resetBody(unregistered, call))
	if run.err != nil {
		t.Fatalf("unregistered workflow failed: %v", run.err)
	}
	if len(run.domainReads) != 1 || run.domainReads[0].ResolveRacks || run.domainReads[0].RequireDomainName {
		t.Errorf("topology reads = %+v, want no rack resolution for an unregistered scope", run.domainReads)
	}
	if len(run.domainReset) != 1 || run.domainReset[0].RackName != "r1" || len(run.domainReset[0].OverrideRacks) != 0 {
		t.Errorf("reset = %+v, want the rack named and no override racks", run.domainReset)
	}
}

func TestPipelineResetDomainTestBindingWiresTheRack(t *testing.T) {
	registered := pipeline.TouchlessPipelineScope()
	call := `pipeline_reset_domain_test("%s", "%s", "example_screen_test.star", "screen_test_ran", "SNST", "h1", rack_name = "r1")`

	run := runResetStarlark(t, resetBody(registered, call))
	if run.err != nil {
		t.Fatalf("workflow failed: %v", run.err)
	}
	if len(run.domainReads) != 1 || run.domainReads[0].RackName != "r1" || run.domainReads[0].ResolveRacks {
		t.Fatalf("topology reads = %+v, want one read for rack r1 resolving no racks", run.domainReads)
	}
	if len(run.testsReset) != 1 || run.testsReset[0].RackName != "r1" || run.testsReset[0].DomainName != "d1" || run.testsReset[0].Phase != pipeline.PhaseSNST {
		t.Errorf("reset = %+v, want rack r1 of d1 at SNST", run.testsReset)
	}
}

func TestPipelineResetDomainTestBindingNamesTheRackInASubsetRefusal(t *testing.T) {
	call := `pipeline_reset_domain_test("%s", "%s", "example_screen_test.star", "screen_test_ran", "SNST", "h1", node_subset = ["elsewhere"], rack_name = "r1")`
	run := runResetStarlark(t, resetBody(pipeline.TouchlessPipelineScope(), call))
	if run.err == nil || !strings.Contains(run.err.Error(), `not in rack "r1" of the domain of "h1"`) {
		t.Errorf("err = %v, want the refusal to name the rack", run.err)
	}
	if len(run.testsReset) != 0 {
		t.Errorf("reset = %+v, want nothing reset", run.testsReset)
	}
}

func TestPipelineResetDomainTestBindingScopesTheResetToTheSuite(t *testing.T) {
	call := `pipeline_reset_domain_test("%s", "%s", "example_screen_test.star", "screen_test_ran", "SNST", "h1", suite_name = "gpu_burn")`
	run := runResetStarlark(t, resetBody(pipeline.TouchlessPipelineScope(), call))
	if run.err != nil {
		t.Fatalf("workflow failed: %v", run.err)
	}
	if len(run.testsReset) != 1 || len(run.testsReset[0].Tests) != 1 || run.testsReset[0].Tests[0].SuiteName != "gpu_burn" {
		t.Errorf("reset = %+v, want one test scoped to suite gpu_burn", run.testsReset)
	}
}

func TestResetToPhaseBinding(t *testing.T) {
	call := func(nodes string) resetBindingRun {
		return runResetStarlark(t, fmt.Sprintf("def main():\n    result = screentest.pipeline_reset_domain_to_phase('test', %q, phase='MNST')\n    if result['phases'] != ['MNST', 'MRST']:\n        fail('unexpected reset result')\n", nodes))
	}
	run := call("h[1-2],h1")
	if run.err != nil || len(run.phasesReset) != 1 {
		t.Fatalf("reset: %+v", run)
	}
	got := run.phasesReset[0]
	if !slices.Equal(got.DatacenterNodeIDs, []string{"dcn-1", "dcn-2"}) || got.DomainName != "d1" || got.ResetAt.IsZero() {
		t.Fatalf("write: %+v", got)
	}
	run = call("d1r1T-[01-10],d1r1T-[16-18]")
	if run.err != nil || len(run.phasesReset) != 1 || len(run.phasesReset[0].DatacenterNodeIDs) != 13 {
		t.Fatalf("disjoint ranges: %+v", run)
	}
	run = call("h1")
	if run.err != nil || len(run.phasesReset) != 1 || len(run.phasesReset[0].DatacenterNodeIDs) != 1 {
		t.Fatalf("subset: %+v", run)
	}
	for _, nodes := range []string{"h1,overlap", "h1,unregistered", "h1,elsewhere", "h[1-x]", "h1,,h2", ""} {
		run := call(nodes)
		if run.err == nil || len(run.phasesReset) != 0 {
			t.Errorf("%q: %+v", nodes, run)
		}
	}
}

func TestResetToPhaseFromActiveRegistration(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenant := uuid.NewString()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant)
	if _, err := pool.Exec(ctx, `INSERT INTO tenants (uuid,id,status) VALUES ($1,$2,'active')`, tenant, "restart-"+tenant); err != nil {
		t.Fatal(err)
	}
	scope := pipeline.PipelineScope{ScriptName: "test.star", EntrypointName: "main"}
	var version uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO scripts (tenant_uuid,name,contents) VALUES ($1,$2,'# example') RETURNING id`, tenant, scope.ScriptName).Scan(&version); err != nil {
		t.Fatal(err)
	}
	spec := []byte(`{"name":"test","suites":{"a":{"script_name":"screens.star","workflow_name":"first"},"b":{"script_name":"screens.star","workflow_name":"second"}},"phases":[{"name":"SNST","role":"screening","suites":["a"],"min_nodes":1,"launch":{"unit":"domain"},"on_pass":{"to":"MNST","via":"history"}},{"name":"MNST","role":"screening","suites":["b"],"min_nodes":1,"launch":{"unit":"domain"},"on_pass":{"to_role":"screening"}}]}`)
	register := func(spec []byte) {
		t.Helper()
		if err := pipeline.RegisterPipeline(ctx, pool, pipeline.RegisterPipelineArgs{Scope: scope, ScriptID: version, Name: "test", Spec: spec}); err != nil {
			t.Fatal(err)
		}
	}
	register(spec)
	script := "def main():\n    return screentest.pipeline_reset_domain_to_phase('test', 'h[1-2]', phase='MNST')\n"
	if run := runResetWithStore(t, script, pool, tenant); run.err != nil {
		t.Fatal(run.err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM screentest_pipeline_resets WHERE tenant_uuid=$1 AND restart_phase='MNST' AND test_workflow_name='screen_test_second'`, tenant).Scan(&n); err != nil || n != 2 {
		t.Fatalf("expected two active-version cutoffs, got %d: %v", n, err)
	}
	register([]byte(strings.Replace(string(spec), `"second"`, `"different"`, 1)))
	if run := runResetWithStore(t, script, pool, tenant); run.err == nil || !strings.Contains(run.err.Error(), "disagree") {
		t.Fatalf("conflicting active specs: %v", run.err)
	}
}
