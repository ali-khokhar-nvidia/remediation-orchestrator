// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package screentestfact admits provider facts to tracked screen test workflows.
package screentestfact

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/orchestration"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	knowledgestar "github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	ModuleName        = "screentestfact"
	requestedFactName = "requested"
)

// ModuleConfig enables the module when its configuration table is present.
type ModuleConfig struct{}

func (ModuleConfig) Validate() error { return nil }

func init() {
	modules.RegisterConstruct(ModuleName, func(_ *ModuleConfig, _ *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return NewModule(infra, w)
	})
}

// Module owns saved requests and the controller that launches their callbacks.
type Module struct {
	*orchestration.Controller
	worker                        worker.Worker
	pool                          *pgxpool.Pool
	store                         store.Store
	kg                            knowledge.Graph
	logger                        *slog.Logger
	factCatalog                   *knowledgestar.FactCatalog
	tenantWorkflowExecutor        *workflowexec.TenantExecutor
	executeWorkflow               func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error)
	executeChildWorkflow          func(workflow.Context, core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error)
	queryWorkflowResult           func(workflow.Context, string, string, string, string, bool) (any, error)
	requestScreenTestActivityFn   temporalutil.ExecuteActivityFunc[requestScreenTestArgs, requestScreenTestResult]
	getRequestActivityFn          temporalutil.ExecuteActivityFunc[getRequestArgs, getRequestResult]
	createScreenTestRunActivityFn temporalutil.ExecuteActivityFunc[createScreenTestRunArgs, struct{}]
	loadScreenTestRunActivityFn   temporalutil.ExecuteActivityFunc[loadScreenTestRunArgs, screenTestLaunchOptions]
	updateScreenTestRunActivityFn temporalutil.ExecuteActivityFunc[RunState, struct{}]
}

// NewModule registers the request activities and embedded orchestration controller.
func NewModule(infra modules.Infra, w worker.Worker) (*Module, error) {
	workflowOps := infra.Maestro(w)
	m := &Module{
		worker: w,
		pool:   infra.Pool, store: infra.Store, kg: knowledge.New(infra.Pool), logger: infra.Logger,
		tenantWorkflowExecutor: workflowexec.MustTenantExecutor(infra.TenantWorkflowExecutor),
		executeChildWorkflow:   workflowOps.ExecuteChildWorkflow,
		queryWorkflowResult:    workflowOps.QueryWorkflowResult,
		executeWorkflow: func(ctx context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
			return infra.MaestroCtx(ctx, w).ExecuteWorkflow(ctx, req)
		},
	}
	var runtime *orchestration.ControllerRuntime
	if infra.Pool != nil {
		runtime = &orchestration.ControllerRuntime{
			Graph: m.kg, Store: infra.Store, Runs: orchestration.NewRunStore(infra.Pool),
			WorkflowExecutor: infra.TenantWorkflowExecutor,
			ExecuteWorkflow:  m.executeWorkflow,
		}
	}
	var err error
	m.Controller, err = orchestration.NewController(ModuleName, m, w, orchestration.ControllerConfig{}, runtime)
	if err != nil {
		return nil, err
	}
	m.factCatalog, err = knowledgestar.NewFactCatalog(map[string]*knowledge.Fact{
		requestedFactName: {System: ModuleName, Properties: []knowledge.Property{{Type: "fact_type", Value: requestedFactName}}},
	})
	if err != nil {
		return nil, fmt.Errorf("create screentestfact catalog: %w", err)
	}
	// Saving and publishing is one attempt. Publication failures stay visible to the caller.
	m.requestScreenTestActivityFn = temporalutil.RegisterActivity(w, ModuleName, "request_screen_test", m.requestScreenTestActivity,
		temporalutil.DefaultFastTimeout, temporalutil.WithActivityMaximumAttempts(1))
	m.getRequestActivityFn = temporalutil.RegisterActivity(w, ModuleName, "get_request", m.getRequestActivity,
		temporalutil.DefaultFastTimeout)
	m.createScreenTestRunActivityFn = temporalutil.RegisterActivity(w, ModuleName, "create_screen_test_run", m.createScreenTestRunActivity,
		temporalutil.DefaultFastTimeout)
	m.loadScreenTestRunActivityFn = temporalutil.RegisterActivity(w, ModuleName, "load_screen_test_run", m.loadScreenTestRunActivity,
		temporalutil.DefaultFastTimeout)
	m.updateScreenTestRunActivityFn = temporalutil.RegisterActivity(w, ModuleName, "update_screen_test_run", m.updateScreenTestRunActivity,
		temporalutil.DefaultFastTimeout)
	w.RegisterWorkflow(RunWorkflowName, m.runScreenTest)
	return m, nil
}

func (m *Module) Name() string { return ModuleName }

func (m *Module) Doc() string {
	return "Accept or skip provider facts, optionally look up saved requests, and launch tracked screen tests."
}

func (m *Module) Bindings() scriptrt.StarDict {
	dict := m.Controller.Bindings()
	dict["facts"] = scriptrt.MakeStarValue("Use screentestfact.facts.requested to match a saved request.", m.factCatalog)
	dict["request_screen_test"] = scriptrt.MakeStarFn(
		"Save the test settings and publish a requested fact. Returns the request ID. Requires a workflow context. A publication error leaves the request saved and is returned to the caller.",
		[]scriptrt.Param{
			{Name: "options", Doc: "Dictionary with script_name, workflow_name, and launch_args. The workflow receives launch_args unchanged and owns the test logic."},
			{Name: "custom_workflow_id_prefix", Doc: "Optional workflow ID prefix.", Optional: true, Default: ""},
		},
		[]scriptrt.Return{{Name: "request_id", Doc: "UUID of the saved request."}},
		m.requestScreenTest,
	)
	dict["get_request"] = scriptrt.MakeStarFn(
		"Look up a saved request in the current tenant. Returns None if it is not found. Lookup does not accept the fact or start a test. Requires a workflow context.",
		[]scriptrt.Param{{Name: "request_id", Doc: "UUID of the saved request."}},
		[]scriptrt.Return{{Name: "request", Doc: "Request dictionary with request_id, settings, created_at, and fact_published_at, or None. Expand settings as keyword arguments to start_screen_test alongside context."}},
		m.getRequest,
	)
	dict["accept"] = scriptrt.MakeStarFn(
		"Accept the fact for screen testing in the current callback. This records the decision without starting a test. Repeating the same decision and reason is safe.",
		[]scriptrt.Param{{Name: "context", Doc: "The fact dictionary supplied to this on_fact callback."}, {Name: "reason", Doc: "Why the fact should lead to a screen test."}},
		[]scriptrt.Return{{Name: "context", Doc: "The original fact dictionary after the decision is saved."}},
		m.acceptFact,
	)
	dict["skip"] = scriptrt.MakeStarFn(
		"Skip screen testing for the fact in the current callback. Records the reason and creates no test run. Return from the callback after skipping.",
		[]scriptrt.Param{{Name: "context", Doc: "The fact dictionary supplied to this on_fact callback."}, {Name: "reason", Doc: "Why the fact should not lead to a screen test."}},
		[]scriptrt.Return{{Name: "context", Doc: "The original fact dictionary after the decision is saved."}},
		m.skipFact,
	)
	dict["start_screen_test"] = scriptrt.MakeStarFn(
		"Start a tracked screen test and return its workflow and run IDs. Wait for completion by default; run_async=True returns once the tracking child starts and lets it continue after this callback finishes. The fact must be accepted before the test runs. Each call creates a separate run.",
		[]scriptrt.Param{
			{Name: "script_name", Doc: "Name of the script containing the test workflow."},
			{Name: "workflow_name", Doc: "Name of the test workflow."},
			{Name: "context", Doc: "The fact dictionary supplied to this on_fact callback."},
			{Name: "launch_args", Doc: "Keyword arguments passed unchanged to the test workflow.", Optional: true, Default: map[string]any{}},
			{Name: "custom_workflow_id_prefix", Doc: "Optional workflow ID prefix.", Optional: true, Default: ""},
			{Name: "run_async", Doc: "Whether to launch the screen test run asynchronously.", Optional: true, Default: false},
		},
		[]scriptrt.Return{
			{Name: "workflow_id", Doc: "ID of the tracking workflow."},
			{Name: "run_id", Doc: "Temporal execution ID of the tracking workflow."},
		},
		m.startScreenTest,
	)
	return dict
}

func (m *Module) StarTypes() []scriptrt.StarType { return knowledgestar.StarTypes() }

// ValidateRegistration rejects callbacks that cannot receive the supplied fact.
func (*Module) ValidateRegistration(wf *scriptrt.Workflow) error {
	fn := wf.MainFn
	count := fn.NumParams()
	if fn.HasVarargs() {
		count--
	}
	if fn.HasKwargs() {
		count--
	}
	first := ""
	if count-fn.NumKwonlyParams() > 0 {
		first, _ = fn.Param(0)
	}
	if first != "fact" {
		return fmt.Errorf("workflow %q must declare fact as its first positional parameter", fn.Name())
	}
	for i := 1; i < count; i++ {
		if name, _ := fn.Param(i); fn.ParamDefault(i) == nil {
			return fmt.Errorf("workflow %q requires parameter %q, but screentestfact supplies only fact", fn.Name(), name)
		}
	}
	argTypes, err := wf.ArgTypes()
	if err != nil {
		return err
	}
	fact := argTypes.Args["fact"]
	if len(argTypes.PositionalArgsOrder) != 1 || argTypes.PositionalArgsOrder[0] != "fact" || !fact.Positional || fact.Type != "dict[string:any]" {
		return fmt.Errorf("workflow %q must document fact exactly once under Args as dict[string:any]", fn.Name())
	}
	return nil
}

// DefaultTenantScheduleFallback keeps fact polling enabled for the default tenant
// while its dynamic schedules require an explicit opt-in from the module.
func (*Module) DefaultTenantScheduleFallback() bool { return true }

// ScheduleSpecs also works when the loader builds tenant metadata without a database.
func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	const pollWorkflow = ModuleName + "/poll_fact_triggers"
	return []client.ScheduleOptions{{
		ID:      pollWorkflow,
		Spec:    client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: time.Minute}}},
		Action:  &client.ScheduleWorkflowAction{ID: pollWorkflow, Workflow: pollWorkflow, TaskQueue: taskQueue},
		Overlap: enums.SCHEDULE_OVERLAP_POLICY_SKIP,
	}}
}

// FactLaunchSucceeded needs no bookkeeping; the callback explicitly accepts or skips.
func (m *Module) FactLaunchSucceeded(context.Context, *orchestration.PreparedLaunch, client.WorkflowRun) error {
	return nil
}

// FactLaunchFailed needs no extra bookkeeping because the controller records
// and returns the callback's launch error.
func (m *Module) FactLaunchFailed(context.Context, *orchestration.PreparedLaunch, error) error {
	return nil
}
