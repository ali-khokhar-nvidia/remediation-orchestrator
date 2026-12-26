// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

var (
	ErrMaxConcurrencyExceeded                 = errors.New("max concurrency exceeded")
	ErrCircuitBreakerOpen                     = errors.New("circuit breaker is open")
	ErrEntrypointDisabled                     = errors.New("entrypoint is disabled")
	ErrWorkflowAlreadyExists                  = errors.New("workflow already exists")
	ErrRequestedConfigVersionCannotLoadScript = errors.New("requested tenant config version cannot load the script")
)

type Maestro struct {
	Store                   store.Store
	Runtime                 *scriptrt.Runtime
	Worker                  worker.Worker
	Client                  client.Client
	MaterializedViewManager *MaterializedViewManager
	TenantWorkflowExecutor  *workflowexec.TenantExecutor
	metrics                 *metrics

	// tenantRuntimeBuilder, when set, returns a per-tenant *scriptrt.Runtime
	// for non-default tenants. The default tenant always uses Runtime.
	tenantRuntimeBuilder func(context.Context, string) (*scriptrt.Runtime, error)

	// configRefRuntimeBuilder, when set, builds a per-tenant runtime pinned to a
	// specific config version instead of the tenant's active config. The
	// onboarding smoke-test path uses it to compile and run a draft config's
	// scripts before that config is activated; without it a brand-new tenant has
	// no active config, so the runtime carries no module namespaces.
	configRefRuntimeBuilder func(context.Context, string, tenant.ConfigRef) (*scriptrt.Runtime, error)

	getLatestScriptFn                   temporalutil.ExecuteActivityFunc[getLatestScriptArgs, getLatestScriptResult]
	getScriptByIDFn                     temporalutil.ExecuteActivityFunc[getScriptByIDArgs, getScriptByIDResult]
	resolveDependencyScriptsFn          temporalutil.ExecuteActivityFunc[resolveDependencyScriptsArgs, resolveDependencyScriptsResult]
	getEntrypointsFromStoreFn           temporalutil.ExecuteActivityFunc[getEntrypointsFromStoreArgs, getEntrypointsFromStoreResult]
	getEntrypointsByScriptIDFromStoreFn temporalutil.ExecuteActivityFunc[getEntrypointsByScriptIDFromStoreArgs, getEntrypointsByScriptIDFromStoreResult]
	executeWorkflowFn                   temporalutil.ExecuteActivityFunc[executeWorkflowArgs, executeWorkflowResult]
	validateWorkflowExecutionFn         temporalutil.ExecuteActivityFunc[validateWorkflowArgs, validateWorkflowResult]
	getWorkflowQueryResultFn            temporalutil.ExecuteActivityFunc[getWorkflowQueryResultArgs, getWorkflowQueryResultResult]
	addMemberToCoordinatorFn            temporalutil.ExecuteActivityFunc[addMemberToCoordinatorArgs, addMemberToCoordinatorResult]
	cancelWorkflowsFn                   temporalutil.ExecuteActivityFunc[cancelWorkflowsArgs, cancelWorkflowsResult]
}

// NewMinimal returns a *Maestro suitable for invoking ExecuteWorkflow and
// ExecuteFn from a context that carries a Temporal client.
// Activity-registered closures (executeWorkflowFn, etc.) are unset, which is
// fine because those are only used by the workflow-context paths
// (ExecuteWorkflowFromWorkflow, ExecuteChildWorkflow).
//
// rt is expected to already be the per-tenant runtime for the calling context's
// tenant. The minimal instance's tenantRuntimeBuilder simply returns rt for any
// non-default tenant lookup, so script-load paths work without a separate
// config-fetcher injection.
func NewMinimal(ctx context.Context, s store.Store, rt *scriptrt.Runtime, w worker.Worker, tenantWorkflowExecutor *workflowexec.TenantExecutor) *Maestro {
	m := &Maestro{
		Store:                  s,
		Runtime:                rt,
		Worker:                 w,
		Client:                 temporalutil.ClientFromContext(ctx),
		metrics:                NewMetrics(),
		TenantWorkflowExecutor: tenantWorkflowExecutor,
	}
	m.tenantRuntimeBuilder = func(context.Context, string) (*scriptrt.Runtime, error) {
		return rt, nil
	}
	return m
}

// NewWorkflowMinimal lets dynamic workflow-loaded modules use core workflow
// helpers without registering process-side services from inside workflow code.
//
// WARNING: this intentionally carries Store into workflow-context helper code.
// That is not ideal because Starlark load() dependency resolution may query the
// database while the Temporal workflow is executing/replaying. This is a known
// determinism risk that we are temporarily accepting; prefer replacing this with
// activity-preloaded dependency scripts when the workflow history size tradeoff
// is addressed.
func NewWorkflowMinimal(s store.Store, rt *scriptrt.Runtime, w worker.Worker, tenantWorkflowExecutor *workflowexec.TenantExecutor) *Maestro {
	m := &Maestro{
		Store:                  s,
		Runtime:                rt,
		Worker:                 w,
		metrics:                NewMetrics(),
		TenantWorkflowExecutor: tenantWorkflowExecutor,
	}
	m.tenantRuntimeBuilder = func(context.Context, string) (*scriptrt.Runtime, error) {
		return rt, nil
	}
	m.getLatestScriptFn = temporalutil.NewExecuteActivityFunc[getLatestScriptArgs, getLatestScriptResult]("core", "get_latest_script", nil, temporalutil.DefaultFastTimeout)
	m.getScriptByIDFn = temporalutil.NewExecuteActivityFunc[getScriptByIDArgs, getScriptByIDResult]("core", "get_script_by_id", nil, temporalutil.DefaultFastTimeout)
	m.resolveDependencyScriptsFn = temporalutil.NewExecuteActivityFunc[resolveDependencyScriptsArgs, resolveDependencyScriptsResult]("core", "resolve_dependency_scripts", nil, temporalutil.DefaultFastTimeout)
	m.getEntrypointsFromStoreFn = temporalutil.NewExecuteActivityFunc[getEntrypointsFromStoreArgs, getEntrypointsFromStoreResult]("core", "get_entrypoints_from_store", nil, temporalutil.DefaultFastTimeout)
	m.getEntrypointsByScriptIDFromStoreFn = temporalutil.NewExecuteActivityFunc[getEntrypointsByScriptIDFromStoreArgs, getEntrypointsByScriptIDFromStoreResult]("core", "get_entrypoints_by_script_id_from_store", nil, temporalutil.DefaultFastTimeout)
	m.executeWorkflowFn = temporalutil.NewExecuteActivityFunc[executeWorkflowArgs, executeWorkflowResult]("core", "execute_workflow", nil, temporalutil.DefaultFastTimeout)
	m.validateWorkflowExecutionFn = temporalutil.NewExecuteActivityFunc[validateWorkflowArgs, validateWorkflowResult]("core", "validate_workflow_execution", nil, temporalutil.DefaultFastTimeout)
	m.getWorkflowQueryResultFn = temporalutil.NewExecuteActivityFunc[getWorkflowQueryResultArgs, getWorkflowQueryResultResult]("core", "get_workflow_query_result", nil, temporalutil.DefaultFastTimeout)
	m.addMemberToCoordinatorFn = temporalutil.NewExecuteActivityFunc[addMemberToCoordinatorArgs, addMemberToCoordinatorResult]("core", "add_member_to_coordinator", nil, temporalutil.DefaultFastTimeout)
	m.cancelWorkflowsFn = temporalutil.NewExecuteActivityFunc[cancelWorkflowsArgs, cancelWorkflowsResult]("core", "cancel_workflows", nil, temporalutil.DefaultFastTimeout)
	return m
}

func New(s store.Store, rt *scriptrt.Runtime, w worker.Worker, tc client.Client, tenantWorkflowExecutor *workflowexec.TenantExecutor) *Maestro {
	m := &Maestro{
		Store:                  s,
		Runtime:                rt,
		Worker:                 w,
		Client:                 tc,
		metrics:                NewMetrics(),
		TenantWorkflowExecutor: tenantWorkflowExecutor,
	}

	a := &activities{store: s, runtime: rt, maestro: m}

	m.getLatestScriptFn = temporalutil.RegisterActivity(w, "core", "get_latest_script", a.getLatestScript, temporalutil.DefaultFastTimeout)
	m.getScriptByIDFn = temporalutil.RegisterActivity(w, "core", "get_script_by_id", a.getScriptByID, temporalutil.DefaultFastTimeout)
	m.resolveDependencyScriptsFn = temporalutil.RegisterActivity(w, "core", "resolve_dependency_scripts", a.resolveDependencyScripts, temporalutil.DefaultFastTimeout)
	m.getEntrypointsFromStoreFn = temporalutil.RegisterActivity(w, "core", "get_entrypoints_from_store", a.getEntrypointsFromStore, temporalutil.DefaultFastTimeout)
	m.getEntrypointsByScriptIDFromStoreFn = temporalutil.RegisterActivity(w, "core", "get_entrypoints_by_script_id_from_store", a.getEntrypointsByScriptIDFromStore, temporalutil.DefaultFastTimeout)
	m.executeWorkflowFn = temporalutil.RegisterActivity(w, "core", "execute_workflow", a.executeWorkflow, temporalutil.DefaultFastTimeout)
	m.validateWorkflowExecutionFn = temporalutil.RegisterActivity(w, "core", "validate_workflow_execution", a.validateWorkflowExecution, temporalutil.DefaultFastTimeout)
	m.getWorkflowQueryResultFn = temporalutil.RegisterActivity(w, "core", "get_workflow_query_result", a.getWorkflowQueryResult, temporalutil.DefaultFastTimeout)
	m.addMemberToCoordinatorFn = temporalutil.RegisterActivity(w, "core", "add_member_to_coordinator", a.addMemberToCoordinator, temporalutil.DefaultFastTimeout)
	m.cancelWorkflowsFn = temporalutil.RegisterActivity(w, "core", "cancel_workflows", a.cancelWorkflows, temporalutil.DefaultFastTimeout)
	return m
}

// SetTenantRuntimeBuilder injects a function that builds a per-tenant
// *scriptrt.Runtime from a tenant ID. Used by script-load paths to give
// non-default tenants a runtime with their modules. The default tenant always
// uses m.Runtime; this builder is only consulted for non-default tenants.
func (m *Maestro) SetTenantRuntimeBuilder(rb func(context.Context, string) (*scriptrt.Runtime, error)) {
	m.tenantRuntimeBuilder = rb
}

// SetConfigRefRuntimeBuilder injects a function that builds a per-tenant
// *scriptrt.Runtime pinned to a specific config version. Consulted only when a
// WorkflowExecutionRequest carries a non-zero ConfigRef (the onboarding
// smoke-test path); all other dispatches resolve the runtime from the tenant's
// active config via tenantRuntimeBuilder.
func (m *Maestro) SetConfigRefRuntimeBuilder(rb func(context.Context, string, tenant.ConfigRef) (*scriptrt.Runtime, error)) {
	m.configRefRuntimeBuilder = rb
}

// runtimeForTenant returns the runtime used to load scripts for the given
// tenant. The default tenant uses m.Runtime; non-default tenants get a
// per-tenant runtime built from their TOML config via the injected builder.
// Errors when called for a non-default tenant without a builder configured —
// that combination indicates a wiring bug rather than a runtime decision.
func (m *Maestro) runtimeForTenant(ctx context.Context, tenantID string) (*scriptrt.Runtime, error) {
	if tenantID == "" || tenantID == tenant.DefaultTenantID || tenantID == tenant.DefaultTenantUUID.String() {
		return m.Runtime, nil
	}
	if m.tenantRuntimeBuilder == nil {
		return nil, fmt.Errorf("no tenant runtime builder configured but request is for non-default tenant %q", tenantID)
	}
	return m.tenantRuntimeBuilder(ctx, tenantID)
}

// TriggerEntrypointsForEvent is a generic method to trigger entrypoints for various event types.
// It handles fetching matching entrypoints, filtering by target_config, and executing workflows.
func (m *Maestro) TriggerEntrypointsForEvent(
	ctx context.Context,
	entrypointType scriptrt.EntrypointType,
	scriptName, workflowName string,
	args map[string]any,
) {
	entrypoints, err := m.Store.GetLatestEntrypoints(ctx, entrypointType)
	if err != nil {
		m.metrics.recordEntrypointTriggerFailure(ctx, string(entrypointType), scriptName, workflowName)
		return
	}

	for _, entrypoint := range entrypoints {
		triggerConfig, err := scriptrt.GetOptionalEntrypointOpt[map[string]any](entrypoint, "target_config")
		if err != nil || triggerConfig == nil || *triggerConfig == nil {
			continue
		}

		targetConfig := *triggerConfig
		triggerScript, hasScript := targetConfig["script"].(string)
		triggerWorkflow, hasWorkflow := targetConfig["workflow"].(string)

		// Check if this entrypoint's filters match the event
		if (!hasScript || triggerScript == scriptName) && (!hasWorkflow || triggerWorkflow == workflowName) {
			req := WorkflowExecutionRequest{
				TaskQueue:    m.Worker.TaskQueue(),
				ScriptName:   entrypoint.ScriptName(),
				WorkflowName: entrypoint.WorkflowName(),
				WorkflowID:   fmt.Sprintf("%s_%s_%s-%s-%s-%d", entrypointType, entrypoint.ScriptName(), entrypoint.Name(), scriptName, workflowName, time.Now().UnixNano()),
				Args:         args,
			}

			// Best-effort execution: track failures but don't fail the main operation
			if _, err := m.ExecuteWorkflow(ctx, req); err != nil {
				m.metrics.recordEntrypointTriggerFailure(ctx, string(entrypointType), scriptName, workflowName)
			}
		}
	}
}

// This is called from execute_workflow.go when automatic events occur (tripped, auto_reset)
// or from workflowserver when manual resets happen.
// action is one of: "tripped", "auto_reset", or "manually_reset".
func (m *Maestro) TriggerCircuitBreakerEntrypoints(ctx context.Context, scriptName, workflowName, action, user string) {
	args := map[string]any{
		"script_name":   scriptName,
		"workflow_name": workflowName,
		"action":        action,
		"user":          user,
	}
	m.TriggerEntrypointsForEvent(ctx, scriptrt.EntrypointTypeOnCircuitBreakerToggled, scriptName, workflowName, args)
}

// GetLatestScript retrieves the latest version of a script by name.
// This is a workflow-safe activity call that can be used from workflow contexts.
func (m *Maestro) GetLatestScript(ctx workflow.Context, scriptName string) (*scriptrt.Script, error) {
	result, err := m.getLatestScriptFn(ctx, getLatestScriptArgs{
		ScriptName: scriptName,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get latest version of script %s: %w", scriptName, err)
	}
	return result.Script, nil
}

type ScriptWorkflowArgs struct {
	ScriptID   uuid.UUID
	ScriptName string

	FunctionName string
	FunctionArgs *scriptrt.Args

	ClusterID      string   `json:"cluster_id,omitempty"`
	DatacenterID   string   `json:"datacenter_id,omitempty"`
	RestartReasons []string `json:"restart_reasons,omitempty"`

	// SkipIndexing controls whether workflow runs skip automatic indexing.
	// false (default) means index normally, true means skip indexing.
	SkipIndexing bool `json:"skip_indexing,omitempty"`

	// Existing histories omit this dispatch flag and retain their handler/control
	// behavior; new incident workflows must fail closed without a safe checkpoint.
	BoundHistory bool `json:"bound_history,omitempty"`

	// ConfigRef, when non-zero, pins the tenant config version the worker builds
	// its runtime from. Used by the onboarding smoke-test path to execute a draft
	// config's modules before activation; empty for normal dispatches, which use
	// the tenant's active config.
	ConfigRef tenant.ConfigRef `json:"config_ref,omitempty"`
}

const ScriptWorkflowName = "script-workflow"

// PersistEntrypoints writes all registered entrypoints from a session to the database.
// Should be called after LoadScript at call sites where proper context is available.
func PersistEntrypoints(ctx context.Context, st store.Store, session *scriptrt.Session) error {
	if session.InWorkflow() || session.IsValidationSession() {
		return nil
	}
	entrypoints, err := session.GetEntrypoints()
	if err != nil {
		return err
	}
	workflowsByName := make(map[string]store.WorkflowRegistration)
	for _, e := range entrypoints {
		if err := st.AddOrUpdateEntrypoint(ctx, e); err != nil {
			return fmt.Errorf("entrypoint %s: %w", e.Type(), err)
		}
		wf := e.Workflow()
		workflowsByName[wf.MainFn.Name()] = store.WorkflowRegistration{
			WorkflowName:   wf.MainFn.Name(),
			MaxConcurrency: wf.MaxConcurrency,
		}
	}
	workflows := make([]store.WorkflowRegistration, 0, len(workflowsByName))
	for _, workflow := range workflowsByName {
		workflows = append(workflows, workflow)
	}
	if err := st.SyncWorkflowsForScript(ctx, session.GetScript().ID, workflows); err != nil {
		return fmt.Errorf("sync workflows for script %s: %w", session.GetScript().Name, err)
	}
	return nil
}

type (
	FilteredEntrypoint struct {
		Entrypoint   *scriptrt.Entrypoint
		WorkflowID   string
		Hostname     string
		ClusterID    string
		DatacenterID string
		Args         map[string]any
	}

	EntrypointFilterArgs struct {
		Entrypoints []*scriptrt.Entrypoint
	}

	EntrypointFilterResult struct {
		Filtered     []*FilteredEntrypoint
		GlobalDedupe bool
	}

	EntrypointFilterFunc func(ctx workflow.Context, args EntrypointFilterArgs) (*EntrypointFilterResult, error)
)

const entrypointLoadDepScriptsVersion = "entrypoint-load-dependency-scripts"

// childPrepareLoadDepScriptsVersion: pin load() deps when preparing a child from workflow code.
const childPrepareLoadDepScriptsVersion = "child-prepare-load-dependency-scripts"

// childPrepareDepsVersion gates how child-prepare pins load() deps:
//
//	1: pin deps but bind the parent context (bug: runs parent CleanupWorkflow); kept for replay.
//	2: pin deps only.
func childPrepareDepsVersion(ctx workflow.Context) workflow.Version {
	return workflow.GetVersion(ctx, childPrepareLoadDepScriptsVersion, 1, 2)
}

// loadEntrypointsWithDeps loads store entrypoints into runtime entrypoints via
// pre-resolved load() dependency scripts. This path is safe to call from
// workflow code because it never reaches back to the store during load().
func loadEntrypointsWithDeps(
	ctx workflow.Context,
	m *Maestro,
	entrypoints []*store.Entrypoint,
	depsByRoot map[uuid.UUID]map[string]*scriptrt.Script,
) ([]*scriptrt.Entrypoint, error) {
	workflow.GetVersion(ctx, entrypointLoadDepScriptsVersion, 1, 1)
	loaded := make([]*scriptrt.Entrypoint, 0, len(entrypoints))
	var errs []error

	for _, e := range entrypoints {
		deps := depsByRoot[e.Script.ID]
		if deps == nil {
			deps = map[string]*scriptrt.Script{}
		}
		s, err := m.Runtime.LoadScript(e.Script,
			scriptrt.WithWorkflowContext(ctx),
			scriptrt.WithDependencyScripts(deps),
		)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to load script %q: %w", e.Script.Name, err))
			continue
		}
		ep, err := s.GetEntrypoint(e.Type, e.Name)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to get entrypoint %q: %w", e.Name, err))
			continue
		}
		loaded = append(loaded, ep)
	}

	if len(errs) > 0 {
		return loaded, fmt.Errorf("failed to load some entrypoints: %w", errors.Join(errs...))
	}

	return loaded, nil
}

// GetEntrypoints is a method form of the free function, usable as a method value
// matching entrypointpoller.GetEntrypointsFunc.
func (m *Maestro) GetEntrypoints(ctx workflow.Context, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	return getEntrypoints(ctx, m, et)
}

// HasEntrypoint reports whether the latest scripts contain the requested entrypoint.
func (m *Maestro) HasEntrypoint(ctx workflow.Context, et scriptrt.EntrypointType, scriptName, entrypointName string) (bool, error) {
	// Reusing the plural activity preserves command ordering for histories recorded
	// by GetEntrypoints; entrypointExists also understands their recorded result shape.
	res, err := m.getEntrypointsFromStoreFn(ctx, getEntrypointsFromStoreArgs{
		EntrypointType: et,
		ExistenceCheck: &entrypointLookup{
			ScriptName:     scriptName,
			EntrypointName: entrypointName,
		},
	}).Get(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to check entrypoint: %w", err)
	}
	return entrypointExists(res, scriptName, entrypointName), nil
}

func entrypointExists(res *getEntrypointsFromStoreResult, scriptName, entrypointName string) bool {
	if res.EntrypointExists {
		return true
	}
	return findRecordedEntrypoint(res, scriptName, entrypointName) != nil
}

// findRecordedEntrypoint filters res.Entrypoints client-side, so it matches
// whether res came from a scoped lookup (one entry) or an old history
// recorded before scoping existed (the full type-wide list)
func findRecordedEntrypoint(res *getEntrypointsFromStoreResult, scriptName, entrypointName string) *store.Entrypoint {
	for _, entrypoint := range res.Entrypoints {
		if entrypoint.Name == entrypointName && entrypoint.Script.Name == scriptName {
			return entrypoint
		}
	}
	return nil
}

// GetEntrypoint fetches a single named entrypoint scoped to one script
func (m *Maestro) GetEntrypoint(ctx workflow.Context, et scriptrt.EntrypointType, scriptName, entrypointName string) (*scriptrt.Entrypoint, error) {
	res, err := m.getEntrypointsFromStoreFn(ctx, getEntrypointsFromStoreArgs{
		EntrypointType: et,
		Lookup: &entrypointLookup{
			ScriptName:     scriptName,
			EntrypointName: entrypointName,
		},
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get entrypoint: %w", err)
	}
	// Loading scripts runs cleanup hooks that can schedule activities. Load the
	// entire recorded result before filtering to preserve legacy replay commands;
	// new scoped activity results contain only the requested entrypoint.
	loaded, err := loadEntrypointsWithDeps(ctx, m, res.Entrypoints, res.DependencyScripts)
	if err != nil {
		return nil, fmt.Errorf("failed to load entrypoint %q: %w", entrypointName, err)
	}
	for _, entrypoint := range loaded {
		if entrypoint.Name() == entrypointName && entrypoint.ScriptName() == scriptName {
			return entrypoint, nil
		}
	}
	return nil, fmt.Errorf("entrypoint not found: %s (script: %s)", entrypointName, scriptName)
}

// getEntrypoints gets the latest entrypoints for a given type.
func getEntrypoints(ctx workflow.Context, m *Maestro, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	res, err := m.getEntrypointsFromStoreFn(ctx, getEntrypointsFromStoreArgs{EntrypointType: et}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get entrypoints: %w", err)
	}
	return loadEntrypointsWithDeps(ctx, m, res.Entrypoints, res.DependencyScripts)
}

// GetEntrypointsByScriptID gets entrypoints for a specific script version.
func (m *Maestro) GetEntrypointsByScriptID(ctx workflow.Context, scriptID uuid.UUID, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	res, err := m.getEntrypointsByScriptIDFromStoreFn(ctx, getEntrypointsByScriptIDFromStoreArgs{
		ScriptID:       scriptID,
		EntrypointType: et,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get entrypoints by script id: %w", err)
	}
	return loadEntrypointsWithDeps(ctx, m, res.Entrypoints, res.DependencyScripts)
}

// CreateOrUpdateWorkflowSchedule creates or updates a workflow schedule.
// skipIndexing, when true, marks every run started by this schedule as
// skip_indexing=true so the indexer does not pull events into
// script_workflow_events and the run is subject to the shorter
// SkippedWorkflowRetention.
func CreateOrUpdateWorkflowSchedule(ctx context.Context, tc client.Client, tenantWorkflowExecutor *workflowexec.TenantExecutor, taskQueue,
	scriptName, workflowName, scheduleID, createdBy string, spec client.ScheduleSpec, args *scriptrt.Args,
	skipIndexing bool, overlap enums.ScheduleOverlapPolicy, catchupWindow time.Duration,
) (string, error) {
	scriptArgs := &ScriptWorkflowArgs{
		ScriptID:     uuid.Nil,
		ScriptName:   scriptName,
		FunctionName: workflowName,
		FunctionArgs: args,
		SkipIndexing: skipIndexing,
	}

	scriptWorkflowName := fmt.Sprintf("%s/%s", scriptName, workflowName)
	searchAttributes := buildScriptWorkflowSearchAttributes(scriptWorkflowName, "", "", createdBy)
	return tenantWorkflowExecutor.CreateOrUpdateSchedule(ctx, tc, workflowexec.TenantScheduleRequest{
		ID:       workflowexec.LogicalID(scheduleID),
		ActionID: workflowexec.LogicalID(scheduleID),
		Options: client.ScheduleOptions{
			Spec:                  spec,
			Overlap:               overlap,
			CatchupWindow:         catchupWindow,
			TypedSearchAttributes: searchAttributes,
			Action: &client.ScheduleWorkflowAction{
				Workflow: ScriptWorkflowName,
				Args:     []any{scriptArgs},
				// Allows ambient FF batch signals to catch scheduled workflows
				TypedSearchAttributes: searchAttributes,
				TaskQueue:             taskQueue,
			},
		},
	})
}

// ExecuteFn calls fn from an activity in the calling tenant's runtime.
func (m *Maestro) ExecuteFn(ctx context.Context, fn *starlark.Function, argsMap map[string]any) (*scriptrt.ExecuteHandle, error) {
	return m.ExecuteFnWithThreadModifiers(ctx, fn, argsMap)
}

// ExecuteFnWithThreadModifiers is ExecuteFn with threadModifiers applied to
// the call's thread, so a caller can opt into behaviour such as cancellation
func (m *Maestro) ExecuteFnWithThreadModifiers(ctx context.Context, fn *starlark.Function, argsMap map[string]any, threadModifiers ...scriptrt.ThreadModifier) (*scriptrt.ExecuteHandle, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String()
	rt, err := m.runtimeForTenant(ctx, tenantUUID)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve runtime for tenant %q: %w", tenantUUID, err)
	}
	return scriptrt.ExecuteFnInActivity(ctx, rt, fn, argsMap, threadModifiers...)
}

const (
	MetricCircuitBreakerTripped    = "maestro_circuit_breaker_tripped"
	MetricEntrypointTriggerFailure = "maestro_entrypoint_trigger_failure"
)

type metrics struct {
	meter                         metric.Meter
	circuitBreakerTrippedGauge    *telemetry.TimestampedIntGauge
	entrypointTriggerFailureCount metric.Int64Counter
}

func NewMetrics() *metrics {
	mp := otel.GetMeterProvider()
	meter := mp.Meter(
		"maestro-core-metrics",
		metric.WithInstrumentationVersion("1.0.0"),
	)

	circuitBreakerTrippedGauge, _ := telemetry.NewTimestampedIntGauge(meter, telemetry.TimestampedIntGaugeConfig{
		GaugeName:        MetricCircuitBreakerTripped,
		GaugeDescription: "Circuit breaker has been tripped or not. 1 = tripped, 0 = not tripped.",
	})

	entrypointTriggerFailureCount, _ := meter.Int64Counter(
		MetricEntrypointTriggerFailure,
		metric.WithDescription("Count of failures when attempting to trigger entrypoints for events."),
	)

	return &metrics{
		meter:                         meter,
		circuitBreakerTrippedGauge:    circuitBreakerTrippedGauge,
		entrypointTriggerFailureCount: entrypointTriggerFailureCount,
	}
}

func (m *metrics) recordCircuitBreakerTrippedGauge(ctx context.Context, datacenterID, clusterID, scriptName, workflowName string, value int64) {
	if m == nil || m.circuitBreakerTrippedGauge == nil {
		return
	}
	tenantIdentity := tenantcontext.ExecutionTenantIdentityFromContext(ctx)
	attrs := []attribute.KeyValue{
		attribute.String("cluster_id", clusterID),
		attribute.String("datacenter_id", datacenterID),
		attribute.String("tenant", tenantcontext.ResolveMetricTenant(tenantIdentity)),
		attribute.String("script_name", scriptName),
		attribute.String("workflow_name", workflowName),
	}
	m.circuitBreakerTrippedGauge.Record(ctx, value, metric.WithAttributes(attrs...))
}

func (m *metrics) recordEntrypointTriggerFailure(ctx context.Context, entrypointType, scriptName, workflowName string) {
	if m == nil || m.entrypointTriggerFailureCount == nil {
		return
	}
	attrs := []attribute.KeyValue{
		attribute.String("entrypoint_type", entrypointType),
		attribute.String("script_name", scriptName),
		attribute.String("workflow_name", workflowName),
	}
	m.entrypointTriggerFailureCount.Add(ctx, 1, metric.WithAttributes(attrs...))
}
