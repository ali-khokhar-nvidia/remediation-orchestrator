// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalstorage"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// getScriptIDOrNil converts *uuid.UUID to uuid.UUID, returning uuid.Nil if pointer is nil
func getScriptIDOrNil(scriptID *uuid.UUID) uuid.UUID {
	if scriptID != nil {
		return *scriptID
	}
	return uuid.Nil
}

// inheritConfigRefFromWorkflow defaults an unset ConfigRef to the parent
// workflow's pinned config. A child script workflow launched from a pinned
// parent (e.g. an onboarding smoke test running against a draft config) should
// run against the same config version rather than the tenant's active config.
// An explicit ConfigRef on the request wins; unpinned parents leave it zero, so
// non-smoke-test workflows are unaffected. Centralizing this on the
// workflow-context dispatch entrypoints means every caller inherits the pin
// without copying it by hand.
func inheritConfigRefFromWorkflow(ctx workflow.Context, req WorkflowExecutionRequest) WorkflowExecutionRequest {
	if !req.ConfigRef.IsZero() {
		return req
	}
	if info, ok := tenant.WorkflowTenantInfoFromContext(ctx); ok {
		req.ConfigRef = info.ConfigRef
	}
	return req
}

type ExecuteWorkflowOption func(*ExecuteWorkflowOptions)

type ExecuteWorkflowOptions struct {
	ClusterID                string
	DatacenterID             string
	Hostname                 string
	CreatedBy                string
	GlobalDedupe             bool
	AuthoritativeWorkflowID  bool
	WorkflowIDReusePolicy    enums.WorkflowIdReusePolicy
	WorkflowIDConflictPolicy enums.WorkflowIdConflictPolicy
	// SkipIndexing controls whether workflow runs skip automatic indexing.
	// false (default) means index normally, true means skip indexing.
	SkipIndexing      bool
	ParentClosePolicy enums.ParentClosePolicy
	// Attached records a child started with ExecuteChildWorkflow for
	// CancelAttachedChildren. See WithAttached.
	Attached bool
}

// WithAuthoritativeWorkflowID preserves the caller's durable orchestration identity.
func WithAuthoritativeWorkflowID() ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) { o.AuthoritativeWorkflowID = true }
}

func WithClusterID(clusterID string) ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.ClusterID = clusterID
	}
}

func WithDatacenterID(datacenterID string) ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.DatacenterID = datacenterID
	}
}

func WithGlobalDedupe() ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.GlobalDedupe = true
	}
}

// WithWorkflowIDReusePolicy controls whether a closed workflow ID can be
// started again.
func WithWorkflowIDReusePolicy(policy enums.WorkflowIdReusePolicy) ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.WorkflowIDReusePolicy = policy
	}
}

// WithWorkflowIDConflictPolicy controls what happens when the workflow ID is
// already running.
func WithWorkflowIDConflictPolicy(policy enums.WorkflowIdConflictPolicy) ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.WorkflowIDConflictPolicy = policy
	}
}

func WithHostname(hostname string) ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.Hostname = hostname
	}
}

func WithCreatedBy(createdBy string) ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.CreatedBy = createdBy
	}
}

// WithSkipIndexing sets whether workflow runs skip automatic indexing.
// true skips indexing, false (default) indexes normally.
func WithSkipIndexing(skip bool) ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.SkipIndexing = skip
	}
}

func WithParentClosePolicy(policy enums.ParentClosePolicy) ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.ParentClosePolicy = policy
	}
}

// WithAttached marks a child, started from a context that derives from
// WithAttachedChildren, for CancelAttachedChildren to cancel when the context
// it was started with is cancelled. A detached child, started from a
// disconnected context, must not use it.
func WithAttached() ExecuteWorkflowOption {
	return func(o *ExecuteWorkflowOptions) {
		o.Attached = true
	}
}

// WorkflowExecutionRequest encapsulates all workflow execution parameters
type WorkflowExecutionRequest struct {
	BoundHistory bool

	TaskQueue    string
	ScriptName   string
	ScriptID     *uuid.UUID // Optional pinned root revision and its recorded load() dependencies
	WorkflowName string
	WorkflowID   string // If empty, will be derived using ID function if present
	Args         map[string]any
	Options      []ExecuteWorkflowOption // For cluster/datacenter IDs
	// Workflow is the loaded definition of WorkflowName. An activity that
	// loaded the entrypoint sets it, and ExecuteWorkflow then does not read or
	// load the script again.
	Workflow *scriptrt.Workflow
	// ConfigRef, when non-zero, pins the tenant config version used to build the
	// runtime for both dispatch-time script compilation and worker-time
	// execution. Set by the onboarding smoke-test runner to validate a draft
	// config before it is activated; empty for normal dispatches.
	ConfigRef tenant.ConfigRef
}

func createdByFromContext(ctx context.Context, fallback string) string {
	return createdByFromIdentity(identity.FromContext(ctx), fallback)
}

func createdByFromWorkflowContext(ctx workflow.Context, fallback string) string {
	return createdByFromIdentity(identity.FromWorkflowContext(ctx), fallback)
}

func createdByFromIdentity(id identity.Identity, fallback string) string {
	if id.Valid() {
		return id.ActorID
	}
	if !id.IsZero() {
		return ""
	}
	return fallback
}

func withTenantIdentity(ctx context.Context, tenantIdentity identity.TenantIdentity) context.Context {
	id := identity.FromContext(ctx)
	if !id.Valid() {
		return ctx
	}
	withTenant := id.WithTenant(tenantIdentity)
	if withTenant == id {
		return ctx
	}
	return identity.WithIdentity(ctx, withTenant)
}

func workflowTenantIdentity(ctx context.Context) identity.TenantIdentity {
	tenantIdentity := tenantcontext.ExecutionTenantIdentityFromContext(ctx)
	if tenantIdentity.TenantUUID == "" {
		tenantIdentity.TenantUUID = tenant.DefaultTenantUUID.String()
	}
	return tenantIdentity
}

func withWorkflowTenantIdentity(ctx workflow.Context) workflow.Context {
	id := identity.FromWorkflowContext(ctx)
	if !id.Valid() {
		return ctx
	}
	withTenant := id.WithTenant(tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx))
	if withTenant == id {
		return ctx
	}
	return identity.WithIdentityInWorkflow(ctx, withTenant)
}

// ChildWorkflowResult encapsulates the result of a child workflow execution
type ChildWorkflowResult struct {
	WorkflowID string
	RunID      string
	Future     workflow.ChildWorkflowFuture
}

// preparedWorkflow contains all the prepared data needed to execute a workflow
type preparedWorkflow struct {
	script             *scriptrt.Script
	workflow           *scriptrt.Workflow
	args               *scriptrt.Args
	workflowID         string
	scriptWorkflowName string
}

// ExecuteWorkflow executes a workflow from a regular context (outside of a Temporal workflow)
// and returns a WorkflowRun handle that can be used to wait for the result
func (m *Maestro) ExecuteWorkflow(
	ctx context.Context,
	req WorkflowExecutionRequest,
) (client.WorkflowRun, error) {
	if m.Client == nil {
		return nil, errors.New("temporal client missing from context")
	}

	// Resolve the queue before validation, which counts the start against the
	// circuit breaker, so a start that cannot run leaves no trace.
	taskQueue, err := startTaskQueue(ctx, req.TaskQueue)
	if err != nil {
		return nil, fmt.Errorf("failed to execute workflow %s: %w", req.WorkflowName, err)
	}

	// Apply options
	var opts ExecuteWorkflowOptions
	for _, opt := range req.Options {
		opt(&opts)
	}

	tenantIdentity := workflowTenantIdentity(ctx)
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantIdentity.TenantUUID)
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenantIdentity.TenantID)
	ctx = withTenantIdentity(ctx, tenantIdentity)

	// Prepare the workflow execution
	var prepared *preparedWorkflow
	if req.Workflow != nil {
		prepared, err = m.prepareLoadedWorkflowExecution(ctx, req, opts.AuthoritativeWorkflowID)
	} else if req.ScriptID != nil {
		var script *scriptrt.Script
		script, err = m.Store.GetScript(ctx, *req.ScriptID)
		if err == nil {
			if script == nil || script.Name != req.ScriptName {
				return nil, fmt.Errorf("pinned script does not match requested script %q", req.ScriptName)
			}
			deps, resolveErr := scriptrt.ResolveLoadDependencyScripts(ctx, m.Store, script)
			if resolveErr != nil {
				return nil, fmt.Errorf("failed to resolve dependencies for pinned script %q: %w", script.Name, resolveErr)
			}
			prepared, err = m.prepareWorkflowExecutionFromScript(ctx, script, req.WorkflowName, req.WorkflowID, req.Args, req.ConfigRef, opts.AuthoritativeWorkflowID,
				scriptrt.WithDependencyScripts(deps))
		}
	} else {
		prepared, err = m.prepareWorkflowExecution(ctx, req.ScriptName, req.WorkflowName, req.WorkflowID, req.Args, req.ConfigRef, opts.AuthoritativeWorkflowID)
	}
	if err != nil {
		return nil, err
	}
	prepared.workflowID, err = m.TenantWorkflowExecutor.ResolveID(ctx, workflowIDPolicy(prepared.workflowID))
	if err != nil {
		return nil, fmt.Errorf("failed to resolve workflow ID: %w", err)
	}

	// Validate the workflow can be executed
	if err = m.validateWorkflowExecution(ctx, req.ScriptName, req.WorkflowName, prepared.workflowID, opts, prepared.workflow); err != nil {
		return nil, err
	}

	wfRun, err := m.TenantWorkflowExecutor.Execute(ctx, m.Client, workflowexec.TenantStartRequest{
		ID: workflowIDPolicy(prepared.workflowID),
		Options: client.StartWorkflowOptions{
			TaskQueue:                                taskQueue,
			WorkflowIDReusePolicy:                    opts.WorkflowIDReusePolicy,
			WorkflowIDConflictPolicy:                 opts.WorkflowIDConflictPolicy,
			WorkflowExecutionErrorWhenAlreadyStarted: opts.WorkflowIDConflictPolicy == enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
			TypedSearchAttributes:                    buildScriptWorkflowSearchAttributes(prepared.scriptWorkflowName, opts.Hostname, opts.ClusterID, createdByFromContext(ctx, opts.CreatedBy)),
		},
	}, ScriptWorkflowName, ScriptWorkflowArgs{
		ScriptID:     getScriptIDOrNil(req.ScriptID),
		ScriptName:   req.ScriptName,
		FunctionName: req.WorkflowName,
		FunctionArgs: prepared.args,
		ClusterID:    opts.ClusterID,
		DatacenterID: opts.DatacenterID,
		SkipIndexing: opts.SkipIndexing,
		BoundHistory: req.BoundHistory,
		ConfigRef:    req.ConfigRef,
	})
	if err != nil {
		var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &alreadyStarted) {
			return nil, fmt.Errorf("workflow with id %s is already running: %w", prepared.workflowID, ErrWorkflowAlreadyExists)
		}
		return nil, fmt.Errorf("failed to execute workflow %s: %w", req.WorkflowName, err)
	}

	return wfRun, nil
}

// errNoTaskQueue rejects a start that can run on no queue, before Temporal
// does with a less specific error.
var errNoTaskQueue = errors.New("no task queue: the start names none and its context carries none")

// startTaskQueue picks the queue a client-side start runs on. A module built
// by a tenant runtime holds a capturing worker with no queue, so a start that
// names none takes the queue its caller runs on: the activity's own, or the
// process queue the HTTP middleware puts on the request. An activity running
// in a session reports the session's host queue, which no workflow worker
// polls, so a session activity must name the queue it starts on.
func startTaskQueue(ctx context.Context, requested string) (string, error) {
	if requested != "" {
		return requested, nil
	}
	if activity.IsActivity(ctx) {
		return activity.GetInfo(ctx).TaskQueue, nil
	}
	if rtc, ok := temporalutil.TemporalRuntimeContextFromContext(ctx); ok && rtc.TaskQueue != "" {
		return rtc.TaskQueue, nil
	}
	return "", errNoTaskQueue
}

func workflowIDPolicy(workflowID string) workflowexec.IDPolicy {
	if workflowID == "" {
		return workflowexec.AutoID()
	}
	return workflowexec.LogicalID(workflowID)
}

// ExecuteWorkflowFromWorkflow executes a workflow from within a Temporal workflow context
// via an activity. This returns just the workflow ID and run ID - if you need to wait for
// the result, you should use ExecuteChildWorkflow instead.
func (m *Maestro) ExecuteWorkflowFromWorkflow(
	ctx workflow.Context,
	req WorkflowExecutionRequest,
) (workflowID string, runID string, err error) {
	// Apply options
	var opts ExecuteWorkflowOptions
	for _, opt := range req.Options {
		opt(&opts)
	}
	req = inheritConfigRefFromWorkflow(ctx, req)

	// Get the latest script using activity
	scriptResult, err := m.getLatestScriptFn(ctx, getLatestScriptArgs{ScriptName: req.ScriptName}).Get(ctx)
	if err != nil {
		return "", "", fmt.Errorf("failed to get latest version of script %s: %w", req.ScriptName, err)
	}

	// Prepare the workflow execution using the activity result
	prepared, err := m.prepareWorkflowExecutionFromScript(ctx, scriptResult.Script, req.WorkflowName, req.WorkflowID, req.Args, req.ConfigRef, opts.AuthoritativeWorkflowID)
	if err != nil {
		return "", "", err
	}
	prepared.workflowID, err = m.TenantWorkflowExecutor.ResolveIDInWorkflow(ctx, workflowIDPolicy(prepared.workflowID))
	if err != nil {
		return "", "", fmt.Errorf("failed to resolve workflow ID: %w", err)
	}

	// Validate the workflow can be executed
	if _, err = m.validateWorkflowExecutionFn(ctx, validateWorkflowArgs{
		ScriptName:   req.ScriptName,
		WorkflowName: req.WorkflowName,
		WorkflowID:   prepared.workflowID,
		GlobalDedupe: opts.GlobalDedupe,
		ClusterID:    opts.ClusterID,
		DatacenterID: opts.DatacenterID,
	}).Get(ctx); err != nil {
		// convert back to go typed errors
		var applicationErr *temporal.ApplicationError
		if errors.As(err, &applicationErr) {
			switch applicationErr.Type() {
			case validateWorkflowErrorTypeWorkflowAlreadyExists:
				return "", "", fmt.Errorf("workflow with id %s already exists: %w", prepared.workflowID, ErrWorkflowAlreadyExists)
			case validateWorkflowErrorTypeEntrypointDisabled:
				return "", "", fmt.Errorf("entrypoint is disabled: %w", ErrEntrypointDisabled)
			case validateWorkflowErrorTypeMaxConcurrencyExceeded:
				return "", "", fmt.Errorf("max concurrency exceeded: %w", ErrMaxConcurrencyExceeded)
			case validateWorkflowErrorTypeCircuitBreakerOpen:
				return "", "", fmt.Errorf("circuit breaker is open: %w", ErrCircuitBreakerOpen)
			}
		}

		return "", "", err
	}

	// Execute via activity (which already has built-in retry logic from temporalutil.RegisterActivity)
	result, err := m.executeWorkflowFn(ctx, executeWorkflowArgs{
		TaskQueue:    req.TaskQueue,
		WorkflowID:   prepared.workflowID,
		ScriptID:     uuid.Nil,
		ScriptName:   req.ScriptName,
		FunctionName: req.WorkflowName,
		FunctionArgs: prepared.args,
		ClusterID:    opts.ClusterID,
		DatacenterID: opts.DatacenterID,
		Hostname:     opts.Hostname,
		CreatedBy:    opts.CreatedBy,
		GlobalDedupe: opts.GlobalDedupe,
		SkipIndexing: opts.SkipIndexing,
		BoundHistory: req.BoundHistory,
		ConfigRef:    req.ConfigRef,
	}).Get(ctx)
	if err != nil {
		return "", "", fmt.Errorf("failed to execute workflow %s: %w", req.WorkflowName, err)
	}

	return result.WorkflowID, result.RunID, nil
}

// prepareWorkflowExecution handles all the common preparation logic for context.Context
func (m *Maestro) prepareWorkflowExecution(
	ctx context.Context,
	scriptName, workflowName, workflowID string,
	argsMap map[string]any,
	configRef tenant.ConfigRef,
	authoritativeWorkflowID bool,
) (*preparedWorkflow, error) {
	// Get the latest script
	script, err := m.Store.GetLatestVersionOfScript(ctx, scriptName)
	if err != nil {
		return nil, fmt.Errorf("failed to get latest version of script %s: %w", scriptName, err)
	}

	return m.prepareWorkflowExecutionFromScript(ctx, script, workflowName, workflowID, argsMap, configRef, authoritativeWorkflowID)
}

// prepareLoadedWorkflowExecution handles preparation with a workflow definition
// that an activity already loaded, without a script read or load.
func (m *Maestro) prepareLoadedWorkflowExecution(ctx context.Context, req WorkflowExecutionRequest, authoritativeWorkflowID bool) (*preparedWorkflow, error) {
	if authoritativeWorkflowID && strings.TrimSpace(req.WorkflowID) == "" {
		return nil, fmt.Errorf("authoritative workflow ID must not be empty")
	}
	// The workflow ID function runs with the activity logger and metrics.
	if !activity.IsActivity(ctx) {
		return nil, errors.New("loaded workflow definition needs an activity context")
	}
	// The definition was loaded in the tenant's active config, so a pinned
	// config would silently compile against a different config.
	if !req.ConfigRef.IsZero() {
		return nil, fmt.Errorf("loaded workflow definition does not support pinned config %d", req.ConfigRef.ConfigID)
	}
	// The arguments and the workflow ID come from the definition, but the
	// worker runs the named workflow.
	if name := req.Workflow.MainFn.Name(); name != req.WorkflowName {
		return nil, fmt.Errorf("loaded workflow definition is %q, not the requested workflow %q", name, req.WorkflowName)
	}

	tenantID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String()
	rt, err := m.runtimeForTenant(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve runtime for tenant %q: %w", tenantID, err)
	}

	args, err := newWorkflowArgs(rt, req.Workflow, req.WorkflowName, req.Args)
	if err != nil {
		return nil, err
	}

	wfID := req.WorkflowID
	if req.Workflow.IDFn != nil && !authoritativeWorkflowID {
		retVal, err := scriptrt.ExecuteFnWithArgsInActivity(ctx, rt, req.Workflow.IDFn, args)
		if err != nil {
			return nil, fmt.Errorf("failed to execute ID function for workflow %s: %w", req.WorkflowName, err)
		}
		if err = retVal.Get(&wfID); err != nil {
			return nil, fmt.Errorf("failed to get ID from ID function for workflow %s: %w", req.WorkflowName, err)
		}
	}

	return &preparedWorkflow{
		workflow:           req.Workflow,
		args:               args,
		workflowID:         wfID,
		scriptWorkflowName: fmt.Sprintf("%s/%s", req.ScriptName, req.WorkflowName),
	}, nil
}

// newWorkflowArgs builds the arguments of a workflow start from the argument
// types of the workflow function.
func newWorkflowArgs(rt *scriptrt.Runtime, wf *scriptrt.Workflow, workflowName string, argsMap map[string]any) (*scriptrt.Args, error) {
	rawArgs, err := scriptrt.NewArgsFromMap(rt, wf.MainFn, argsMap)
	if err != nil {
		return nil, fmt.Errorf("failed to create args for workflow %s: %w", workflowName, err)
	}

	// JSON-ify args to ensure consistency
	jsonArgs, err := json.Marshal(rawArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal args for workflow %s: %w", workflowName, err)
	}
	var args *scriptrt.Args
	if err = json.Unmarshal(jsonArgs, &args); err != nil {
		return nil, fmt.Errorf("failed to unmarshal args for workflow %s: %w", workflowName, err)
	}
	return args, nil
}

// prepareWorkflowExecutionFromScript handles preparation with an already loaded script
func (m *Maestro) prepareWorkflowExecutionFromScript(
	ctx interface{}, // Can be context.Context or workflow.Context
	script *scriptrt.Script,
	workflowName, workflowID string,
	argsMap map[string]any,
	configRef tenant.ConfigRef,
	authoritativeWorkflowID bool,
	scriptLoadOptions ...scriptrt.SessionOption,
) (*preparedWorkflow, error) {
	if authoritativeWorkflowID && strings.TrimSpace(workflowID) == "" {
		return nil, fmt.Errorf("authoritative workflow ID must not be empty")
	}
	var loadOptions []scriptrt.SessionOption
	rt := m.Runtime
	runtimeWasBuiltFromRequestedConfigVersion := false
	if stdCtx, ok := ctx.(context.Context); ok {
		loadOptions = []scriptrt.SessionOption{
			scriptrt.WithScriptSource(func(_ context.Context, scriptName string) (*scriptrt.Script, error) {
				return m.Store.GetLatestVersionOfScript(stdCtx, scriptName)
			}),
		}
		tenantID := tenantcontext.ResolveUUIDFromContextWithDefault(stdCtx, tenant.DefaultTenantUUID).String()
		// A pinned ConfigRef (onboarding smoke tests) compiles the script against
		// the draft config under validation rather than the tenant's active
		// config, which may not exist yet. Falling back to active-config loading
		// when a ref was explicitly pinned would silently compile against a
		// different config than the caller asked for, so a missing builder is a
		// wiring error, not a fallback.
		if !configRef.IsZero() {
			if m.configRefRuntimeBuilder == nil {
				return nil, fmt.Errorf("config %d pinned for tenant %q but no configRefRuntimeBuilder is configured", configRef.ConfigID, tenantID)
			}
			tenantRT, err := m.configRefRuntimeBuilder(stdCtx, tenantID, configRef)
			if err != nil {
				return nil, fmt.Errorf("failed to resolve runtime for tenant %q config %d: %w", tenantID, configRef.ConfigID, err)
			}
			rt = tenantRT
			runtimeWasBuiltFromRequestedConfigVersion = true
		} else {
			tenantRT, err := m.runtimeForTenant(stdCtx, tenantID)
			if err != nil {
				return nil, fmt.Errorf("failed to resolve runtime for tenant %q: %w", tenantID, err)
			}
			rt = tenantRT
		}
	} else if wfCtx, ok := ctx.(workflow.Context); ok {
		// Pin load() deps via activity so replay does not hit the store (version-gated).
		// TODO (Nico): load dynamic modules from workflow context.
		v := childPrepareDepsVersion(wfCtx)
		res, err := m.resolveDependencyScriptsFn(wfCtx, resolveDependencyScriptsArgs{RootScriptID: script.ID}).Get(wfCtx)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve dependency scripts for %s: %w", script.Name, err)
		}
		if v == 1 {
			// v1 also bound the parent context, running CleanupWorkflow on the
			// parent; kept for replay determinism only.
			loadOptions = []scriptrt.SessionOption{
				scriptrt.WithWorkflowContext(wfCtx),
				scriptrt.WithDependencyScripts(res.DependencyScripts),
			}
		} else {
			loadOptions = []scriptrt.SessionOption{
				scriptrt.WithWorkflowModuleScope(wfCtx),
				scriptrt.WithDependencyScripts(res.DependencyScripts),
			}
		}
	}

	// Explicit dependency snapshots must take precedence over latest-version loading.
	loadOptions = append(loadOptions, scriptLoadOptions...)
	session, err := rt.LoadScript(script, loadOptions...)
	if err != nil {
		// A runtime built from the requested config version that cannot load
		// the script is missing a module or binding the script needs, so the
		// failure belongs to that config.
		if runtimeWasBuiltFromRequestedConfigVersion {
			return nil, fmt.Errorf("failed to load script: %w: %w", ErrRequestedConfigVersionCannotLoadScript, err)
		}
		return nil, fmt.Errorf("failed to load script: %w", err)
	}

	// Get the workflow
	wf, err := session.GetWorkflow(workflowName)
	if err != nil {
		return nil, fmt.Errorf("couldn't find workflow with name %s: %w", workflowName, err)
	}

	// Prepare arguments
	args, err := newWorkflowArgs(rt, wf, workflowName, argsMap)
	if err != nil {
		return nil, err
	}

	// Handle workflow ID generation
	wfID := workflowID
	if wf.IDFn != nil && !authoritativeWorkflowID {
		// Execute ID function based on context type
		// technically, you can call activities from the workflow_id function
		// only when executed from a workflow context
		// TODO[ian, nico]: unify this handling and create temp workflows for all cases
		switch c := ctx.(type) {
		case context.Context:
			retVal, err := session.Execute(wf.IDFn, args)
			if err != nil {
				return nil, fmt.Errorf("failed to execute ID function for workflow %s: %w", workflowName, err)
			}
			if err = retVal.Get(&wfID); err != nil {
				return nil, fmt.Errorf("failed to get ID from ID function for workflow %s: %w", workflowName, err)
			}
		case workflow.Context:
			retVal, err := scriptrt.ExecuteFn(c, rt, wf.IDFn, argsMap)
			if err != nil {
				return nil, fmt.Errorf("failed to execute ID function for workflow %s: %w", workflowName, err)
			}
			if err = retVal.Get(&wfID); err != nil {
				return nil, fmt.Errorf("failed to get ID from ID function for workflow %s: %w", workflowName, err)
			}
		default:
			return nil, fmt.Errorf("unsupported context type: %T", ctx)
		}
	}

	return &preparedWorkflow{
		script:             script,
		workflow:           wf,
		args:               args,
		workflowID:         wfID,
		scriptWorkflowName: fmt.Sprintf("%s/%s", script.Name, workflowName),
	}, nil
}

// validateWorkflowExecution performs all validation checks
func (m *Maestro) validateWorkflowExecution(
	ctx context.Context,
	scriptName, workflowName, workflowID string,
	opts ExecuteWorkflowOptions,
	wf *scriptrt.Workflow,
) error {
	// Check if workflow is disabled
	workflow, err := m.Store.GetWorkflow(ctx, scriptName, workflowName)
	if err != nil && err != store.ErrRowNotFound {
		return fmt.Errorf("failed to find workflow %s/%s: %w", scriptName, workflowName, err)
	}
	if workflow != nil && workflow.DisabledAt != nil {
		return fmt.Errorf("workflow %s/%s is disabled: %w", scriptName, workflowName, ErrEntrypointDisabled)
	}

	// Check if workflow is already running
	shouldCheckCircuitBreaker := true
	wfe, err := m.Client.DescribeWorkflowExecution(ctx, workflowID, "")
	if wfe != nil && err == nil && wfe.WorkflowExecutionInfo.Status == enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		if opts.WorkflowIDConflictPolicy == enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL {
			return fmt.Errorf("workflow with id %s is already running: %w", workflowID, ErrWorkflowAlreadyExists)
		}
		shouldCheckCircuitBreaker = false
	}

	// Global dedupe rejects IDs with retained executions and requires a successful lookup.
	if opts.GlobalDedupe {
		var notFound *serviceerror.NotFound
		if err != nil && !errors.As(err, &notFound) {
			return fmt.Errorf("failed to check workflow %s for global dedupe: %w", workflowID, err)
		}
		if wfe != nil {
			return fmt.Errorf("workflow with id %s already exists: %w", workflowID, ErrWorkflowAlreadyExists)
		}
	}

	// Check circuit breaker if needed
	if shouldCheckCircuitBreaker {
		shouldReject, wasTripped, tripErr := m.Store.CheckIncrementAndTripCircuitBreaker(ctx, scriptName, workflowName)
		if tripErr != nil {
			return fmt.Errorf("circuit breaker check failed: %w", tripErr)
		}
		if shouldReject {
			// Trigger entrypoints on first trip (state transition from closed to tripped)
			if !wasTripped {
				m.TriggerCircuitBreakerEntrypoints(ctx, scriptName, workflowName, "tripped", "")
			}

			// set gauge maestro_circuit_breaker_tripped to 1 when circuit breaker is tripped
			m.metrics.recordCircuitBreakerTrippedGauge(ctx, opts.DatacenterID, opts.ClusterID, scriptName, workflowName, 1)

			return fmt.Errorf("circuit breaker tripped for workflow %s/%s: %w", scriptName, workflowName, ErrCircuitBreakerOpen)
		}

		// A tripped breaker only allows a request by auto-resetting
		if wasTripped {
			m.TriggerCircuitBreakerEntrypoints(ctx, scriptName, workflowName, "auto_reset", "")
		}

		// set gauge maestro_circuit_breaker_tripped to 0 when circuit breaker is closed
		m.metrics.recordCircuitBreakerTrippedGauge(ctx, opts.DatacenterID, opts.ClusterID, scriptName, workflowName, 0)
	}

	// Check max concurrency
	if wf.MaxConcurrency > 0 {
		query := fmt.Sprintf(`ScriptWorkflowName = '%s/%s' AND ExecutionStatus = 'Running'`, temporalutil.EscapeVisibilityValue(scriptName), temporalutil.EscapeVisibilityValue(workflowName))
		query, err = m.TenantWorkflowExecutor.ScopeVisibilityQuery(ctx, query)
		if err != nil {
			return fmt.Errorf("failed to scope max concurrency query for workflow %s: %w", workflowName, err)
		}
		count, err := m.Client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
			Query: query,
		})
		if err != nil {
			return fmt.Errorf("failed to count workflow executions for workflow %s: %w", workflowName, err)
		}
		if int(count.GetCount()) >= wf.MaxConcurrency {
			return fmt.Errorf("workflow %s would exceed max concurrency of %d: %w", workflowName, wf.MaxConcurrency, ErrMaxConcurrencyExceeded)
		}
	}

	return nil
}

// ExecuteChildWorkflow executes a workflow as a child workflow from within a parent workflow.
// It returns a ChildWorkflowResult that contains the Future for waiting on the child workflow result.
func (m *Maestro) ExecuteChildWorkflow(
	ctx workflow.Context,
	req WorkflowExecutionRequest,
) (*ChildWorkflowResult, error) {
	// Apply options
	var opts ExecuteWorkflowOptions
	for _, opt := range req.Options {
		opt(&opts)
	}
	req = inheritConfigRefFromWorkflow(ctx, req)

	// Get the script - prefer ScriptID if provided for validation/preparation
	var script *scriptrt.Script
	if req.ScriptID != nil {
		// Use pinned script ID
		scriptResult, err := m.getScriptByIDFn(ctx, getScriptByIDArgs{
			ScriptID: *req.ScriptID,
		}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get script by ID %s: %w", req.ScriptID, err)
		}
		script = scriptResult.Script
	} else {
		// Fall back to name-based loading (existing behavior)
		scriptResult, err := m.getLatestScriptFn(ctx, getLatestScriptArgs{
			ScriptName: req.ScriptName,
		}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get latest version of script %s: %w", req.ScriptName, err)
		}
		script = scriptResult.Script
	}

	// Prepare the workflow execution using the loaded script
	prepared, err := m.prepareWorkflowExecutionFromScript(ctx, script, req.WorkflowName, req.WorkflowID, req.Args, req.ConfigRef, opts.AuthoritativeWorkflowID)
	if err != nil {
		return nil, err
	}
	prepared.workflowID, err = m.TenantWorkflowExecutor.ResolveIDInWorkflow(ctx, workflowIDPolicy(prepared.workflowID))
	if err != nil {
		return nil, fmt.Errorf("failed to resolve workflow ID: %w", err)
	}

	// Validate the workflow can be executed
	_, err = m.validateWorkflowExecutionFn(ctx, validateWorkflowArgs{
		ScriptName:   req.ScriptName,
		WorkflowName: req.WorkflowName,
		WorkflowID:   prepared.workflowID,
		GlobalDedupe: opts.GlobalDedupe,
		ClusterID:    opts.ClusterID,
		DatacenterID: opts.DatacenterID,
		ScriptID:     req.ScriptID,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}

	parentClosePolicy := opts.ParentClosePolicy
	if parentClosePolicy == enums.PARENT_CLOSE_POLICY_UNSPECIFIED {
		parentClosePolicy = enums.PARENT_CLOSE_POLICY_ABANDON
	}
	createdBy := createdByFromWorkflowContext(ctx, opts.CreatedBy)
	tenantUUID := tenantcontext.FromWorkflowContext(ctx)
	if tenantUUID == "" {
		tenantUUID = tenant.DefaultTenantUUID.String()
	}

	// Set up child workflow options
	childWorkflowOptions := workflow.ChildWorkflowOptions{
		TaskQueue:             req.TaskQueue,
		TypedSearchAttributes: buildWorkflowSearchAttributes(prepared.scriptWorkflowName, opts.Hostname, opts.ClusterID, createdBy, tenantUUID),
		ParentClosePolicy:     parentClosePolicy,
	}
	childCtx := tenantcontext.WithTenantUUID(ctx, tenantUUID)
	childCtx = tenantcontext.WithTenantID(childCtx, tenantcontext.TenantIDFromWorkflowContext(ctx))
	childCtx = withWorkflowTenantIdentity(childCtx)

	// Execute the child workflow
	future, err := m.TenantWorkflowExecutor.ExecuteChild(
		childCtx,
		workflowexec.TenantChildRequest{
			ID:      workflowIDPolicy(prepared.workflowID),
			Options: childWorkflowOptions,
		},
		ScriptWorkflowName,
		ScriptWorkflowArgs{
			ScriptID:     getScriptIDOrNil(req.ScriptID),
			ScriptName:   req.ScriptName,
			FunctionName: req.WorkflowName,
			FunctionArgs: prepared.args,
			ClusterID:    opts.ClusterID,
			DatacenterID: opts.DatacenterID,
			SkipIndexing: opts.SkipIndexing,
			BoundHistory: req.BoundHistory,
			ConfigRef:    req.ConfigRef,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to start child workflow %s: %w", req.WorkflowName, err)
	}
	if opts.Attached {
		// Record the child before waiting for it to start, so that cleanup
		// that runs while this coroutine waits still finds it.
		m.trackAttachedChild(ctx, future)
		if startErr := waitForAttachedStart(ctx, future); startErr != nil {
			return nil, fmt.Errorf("workflow cancelled before child workflow %s started: %w", req.WorkflowName, startErr)
		}
	}

	// Get the workflow execution info
	var childWE workflow.Execution
	err = future.GetChildWorkflowExecution().Get(ctx, &childWE)
	if err != nil {
		return nil, fmt.Errorf("failed to get child workflow execution for workflow %s: %w", req.WorkflowName, err)
	}

	return &ChildWorkflowResult{
		WorkflowID: childWE.ID,
		RunID:      childWE.RunID,
		Future:     future,
	}, nil
}

func (m *Maestro) QueryWorkflowResult(ctx workflow.Context, workflowID, runID, workflowName, queryName string, failOnUnknownQueryError bool) (any, error) {
	// TODO: this doesn't entirely work right for the case of workflows that have triggered on_failure
	// script-workflow-2 needs to fix how we return values from workflows and update this bit of code
	queryResult, err := m.getWorkflowQueryResultFn(ctx, getWorkflowQueryResultArgs{
		WorkflowID:              workflowID,
		RunID:                   runID,
		WorkflowName:            workflowName,
		QueryName:               queryName,
		FailOnUnknownQueryError: failOnUnknownQueryError,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to query workflow %s: %w", workflowName, err)
	}

	return queryResult.QueryResult, nil
}

// GetWorkflowArgs decodes the input of a workflow execution by parsing the WORKFLOW_EXECUTION_STARTED event.
// It returns an error if the workflow input cannot be decoded or if the workflow history cannot be parsed.
func (m *Maestro) GetWorkflowArgs(ctx context.Context, workflowID, runID string, output any) error {
	historyIter := temporalstorage.GetWorkflowHistory(ctx, m.Client, workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for historyIter.HasNext() {
		event, err := historyIter.Next()
		if err != nil {
			return fmt.Errorf("failed to get workflow history: %v", err)
		}
		if event.EventType == enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			startEventAttributes := event.GetWorkflowExecutionStartedEventAttributes()
			if len(startEventAttributes.GetInput().GetPayloads()) == 0 {
				return fmt.Errorf("workflow input has no payloads")
			}
			if jsonErr := temporalcodec.FromPayload(startEventAttributes.Input.Payloads[0], output); jsonErr != nil {
				return fmt.Errorf("failed to decode workflow input: %v", jsonErr)
			}
			return nil
		}
	}
	return fmt.Errorf("failed to get workflow input for workflow %s", workflowID)
}
