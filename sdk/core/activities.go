// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type activities struct {
	store   store.Store
	maestro *Maestro
}

type (
	executeWorkflowArgs struct {
		TaskQueue    string
		WorkflowID   string
		ScriptID     uuid.UUID
		ScriptName   string
		FunctionName string
		FunctionArgs *scriptrt.Args
		ClusterID    string
		DatacenterID string
		Hostname     string
		CreatedBy    string
		GlobalDedupe bool
		SkipIndexing bool
		BoundHistory bool
		ConfigRef    tenant.ConfigRef
	}
	executeWorkflowResult struct {
		WorkflowID string
		RunID      string
	}
)

func (a *activities) executeWorkflow(ctx context.Context, args executeWorkflowArgs) (*executeWorkflowResult, error) {
	scriptWorkflowName := fmt.Sprintf("%s/%s", args.ScriptName, args.FunctionName)
	// A workflow built by a tenant runtime names no queue, so the start runs on
	// the queue this activity was scheduled on, the calling workflow's own.
	taskQueue := cmp.Or(args.TaskQueue, activity.GetInfo(ctx).TaskQueue)

	wfRun, err := a.maestro.TenantWorkflowExecutor.Execute(ctx, activity.GetClient(ctx), workflowexec.TenantStartRequest{
		ID: workflowIDPolicy(args.WorkflowID),
		Options: client.StartWorkflowOptions{
			TaskQueue:             taskQueue,
			TypedSearchAttributes: buildScriptWorkflowSearchAttributes(scriptWorkflowName, args.Hostname, args.ClusterID, createdByFromContext(ctx, args.CreatedBy)),
		},
	}, ScriptWorkflowName, ScriptWorkflowArgs{
		ScriptID:     args.ScriptID,
		ScriptName:   args.ScriptName,
		FunctionName: args.FunctionName,
		FunctionArgs: args.FunctionArgs,
		ClusterID:    args.ClusterID,
		DatacenterID: args.DatacenterID,
		SkipIndexing: args.SkipIndexing,
		BoundHistory: args.BoundHistory,
		ConfigRef:    args.ConfigRef,
	})
	if err != nil {
		// Map Temporal's "same workflow ID is currently running" error to the domain sentinel so
		// callers that use deterministic workflow IDs for dedup (e.g. truant fact-check drains)
		// can swallow it cleanly instead of treating it as a dispatch failure.
		var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &alreadyStarted) {
			return nil, fmt.Errorf("workflow with id %s is already running: %w", args.WorkflowID, ErrWorkflowAlreadyExists)
		}
		return nil, err
	}

	return &executeWorkflowResult{
		WorkflowID: wfRun.GetID(),
		RunID:      wfRun.GetRunID(),
	}, nil
}

type (
	getLatestScriptArgs struct {
		ScriptName string
	}

	getLatestScriptResult struct {
		Script *scriptrt.Script
	}
)

func (a *activities) getLatestScript(ctx context.Context, args getLatestScriptArgs) (*getLatestScriptResult, error) {
	script, err := a.store.GetLatestVersionOfScript(ctx, args.ScriptName)
	if err != nil {
		return nil, err
	}
	return &getLatestScriptResult{
		Script: script,
	}, nil
}

type (
	getScriptByIDArgs struct {
		ScriptID uuid.UUID
	}

	getScriptByIDResult struct {
		Script *scriptrt.Script
	}
)

func (a *activities) getScriptByID(ctx context.Context, args getScriptByIDArgs) (*getScriptByIDResult, error) {
	script, err := a.store.GetScript(ctx, args.ScriptID)
	if err != nil {
		return nil, fmt.Errorf("failed to get script by ID %s: %w", args.ScriptID, err)
	}
	return &getScriptByIDResult{Script: script}, nil
}

type (
	resolveDependencyScriptsArgs struct {
		RootScriptID uuid.UUID
	}

	resolveDependencyScriptsResult struct {
		// Transitive load() closure keyed by script name (excludes root).
		DependencyScripts map[string]*scriptrt.Script
	}
)

// resolveDependencyScripts pre-resolves load() deps in an activity for workflow replay.
func (a *activities) resolveDependencyScripts(ctx context.Context, args resolveDependencyScriptsArgs) (*resolveDependencyScriptsResult, error) {
	root, err := a.store.GetScript(ctx, args.RootScriptID)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch root script %s: %w", args.RootScriptID, err)
	}
	deps, err := scriptrt.ResolveLoadDependencyScripts(ctx, a.store, root)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve load dependency closure for %s: %w", root.Name, err)
	}
	return &resolveDependencyScriptsResult{DependencyScripts: deps}, nil
}

type (
	entrypointLookup struct {
		ScriptName     string
		EntrypointName string
	}

	getEntrypointsFromStoreArgs struct {
		EntrypointType scriptrt.EntrypointType
		ExistenceCheck *entrypointLookup
		Lookup         *entrypointLookup
	}

	getEntrypointsFromStoreResult struct {
		Entrypoints       []*store.Entrypoint
		DependencyScripts map[uuid.UUID]map[string]*scriptrt.Script
		EntrypointExists  bool
	}
)

func (a *activities) getEntrypointsFromStore(ctx context.Context, args getEntrypointsFromStoreArgs) (*getEntrypointsFromStoreResult, error) {
	entrypoints, err := a.store.GetEntrypoints(ctx, args.EntrypointType)
	if err != nil {
		return nil, err
	}
	if args.ExistenceCheck != nil {
		match, lookupErr := findEntrypoint(entrypoints, *args.ExistenceCheck)
		if lookupErr != nil {
			return nil, lookupErr
		}
		return &getEntrypointsFromStoreResult{EntrypointExists: match != nil}, nil
	}
	if args.Lookup != nil {
		match, lookupErr := findEntrypoint(entrypoints, *args.Lookup)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if match == nil {
			return &getEntrypointsFromStoreResult{}, nil
		}
		deps, depErr := resolveEntrypointDependencyScripts(ctx, a.store, []*store.Entrypoint{match})
		if depErr != nil {
			return nil, depErr
		}
		return &getEntrypointsFromStoreResult{
			Entrypoints:       []*store.Entrypoint{match},
			DependencyScripts: deps,
		}, nil
	}
	deps, err := resolveEntrypointDependencyScripts(ctx, a.store, entrypoints)
	if err != nil {
		return nil, err
	}
	return &getEntrypointsFromStoreResult{
		Entrypoints:       entrypoints,
		DependencyScripts: deps,
	}, nil
}

func findEntrypoint(entrypoints []*store.Entrypoint, lookup entrypointLookup) (*store.Entrypoint, error) {
	if lookup.ScriptName == "" || lookup.EntrypointName == "" {
		return nil, errors.New("script name and entrypoint name must be provided together")
	}
	for _, entrypoint := range entrypoints {
		if entrypoint.Name == lookup.EntrypointName && entrypoint.Script.Name == lookup.ScriptName {
			return entrypoint, nil
		}
	}
	return nil, nil
}

type (
	getEntrypointsByScriptIDFromStoreArgs struct {
		ScriptID       uuid.UUID
		EntrypointType scriptrt.EntrypointType
	}

	getEntrypointsByScriptIDFromStoreResult struct {
		Entrypoints       []*store.Entrypoint
		DependencyScripts map[uuid.UUID]map[string]*scriptrt.Script
	}
)

func (a *activities) getEntrypointsByScriptIDFromStore(ctx context.Context, args getEntrypointsByScriptIDFromStoreArgs) (*getEntrypointsByScriptIDFromStoreResult, error) {
	entrypoints, err := a.store.GetEntrypointsByScriptID(ctx, args.ScriptID, args.EntrypointType)
	if err != nil {
		return nil, err
	}
	deps, err := resolveEntrypointDependencyScripts(ctx, a.store, entrypoints)
	if err != nil {
		return nil, err
	}
	return &getEntrypointsByScriptIDFromStoreResult{
		Entrypoints:       entrypoints,
		DependencyScripts: deps,
	}, nil
}

func resolveEntrypointDependencyScripts(ctx context.Context, resolver scriptrt.LoadDependencyResolver, entrypoints []*store.Entrypoint) (map[uuid.UUID]map[string]*scriptrt.Script, error) {
	out := make(map[uuid.UUID]map[string]*scriptrt.Script, len(entrypoints))
	for _, e := range entrypoints {
		if _, ok := out[e.Script.ID]; ok {
			continue
		}
		closure, err := scriptrt.ResolveLoadDependencyScripts(ctx, resolver, e.Script)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve deps for entrypoint script %s: %w", e.Script.Name, err)
		}
		out[e.Script.ID] = closure
	}
	return out, nil
}

type (
	validateWorkflowArgs struct {
		ScriptName   string
		ScriptID     *uuid.UUID
		WorkflowName string
		WorkflowID   string
		GlobalDedupe bool
		ClusterID    string
		DatacenterID string
	}

	validateWorkflowResult struct {
		// Empty result, we only care about the error
	}
)

const (
	validateWorkflowErrorTypeWorkflowAlreadyExists  = "WorkflowAlreadyExists"
	validateWorkflowErrorTypeEntrypointDisabled     = "EntrypointDisabled"
	validateWorkflowErrorTypeMaxConcurrencyExceeded = "MaxConcurrencyExceeded"
	validateWorkflowErrorTypeCircuitBreakerOpen     = "CircuitBreakerOpen"
)

func (a *activities) validateWorkflowExecution(ctx context.Context, args validateWorkflowArgs) (*validateWorkflowResult, error) {
	// Get the script to load the workflow
	var script *scriptrt.Script
	var err error
	scriptIDstr := "latest"
	if args.ScriptID != nil {
		script, err = a.store.GetScript(ctx, *args.ScriptID)
		scriptIDstr = args.ScriptID.String()
	} else {
		script, err = a.store.GetLatestVersionOfScript(ctx, args.ScriptName)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get script %s with id %s: %w", args.ScriptName, scriptIDstr, err)
	}

	tenantID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String()
	rt, err := a.maestro.runtimeForTenant(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve runtime for tenant %q: %w", tenantID, err)
	}
	// The loader supplies a background context; store reads need the activity tenant and cancellation.
	session, err := rt.LoadScript(script, scriptrt.WithScriptSource(func(_ context.Context, scriptName string) (*scriptrt.Script, error) {
		return a.store.GetLatestVersionOfScript(ctx, scriptName)
	}))
	if err != nil {
		return nil, fmt.Errorf("failed to load script: %w", err)
	}

	// Get the workflow
	wf, err := session.GetWorkflow(args.WorkflowName)
	if err != nil {
		return nil, fmt.Errorf("couldn't find workflow with name %s: %w", args.WorkflowName, err)
	}

	// Call the actual validation method - do not retry for known failure cases
	if err := a.maestro.validateWorkflowExecution(ctx, args.ScriptName, args.WorkflowName, args.WorkflowID, ExecuteWorkflowOptions{
		GlobalDedupe: args.GlobalDedupe,
		ClusterID:    args.ClusterID,
		DatacenterID: args.DatacenterID,
	}, wf); err != nil {
		if errors.Is(err, ErrWorkflowAlreadyExists) {
			return nil, temporal.NewNonRetryableApplicationError(
				"workflow with id already exists",
				validateWorkflowErrorTypeWorkflowAlreadyExists,
				err,
			)
		}

		if errors.Is(err, ErrEntrypointDisabled) {
			return nil, temporal.NewNonRetryableApplicationError(
				"entrypoint is disabled",
				validateWorkflowErrorTypeEntrypointDisabled,
				err,
			)
		}

		if errors.Is(err, ErrMaxConcurrencyExceeded) {
			return nil, temporal.NewNonRetryableApplicationError(
				"max concurrency exceeded",
				validateWorkflowErrorTypeMaxConcurrencyExceeded,
				err,
			)
		}

		if errors.Is(err, ErrCircuitBreakerOpen) {
			return nil, temporal.NewNonRetryableApplicationError(
				"circuit breaker is open",
				validateWorkflowErrorTypeCircuitBreakerOpen,
				err,
			)
		}

		return nil, err
	}

	return &validateWorkflowResult{}, nil
}

type (
	getWorkflowQueryResultArgs struct {
		WorkflowID              string
		RunID                   string
		WorkflowName            string
		QueryName               string
		FailOnUnknownQueryError bool
	}

	getWorkflowQueryResultResult struct {
		QueryResult any
	}
)

func (a *activities) getWorkflowQueryResult(ctx context.Context, args getWorkflowQueryResultArgs) (*getWorkflowQueryResultResult, error) {
	logger := activity.GetLogger(ctx)
	logger = log.With(logger, "workflow_id", args.WorkflowID, "run_id", args.RunID, "workflow_name", args.WorkflowName, "query_name", args.QueryName)

	logger.Info("Querying workflow for result")
	queryResult, err := activity.GetClient(ctx).QueryWorkflow(ctx, args.WorkflowID, args.RunID, fmt.Sprintf("%s:%s", args.WorkflowName, args.QueryName))
	if err != nil {
		logger.Error("Error querying workflow", "error", err)

		// Check if this is an unknown query type error by examining the error message
		// The error message from Temporal contains "unknown queryType" when the query handler is not registered
		if args.FailOnUnknownQueryError && isUnknownQueryTypeError(err) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("query %s:%s not registered on workflow", args.WorkflowName, args.QueryName),
				"UnknownQueryType",
				err)
		}

		return nil, err
	}

	var result any
	logger.Info("Reading query result")
	err = queryResult.Get(&result)
	if err != nil {
		logger.Error("Error reading query result", "error", err)
		return nil, err
	}

	return &getWorkflowQueryResultResult{
		QueryResult: result,
	}, nil
}

// isUnknownQueryTypeError checks if the error is due to an unknown/unregistered query type
func isUnknownQueryTypeError(err error) bool {
	if err == nil {
		return false
	}
	// Temporal server returns an error message containing "unknown queryType" when the query handler is not registered
	var queryFailedError *serviceerror.QueryFailed
	if errors.As(err, &queryFailedError) && strings.Contains(queryFailedError.Message, "unknown queryType") {
		return true
	}
	return false
}

type (
	cancelWorkflowsArgs struct {
		Workflows []workflowToCancel
	}
	workflowToCancel struct {
		WorkflowID          string
		FirstExecutionRunID string
	}
	cancelWorkflowsResult struct{}
)

// cancelWorkflows requests cancellation of the running execution of each
// workflow chain. The server accepts a request for a closed execution, and
// reports not found when no execution of the chain is current.
func (a *activities) cancelWorkflows(ctx context.Context, args cancelWorkflowsArgs) (*cancelWorkflowsResult, error) {
	temporalClient := activity.GetClient(ctx)
	var errs []error
	for _, w := range args.Workflows {
		err := temporalClient.CancelWorkflowWithOptions(ctx, client.CancelWorkflowOptions{
			WorkflowID:          w.WorkflowID,
			FirstExecutionRunID: w.FirstExecutionRunID,
		})
		var notFound *serviceerror.NotFound
		if err != nil && !errors.As(err, &notFound) {
			errs = append(errs, fmt.Errorf("failed to cancel workflow %s: %w", w.WorkflowID, err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return &cancelWorkflowsResult{}, nil
}
