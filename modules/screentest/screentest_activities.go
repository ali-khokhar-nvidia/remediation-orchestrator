// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type screentestActivities struct {
	module *Module
}

type (
	createRunRecordArgs struct {
		WorkflowID string
		RunID      string
		Options    ScreenTestOptions
	}
	createRunRecordResult struct{}
)

func (sta *screentestActivities) appendPipelineEligibleNodesFilter(ctx context.Context, args pipeline.AppendPipelineEligibleNodesFilterArgs) (*pipeline.AppendPipelineEligibleNodesFilterResult, error) {
	createdBy := identity.FromContext(ctx).ActorID
	if createdBy == "" {
		// Note: user-facing REPL/UI workflows propagate identity into activity
		// context; automated workflows without identity will fail here so audit
		// rows are never written with ambiguous attribution
		err := fmt.Errorf("append pipeline eligible nodes filter: created_by identity is unavailable")
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
	}
	var warnings []string
	nodeIDFilter, err := pipeline.NormalizePipelineEligibleNodesFilterForAppend(args.NodeIDFilter)
	if err != nil {
		err = fmt.Errorf("append pipeline eligible nodes filter: %w", err)
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
	}
	args.NodeIDFilter = nodeIDFilter
	slurmWarnings, err := sta.pipelineEligibleNodeFilterWarnings(ctx, args.NodeIDFilter)
	if err != nil {
		return nil, err
	}
	warnings = append(warnings, slurmWarnings...)
	result, err := pipeline.AppendPipelineEligibleNodesFilter(ctx, sta.module.pool, createdBy, args)
	if err != nil {
		if pipeline.IsPipelineEligibleNodesFilterValidationError(err) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
		}
		return nil, err
	}
	result.Warnings = append(warnings, result.Warnings...)
	return result, nil
}

func (sta *screentestActivities) setPipelineEligibleNodesFilter(ctx context.Context, args pipeline.SetPipelineEligibleNodesFilterArgs) (*pipeline.SetPipelineEligibleNodesFilterResult, error) {
	createdBy := identity.FromContext(ctx).ActorID
	if createdBy == "" {
		// Note: user-facing REPL/UI workflows propagate identity into activity
		// context; automated workflows without identity will fail here so audit
		// rows are never written with ambiguous attribution
		err := fmt.Errorf("set pipeline eligible nodes filter: created_by identity is unavailable")
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
	}
	nodeIDFilter, err := pipeline.NormalizePipelineEligibleNodesFilterForSet(args.NodeIDFilter)
	if err != nil {
		err = fmt.Errorf("set pipeline eligible nodes filter: %w", err)
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
	}
	args.NodeIDFilter = nodeIDFilter
	warnings, err := sta.pipelineEligibleNodeFilterWarnings(ctx, args.NodeIDFilter)
	if err != nil {
		return nil, err
	}
	result, err := pipeline.SetPipelineEligibleNodesFilter(ctx, sta.module.pool, createdBy, args)
	if err != nil {
		if pipeline.IsPipelineEligibleNodesFilterValidationError(err) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
		}
		return nil, err
	}
	result.Warnings = append(warnings, result.Warnings...)
	return result, nil
}

func (sta *screentestActivities) createPipelineDomainThresholdOverride(ctx context.Context, args pipeline.CreatePipelineDomainThresholdOverrideArgs) (*pipeline.CreatePipelineDomainThresholdOverrideResult, error) {
	createdBy := identity.FromContext(ctx).ActorID
	if createdBy == "" {
		err := fmt.Errorf("create pipeline domain threshold override: created_by identity is unavailable")
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
	}
	result, err := pipeline.CreatePipelineDomainThresholdOverride(ctx, sta.module.pool, createdBy, args)
	if err != nil {
		if pipeline.IsPipelineDomainThresholdOverrideValidationError(err) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
		}
		return nil, err
	}
	return result, nil
}

func (sta *screentestActivities) pipelineEligibleNodeFilterWarnings(ctx context.Context, nodeIDFilter string) ([]string, error) {
	switch strings.TrimSpace(nodeIDFilter) {
	case pipeline.PipelineEligibleNodesFilterNoMatch, pipeline.PipelineEligibleNodesFilterAllObserved:
		return nil, nil
	}
	expanded, usedNodeListSyntax, err := pipeline.ExpandPipelineEligibleNodeFilter(nodeIDFilter)
	if err != nil {
		return nil, fmt.Errorf("validate pipeline eligible node filter: %w", err)
	}
	if len(expanded) == 0 {
		return nil, nil
	}
	if sta.module.slurmProvider == nil {
		// the check only warns about names Slurm does not know, so a tenant
		// without Slurm, such as a Kubernetes one, has nothing to compare against
		return nil, nil
	}

	match, err := pipeline.EligibleQuery(expanded, usedNodeListSyntax)
	if err != nil {
		return nil, fmt.Errorf("validate pipeline eligible node filter: %w", err)
	}
	if match.Substring == nil {
		paginatedNodes, fetchErr := sta.module.slurmProvider.GetNodesCtx(ctx, slurm.PaginationArgs{Page: 1, PageSize: len(expanded)}, slurm.NodeFilters{
			ExactNodeIDsFilter: match.Exact,
		})
		if fetchErr != nil {
			return nil, fmt.Errorf("validate pipeline eligible node filter: fetch exact Slurm nodes: %w", fetchErr)
		}
		found := make(map[string]bool, len(paginatedNodes.Nodes))
		for _, node := range paginatedNodes.Nodes {
			found[node.NodeID] = true
		}
		missing := make([]string, 0)
		for _, nodeID := range expanded {
			if !found[nodeID] {
				missing = append(missing, nodeID)
			}
		}
		if len(missing) == 0 {
			return nil, nil
		}
		sort.Strings(missing)
		return []string{fmt.Sprintf("node_id_filter has %d node(s) missing from current Slurm: %s", len(missing), slurmutil.ConvertToNodeListSyntax(missing))}, nil
	}

	paginatedNodes, err := sta.module.slurmProvider.GetNodesCtx(ctx, slurm.PaginationArgs{Page: 1, PageSize: 1}, slurm.NodeFilters{
		NodeIDFilter: match.Substring,
	})
	if err != nil {
		return nil, fmt.Errorf("validate pipeline eligible node filter: fetch Slurm nodes: %w", err)
	}
	if len(paginatedNodes.Nodes) == 0 {
		return []string{fmt.Sprintf("node_id_filter matched zero current Slurm nodes: %s", strings.TrimSpace(nodeIDFilter))}, nil
	}
	return nil, nil
}

func (sta *screentestActivities) createRunRecord(ctx context.Context, args createRunRecordArgs) (*createRunRecordResult, error) {
	// Insert will fail if the node selection is nil
	if args.Options.NodeSelection == nil {
		return nil, temporal.NewNonRetryableApplicationError("NodeSelection must not be nil", "InvalidArgument", nil, nil)
	}

	requestedBy := createRequestedBy(ctx, args)
	logEmptyRequestedBy(ctx, args, requestedBy)

	run := &ScreenTestRun{
		WorkflowID:        args.WorkflowID,
		RunID:             args.RunID,
		ScriptName:        args.Options.ScriptName,
		EntrypointName:    args.Options.EntrypointName,
		NodeSelection:     args.Options.NodeSelection,
		MaxParallelTests:  args.Options.MaxParallelTests,
		FixedPhaseConfigs: args.Options.FixedPhaseConfigs,
		SieveConfig:       args.Options.SieveConfig,
		LaunchArgs:        args.Options.LaunchArgs,
		RequestedBy:       requestedBy,
		CreatedAt:         time.Now(),
		UpdatedAt:         time.Now(),
		Tags:              args.Options.Tags,
	}

	err := Insert(ctx, sta.module.pool, run)
	if err != nil {
		return nil, err
	}

	return &createRunRecordResult{}, nil
}

func createRequestedBy(ctx context.Context, args createRunRecordArgs) string {
	requestedBy := args.Options.RequestedBy
	if contextIdentityIsValidAndRequestedByIsInvalid(ctx, requestedBy) {
		requestedBy = identity.FromContext(ctx).ActorID
	}
	return requestedBy
}

func logEmptyRequestedBy(ctx context.Context, args createRunRecordArgs, requestedBy string) {
	if activity.IsActivity(ctx) && requestedBy == "" {
		activity.GetLogger(ctx).Warn("requested_by is empty",
			"workflow_id", args.WorkflowID,
			"run_id", args.RunID,
			"script_name", args.Options.ScriptName,
		)
	}
}

func contextIdentityIsValidAndRequestedByIsInvalid(ctx context.Context, requestedBy string) bool {
	id := identity.FromContext(ctx)
	return id.Valid() && requestedBy == ""
}

type (
	checkpointScreentestRunArgs struct {
		RunID             string
		Status            *ScreenTestRunStatus
		StartedAt         *time.Time
		CompletedAt       *time.Time
		ScriptID          *uuid.UUID
		PhaseCount        *int
		NodeCount         *int
		ResultGroupsCount *int
		FailSummaries     json.RawMessage `json:",omitempty"`
		ConvergedList     json.RawMessage `json:",omitempty"`
		PassedNodeCount   *int
		FailedNodeCount   *int
		ParentWorkflowID  string `json:",omitempty"`
	}
	checkpointScreentestRunResult struct{}
)

func (sta *screentestActivities) checkpointScreentestRun(ctx context.Context, args checkpointScreentestRunArgs) (*checkpointScreentestRunResult, error) {
	err := UpdateScreentestRun(ctx, sta.module.pool, UpdateScreentestRunArgs{
		RunID:             args.RunID,
		Status:            args.Status,
		StartedAt:         args.StartedAt,
		CompletedAt:       args.CompletedAt,
		ScriptID:          args.ScriptID,
		PhaseCount:        args.PhaseCount,
		NodeCount:         args.NodeCount,
		ResultGroupsCount: args.ResultGroupsCount,
		FailSummaries:     []byte(args.FailSummaries),
		ConvergedList:     []byte(args.ConvergedList),
		PassedNodeCount:   args.PassedNodeCount,
		FailedNodeCount:   args.FailedNodeCount,
	})
	if err != nil {
		return nil, err
	}
	return &checkpointScreentestRunResult{}, nil
}

type sendCompletionNotificationV2Result struct{}

func (sta *screentestActivities) sendCompletionNotificationV2(ctx context.Context, args checkpointScreentestRunArgs) (*sendCompletionNotificationV2Result, error) {
	if err := sta.module.sendCompletionNotificationV2(ctx, args); err != nil && sta.module.logger != nil {
		sta.module.logger.Warn("failed to send screentest v2 completion notification", "run_id", args.RunID, "error", err)
	}
	return &sendCompletionNotificationV2Result{}, nil
}

func (sta *screentestActivities) sendPipelineNotification(ctx context.Context, args sendPipelineNotificationArgs) (*sendPipelineNotificationResult, error) {
	// A failed pipeline name read fails the attempt so Temporal retries it:
	// nothing was claimed or posted yet, and an unkeyed notification has no
	// dedup state a later tick could resend from. Any other failure is
	// logged-not-raised so Slack delivery never delays or fails the caller
	pipelineName, err := sta.module.notificationPipelineName(ctx, args)
	if err != nil {
		return nil, err
	}
	if err := sta.module.sendNamedPipelineNotification(ctx, args, pipelineName); err != nil && sta.module.logger != nil {
		sta.module.logger.Warn("failed to send screentest pipeline notification",
			"channel", args.Channel,
			"pipeline_run_id", args.PipelineRunID,
			"phase", args.Phase,
			"test_name", args.TestName,
			"error", err,
		)
	}
	return &sendPipelineNotificationResult{}, nil
}

func (sta *screentestActivities) listRaisedPipelineNotifications(ctx context.Context, args listRaisedPipelineNotificationsArgs) (*listRaisedPipelineNotificationsResult, error) {
	result, err := sta.module.listRaisedPipelineNotifications(ctx, args)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (sta *screentestActivities) sendPipelineNotifications(ctx context.Context, args sendPipelineNotificationsArgs) (*sendPipelineNotificationsResult, error) {
	// one read for the batch, before any send: the scope is the batch's, and a
	// failure retried after some notices posted would post the unkeyed ones twice
	pipelineName, err := sta.module.notificationPipelineName(ctx, sendPipelineNotificationArgs{
		ScriptName: args.ScriptName, EntrypointName: args.EntrypointName,
	})
	if err != nil {
		return nil, err
	}
	processPipelineNotificationsConcurrently(ctx, args.Notifications, func(notification pipelineNotificationArgs) {
		notificationArgs := batchedNotificationArgs(args, notification)
		if err := sta.module.sendNamedPipelineNotification(ctx, notificationArgs, pipelineName); err != nil && sta.module.logger != nil {
			sta.module.logger.Warn("failed to send batched screentest pipeline notification",
				"channel", args.Channel,
				"pipeline_run_id", args.PipelineRunID,
				"phase", notification.Phase,
				"test_name", notification.TestName,
				"notification_key", notification.NotificationKey,
				"error", err,
			)
		}
	})
	return &sendPipelineNotificationsResult{}, nil
}

func batchedNotificationArgs(batch sendPipelineNotificationsArgs, n pipelineNotificationArgs) sendPipelineNotificationArgs {
	return sendPipelineNotificationArgs{
		Channel:         batch.Channel,
		Status:          n.Status,
		ScriptName:      batch.ScriptName,
		EntrypointName:  batch.EntrypointName,
		PipelineRunID:   batch.PipelineRunID,
		Phase:           n.Phase,
		TestName:        n.TestName,
		NodeHostnames:   n.NodeHostnames,
		Reason:          n.Reason,
		Action:          n.Action,
		WorkflowID:      batch.WorkflowID,
		FooterLinkLabel: n.FooterLinkLabel,
		FooterLinkPath:  n.FooterLinkPath,
		NotificationKey: n.NotificationKey,
		DomainName:      n.DomainName,
		RackName:        n.RackName,
		Condition:       n.Condition,
		Group:           n.Group,
	}
}

// Bound the fan-out so large E2E batches overlap Slack waits without overwhelming Slack or the database.
const sendPipelineNotificationsMaxConcurrency = 8

func processPipelineNotificationsConcurrently(ctx context.Context, notifications []pipelineNotificationArgs, process func(pipelineNotificationArgs)) {
	workerCount := len(notifications)
	if workerCount > sendPipelineNotificationsMaxConcurrency {
		workerCount = sendPipelineNotificationsMaxConcurrency
	}

	jobs := make(chan pipelineNotificationArgs)
	var workers sync.WaitGroup
	for range workerCount {
		workers.Go(func() {
			for notification := range jobs {
				process(notification)
			}
		})
	}

enqueue:
	for _, notification := range notifications {
		select {
		case jobs <- notification:
		case <-ctx.Done():
			break enqueue
		}
	}
	close(jobs)
	workers.Wait()
}

type (
	insertOrchestrationTemporalRunArgs struct {
		WorkflowID string
		RunID      string
	}
	insertOrchestrationTemporalRunResult struct{}
)

func (sta *screentestActivities) insertOrchestrationTemporalRun(ctx context.Context, args insertOrchestrationTemporalRunArgs) (*insertOrchestrationTemporalRunResult, error) {
	return &insertOrchestrationTemporalRunResult{}, temporalutil.InsertRunFromTemporal(
		ctx, activity.GetClient(ctx), sta.module.mainStore, args.WorkflowID, args.RunID)
}

type (
	checkpointPhaseRunStartArgs struct {
		ScreenTestRunID string
		WorkflowID      string
		RunID           string
		PhaseNumber     int
		PhaseName       string
		StartedAt       time.Time
		Input           json.RawMessage
	}
	checkpointPhaseRunStartResult struct {
		PhaseID int64
	}
)

func (sta *screentestActivities) checkpointPhaseRunStart(ctx context.Context, args checkpointPhaseRunStartArgs) (*checkpointPhaseRunStartResult, error) {
	id, err := InsertPhaseRun(ctx, sta.module.pool, InsertPhaseRunArgs{
		ScreenTestRunID: args.ScreenTestRunID,
		WorkflowID:      args.WorkflowID,
		RunID:           args.RunID,
		PhaseNumber:     args.PhaseNumber,
		PhaseName:       args.PhaseName,
		StartedAt:       args.StartedAt,
		Input:           []byte(args.Input),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to insert phase run: %w", err)
	}
	return &checkpointPhaseRunStartResult{PhaseID: id}, nil
}

type (
	checkpointPhaseRunUpdateArgs struct {
		PhaseID     int64
		Status      ScreenTestRunStatus
		CompletedAt time.Time
		PhaseState  json.RawMessage
	}
	checkpointPhaseRunUpdateResult struct{}
)

func (sta *screentestActivities) checkpointPhaseRunUpdate(ctx context.Context, args checkpointPhaseRunUpdateArgs) (*checkpointPhaseRunUpdateResult, error) {
	err := UpdatePhaseRun(ctx, sta.module.pool, UpdatePhaseRunArgs{
		ID:          args.PhaseID,
		Status:      args.Status,
		CompletedAt: args.CompletedAt,
		PhaseState:  []byte(args.PhaseState),
	})
	if errors.Is(err, ErrNotFound) {
		return nil, temporal.NewNonRetryableApplicationError("phase run not found", "NotFound", err)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to update phase run: %w", err)
	}
	return &checkpointPhaseRunUpdateResult{}, nil
}

type (
	executeScreenTestWorkflowArgs struct {
		WorkflowOptions client.StartWorkflowOptions
		WorkflowName    string
		Options         ScreenTestOptions
		RunAsync        bool
	}
	executeScreenTestWorkflowResult struct {
		WorkflowID string
		RunID      string
	}
)

// executeScreenTestWorkflow executes a screen test workflow, but as an activity
func (sta *screentestActivities) executeScreenTestWorkflow(ctx context.Context, args executeScreenTestWorkflowArgs) (*executeScreenTestWorkflowResult, error) {
	workflowID := args.WorkflowOptions.ID
	args.WorkflowOptions.ID = ""
	idPolicy := workflowexec.AutoID()
	if workflowID != "" {
		idPolicy = workflowexec.LogicalID(workflowID)
	}
	we, err := sta.module.tenantWorkflowExecutor.Execute(ctx, activity.GetClient(ctx), workflowexec.TenantStartRequest{
		ID:      idPolicy,
		Options: args.WorkflowOptions,
	},
		args.WorkflowName, args.Options)
	if err != nil {
		return nil, fmt.Errorf("failed to start workflow: %w", err)
	}

	result := executeScreenTestWorkflowResult{
		WorkflowID: we.GetID(),
		RunID:      we.GetRunID(),
	}
	if args.RunAsync {
		return &result, nil
	}

	err = we.Get(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to get workflow result: %w", err)
	}

	return &result, nil
}

type resolveScreenTestOptionsArgs struct {
	ScriptName     string
	EntrypointName string
}

// resolveScreenTestOptions loads the script on the worker, so only the
// launch options reach the caller's history, never the script itself
func (sta *screentestActivities) resolveScreenTestOptions(ctx context.Context, args resolveScreenTestOptionsArgs) (*screenTestOptions, error) {
	entrypoint, err := sta.module.getRegisteredEntrypoint(ctx, &EntrypointInfoArgs{scriptName: args.ScriptName, entrypointName: args.EntrypointName})
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("validation workflow not found: "+args.EntrypointName, "NotFound", err, nil)
	}
	options, err := screenTestOptionsOf(entrypoint)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("failed to read screen test options", "InvalidArgument", err, nil)
	}
	return options, nil
}

type (
	executeScreenTestCanLaunchFnArgs struct {
		ScriptName   string
		WorkflowName string
		Hostnames    []string
	}
	executeScreenTestCanLaunchFnResult struct {
		Hostnames []string
	}
)

// executeScreenTestCanLaunchFn executes the can launch function of a screen test
func (sta *screentestActivities) executeScreenTestCanLaunchFn(ctx context.Context, args executeScreenTestCanLaunchFnArgs) (*executeScreenTestCanLaunchFnResult, error) {
	logger := activity.GetLogger(ctx)
	logger = slog.With(logger, "script_name", args.ScriptName, "workflow_name", args.WorkflowName)

	if args.ScriptName == "" || args.WorkflowName == "" {
		logger.Error("script and/or workflow name was not specified")
		return nil, temporal.NewNonRetryableApplicationError("script name and workflow name are required", "InvalidArgument", nil, nil)
	}

	// Add the screen test entrypoint prefix if it is not present
	entrypointName := createEntrypointName(args.WorkflowName)

	entrypoint, err := sta.module.getRegisteredEntrypoint(ctx, &EntrypointInfoArgs{scriptName: args.ScriptName, entrypointName: entrypointName})
	if err != nil {
		logger.Error("failed to get entrypoint", "error", err)
		return nil, temporal.NewNonRetryableApplicationError("failed to get entrypoint", "InvalidArgument", err, nil)
	}

	launchableHostnames, err := sta.runCanLaunchFn(ctx, logger, entrypoint, args.Hostnames)
	if err != nil {
		return nil, err
	}
	return &executeScreenTestCanLaunchFnResult{Hostnames: launchableHostnames}, nil
}

// runCanLaunchFn is the can_launch gate over an already-loaded entrypoint, so
// a batch launch loads each test once and gates every request against it
func (sta *screentestActivities) runCanLaunchFn(ctx context.Context, logger log.Logger, entrypoint *scriptrt.Entrypoint, hostnames []string, threadModifiers ...scriptrt.ThreadModifier) ([]string, error) {
	logger.Info("extracting can launch fn from entrypoint")
	canLaunchFn, err := scriptrt.GetOptionalEntrypointOpt[*scriptrt.Callback](entrypoint, ScreenTestCanLaunchOptionsKey)
	if err != nil {
		logger.Error("failed to get can launch fn", "error", err)
		return nil, temporal.NewNonRetryableApplicationError("failed to get can launch fn", "NotFound", err, nil)
	}

	if *canLaunchFn == nil {
		logger.Info("can launch fn is nil, assuming true")
		return hostnames, nil
	}

	handle, err := (*canLaunchFn).ExecuteInActivity(ctx, map[string]any{
		"hostnames": hostnames,
	}, threadModifiers...)
	if err != nil {
		return nil, fmt.Errorf("failed to execute can launch fn: %w", err)
	}

	result, ok := handle.Value().([]interface{})
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("can launch fn should have returned a list of hostnames, but returned a value of unexpected type: %T with value: %v", handle.Value(), handle.Value()), "InvalidArgument", nil, nil)
	}

	launchableHostnames := []string{}
	for _, h := range result {
		if hostname, ok := h.(string); !ok {
			return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("can launch fn should have returned a list of hostnames, but returned a value of unexpected type: %T with value: %v", hostname, hostname), "InvalidArgument", nil, nil)
		} else {
			launchableHostnames = append(launchableHostnames, hostname)
		}
	}
	return launchableHostnames, nil
}

// nodeSelectionPageSize is the maximum number of candidate nodes a selection may
// resolve to. Every fetch path rejects a selection that overflows the cap rather
// than silently truncating it: the registry fetches query one row past the cap,
// and the Slurm fetch compares the reported total against it.
const nodeSelectionPageSize = 10000

// errTypeInvalidNodeSelection classifies candidate-node fetch failures caused
// by the request's node selection rather than by infrastructure. They are
// deterministic user errors: Temporal must not retry them, and HTTP handlers
// return them as 400s (see writeNodeFetchError).
const errTypeInvalidNodeSelection = "InvalidNodeSelection"

func invalidNodeSelectionError(format string, args ...any) error {
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(format, args...), errTypeInvalidNodeSelection, nil, nil)
}

type (
	fetchCandidateNodesArgs struct {
		Options ScreenTestOptions
	}
	fetchCandidateNodesResult struct {
		Nodes     []string
		ClusterID string
	}
)

// fetchCandidateNodes retrieves the list of nodes to test without Temporal activity dependencies
func (sta *screentestActivities) fetchCandidateNodes(ctx context.Context, args fetchCandidateNodesArgs) (*fetchCandidateNodesResult, error) {
	nodeSelection := args.Options.NodeSelection

	// Provide default if nil
	if nodeSelection == nil {
		nodeSelection = &NodeSelectionConfig{}
	}

	if err := sta.module.validateNodeSelection(nodeSelection); err != nil {
		return nil, invalidNodeSelectionError("invalid node selection: %v", err)
	}

	// Try to get activity logger, but don't fail if not in activity context (e.g., tests)
	if activity.IsActivity(ctx) {
		logger := activity.GetLogger(ctx)
		logger.Debug("Fetching candidate nodes",
			"reservation", nodeSelection.SlurmReservation,
			"explicit_nodes", nodeSelection.ExplicitNodes,
			"categories", nodeSelection.Categories,
			"data_hall", nodeSelection.DataHall)
	}

	hasCategories := len(nodeSelection.Categories) > 0
	hasExplicit := len(nodeSelection.ExplicitNodes) > 0

	var result *fetchCandidateNodesResult
	var err error
	switch {
	case nodeSelection.needsSlurm():
		result, err = sta.fetchCandidateNodesFromSlurm(ctx, nodeSelection)
	case nodeSelection.DataHall != "":
		result, err = sta.fetchCandidateNodesByDataHall(ctx, nodeSelection)
	case hasCategories:
		result, err = sta.fetchCandidateNodesByCategory(ctx, nodeSelection)
	case hasExplicit:
		result, err = sta.fetchCandidateNodesByHostnames(ctx, nodeSelection)
	default:
		// Unreachable: Validate above rejects mode-less selections. Kept so a
		// Validate regression cannot fall through to an accidental fetch-all.
		return nil, invalidNodeSelectionError("no node selection specified; provide explicit_nodes, categories, data_hall, slurm_reservation, or node_states")
	}
	if err != nil {
		return nil, err
	}

	result.Nodes, err = applyHostnameRegexFilter(nodeSelection, result.Nodes)
	if err != nil {
		// The only failure is a regex compile error — deterministic user input
		return nil, invalidNodeSelectionError("%v", err)
	}
	return result, nil
}

// fetchCandidateNodesByCategory fetches nodes from noderegistry by category (OR logic).
// Enforced here rather than in the UI so direct POSTs and Starlark scripts are
// subject to the same gate.
func (sta *screentestActivities) fetchCandidateNodesByCategory(ctx context.Context, nodeSelection *NodeSelectionConfig) (*fetchCandidateNodesResult, error) {
	if sta.module.nodeRegistryProvider == nil {
		return nil, temporal.NewNonRetryableApplicationError("node registry lookup is not set", "MissingDependency", nil, nil)
	}
	if !sta.module.categorySelectionEnabled {
		return nil, invalidNodeSelectionError("category-based node selection is disabled; set category_selection_enabled in the screentest module config")
	}
	availableCats, ignoredCats, err := sta.module.filterAvailableCategories(nodeSelection.Categories)
	if err != nil {
		return nil, err
	}
	if len(ignoredCats) > 0 {
		return nil, invalidNodeSelectionError("categories not allowed for node selection: %s", strings.Join(ignoredCats, ", "))
	}

	// On a claim-scoped deployment the NICo machine IDs claimed across every
	// hall are pushed down into the registry query, so the intersection
	// happens in SQL and the cap applies to the joined result rather than the
	// datacenter-wide match count.
	var claimedMachineIDs []string
	claimedHostnameByMachineID := map[string]string{}
	if sta.module.claimScoped() {
		claimed, claimedErr := sta.module.getClaimedNodes(ctx, "", nico.InstanceStatusReady)
		if claimedErr != nil {
			return nil, claimedErr
		}
		for _, claim := range claimed {
			claimedMachineIDs = append(claimedMachineIDs, claim.MachineID)
			claimedHostnameByMachineID[claim.MachineID] = claim.Hostname
		}
		// Zero claims means nothing to test; an empty filter would read as
		// unfiltered and escape the claimed set.
		if len(claimedMachineIDs) == 0 {
			sta.module.logger.Info("screentest: no nodes are currently claimed; category selection is empty")
			return &fetchCandidateNodesResult{}, nil
		}
	}

	// With no claimed IDs the filter is empty and applies no filtering, which
	// is what a deployment without claim scoping wants.
	result, err := sta.module.nodeRegistryProvider.ListNodesWithFiltersCtx(ctx, noderegistry.ListNodesWithFiltersArgs{
		Categories:           availableCats,
		ExactHostnamesFilter: nodeSelection.ExplicitNodes,
		SystemIdentifierFilter: noderegistry.SystemIdentifierFilter{
			SystemName:         nicoIdentifierSystemName,
			ExactSystemNodeIDs: claimedMachineIDs,
		},
		Page:       1,
		PageSize:   nodeSelectionPageSize + 1,
		SyncStatus: noderegistry.SyncStatusCurrent,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch nodes from noderegistry by category: %w", err)
	}

	if len(result.Nodes) > nodeSelectionPageSize {
		return nil, invalidNodeSelectionError("category node fetch matched more than the maximum of %d nodes; narrow your category selection to proceed", nodeSelectionPageSize)
	}
	nodes := result.Nodes
	if claimedMachineIDs != nil {
		nodes = sta.module.keepRowsMatchingClaims(nodes, claimedHostnameByMachineID)
		sta.module.logger.Info("screentest: scoped category selection to the claimed set",
			"claimed", len(claimedMachineIDs), "selected", len(nodes))
	}
	return &fetchCandidateNodesResult{Nodes: dedupeHostnames(nodes)}, nil
}

// keepRowsMatchingClaims drops a registry row whose hostname is not the one
// its claim resolved to. That only happens when the registry changes between
// the claimed-node listing and the category query.
func (m *Module) keepRowsMatchingClaims(nodes []*noderegistry.DatacenterNode, claimedHostnameByMachineID map[string]string) []*noderegistry.DatacenterNode {
	kept := make([]*noderegistry.DatacenterNode, 0, len(nodes))
	for _, node := range nodes {
		machineID := ""
		if identifier := node.Identifiers[nicoIdentifierSystemName]; identifier != nil {
			machineID = identifier.SystemNodeID
		}
		if hostname, ok := claimedHostnameByMachineID[machineID]; !ok || hostname != node.Hostname {
			m.logger.Warn("screentest: dropped a category match that is not the node registry row its claim resolved to",
				"machine_id", machineID, "hostname", node.Hostname, "datacenter_node_id", node.DatacenterNodeID)
			continue
		}
		kept = append(kept, node)
	}
	return kept
}

// dedupeHostnames extracts hostnames from registry rows, dropping duplicates
// while preserving order. Registry rows are keyed by datacenter_node_id, so
// two current rows can share a hostname (e.g. after a hardware swap);
// scheduling the hostname twice would double-lock and double-test the node.
func dedupeHostnames(nodes []*noderegistry.DatacenterNode) []string {
	seen := make(map[string]bool, len(nodes))
	hostnames := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if seen[node.Hostname] {
			continue
		}
		seen[node.Hostname] = true
		hostnames = append(hostnames, node.Hostname)
	}
	return hostnames
}

// fetchCandidateNodesByHostnames resolves an explicit hostname list. On a
// claim-scoped deployment the names resolve through the node registry and
// must map to a claimed NICo machine ID; elsewhere every hostname must
// resolve to a current registry node. Either way an unmatched name fails
// loudly rather than silently testing a subset.
func (sta *screentestActivities) fetchCandidateNodesByHostnames(ctx context.Context, nodeSelection *NodeSelectionConfig) (*fetchCandidateNodesResult, error) {
	if len(nodeSelection.ExplicitNodes) > nodeSelectionPageSize {
		return nil, invalidNodeSelectionError("too many explicit nodes (%d requested, maximum %d)", len(nodeSelection.ExplicitNodes), nodeSelectionPageSize)
	}
	if sta.module.claimScoped() {
		return sta.resolveExplicitNodesFromClaims(ctx, nodeSelection)
	}
	if sta.module.nodeRegistryProvider == nil {
		return nil, temporal.NewNonRetryableApplicationError("node registry lookup is not set", "MissingDependency", nil, nil)
	}
	// Query one row past the cap: duplicate-hostname rows can push the row count
	// past the input count, and a truncated page would misreport the dropped
	// hostnames as missing. The extra row makes a full page distinguishable from
	// an overflowing one.
	result, err := sta.module.nodeRegistryProvider.ListNodesWithFiltersCtx(ctx, noderegistry.ListNodesWithFiltersArgs{
		ExactHostnamesFilter: nodeSelection.ExplicitNodes,
		Page:                 1,
		PageSize:             nodeSelectionPageSize + 1,
		SyncStatus:           noderegistry.SyncStatusCurrent,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch nodes from noderegistry by hostname: %w", err)
	}
	if len(result.Nodes) > nodeSelectionPageSize {
		return nil, invalidNodeSelectionError("explicit node fetch matched more than %d registry rows and the result was truncated; reduce the number of explicit nodes", nodeSelectionPageSize)
	}
	nodeList := dedupeHostnames(result.Nodes)
	resolved := make(map[string]bool, len(nodeList))
	for _, hostname := range nodeList {
		resolved[hostname] = true
	}
	var missing []string
	for _, hostname := range nodeSelection.ExplicitNodes {
		if !resolved[hostname] {
			missing = append(missing, hostname)
		}
	}
	if len(missing) > 0 {
		return nil, invalidNodeSelectionError("node selection contains nodes not found in node registry (unknown or not currently synced): %s", formatHostnameList(missing))
	}
	return &fetchCandidateNodesResult{Nodes: nodeList}, nil
}

// formatHostnameList caps the listing so a large selection cannot blow up
// error messages and Temporal failure payloads.
func formatHostnameList(hostnames []string) string {
	const maxListed = 20
	if len(hostnames) <= maxListed {
		return strings.Join(hostnames, ", ")
	}
	return fmt.Sprintf("%s, and %d more", strings.Join(hostnames[:maxListed], ", "), len(hostnames)-maxListed)
}

// fetchCandidateNodesFromSlurm fetches nodes from Slurm with optional regex post-filtering.
// Only used for selections that need slurm semantics (reservation/state filters).
func (sta *screentestActivities) fetchCandidateNodesFromSlurm(ctx context.Context, nodeSelection *NodeSelectionConfig) (*fetchCandidateNodesResult, error) {
	// A reservation/state selection without the slurm module is a caller error
	// for this deployment (the form hides the SLURM tab; direct POSTs and
	// Starlark scripts can still send one), so it gets the typed 400, not a 500.
	if sta.module.slurmProvider == nil {
		return nil, invalidNodeSelectionError("slurm_reservation and node_states selection requires the slurm module, which is not loaded in this deployment")
	}
	nodeFilters := slurm.NodeFilters{
		ExcludeStaleNodes: true,
	}

	if len(nodeSelection.ExplicitNodes) > 0 {
		nodeFilters.ExactNodeIDsFilter = nodeSelection.ExplicitNodes
	}

	// Add reservation filter if specified
	if nodeSelection.SlurmReservation != "" {
		nodeFilters.ExactReservationsFilter = []string{nodeSelection.SlurmReservation}
	}

	// Add state filter if specified
	if len(nodeSelection.NodeStates) > 0 {
		nodeFilters.ExactStatesFilter = nodeSelection.NodeStates
	}

	paginatedNodes, err := sta.module.slurmProvider.GetNodesCtx(ctx, slurm.PaginationArgs{Page: 1, PageSize: nodeSelectionPageSize}, nodeFilters)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch nodes from slurm: %w", err)
	}
	if paginatedNodes.Total > nodeSelectionPageSize {
		return nil, invalidNodeSelectionError("slurm node fetch matched %d nodes, more than the maximum of %d; narrow your selection", paginatedNodes.Total, nodeSelectionPageSize)
	}

	nodeList := []string{}
	var clusterID string
	for _, node := range paginatedNodes.Nodes {
		nodeList = append(nodeList, node.NodeID)
		// Get cluster ID from the first node (all nodes in a reservation should be from the same cluster)
		if clusterID == "" && node.ClusterID != "" {
			clusterID = node.ClusterID
		}
	}

	return &fetchCandidateNodesResult{
		Nodes:     nodeList,
		ClusterID: clusterID,
	}, nil
}

// applyHostnameRegexFilter filters nodes by HostnameRegex and optional TargetGroups capture.
// Returns nodes unchanged if HostnameRegex is empty.
func applyHostnameRegexFilter(nodeSelection *NodeSelectionConfig, nodes []string) ([]string, error) {
	if nodeSelection.HostnameRegex == "" {
		return nodes, nil
	}

	pattern, err := regexp.Compile(nodeSelection.HostnameRegex)
	if err != nil {
		return nil, fmt.Errorf("invalid hostname regex: %w", err)
	}

	filtered := []string{}
	for _, nodeName := range nodes {
		matches := pattern.FindStringSubmatch(nodeName)
		if len(matches) == 0 {
			continue
		}

		if len(nodeSelection.TargetGroups) > 0 && nodeSelection.RegexGroupIndex > 0 {
			if len(matches) <= nodeSelection.RegexGroupIndex {
				continue
			}
			groupValue := matches[nodeSelection.RegexGroupIndex]
			for _, target := range nodeSelection.TargetGroups {
				if groupValue == target {
					filtered = append(filtered, nodeName)
					break
				}
			}
		} else {
			filtered = append(filtered, nodeName)
		}
	}
	return filtered, nil
}

type (
	ListLockedNodesArgs struct {
		RequestedNodes []string
	}
	ListLockedNodesResult struct {
		LockedNodes []LockedNodeInfo
	}
)

// ListLockedNodes runs ListLockedNodesDB as a Temporal activity for use in workflows.
func (sta *screentestActivities) ListLockedNodes(ctx context.Context, args ListLockedNodesArgs) (*ListLockedNodesResult, error) {
	lockedNodes, err := ListLockedNodesDB(ctx, sta.module.pool, args.RequestedNodes)
	if err != nil {
		return nil, err
	}
	return &ListLockedNodesResult{LockedNodes: lockedNodes}, nil
}

type (
	insertPhaseTemporalRunArgs struct {
		WorkflowID string
		RunID      string
	}
	insertPhaseTemporalRunResult struct{}
)

func (sta *screentestActivities) insertPhaseTemporalRun(ctx context.Context, args insertPhaseTemporalRunArgs) (*insertPhaseTemporalRunResult, error) {
	return &insertPhaseTemporalRunResult{}, temporalutil.InsertRunFromTemporal(
		ctx, activity.GetClient(ctx), sta.module.mainStore, args.WorkflowID, args.RunID)
}

type (
	updateRunNodesArgs struct {
		RunID         string
		NodeHostnames []string
	}
	updateRunNodesResult struct{}
)

// updateRunNodes updates the database to associate the run with a list of node hostnames
func (sta *screentestActivities) updateRunNodes(ctx context.Context, args updateRunNodesArgs) (*updateRunNodesResult, error) {
	err := AddNodesToRun(ctx, sta.module.pool, args.RunID, args.NodeHostnames)
	if err != nil {
		return nil, fmt.Errorf("failed to add hostnames to run: %w", err)
	}

	return &updateRunNodesResult{}, nil
}

type (
	getTopologyArgs struct{}

	getTopologyResult struct {
		Topology *topology.Topology
	}
)

func (sta *screentestActivities) getTopology(ctx context.Context, _ getTopologyArgs) (*getTopologyResult, error) {
	topo, err := sta.module.topologyProvider.GetTopologyCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get topology: %w", err)
	}
	if topo == nil {
		return nil, fmt.Errorf("node provider returned no topology")
	}
	return &getTopologyResult{Topology: topo}, nil
}

type (
	getHostnamesInDomainArgs struct {
		Hostname          string
		RequireDomainName bool
		// RackName keeps the hostnames whose own location names this rack
		RackName string
		// ResolveRacks asks for the racks of the hostnames kept
		ResolveRacks bool
	}

	getHostnamesInDomainResult struct {
		Hostnames  []string
		DomainName string
		// RackNames are the distinct racks of Hostnames, when asked for
		RackNames []string
	}
)

func (sta *screentestActivities) getHostnamesInDomain(ctx context.Context, args getHostnamesInDomainArgs) (*getHostnamesInDomainResult, error) {
	hostnames, err := sta.module.topologyProvider.GetHostnamesInDomain(ctx, args.Hostname)
	if err != nil {
		return nil, fmt.Errorf("failed to get hostnames in domain for %s: %w", args.Hostname, err)
	}
	result := &getHostnamesInDomainResult{Hostnames: hostnames}
	if args.RackName != "" || args.ResolveRacks {
		if result.Hostnames, result.RackNames, err = sta.resolveRacks(ctx, args, hostnames); err != nil {
			return nil, err
		}
	}
	if !args.RequireDomainName {
		return result, nil
	}
	result.DomainName, err = sta.module.topologyProvider.GetDomainName(ctx, args.Hostname)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve domain name for %s: %w", args.Hostname, err)
	}
	return result, nil
}

type (
	getNodeLocationsArgs struct {
		Hostnames []string
	}

	getNodeLocationsResult struct {
		Locations map[string]topology.NodeLocation
	}
)

func (sta *screentestActivities) getNodeLocations(ctx context.Context, args getNodeLocationsArgs) (*getNodeLocationsResult, error) {
	locations, err := sta.module.topologyProvider.GetNodeLocations(ctx, args.Hostnames)
	if err != nil {
		return nil, temporalutil.WrapAsNonRetryable(err, "failed to get node locations for %d hostnames", len(args.Hostnames))
	}
	return &getNodeLocationsResult{Locations: locations}, nil
}

// NodeLocations places every hostname in one activity, for workflow code that
// holds a whole population; a hostname the provider cannot place is absent
func (m *Module) NodeLocations(ctx workflow.Context, hostnames []string) (map[string]topology.NodeLocation, error) {
	result, err := m.getNodeLocationsFn(ctx, getNodeLocationsArgs{Hostnames: hostnames}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("get_node_locations activity failed: %w", err)
	}
	return result.Locations, nil
}

// resolveRacks keeps the hostnames in args.RackName when one is named, and
// names the racks of those kept. A domain-wide read names racks only where
// the cluster has them; a rack-scoped one needs them
func (sta *screentestActivities) resolveRacks(ctx context.Context, args getHostnamesInDomainArgs, hostnames []string) ([]string, []string, error) {
	kept := make([]string, 0, len(hostnames))
	racks := map[string]bool{}
	for _, hostname := range hostnames {
		location, err := sta.module.topologyProvider.GetNodeLocation(ctx, hostname)
		switch {
		case args.RackName != "" && errors.Is(err, topology.ErrRackNamingNotConfigured):
			return nil, nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("rack %q cannot be resolved: this cluster has no rack naming configured", args.RackName), "InvalidArgument", err)
		case args.RackName != "" && errors.Is(err, topology.ErrNoDomainForHostname):
			continue
		case args.RackName == "" && (errors.Is(err, topology.ErrNoDomainForHostname) || errors.Is(err, topology.ErrRackNamingNotConfigured)):
			kept = append(kept, hostname)
			continue
		case err != nil:
			return nil, nil, fmt.Errorf("failed to resolve rack of %s: %w", hostname, err)
		case args.RackName != "" && location.RackName != args.RackName:
			continue
		}
		kept = append(kept, hostname)
		if location.RackName != "" {
			racks[location.RackName] = true
		}
	}
	if args.RackName != "" && len(kept) == 0 {
		return nil, nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("rack %q has no nodes in the domain of %s", args.RackName, args.Hostname), "InvalidArgument", nil)
	}
	return kept, slices.Sorted(maps.Keys(racks)), nil
}

type (
	AcquireNodeLocksArgs struct {
		WorkflowID string
		RunID      string
		Nodes      []string
		BestEffort bool // if true, the operation will succeed even if some nodes are already locked
	}

	AcquireNodeLocksResult struct {
		LockedNodes      []string
		UnavailableNodes []string
	}
)

// AcquireNodeLocks attempts to acquire locks for the given nodes in the given cluster
// If the nodes are already locked, they will be added to the UnavailableNodes list.
// If the nodes can by newly locked, they will be added to the LockedNodes list.
func (sta *screentestActivities) AcquireNodeLocks(ctx context.Context, args AcquireNodeLocksArgs) (*AcquireNodeLocksResult, error) {
	if sta.module == nil || sta.module.pool == nil {
		return nil, temporal.NewNonRetryableApplicationError("pool is not set", "MissingDependency", nil, nil)
	}

	pool := sta.module.pool
	logger := sta.module.logger

	// first, clear any node locks associated with dead workflow executions
	if activity.IsActivity(ctx) {
		err := ClearInactiveNodeLocksDB(ctx, pool, activity.GetClient(ctx), logger, sta.module.metrics)
		if err != nil {
			logger.Error("failed to cleanup some old node locks. Some may be left over from previous runs.", "error", err)
		}
	}

	lockedNodes, unavailableNodes, err := AcquireNodeLocksDB(
		ctx,
		pool,
		logger,
		args.WorkflowID,
		args.RunID,
		args.Nodes,
		args.BestEffort,
	)
	if err != nil {
		return nil, err
	}

	return &AcquireNodeLocksResult{LockedNodes: lockedNodes, UnavailableNodes: unavailableNodes}, nil
}

type (
	ReleaseNodeLocksArgs struct {
		Nodes []string
		RunID string
	}
	ReleaseNodeLocksResult struct{}
)

func (sta *screentestActivities) ReleaseNodeLocks(ctx context.Context, args ReleaseNodeLocksArgs) (*ReleaseNodeLocksResult, error) {
	if sta.module == nil || sta.module.pool == nil {
		return nil, temporal.NewNonRetryableApplicationError("pool is not set", "MissingDependency", nil, nil)
	}

	err := ReleaseNodeLocksDB(ctx, sta.module.pool, sta.module.logger, args.RunID, args.Nodes)
	if err != nil {
		return nil, err
	}

	return &ReleaseNodeLocksResult{}, nil
}

type (
	CleanupOldNodeLocksArgs   struct{}
	CleanupOldNodeLocksResult struct{}
)

func (sta *screentestActivities) CleanupOldNodeLocks(ctx context.Context, args CleanupOldNodeLocksArgs) (*CleanupOldNodeLocksResult, error) {
	if sta.module == nil || sta.module.pool == nil {
		return nil, temporal.NewNonRetryableApplicationError("pool is not set", "MissingDependency", nil, nil)
	}

	err := ClearInactiveNodeLocksDB(ctx, sta.module.pool, activity.GetClient(ctx), sta.module.logger, sta.module.metrics)
	return &CleanupOldNodeLocksResult{}, err
}

// MarkNodeStateArgs are the arguments for the mark_node_state activity
type MarkNodeStateArgs struct {
	ClusterID  string   // Optional deprecated cluster filter
	Hostnames  []string // Hostnames of nodes to mark
	Health     results.NodeHealth
	Reason     *string
	OccurredAt *time.Time // Optional; defaults to time.Now().UTC() when nil
}

// MarkNodeStateEntry is one (datacenter_node_id, history_id) result from mark_node_state
type MarkNodeStateEntry struct {
	DatacenterNodeID string
	HistoryID        int64
}

// MarkNodeStateResult is the result of the mark_node_state activity (one entry per key, same order)
type MarkNodeStateResult struct {
	Results []*MarkNodeStateEntry
}

func (sta *screentestActivities) MarkNodeState(ctx context.Context, args MarkNodeStateArgs) (*MarkNodeStateResult, error) {
	m := sta.module
	if m.pool == nil {
		return nil, temporal.NewNonRetryableApplicationError("pool is not set", "MissingDependency", nil, nil)
	}
	if m.nodeRegistryProvider == nil {
		return nil, temporal.NewNonRetryableApplicationError("node registry lookup is not set", "MissingDependency", nil, nil)
	}

	if len(args.Hostnames) == 0 {
		return &MarkNodeStateResult{}, nil
	}
	seen := make(map[string]struct{}, len(args.Hostnames))
	for _, h := range args.Hostnames {
		if _, ok := seen[h]; ok {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("duplicate hostname: %q", h),
				"InvalidArgument", nil, nil)
		}
		seen[h] = struct{}{}
	}
	if !args.Health.IsValid() {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("invalid node health %q: must be %q, %q, or %q",
				args.Health, results.NodeHealthPassed, results.NodeHealthFailed, results.NodeHealthReset),
			"InvalidArgument", nil, nil)
	}

	var clusterIDs []string
	if args.ClusterID != "" {
		clusterIDs = []string{args.ClusterID}
	}

	pageSize := max(1, len(args.Hostnames))
	var registryNodes []*noderegistry.DatacenterNode
	for page := 1; ; page++ {
		listResult, err := m.nodeRegistryProvider.ListNodesWithFiltersCtx(ctx, noderegistry.ListNodesWithFiltersArgs{
			ClusterIDs:           clusterIDs,
			ExactHostnamesFilter: args.Hostnames,
			Page:                 page,
			PageSize:             pageSize,
			SyncStatus:           noderegistry.SyncStatusCurrent,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to list nodes: %w", err)
		}
		registryNodes = append(registryNodes, listResult.Nodes...)
		if len(registryNodes) >= listResult.Total || len(listResult.Nodes) == 0 {
			break
		}
	}

	byHostname := make(map[string][]*noderegistry.DatacenterNode, len(registryNodes))
	for _, node := range registryNodes {
		byHostname[node.Hostname] = append(byHostname[node.Hostname], node)
	}

	occurredAt := time.Now().UTC()
	if args.OccurredAt != nil {
		occurredAt = *args.OccurredAt
	}

	var records []*results.NodeHealthHistory
	for _, hostname := range args.Hostnames {
		nodes := byHostname[hostname]
		if len(nodes) == 0 {
			if m.logger != nil {
				m.logger.Warn("hostname not found in node registry, won't be marked",
					"cluster_id", args.ClusterID,
					"hostname", hostname)
			}
			continue
		}
		if len(nodes) > 1 {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("hostname %q matched multiple current node registry entries", hostname),
				"InvalidArgument", nil, nil)
		}
		node := nodes[0]
		records = append(records, &results.NodeHealthHistory{
			DatacenterNodeID: node.DatacenterNodeID,
			Health:           args.Health,
			Reason:           args.Reason,
			OccurredAt:       occurredAt,
		})
	}

	var resultsList []*MarkNodeStateEntry
	if len(records) > 0 {
		ids, err := m.resultsStore.InsertNodeHealthHistory(ctx, records)
		if err != nil {
			return nil, fmt.Errorf("failed to insert node health history: %w", err)
		}

		resultsList = make([]*MarkNodeStateEntry, len(ids))
		for i, id := range ids {
			resultsList[i] = &MarkNodeStateEntry{
				DatacenterNodeID: records[i].DatacenterNodeID,
				HistoryID:        id,
			}
		}
	}

	if m.logger != nil {
		m.logger.Info("marked node state",
			"cluster_id", args.ClusterID,
			"hostnames", args.Hostnames,
			"hostnames_count", len(args.Hostnames),
			"health", args.Health,
			"results", resultsList,
			"results_count", len(resultsList))
	}

	return &MarkNodeStateResult{Results: resultsList}, nil
}

type (
	GetScreenTestProcessStatusArgs struct {
		Hostnames []string
	}
	GetScreenTestProcessStatusEntry struct {
		DatacenterNodeID string
		Hostname         string
		Status           string
		OccurredAt       *time.Time
		ProcessedAt      *time.Time
	}
	GetScreenTestProcessStatusResult struct {
		Results []*GetScreenTestProcessStatusEntry
	}
)

func (e *GetScreenTestProcessStatusEntry) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"datacenter_node_id": scriptrt.MakeStarValue("the datacenter node id", e.DatacenterNodeID),
		"hostname":           scriptrt.MakeStarValue("the hostname", e.Hostname),
		"status":             scriptrt.MakeStarValue("the health status (passed, failed, not_found)", e.Status),
		"occurred_at":        scriptrt.MakeStarValue("when the health event occurred", e.OccurredAt),
		"processed_at":       scriptrt.MakeStarValue("when the health event was processed", e.ProcessedAt),
	}
}

func (sta *screentestActivities) GetScreenTestProcessStatus(ctx context.Context, args GetScreenTestProcessStatusArgs) (*GetScreenTestProcessStatusResult, error) {
	if sta.module == nil || sta.module.pool == nil {
		return nil, temporal.NewNonRetryableApplicationError("pool is not set", "MissingDependency", nil, nil)
	}
	if sta.module.nodeRegistryProvider == nil {
		return nil, temporal.NewNonRetryableApplicationError("node registry lookup is not set", "MissingDependency", nil, nil)
	}
	if len(args.Hostnames) == 0 {
		return &GetScreenTestProcessStatusResult{}, nil
	}

	// Resolve hostnames to datacenter_node_ids via node registry
	nodesResult, err := sta.module.nodeRegistryProvider.ListNodesWithFiltersCtx(ctx, noderegistry.ListNodesWithFiltersArgs{
		ExactHostnamesFilter: args.Hostnames,
		Page:                 1,
		PageSize:             max(1, len(args.Hostnames)),
		SyncStatus:           noderegistry.SyncStatusCurrent,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list nodes: %w", err)
	}

	// Build bidirectional maps: hostname <-> datacenter_node_id
	hostnameToNodeID := make(map[string]string, len(nodesResult.Nodes))
	nodeIDToHostname := make(map[string]string, len(nodesResult.Nodes))
	for _, node := range nodesResult.Nodes {
		hostnameToNodeID[node.Hostname] = node.DatacenterNodeID
		nodeIDToHostname[node.DatacenterNodeID] = node.Hostname
	}

	// Split hostnames into resolved (have a datacenter_node_id) and unresolved
	var resolvedNodeIDs []string
	unresolvedEntries := make([]*GetScreenTestProcessStatusEntry, 0)
	for _, hostname := range args.Hostnames {
		nodeID, ok := hostnameToNodeID[hostname]
		if !ok {
			if sta.module.logger != nil {
				sta.module.logger.Warn("hostname not found in node registry",
					"hostname", hostname)
			}
			unresolvedEntries = append(unresolvedEntries, &GetScreenTestProcessStatusEntry{
				Hostname: hostname,
				Status:   results.ProcessStatusNotFound,
			})
			continue
		}
		resolvedNodeIDs = append(resolvedNodeIDs, nodeID)
	}

	entries := make([]*GetScreenTestProcessStatusEntry, 0, len(args.Hostnames))

	if len(resolvedNodeIDs) > 0 {
		statuses, err := sta.module.resultsStore.GetScreenTestProcessStatuses(ctx, resolvedNodeIDs)
		if err != nil {
			return nil, fmt.Errorf("failed to get screen test process statuses: %w", err)
		}

		for _, status := range statuses {
			entries = append(entries, &GetScreenTestProcessStatusEntry{
				DatacenterNodeID: status.DatacenterNodeID,
				Hostname:         nodeIDToHostname[status.DatacenterNodeID],
				Status:           status.Status,
				OccurredAt:       status.OccurredAt,
				ProcessedAt:      status.ProcessedAt,
			})
		}
	}

	entries = append(entries, unresolvedEntries...)

	return &GetScreenTestProcessStatusResult{Results: entries}, nil
}

type (
	// MarkNodeProcessedEntry is one node to mark as processed, with expected values for validation.
	MarkNodeProcessedEntry struct {
		DatacenterNodeID string
		Hostname         string
		OccurredAt       time.Time
	}
	// MarkNodeProcessedArgs are the arguments for marking nodes as processed.
	// Each entry is validated against screentest_node_health (datacenter_node_id and occurred_at must match).
	// Hostname→datacenter_node_id validation is done in the workflow before calling this activity.
	MarkNodeProcessedArgs struct {
		Entries []MarkNodeProcessedEntry
	}
	// MarkNodeProcessedResult is the result of marking nodes as processed (void).
	MarkNodeProcessedResult struct{}
)

// MarkNodeProcessed sets processed_at on screentest_node_health for the given entries
// only where processed_at is NULL. Each entry is validated against the DB first:
// datacenter_node_id must exist and occurred_at must match; only then are rows updated.
func (sta *screentestActivities) MarkNodeProcessed(ctx context.Context, args MarkNodeProcessedArgs) (*MarkNodeProcessedResult, error) {
	if len(args.Entries) == 0 {
		return &MarkNodeProcessedResult{}, nil // no work to do
	}

	pool := sta.module.pool
	if pool == nil {
		return nil, temporal.NewNonRetryableApplicationError("pool is not set", "MissingDependency", nil, nil)
	}

	// Collect unique datacenter_node_ids (set from entries, then keys as slice)
	idSet := make(map[string]struct{}, len(args.Entries))
	for _, e := range args.Entries {
		idSet[e.DatacenterNodeID] = struct{}{}
	}
	ids := make([]string, 0, len(idSet))
	for id := range idSet {
		ids = append(ids, id)
	}
	currentStatuses, err := sta.module.resultsStore.GetScreenTestProcessStatuses(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("failed to get current node health for validation: %w", err)
	}

	// Build map of current DB state by datacenter_node_id (only rows that exist in DB)
	currentByID := make(map[string]*results.ScreenTestProcessStatus, len(currentStatuses))
	for _, s := range currentStatuses {
		currentByID[s.DatacenterNodeID] = s
	}

	// Validate: each entry must have a matching row with same datacenter_node_id and occurred_at
	for _, e := range args.Entries {
		cur, ok := currentByID[e.DatacenterNodeID]
		if !ok || cur.Status == results.ProcessStatusNotFound {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("datacenter_node_id %q not found in screentest_node_health", e.DatacenterNodeID),
				"ValidationFailed", nil, nil)
		}
		if cur.OccurredAt == nil || !cur.OccurredAt.Equal(e.OccurredAt) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("occurred_at mismatch for datacenter_node_id %q (db=%v, received=%v)", e.DatacenterNodeID, cur.OccurredAt, e.OccurredAt),
				"ValidationFailed", nil, nil)
		}
	}

	// Set processed_at to now() only for rows where it is NULL; do not override existing values.
	// now() returns timestamptz (UTC); no timezone handling needed.
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	tag, err := pool.Exec(ctx, `
		UPDATE screentest_node_health
		SET processed_at = now()
		WHERE datacenter_node_id = ANY(@datacenter_node_ids)
		  AND tenant_uuid = @tenant_uuid
		  AND processed_at IS NULL`,
		pgx.NamedArgs{
			"datacenter_node_ids": ids,
			"tenant_uuid":         tenantUUID,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to update screentest_node_health processed_at: %w", err)
	}

	// Use activity logger when in activity context (production); otherwise module logger so tests don't panic.
	var logger interface{ Info(msg string, args ...any) }
	if activity.IsActivity(ctx) {
		logger = activity.GetLogger(ctx)
	} else if sta.module != nil && sta.module.logger != nil {
		logger = sta.module.logger
	}
	if logger != nil {
		logger.Info("marked nodes as processed",
			"datacenter_node_ids", ids,
			"datacenter_node_ids_count", len(ids),
			"rows_updated", tag.RowsAffected())
	}
	return &MarkNodeProcessedResult{}, nil
}

type (
	checkpointNodeGroupBatchInsertArgs   = InsertNodeGroupRunsBatchArgs
	checkpointNodeGroupBatchInsertResult struct {
		IDs map[string]int64
	}
)

func (sta *screentestActivities) checkpointNodeGroupBatchInsert(ctx context.Context, args checkpointNodeGroupBatchInsertArgs) (*checkpointNodeGroupBatchInsertResult, error) {
	ids, err := InsertNodeGroupRunsBatch(ctx, sta.module.pool, args)
	if err != nil {
		return nil, fmt.Errorf("failed to insert node group runs: %w", err)
	}
	return &checkpointNodeGroupBatchInsertResult{IDs: ids}, nil
}

type (
	checkpointNodeGroupRunUpdateArgs struct {
		ID              int64
		Status          ScreenTestRunStatus
		TestStatus      HostStatus
		Error           *string
		ValidatorResult json.RawMessage
		CompletedAt     *time.Time
		RunID           *string
		StartedAt       *time.Time
	}
	checkpointNodeGroupRunUpdateResult struct{}
)

func (sta *screentestActivities) checkpointNodeGroupRunUpdate(ctx context.Context, args checkpointNodeGroupRunUpdateArgs) (*checkpointNodeGroupRunUpdateResult, error) {
	var validatorResult []byte
	if args.ValidatorResult != nil {
		validatorResult = []byte(args.ValidatorResult)
	}
	err := UpdateNodeGroupRun(ctx, sta.module.pool, UpdateNodeGroupRunArgs{
		ID:              args.ID,
		Status:          args.Status,
		TestStatus:      args.TestStatus,
		Error:           args.Error,
		ValidatorResult: validatorResult,
		CompletedAt:     args.CompletedAt,
		RunID:           args.RunID,
		StartedAt:       args.StartedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to update node group run: %w", err)
	}
	return &checkpointNodeGroupRunUpdateResult{}, nil
}

type (
	UpdateScreenTestRunScriptIDArgs struct {
		RunID    string
		ScriptID *uuid.UUID
	}
	UpdateScreenTestRunScriptIDResult struct{}
)

func (sta *screentestActivities) UpdateScreenTestRunScriptID(ctx context.Context, args UpdateScreenTestRunScriptIDArgs) (*UpdateScreenTestRunScriptIDResult, error) {
	if sta.module == nil || sta.module.pool == nil {
		return nil, temporal.NewNonRetryableApplicationError("pool is not set", "MissingDependency", nil, nil)
	}

	err := updateScreenTestRunScriptID(ctx, sta.module.pool, args.RunID, args.ScriptID)
	if err != nil {
		return nil, err
	}
	return &UpdateScreenTestRunScriptIDResult{}, nil
}

type (
	// GetScreentestRunSummaryArgs contains the input for the get parsed summary by run ID activity
	GetScreentestRunSummaryArgs struct {
		// RunID is the unique identifier for this test run (for idempotency and correlation)
		RunID string
	}

	// GetScreentestRunSummaryResult contains the output from the get parsed summary by run ID activity
	GetScreentestRunSummaryResult struct {
		// ParsedSummary is the parsed summary
		Summary *results.ParsedSummary
	}
)

// GetScreentestRunSummary is the activity function for getting a parsed summary by run ID
func (sta *screentestActivities) GetScreentestRunSummary(ctx context.Context, args GetScreentestRunSummaryArgs) (*GetScreentestRunSummaryResult, error) {
	if sta.module == nil || sta.module.resultsStore == nil {
		return nil, temporal.NewNonRetryableApplicationError("results store is not set", "MissingDependency", nil, nil)
	}
	if args.RunID == "" {
		return nil, temporal.NewNonRetryableApplicationError("runID is required", "InvalidArgument", nil, nil)
	}
	parsedSummary, err := sta.module.resultsStore.GetScreentestRunSummary(ctx, args.RunID)
	if err != nil {
		if errors.Is(err, results.ErrParsedSummaryNotFound) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "ParsedSummaryNotFound", err, nil)
		}
		return nil, fmt.Errorf("failed to get parsed summary by run ID: %w", err)
	}
	return &GetScreentestRunSummaryResult{Summary: parsedSummary}, nil
}

type (
	GetFailureMessageArgs struct {
		RunID            string
		DatacenterNodeID string
	}

	GetFailureMessageResult struct {
		Messages map[string]*ScreenTestFailureMessage
		Summary  string
	}
)

const (
	failureMessageMaxBytes           = 32 * 1024
	failureMessageResultMaxBytes     = 512 * 1024
	failureMessageTruncatedSuffix    = "... [truncated]"
	failureMessageOutputEstimateBase = 256
)

type failureSummaryLoader struct {
	db          pgConn
	runID       string
	summaries   []byte
	summariesOK bool
}

func (l *failureSummaryLoader) Load(ctx context.Context) ([]byte, error) {
	if l.summariesOK {
		return l.summaries, nil
	}
	run, err := GetScreenTestRun(ctx, l.db, l.runID)
	if err != nil {
		return nil, fmt.Errorf("failed to get screen test run: %w", err)
	}
	l.summaries = run.FailSummaries
	l.summariesOK = true
	return l.summaries, nil
}

func (sta *screentestActivities) GetFailureMessage(ctx context.Context, args GetFailureMessageArgs) (*GetFailureMessageResult, error) {
	if sta.module == nil || sta.module.pool == nil {
		return nil, temporal.NewNonRetryableApplicationError("pool is not set", "MissingDependency", nil, nil)
	}
	if sta.module.resultsStore == nil {
		return nil, temporal.NewNonRetryableApplicationError("results store is not set", "MissingDependency", nil, nil)
	}
	if args.RunID == "" {
		return nil, temporal.NewNonRetryableApplicationError("runID is required", "InvalidArgument", nil, nil)
	}

	events, err := history.GetLatestHistoryEventsByRun(ctx, sta.module.pool, args.RunID)
	if err != nil {
		return nil, fmt.Errorf("failed to get screen test history by run: %w", err)
	}

	targetEvents := failureMessageEvents(events, args.DatacenterNodeID)
	failSummaries := &failureSummaryLoader{db: sta.module.pool, runID: args.RunID}
	summary, err := sta.failureSummary(ctx, args.DatacenterNodeID, failSummaries)
	if err != nil {
		return nil, err
	}
	if len(targetEvents) == 0 {
		return &GetFailureMessageResult{Messages: map[string]*ScreenTestFailureMessage{}, Summary: summary}, nil
	}

	messages := make(map[string]*ScreenTestFailureMessage, len(targetEvents))
	outputBytes := len(summary)
	omittedMessageCount := 0
	for _, event := range targetEvents {
		entry, err := sta.failureMessageForEvent(ctx, args.RunID, event, failSummaries)
		if err != nil {
			return nil, err
		}
		if entry == nil || entry.DatacenterNodeID == "" {
			continue
		}
		if !addFailureMessageEntry(messages, entry, &outputBytes) {
			omittedMessageCount++
		}
	}
	if omittedMessageCount > 0 {
		markFailureMessageResultTruncated(messages, omittedMessageCount)
	}

	return &GetFailureMessageResult{Messages: messages, Summary: summary}, nil
}

func (sta *screentestActivities) failureSummary(ctx context.Context, datacenterNodeID string, failSummaries *failureSummaryLoader) (string, error) {
	if datacenterNodeID != "" {
		return "", nil
	}
	summaries, err := failSummaries.Load(ctx)
	if err != nil {
		return "", err
	}
	message, err := formatFailureSummaryMessage(summaries, "")
	if err != nil {
		return "", temporal.NewNonRetryableApplicationError(err.Error(), "InvalidData", err, nil)
	}
	message, _, _ = truncateFailureMessage(message)
	return message, nil
}

func addFailureMessageEntry(messages map[string]*ScreenTestFailureMessage, entry *ScreenTestFailureMessage, outputBytes *int) bool {
	if entry == nil || entry.DatacenterNodeID == "" {
		return true
	}

	entryBytes := failureMessageOutputBytes(entry)
	projectedBytes := *outputBytes + entryBytes
	if existing := messages[entry.DatacenterNodeID]; existing != nil {
		projectedBytes -= failureMessageOutputBytes(existing)
	}
	if len(messages) > 0 && projectedBytes > failureMessageResultMaxBytes {
		return false
	}

	messages[entry.DatacenterNodeID] = entry
	*outputBytes = projectedBytes
	return true
}

func markFailureMessageResultTruncated(messages map[string]*ScreenTestFailureMessage, omittedMessageCount int) {
	for _, entry := range messages {
		entry.OutputTruncated = true
		entry.OmittedMessageCount = omittedMessageCount
	}
}

func failureMessageOutputBytes(entry *ScreenTestFailureMessage) int {
	if entry == nil {
		return 0
	}
	return failureMessageOutputEstimateBase +
		len(entry.DatacenterNodeID) +
		len(entry.Message) +
		len(entry.EventType) +
		len(entry.PhaseName) +
		len(entry.GroupID) +
		len(entry.ChildWorkflowID) +
		len(entry.ChildRunID) +
		len(entry.MessageSource)
}

func (sta *screentestActivities) failureMessageForEvent(ctx context.Context, parentRunID string, event *history.ScreenTestHistory, failSummaries *failureSummaryLoader) (*ScreenTestFailureMessage, error) {
	if event == nil {
		return nil, nil
	}

	datacenterNodeID := ptrToString(event.DatacenterNodeID)
	if datacenterNodeID == "" {
		return nil, nil
	}

	hostname := ptrToString(event.Hostname)
	message, err := sta.parsedFailureMessageForEvent(ctx, parentRunID, event)
	if err != nil {
		return nil, fmt.Errorf("failed to get parsed failure message: %w", err)
	}
	messageSource := ""
	if message != "" {
		messageSource = "parsed_outputs"
	}

	if message == "" {
		historyMessages := historyEventMessages(event)
		if len(historyMessages) > 0 {
			message = strings.Join(historyMessages, "; ")
			messageSource = historyEventMessageSource(event)
		}
	}

	if message == "" && hostname != "" {
		summaries, err := failSummaries.Load(ctx)
		if err != nil {
			return nil, err
		}
		message, err = formatFailureSummaryMessage(summaries, hostname)
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidData", err, nil)
		}
		if message != "" {
			messageSource = "fail_summaries"
		}
	}

	if messageSource == "" {
		messageSource = "status_only"
	}
	message, truncated, originalBytes := truncateFailureMessage(message)

	entry := &ScreenTestFailureMessage{
		DatacenterNodeID:     datacenterNodeID,
		Message:              message,
		EventType:            string(event.EventType),
		PhaseName:            ptrToString(event.PhaseName),
		PhaseNumber:          ptrToInt(event.PhaseNumber),
		GroupID:              ptrToString(event.GroupID),
		ChildWorkflowID:      event.WorkflowID,
		ChildRunID:           event.RunID,
		MessageSource:        messageSource,
		MessageTruncated:     truncated,
		OriginalMessageBytes: originalBytes,
	}
	return entry, nil
}

func (sta *screentestActivities) parsedFailureMessageForEvent(ctx context.Context, parentRunID string, event *history.ScreenTestHistory) (string, error) {
	if event == nil {
		return "", nil
	}
	hostname := ptrToString(event.Hostname)
	if hostname == "" {
		return "", nil
	}
	runID := event.RunID
	if runID == "" {
		runID = parentRunID
	}
	if runID == "" {
		return "", nil
	}
	datacenterNodeID := ptrToString(event.DatacenterNodeID)

	reports, err := sta.module.resultsStore.GetScreenTestRunOutputReportsByRunID(ctx, &results.GetScreenTestRunOutputReportsByRunIDOptions{
		RunID:    runID,
		Hostname: hostname,
	})
	if err != nil {
		return "", err
	}
	if datacenterNodeID != "" {
		reports = parsedFailureReportsForDatacenterNodeID(reports, datacenterNodeID)
	}
	return strings.Join(parsedFailureMessagesFromReports(reports), "; "), nil
}

func parsedFailureReportsForDatacenterNodeID(reports []*results.ScreenTestRunOutputReport, datacenterNodeID string) []*results.ScreenTestRunOutputReport {
	if datacenterNodeID == "" {
		return reports
	}

	filtered := make([]*results.ScreenTestRunOutputReport, 0, len(reports))
	for _, report := range reports {
		if report == nil {
			continue
		}
		if report.DatacenterNodeID != "" && report.DatacenterNodeID != datacenterNodeID {
			continue
		}
		filtered = append(filtered, report)
	}
	return filtered
}

func failureMessageEvents(events map[string]*history.ScreenTestHistory, datacenterNodeID string) []*history.ScreenTestHistory {
	hostnames := sortedHistoryHostnames(events)
	filtered := make([]*history.ScreenTestHistory, 0, len(hostnames))
	for _, hostname := range hostnames {
		event := events[hostname]
		if event == nil {
			continue
		}
		eventNodeID := ptrToString(event.DatacenterNodeID)
		if eventNodeID == "" {
			continue
		}
		if datacenterNodeID != "" && eventNodeID != datacenterNodeID {
			continue
		}
		filtered = append(filtered, event)
	}
	return filtered
}

func sortedHistoryHostnames(events map[string]*history.ScreenTestHistory) []string {
	hostnames := make([]string, 0, len(events))
	for hostname := range events {
		hostnames = append(hostnames, hostname)
	}
	sort.Strings(hostnames)
	return hostnames
}

func ptrToInt(v *int) int {
	if v == nil {
		return 0
	}
	return *v
}

func truncateFailureMessage(message string) (string, bool, int) {
	originalBytes := len(message)
	if originalBytes <= failureMessageMaxBytes {
		return message, false, originalBytes
	}

	budget := failureMessageMaxBytes - len(failureMessageTruncatedSuffix)
	if budget <= 0 {
		return failureMessageTruncatedSuffix, true, originalBytes
	}

	var b strings.Builder
	for _, r := range message {
		runeBytes := len(string(r))
		if b.Len()+runeBytes > budget {
			break
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String()) + failureMessageTruncatedSuffix, true, originalBytes
}

func parsedFailureMessagesFromReports(reports []*results.ScreenTestRunOutputReport) []string {
	messages := []string{}
	seen := map[string]bool{}
	for _, report := range reports {
		if report == nil {
			continue
		}
		status := report.Status
		if report.HostStatus != "" {
			status = report.HostStatus
		}
		if status == results.StatusPassed || status == results.StatusSkipped {
			continue
		}

		message := screenTestOutputMessage(report)
		if message == "" {
			continue
		}
		if report.TestName != "" {
			message = fmt.Sprintf("%s: %s", report.TestName, message)
		}
		if seen[message] {
			continue
		}
		seen[message] = true
		messages = append(messages, message)
	}
	return messages
}

func screenTestOutputMessage(report *results.ScreenTestRunOutputReport) string {
	seen := make(map[string]bool)
	messages := []string{}
	addMessage := func(message string) {
		message = strings.TrimSpace(message)
		if message == "" || seen[message] {
			return
		}
		seen[message] = true
		messages = append(messages, message)
	}

	for _, failure := range report.Failures {
		if failure == nil {
			continue
		}
		message := failure.ErrorMessage
		if failure.TestStep != nil && strings.TrimSpace(*failure.TestStep) != "" && strings.TrimSpace(message) != "" {
			message = fmt.Sprintf("%s: %s", strings.TrimSpace(*failure.TestStep), strings.TrimSpace(message))
		}
		addMessage(message)
	}
	addMessage(report.FailureReason)

	return strings.Join(messages, "; ")
}

func historyEventMessages(event *history.ScreenTestHistory) []string {
	if event == nil || event.Tags == nil {
		return nil
	}

	messages := []string{}
	seen := map[string]bool{}
	for _, key := range []string{"reason", "error"} {
		message := compactSemicolonMessage(event.Tags[key])
		if message == "" || seen[message] {
			continue
		}
		seen[message] = true
		messages = append(messages, message)
	}
	return messages
}

func historyEventMessageSource(event *history.ScreenTestHistory) string {
	if event == nil || event.Tags == nil {
		return "history_tags"
	}
	reason := compactSemicolonMessage(event.Tags["reason"])
	errorMessage := compactSemicolonMessage(event.Tags["error"])
	if reason != "" && errorMessage != "" && reason != errorMessage {
		return "history_tags_reason_error"
	}
	if reason != "" {
		return "history_tags_reason"
	}
	if errorMessage != "" {
		return "history_tags_error"
	}
	return "history_tags"
}

func compactSemicolonMessage(message string) string {
	message = strings.TrimSpace(message)
	if message == "" {
		return ""
	}

	parts := strings.Split(message, ";")
	if len(parts) == 1 {
		return message
	}

	compacted := make([]string, 0, len(parts))
	seen := map[string]bool{}
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" || seen[part] {
			continue
		}
		seen[part] = true
		compacted = append(compacted, part)
	}
	return strings.Join(compacted, "; ")
}

func formatFailureSummaryMessage(raw []byte, hostname string) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}

	var summaries []FailSummary
	if err := json.Unmarshal(raw, &summaries); err != nil {
		return "", fmt.Errorf("failed to unmarshal failure summaries: %w", err)
	}

	messages := make([]string, 0, len(summaries))
	for _, summary := range summaries {
		reason := strings.TrimSpace(summary.Reason)
		if reason == "" {
			continue
		}
		if hostname != "" {
			if !summaryContainsHostname(summary, hostname) {
				continue
			}
			messages = append(messages, reason)
			continue
		}
		if len(summary.Nodes) == 0 {
			messages = append(messages, reason)
			continue
		}
		messages = append(messages, fmt.Sprintf("%d failed: %s", len(summary.Nodes), reason))
	}
	return strings.Join(messages, "; "), nil
}

func summaryContainsHostname(summary FailSummary, hostname string) bool {
	for _, node := range summary.Nodes {
		if node == hostname {
			return true
		}
	}
	return false
}
