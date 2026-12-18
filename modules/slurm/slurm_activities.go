// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type slurmActivities struct {
	store                      store.Store
	executeWorkflow            func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error)
	executeFn                  func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error)
	pool                       *pgxpool.Pool
	metrics                    *metrics.Module
	breakfixPolicies           BreakfixPoliciesConfig
	syncInterval               time.Duration
	hasPollingIntervalOverride bool
	jitterFraction             func() float64
}

const (
	triggerCallbackStatusStarted = "started"
	triggerCallbackStatusSkipped = "skipped"
	triggerCallbackStatusHandled = "handled"
)

type triggerCallbackResult struct {
	ScriptName   string `json:"script_name"`
	CallbackName string `json:"callback_name"`
	Status       string `json:"status"`
	Reason       string `json:"reason"`
	WorkflowID   string `json:"workflow_id,omitempty"`
	RunID        string `json:"run_id,omitempty"`
}

type triggerNodeCallbackBatchResult struct {
	FailureCount int   `json:"failure_count"`
	RetryIndexes []int `json:"retry_indexes"`
}

type retryableWorkflowStartError struct {
	err error
}

func (e *retryableWorkflowStartError) Error() string {
	return e.err.Error()
}

func (e *retryableWorkflowStartError) Unwrap() error {
	return e.err
}

func callbackWorkflowStartSkipReason(err error) (string, bool) {
	switch {
	case errors.Is(err, core.ErrEntrypointDisabled):
		return "entrypoint disabled", true
	case errors.Is(err, core.ErrMaxConcurrencyExceeded):
		return "max concurrency exceeded", true
	case errors.Is(err, core.ErrCircuitBreakerOpen):
		return "circuit breaker open", true
	case errors.Is(err, core.ErrWorkflowAlreadyExists):
		return "workflow already exists", true
	default:
		return "", false
	}
}

func callbackWorkflowStartError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		return fmt.Errorf("failed to trigger workflow execution: %w", &retryableWorkflowStartError{err: err})
	}
	return fmt.Errorf("failed to trigger workflow execution: %w", err)
}

func allRetryableWorkflowStartErrors(errs []error) bool {
	for _, err := range errs {
		var retryableStartErr *retryableWorkflowStartError
		if !errors.As(err, &retryableStartErr) {
			return false
		}
	}
	return true
}

func triggerCallbackBatch[T any](
	ctx context.Context,
	candidates []T,
	trigger func(context.Context, T) error,
	logError func(T, error),
) (*triggerNodeCallbackBatchResult, error) {
	candidateErrors := make([]error, len(candidates))
	var wg sync.WaitGroup
	for i, candidate := range candidates {
		wg.Go(func() {
			candidateErrors[i] = trigger(ctx, candidate)
		})
	}
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	result := &triggerNodeCallbackBatchResult{}
	for i, err := range candidateErrors {
		if err == nil {
			continue
		}
		logError(candidates[i], err)

		var applicationErr *temporal.ApplicationError
		if errors.As(err, &applicationErr) && applicationErr.NonRetryable() {
			result.FailureCount++
			continue
		}
		result.RetryIndexes = append(result.RetryIndexes, i)
	}
	return result, nil
}

type (
	triggerOnDrainNodeCallbacksArgs struct {
		Node *Node
	}
	triggerOnDrainNodeCallbacksResult struct {
		Results []triggerCallbackResult `json:"results"`
	}
	triggerOnDrainNodeCallbackBatchArgs struct {
		Nodes []*Node
	}
)

func (sa *slurmActivities) triggerOnDrainNodeCallbackBatch(ctx context.Context, args triggerOnDrainNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
	logger := activity.GetLogger(ctx)
	// Every row gets the same callbacks, and each lookup loads every matching
	// script, so look them up once for the whole batch.
	onDrainNodeCallbacks, err := sa.store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnDrainNode)
	if err != nil {
		return nil, fmt.Errorf("failed to get on drain node callbacks: %w", err)
	}
	return triggerCallbackBatch(
		ctx,
		args.Nodes,
		func(ctx context.Context, node *Node) error {
			_, err := sa.triggerEachOnDrainNodeCallback(ctx, triggerOnDrainNodeCallbacksArgs{Node: node}, onDrainNodeCallbacks)
			return err
		},
		func(node *Node, err error) {
			logger.Error("failed to trigger on_drain_node callbacks in batch", "node_id", node.NodeID, "error", err)
		},
	)
}

func (sa *slurmActivities) triggerOnDrainNodeCallbacks(ctx context.Context, args triggerOnDrainNodeCallbacksArgs) (*triggerOnDrainNodeCallbacksResult, error) {
	onDrainNodeCallbacks, err := sa.store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnDrainNode)
	if err != nil {
		return nil, fmt.Errorf("failed to get on drain node callbacks: %w", err)
	}
	return sa.triggerEachOnDrainNodeCallback(ctx, args, onDrainNodeCallbacks)
}

func (sa *slurmActivities) triggerEachOnDrainNodeCallback(ctx context.Context, args triggerOnDrainNodeCallbacksArgs, onDrainNodeCallbacks []*scriptrt.Entrypoint) (*triggerOnDrainNodeCallbacksResult, error) {
	callbackResults := make([]triggerCallbackResult, 0, len(onDrainNodeCallbacks))
	callbackErrors := make([]error, 0)
	for _, callback := range onDrainNodeCallbacks {
		result, err := sa.triggerOnDrainNodeCallback(ctx, args, callback)
		if err != nil {
			callbackErrors = append(callbackErrors, fmt.Errorf("error in script %q and callback %q: %w", callback.ScriptName(), callback.Name(), err))
			continue
		}
		callbackResults = append(callbackResults, *result)
	}

	if len(callbackErrors) > 0 {
		msg := fmt.Sprintf("failed to trigger some on_drain_node callbacks: %v", callbackErrors)
		if allRetryableWorkflowStartErrors(callbackErrors) {
			return nil, errors.New(msg)
		}
		return nil, temporal.NewNonRetryableApplicationError(
			msg,
			"FailedToTriggerSomeOnDrainNodeCallbacks",
			nil,
		)
	}

	return &triggerOnDrainNodeCallbacksResult{Results: callbackResults}, nil
}

func (sa *slurmActivities) triggerOnDrainNodeCallback(ctx context.Context, args triggerOnDrainNodeCallbacksArgs, callback *scriptrt.Entrypoint) (*triggerCallbackResult, error) {
	opts, err := scriptrt.GetEntrypointOpt[drainNodeCallbackSpecOpts](callback, "opts")
	if err != nil {
		return nil, fmt.Errorf("couldn't get opts: %w", err)
	}
	policies := BreakfixPoliciesConfig{
		BreakfixReservation:       sa.breakfixPolicies.BreakfixReservation,
		AllowedIngestReservations: append([]string(nil), sa.breakfixPolicies.AllowedIngestReservations...),
	}

	// Refetch the node to get the latest state, as it may have changed since the slurm-sync started.
	node, err := sa.getNodeByKey(ctx, getNodeByKeyArgs{ClusterID: args.Node.ClusterID, NodeID: args.Node.NodeID})
	if err != nil {
		return nil, fmt.Errorf("failed to get node by ID: %w", err)
	}

	// If node became stale after the slurm-sync started, skip the callback.
	if node.Node.Stale {
		return &triggerCallbackResult{
			ScriptName:   callback.ScriptName(),
			CallbackName: callback.Name(),
			Status:       triggerCallbackStatusSkipped,
			Reason:       "node is stale",
		}, nil
	}

	// If the node has been drained recently (defined by drainCooldownDuration), skip the callback.
	if time.Since(node.Node.ReasonChangedAt) < opts.DrainCooldownDuration {
		return &triggerCallbackResult{
			ScriptName:   callback.ScriptName(),
			CallbackName: callback.Name(),
			Status:       triggerCallbackStatusSkipped,
			Reason:       "drain cooldown active",
		}, nil
	}

	excludeNodeFn := opts.ExcludeNodeFn
	excludeArgs := map[string]any{"node": node.Node}
	excludeReason := "exclude_node_fn returned true"
	if opts.BreakfixExcludeNodeFn != nil {
		excludeNodeFn = opts.BreakfixExcludeNodeFn
		excludeArgs["breakfix_policies"] = &policies
		excludeReason = "breakfix_exclude_node_fn returned true"
	}
	if excludeNodeFn != nil {
		var handle *scriptrt.ExecuteHandle
		handle, err = sa.executeFn(ctx, excludeNodeFn, excludeArgs)
		if err != nil {
			return nil, fmt.Errorf("failed to execute check if node is excluded: %w", err)
		}

		if handle.Value() == true {
			return &triggerCallbackResult{
				ScriptName:   callback.ScriptName(),
				CallbackName: callback.Name(),
				Status:       triggerCallbackStatusSkipped,
				Reason:       excludeReason,
			}, nil
		}
	}

	wfArgs := callback.Args()
	wfArgs["node"] = node.Node
	wfArgs["dry_run"] = opts.DryRun
	if opts.BreakfixExcludeNodeFn != nil {
		wfArgs["breakfix_policies"] = &policies
	}

	// Node ID is used in the workflow ID for deduplication.
	prefix := fmt.Sprintf("%s_%s_%s", scriptrt.EntrypointTypeOnDrainNode, callback.ScriptName(), callback.Name())
	wfID := fmt.Sprintf("%s-%s-%s", prefix, args.Node.ClusterID, args.Node.NodeID)

	req := core.NewEntrypointWorkflowExecutionRequestFromActivity(
		ctx,
		activity.GetInfo(ctx).TaskQueue,
		&core.FilteredEntrypoint{
			Entrypoint: callback,
			WorkflowID: wfID,
			ClusterID:  args.Node.ClusterID,
			Hostname:   args.Node.NodeID,
			Args:       wfArgs,
		},
		false,
	)
	req.Options = append(req.Options, core.WithWorkflowIDConflictPolicy(enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

	run, err := sa.executeWorkflow(ctx, req)
	if err != nil {
		if reason, ok := callbackWorkflowStartSkipReason(err); ok {
			return &triggerCallbackResult{
				ScriptName:   callback.ScriptName(),
				CallbackName: callback.Name(),
				Status:       triggerCallbackStatusSkipped,
				Reason:       reason,
				WorkflowID:   req.WorkflowID,
			}, nil
		}

		return nil, callbackWorkflowStartError(err)
	}

	return &triggerCallbackResult{
		ScriptName:   callback.ScriptName(),
		CallbackName: callback.Name(),
		Status:       triggerCallbackStatusStarted,
		Reason:       "workflow started",
		WorkflowID:   run.GetID(),
		RunID:        run.GetRunID(),
	}, nil
}

type (
	checkNodeHasReachedStateArgs struct {
		ClusterID       string
		NodeID          string
		DesiredStates   []string
		UndesiredStates []string
	}
	checkNodeHasReachedStateResult struct{}
)

func checkNodeStates(node *Node, desiredStates []string, undesiredStates []string) bool {
	hasDesired := slices.ContainsFunc(node.ScontrolState, func(s string) bool {
		return slices.Contains(desiredStates, s)
	})
	hasUndesired := slices.ContainsFunc(node.ScontrolState, func(s string) bool {
		return slices.Contains(undesiredStates, s)
	})

	return hasDesired && !hasUndesired
}

func (sa *slurmActivities) checkNodeHasReachedState(ctx context.Context, args checkNodeHasReachedStateArgs) (*checkNodeHasReachedStateResult, error) {
	result, err := sa.getNodeByKey(ctx, getNodeByKeyArgs{ClusterID: args.ClusterID, NodeID: args.NodeID})
	if err != nil {
		return nil, fmt.Errorf("failed to get node by ID: %w", err)
	}

	if result.Node.Stale {
		return nil, fmt.Errorf("node %s in cluster %s is stale", args.NodeID, args.ClusterID)
	}

	if checkNodeStates(result.Node, args.DesiredStates, args.UndesiredStates) {
		return &checkNodeHasReachedStateResult{}, nil
	}
	return nil, fmt.Errorf("node %s in cluster %s is not in the desired state. current states: (%s)", args.NodeID, args.ClusterID, strings.Join(result.Node.ScontrolState, ","))
}

type (
	checkNodeHasActiveReservationsArgs struct {
		ClusterID             string
		NodeID                string
		DesiredReservations   []string
		UndesiredReservations []string
	}
	checkNodeHasActiveReservationsResult struct{}
)

func (sa *slurmActivities) checkNodeHasActiveReservations(ctx context.Context, args checkNodeHasActiveReservationsArgs) (*checkNodeHasActiveReservationsResult, error) {
	result, err := sa.getNodeByKey(ctx, getNodeByKeyArgs{ClusterID: args.ClusterID, NodeID: args.NodeID})
	if err != nil {
		return nil, fmt.Errorf("failed to get node by ID: %w", err)
	}

	if result.Node.Stale {
		return nil, fmt.Errorf("node %s in cluster %s is stale", args.NodeID, args.ClusterID)
	}

	// Check if node has any of the desired reservations and none of the undesired reservations
	hasDesired := slices.ContainsFunc(result.Node.ActiveReservations, func(s string) bool {
		return slices.Contains(args.DesiredReservations, s)
	})
	hasUndesired := slices.ContainsFunc(result.Node.ActiveReservations, func(s string) bool {
		return slices.Contains(args.UndesiredReservations, s)
	})

	if hasDesired && !hasUndesired {
		return &checkNodeHasActiveReservationsResult{}, nil
	}

	return nil, fmt.Errorf("node %s in cluster %s does not have the desired active reservations. current active reservations: (%s)", args.NodeID, args.ClusterID, strings.Join(result.Node.ActiveReservations, ","))
}

type (
	markNodeAsStaleArgs struct {
		ClusterID string
		NodeID    string
	}
	markNodeAsStaleResult struct{}
)

func (sa *slurmActivities) markNodeAsStale(ctx context.Context, args markNodeAsStaleArgs) (*markNodeAsStaleResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	if _, err := sa.pool.Exec(ctx, `
        UPDATE slurm_nodes 
        SET stale = true, stale_at = now()
        WHERE tenant_uuid = @tenant_uuid AND node_id = @node_id AND cluster_id = @cluster_id`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"node_id":     args.NodeID,
		"cluster_id":  args.ClusterID,
	}); err != nil {
		return nil, fmt.Errorf("failed to mark node %s in cluster %s as stale: %w", args.NodeID, args.ClusterID, err)
	}

	return &markNodeAsStaleResult{}, nil
}

type (
	markNodesAsStaleArgs struct {
		ClusterID string
		NodeIDs   []string
	}
	markNodesAsStaleResult struct{}
)

func (sa *slurmActivities) markNodesAsStale(ctx context.Context, args markNodesAsStaleArgs) (*markNodesAsStaleResult, error) {
	if len(args.NodeIDs) == 0 {
		return &markNodesAsStaleResult{}, nil
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	if _, err := sa.pool.Exec(ctx, `
        UPDATE slurm_nodes
        SET stale = true, stale_at = now()
        WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND node_id = ANY(@node_ids)`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"cluster_id":  args.ClusterID,
		"node_ids":    args.NodeIDs,
	}); err != nil {
		return nil, fmt.Errorf("failed to mark %d nodes in cluster %s as stale: %w", len(args.NodeIDs), args.ClusterID, err)
	}
	return &markNodesAsStaleResult{}, nil
}

type (
	getNodeByKeyArgs struct {
		ClusterID string
		NodeID    string
	}
	getNodeByKeyResult struct {
		Node *Node
	}
)

func (sa *slurmActivities) getNodeByKey(ctx context.Context, args getNodeByKeyArgs) (*getNodeByKeyResult, error) {
	var node Node
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	err := sa.pool.QueryRow(ctx, `
		WITH active_node_reservations AS (
			SELECT nr.tenant_uuid, nr.cluster_id, nr.node_id, array_agg(nr.reservation_name) as active_reservations
			FROM slurm_nodes_reservations nr
			JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
			WHERE nr.tenant_uuid = @tenant_uuid AND nr.cluster_id = @cluster_id AND nr.node_id = @node_id
				AND now() >= r.start_time AND now() < r.end_time
			GROUP BY nr.tenant_uuid, nr.cluster_id, nr.node_id
		),
		inactive_node_reservations AS (
			SELECT nr.tenant_uuid, nr.cluster_id, nr.node_id, array_agg(nr.reservation_name) as inactive_reservations
			FROM slurm_nodes_reservations nr
			JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
			WHERE nr.tenant_uuid = @tenant_uuid AND nr.cluster_id = @cluster_id AND nr.node_id = @node_id
				AND NOT (now() >= r.start_time AND now() < r.end_time)
			GROUP BY nr.tenant_uuid, nr.cluster_id, nr.node_id
		),
		node_partitions AS (
			SELECT tenant_uuid, cluster_id, node_id, array_agg(partition_name) as partitions
			FROM slurm_nodes_partitions
			WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND node_id = @node_id
			GROUP BY tenant_uuid, cluster_id, node_id
		)
		SELECT
			n.cluster_id,
			n.node_id,
			n.scontrol_state,
			n.reason,
			COALESCE(n.reason_set_by_user, '') as reason_set_by_user,
			n.reason_changed_at AT TIME ZONE 'UTC' as reason_changed_at,
			COALESCE(nr.active_reservations, ARRAY[]::text[]) as active_reservations,
			COALESCE(inr.inactive_reservations, ARRAY[]::text[]) as inactive_reservations,
			COALESCE(np.partitions, ARRAY[]::text[]) as partitions,
			n.stale,
			n.updated_at AT TIME ZONE 'UTC' as updated_at,
			n.last_busy_at AT TIME ZONE 'UTC' as last_busy_at
		FROM slurm_nodes n
		LEFT JOIN active_node_reservations nr ON n.tenant_uuid = nr.tenant_uuid AND n.cluster_id = nr.cluster_id AND n.node_id = nr.node_id
		LEFT JOIN inactive_node_reservations inr ON n.tenant_uuid = inr.tenant_uuid AND n.cluster_id = inr.cluster_id AND n.node_id = inr.node_id
		LEFT JOIN node_partitions np ON n.tenant_uuid = np.tenant_uuid AND n.cluster_id = np.cluster_id AND n.node_id = np.node_id
		WHERE n.tenant_uuid = @tenant_uuid AND n.cluster_id = @cluster_id AND n.node_id = @node_id`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"cluster_id":  args.ClusterID,
		"node_id":     args.NodeID,
	}).Scan(
		&node.ClusterID,
		&node.NodeID,
		&node.ScontrolState,
		&node.Reason,
		&node.ReasonSetByUser,
		&node.ReasonChangedAt,
		&node.ActiveReservations,
		&node.InactiveReservations,
		&node.Partitions,
		&node.Stale,
		&node.UpdatedAt,
		&node.LastBusyAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, temporal.NewNonRetryableApplicationError("node not found in slurm", "NodeNotFound", nil)
		}
		return nil, fmt.Errorf("failed to get node by ID: %w", err)
	}

	return &getNodeByKeyResult{Node: &node}, nil
}

type (
	getDrainedNodesArgs struct {
		PageSize    int    `json:",omitempty"`
		AfterNodeID string `json:",omitempty"`
	}
	getDrainedNodesResult struct {
		Nodes []*Node
	}
)

// getDrainedNodes returns all nodes from all clusters that are drained. currently, it does not support filtering by a cluster.
func (sa *slurmActivities) getDrainedNodes(ctx context.Context, args getDrainedNodesArgs) (*getDrainedNodesResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Read reservations and partitions per node, so the arrays are built only for
	// the page's rows instead of the whole tenant.
	rows, err := sa.pool.Query(ctx, `
		SELECT
			n.cluster_id,
			n.node_id,
			n.scontrol_state,
			n.reason,
			COALESCE(n.reason_set_by_user, '') as reason_set_by_user,
			-- By default, timezones get returned to local system time, which in prod is UTC
			-- but we need to explicitly set to UTC for other environments.
			n.reason_changed_at AT TIME ZONE 'UTC' as reason_changed_at,
			ARRAY(
				SELECT nr.reservation_name
				FROM slurm_nodes_reservations nr
				JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
				WHERE nr.tenant_uuid = n.tenant_uuid AND nr.cluster_id = n.cluster_id AND nr.node_id = n.node_id
					AND now() >= r.start_time AND now() < r.end_time
			) as active_reservations,
			ARRAY(
				SELECT nr.reservation_name
				FROM slurm_nodes_reservations nr
				JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
				WHERE nr.tenant_uuid = n.tenant_uuid AND nr.cluster_id = n.cluster_id AND nr.node_id = n.node_id
					AND NOT (now() >= r.start_time AND now() < r.end_time)
			) as inactive_reservations,
			ARRAY(
				SELECT np.partition_name
				FROM slurm_nodes_partitions np
				WHERE np.tenant_uuid = n.tenant_uuid AND np.cluster_id = n.cluster_id AND np.node_id = n.node_id
			) as partitions,
			n.stale,
			n.updated_at AT TIME ZONE 'UTC' as updated_at,
			n.last_busy_at AT TIME ZONE 'UTC' as last_busy_at
		FROM slurm_nodes n
		WHERE n.tenant_uuid = @tenant_uuid
		AND n.stale = false
		AND n.scontrol_state && ARRAY['DOWN'::text, 'DRAIN'::text]
		AND NOT n.scontrol_state && ARRAY['ALLOCATED'::text, 'MIXED'::text, 'UNKNOWN'::text, 'FUTURE'::text]
		AND (@after_node_id = '' OR n.node_id > @after_node_id)
		ORDER BY n.node_id
		LIMIT NULLIF(@page_size, 0)`, pgx.NamedArgs{
		"tenant_uuid":   tenantUUID,
		"after_node_id": args.AfterNodeID,
		"page_size":     args.PageSize,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query drained nodes: %w", err)
	}
	defer rows.Close()

	nodes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Node, error) {
		var node Node
		err = row.Scan(
			&node.ClusterID,
			&node.NodeID,
			&node.ScontrolState,
			&node.Reason,
			&node.ReasonSetByUser,
			&node.ReasonChangedAt,
			&node.ActiveReservations,
			&node.InactiveReservations,
			&node.Partitions,
			&node.Stale,
			&node.UpdatedAt,
			&node.LastBusyAt,
		)
		return &node, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to collect nodes: %w", err)
	}

	return &getDrainedNodesResult{Nodes: nodes}, nil
}

type PaginatedNodes struct {
	Nodes []*Node `json:"nodes"`
	Total int     `json:"total"`
}

type PaginationArgs struct {
	Page     int
	PageSize int
}

type NodeFilters struct {
	PartialClusterIDFilter   string                    // Filter by cluster ID
	NodeIDFilter             *slurmutil.NodeListFilter // Filter by node ID (supports SLURM node list syntax)
	PartialNodeIDFilter      string                    // Filter by node ID (regex)
	PartialStateFilter       string                    // Filter by node state
	PartialReasonFilter      string                    // Filter by reason
	PartialPartitionFilter   string                    // Filter by partition
	PartialReservationFilter string                    // Filter by reservation name (case-insensitive regex; prefix with "!" to exclude)

	// For each filter field below:
	// - Multiple values within a filter are combined with OR (e.g. ClusterID="foo" OR ClusterID="bar")
	// - Different filters are combined with AND (e.g. (ClusterID="foo" OR ClusterID="bar") AND (NodeID="baz"))
	ExactClusterIDsFilter   []string // Filter by exact cluster ID(s)
	ExactNodeIDsFilter      []string // Filter by exact node ID(s)
	ExactStatesFilter       []string // Filter by exact node state(s)
	ExactReasonsFilter      []string // Filter by exact reason(s)
	ExactPartitionsFilter   []string // Filter by exact partition(s)
	ExactReservationsFilter []string // Filter by exact reservation(s)

	ExcludeStaleNodes   bool   // Exclude stale nodes from the results
	ExcludeNodeIDPrefix string // Exclude nodes whose ID starts with this prefix

	// AllowedReservations controls reservation filtering:
	// - nil: no additional reservation filtering (default behavior)
	// - empty slice []: only nodes with no reservations
	// - non-empty slice: only nodes with reservations from this list (or no reservations)
	AllowedReservations []string

	// ReservationCountFilter allows filtering based on the count of active reservations
	// Operator can be: "eq", "ne", "gt", "gte", "lt", "lte"
	ReservationCountOperator string
	ReservationCountValue    int

	RandomOrder bool // return results in a randomized order

	UpdatedAfterFilter        time.Time // Filter for nodes updated at or after this time
	UpdatedBeforeFilter       time.Time // Filter for nodes updated before this time
	LastBusyAfterFilter       time.Time // Filter for nodes last busy at or after this time
	LastBusyBeforeFilter      time.Time // Filter for nodes last busy before this time
	ReasonChangedAfterFilter  time.Time // Filter for nodes whose reason changed at or after this time
	ReasonChangedBeforeFilter time.Time // Filter for nodes whose reason changed before this time
}

type getNodeSummariesResult struct {
	Nodes []*NodeSummary `json:"nodes"`
	Total int            `json:"total"`
}

type (
	getNodesWithPaginationArgs struct {
		PaginationArgs
		NodeFilters
		SortBy    string
		SortOrder string
	}
	getNodesWithPaginationResult struct {
		Nodes *PaginatedNodes
	}
	recordSeenNodesFromSyncArgs struct {
		Cutoff time.Time
	}
	recordSeenNodesFromSyncResult struct {
		RecentlySeenNodes int
		CountSeen         int
		CountUnseen       int
	}
)

var slurmNodeSortableDBColumns = map[string]bool{
	"n.reason_changed_at": true,
}

// queryNodePage is the one node-table page query: every node read shares the
// filters, ordering and count, and differs only in the columns it selects and
// how it scans them
func queryNodePage[T any](ctx context.Context, sa *slurmActivities, args getNodesWithPaginationArgs, columns string, scan pgx.RowToFunc[T]) ([]T, int, error) {
	page := args.Page
	pageSize := args.PageSize
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	// Build WHERE clause for filters
	whereConditions := []string{"n.tenant_uuid = @tenant_uuid"}
	namedArgs := pgx.NamedArgs{
		"page_size":   pageSize,
		"offset":      (page - 1) * pageSize,
		"tenant_uuid": tenantUUID,
	}

	// Add filters if provided
	if args.PartialClusterIDFilter != "" {
		whereConditions = append(whereConditions, "n.cluster_id ~* @partial_cluster_id")
		namedArgs["partial_cluster_id"] = args.PartialClusterIDFilter
	}

	if len(args.ExactClusterIDsFilter) > 0 {
		whereConditions = append(whereConditions, "n.cluster_id = ANY(@exact_cluster_ids)")
		namedArgs["exact_cluster_ids"] = args.ExactClusterIDsFilter
	}

	if args.NodeIDFilter != nil {
		cond, args := args.NodeIDFilter.SQLCondition("n.node_id", "node_id_filter")
		whereConditions = append(whereConditions, cond)
		maps.Copy(namedArgs, args)
	}
	if args.PartialNodeIDFilter != "" {
		whereConditions = append(whereConditions, "n.node_id ~* @partial_node_id")
		namedArgs["partial_node_id"] = args.PartialNodeIDFilter
	}

	if args.ExcludeNodeIDPrefix != "" {
		whereConditions = append(whereConditions, "n.node_id NOT ILIKE @exclude_node_id_prefix")
		namedArgs["exclude_node_id_prefix"] = args.ExcludeNodeIDPrefix + "%"
	}

	if len(args.ExactNodeIDsFilter) > 0 {
		whereConditions = append(whereConditions, "n.node_id = ANY(@exact_node_ids)")
		namedArgs["exact_node_ids"] = args.ExactNodeIDsFilter
	}

	if args.PartialStateFilter != "" {
		whereConditions = append(whereConditions, "array_to_string(n.scontrol_state, ',') ~* @partial_state")
		namedArgs["partial_state"] = args.PartialStateFilter
	}

	if len(args.ExactStatesFilter) > 0 {
		whereConditions = append(whereConditions, "(n.scontrol_state && @exact_states)")
		namedArgs["exact_states"] = args.ExactStatesFilter
	}

	if args.PartialReasonFilter != "" {
		whereConditions = append(whereConditions, "n.reason ~* @partial_reason")
		namedArgs["partial_reason"] = args.PartialReasonFilter
	}

	if len(args.ExactReasonsFilter) > 0 {
		whereConditions = append(whereConditions, "(n.reason = ANY(@exact_reasons))")
		namedArgs["exact_reasons"] = args.ExactReasonsFilter
	}

	if args.PartialPartitionFilter != "" {
		whereConditions = append(whereConditions, "EXISTS (SELECT 1 FROM slurm_nodes_partitions np WHERE np.tenant_uuid = n.tenant_uuid AND np.node_id = n.node_id AND np.cluster_id = n.cluster_id AND np.partition_name ~* @partial_partition)")
		namedArgs["partial_partition"] = args.PartialPartitionFilter
	}

	if len(args.ExactPartitionsFilter) > 0 {
		whereConditions = append(whereConditions, "EXISTS (SELECT 1 FROM slurm_nodes_partitions np WHERE np.tenant_uuid = n.tenant_uuid AND np.node_id = n.node_id AND np.cluster_id = n.cluster_id AND np.partition_name = ANY(@exact_partitions))")
		namedArgs["exact_partitions"] = args.ExactPartitionsFilter
	}

	if args.PartialReservationFilter != "" {
		reservationPattern := args.PartialReservationFilter
		excludeMatchingReservation := false
		if strings.HasPrefix(reservationPattern, "!") {
			// PostgreSQL POSIX regex has no negative lookahead, so exclusion needs this prefix.
			excludeMatchingReservation = true
			reservationPattern = strings.TrimPrefix(reservationPattern, "!")
		}
		if reservationPattern != "" {
			reservationExistsClause := `EXISTS (
				SELECT 1
				FROM slurm_nodes_reservations nr
				JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
				WHERE nr.tenant_uuid = n.tenant_uuid
				  AND nr.node_id = n.node_id
				  AND nr.cluster_id = n.cluster_id
				  AND nr.reservation_name ~* @partial_reservation
				  AND now() >= r.start_time AND now() < r.end_time
			)`
			if excludeMatchingReservation {
				whereConditions = append(whereConditions, "NOT "+reservationExistsClause)
			} else {
				whereConditions = append(whereConditions, reservationExistsClause)
			}
			namedArgs["partial_reservation"] = reservationPattern
		}
	}

	if len(args.ExactReservationsFilter) > 0 {
		whereConditions = append(whereConditions, `EXISTS (
				SELECT 1 
				FROM slurm_nodes_reservations nr 
				JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
				WHERE nr.tenant_uuid = n.tenant_uuid
				  AND nr.node_id = n.node_id
				  AND nr.cluster_id = n.cluster_id 
				  AND nr.reservation_name = ANY(@exact_reservations) 
				  AND now() >= r.start_time AND now() < r.end_time
			)`)
		namedArgs["exact_reservations"] = args.ExactReservationsFilter
	}

	if args.ExcludeStaleNodes {
		whereConditions = append(whereConditions, "n.stale = false")
	}

	if !args.UpdatedAfterFilter.IsZero() {
		whereConditions = append(whereConditions, "n.updated_at >= @updated_after")
		namedArgs["updated_after"] = args.UpdatedAfterFilter
	}
	if !args.UpdatedBeforeFilter.IsZero() {
		whereConditions = append(whereConditions, "n.updated_at < @updated_before")
		namedArgs["updated_before"] = args.UpdatedBeforeFilter
	}
	if !args.LastBusyAfterFilter.IsZero() {
		whereConditions = append(whereConditions, "n.last_busy_at >= @last_busy_after")
		namedArgs["last_busy_after"] = args.LastBusyAfterFilter
	}
	if !args.LastBusyBeforeFilter.IsZero() {
		whereConditions = append(whereConditions, "n.last_busy_at < @last_busy_before")
		namedArgs["last_busy_before"] = args.LastBusyBeforeFilter
	}
	if !args.ReasonChangedAfterFilter.IsZero() {
		whereConditions = append(whereConditions, "n.reason_changed_at >= @reason_changed_after")
		namedArgs["reason_changed_after"] = args.ReasonChangedAfterFilter
	}
	if !args.ReasonChangedBeforeFilter.IsZero() {
		whereConditions = append(whereConditions, "n.reason_changed_at < @reason_changed_before")
		namedArgs["reason_changed_before"] = args.ReasonChangedBeforeFilter
	}

	if args.AllowedReservations != nil {
		whereConditions = append(whereConditions, `NOT EXISTS (
			SELECT 1 
			FROM slurm_nodes_reservations nr 
			JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
			WHERE nr.tenant_uuid = n.tenant_uuid
				AND nr.node_id = n.node_id
				AND nr.cluster_id = n.cluster_id
				AND nr.reservation_name != ALL(@allowed_reservations)
				AND now() >= r.start_time AND now() < r.end_time
		)`)
		namedArgs["allowed_reservations"] = args.AllowedReservations
	}

	// Filter by reservation count
	if args.ReservationCountOperator != "" {
		var operator string
		switch args.ReservationCountOperator {
		case "eq":
			operator = "="
		case "ne":
			operator = "!="
		case "gt":
			operator = ">"
		case "gte":
			operator = ">="
		case "lt":
			operator = "<"
		case "lte":
			operator = "<="
		default:
			return nil, 0, fmt.Errorf("invalid reservation count operator: %s", args.ReservationCountOperator)
		}

		// Subquery to count active reservations for each node
		countCondition := fmt.Sprintf(`(
			SELECT COUNT(*)
			FROM slurm_nodes_reservations nr
			JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
			WHERE nr.tenant_uuid = n.tenant_uuid
				AND nr.node_id = n.node_id
				AND nr.cluster_id = n.cluster_id
				AND now() >= r.start_time AND now() < r.end_time
		) %s @reservation_count`, operator)

		whereConditions = append(whereConditions, countCondition)
		namedArgs["reservation_count"] = args.ReservationCountValue
	}

	// Build the WHERE clause
	whereClause := ""
	if len(whereConditions) > 0 {
		whereClause = "WHERE " + strings.Join(whereConditions, " AND ")
	}

	// Build ORDER BY clause
	orderByClause := "ORDER BY n.cluster_id, n.node_id"
	if args.SortBy != "" {
		if !slurmNodeSortableDBColumns[args.SortBy] {
			return nil, 0, fmt.Errorf("invalid sort column: %s", args.SortBy)
		}
		sortDirection := "ASC"
		if strings.EqualFold(args.SortOrder, "DESC") {
			sortDirection = "DESC"
		} else if args.SortOrder != "" && !strings.EqualFold(args.SortOrder, "ASC") {
			return nil, 0, fmt.Errorf("invalid sort order: %s", args.SortOrder)
		}
		orderByClause = fmt.Sprintf("ORDER BY %s %s, n.cluster_id, n.node_id", args.SortBy, sortDirection)
	}
	if args.RandomOrder {
		orderByClause = "ORDER BY RANDOM()"
	}

	// First get total count with filters
	countQuery := fmt.Sprintf(`
		SELECT COUNT(*) 
		FROM slurm_nodes n
		%s`, whereClause)

	var totalCount int
	err := sa.pool.QueryRow(ctx, countQuery, namedArgs).Scan(&totalCount)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get total count: %w", err)
	}

	// Query nodes with pagination and filters
	query := fmt.Sprintf(`
		WITH active_node_reservations AS (
			SELECT nr.tenant_uuid, nr.cluster_id, nr.node_id, array_agg(nr.reservation_name) as active_reservations
			FROM slurm_nodes_reservations nr
			JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
			WHERE nr.tenant_uuid = @tenant_uuid AND now() >= r.start_time AND now() < r.end_time
			GROUP BY nr.tenant_uuid, nr.cluster_id, nr.node_id
		),
		inactive_node_reservations AS (
			SELECT nr.tenant_uuid, nr.cluster_id, nr.node_id, array_agg(nr.reservation_name) as inactive_reservations
			FROM slurm_nodes_reservations nr
			JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
			WHERE nr.tenant_uuid = @tenant_uuid AND NOT (now() >= r.start_time AND now() < r.end_time)
			GROUP BY nr.tenant_uuid, nr.cluster_id, nr.node_id
		),
		node_partitions AS (
			SELECT tenant_uuid, cluster_id, node_id, array_agg(partition_name) as partitions
			FROM slurm_nodes_partitions
			WHERE tenant_uuid = @tenant_uuid
			GROUP BY tenant_uuid, cluster_id, node_id
		)
		SELECT
			%s
		FROM slurm_nodes n
		LEFT JOIN active_node_reservations nr ON n.tenant_uuid = nr.tenant_uuid AND n.cluster_id = nr.cluster_id AND n.node_id = nr.node_id
		LEFT JOIN inactive_node_reservations inr ON n.tenant_uuid = inr.tenant_uuid AND n.cluster_id = inr.cluster_id AND n.node_id = inr.node_id
		LEFT JOIN node_partitions np ON n.tenant_uuid = np.tenant_uuid AND n.cluster_id = np.cluster_id AND n.node_id = np.node_id
		%s
		%s
		LIMIT @page_size OFFSET @offset`,
		columns, whereClause, orderByClause)

	rows, err := sa.pool.Query(ctx, query, namedArgs)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to query nodes: %w", err)
	}
	defer rows.Close()

	nodes, err := pgx.CollectRows(rows, scan)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to collect nodes: %w", err)
	}

	return nodes, totalCount, nil
}

// nodeColumns is the full node row; nodeSummaryColumns is the slice the
// touchless engine reads, so a population read does not carry the rest
const (
	nodeColumns = `n.cluster_id,
			n.node_id,
			n.scontrol_state,
			n.reason,
			COALESCE(n.reason_set_by_user, '') as reason_set_by_user,
			-- By default, timezones get returned to local system time, which in prod is UTC
			-- but we need to explicitly set to UTC for other environments.
			n.reason_changed_at AT TIME ZONE 'UTC' as reason_changed_at,
			COALESCE(nr.active_reservations, ARRAY[]::text[]) as active_reservations,
			COALESCE(inr.inactive_reservations, ARRAY[]::text[]) as inactive_reservations,
			COALESCE(np.partitions, ARRAY[]::text[]) as partitions,
			n.stale,
			n.updated_at AT TIME ZONE 'UTC' as updated_at,
			n.last_busy_at AT TIME ZONE 'UTC' as last_busy_at`
	nodeSummaryColumns = `n.node_id,
			n.scontrol_state,
			n.reason,
			COALESCE(nr.active_reservations, ARRAY[]::text[]) as active_reservations,
			COALESCE(inr.inactive_reservations, ARRAY[]::text[]) as inactive_reservations`
)

func (sa *slurmActivities) getNodesWithPagination(ctx context.Context, args getNodesWithPaginationArgs) (*getNodesWithPaginationResult, error) {
	nodes, total, err := queryNodePage(ctx, sa, args, nodeColumns, func(row pgx.CollectableRow) (*Node, error) {
		var node Node
		err := row.Scan(
			&node.ClusterID,
			&node.NodeID,
			&node.ScontrolState,
			&node.Reason,
			&node.ReasonSetByUser,
			&node.ReasonChangedAt,
			&node.ActiveReservations,
			&node.InactiveReservations,
			&node.Partitions,
			&node.Stale,
			&node.UpdatedAt,
			&node.LastBusyAt,
		)
		return &node, err
	})
	if err != nil {
		return nil, err
	}
	return &getNodesWithPaginationResult{Nodes: &PaginatedNodes{Nodes: nodes, Total: total}}, nil
}

func (sa *slurmActivities) getNodeSummariesWithPagination(ctx context.Context, args getNodesWithPaginationArgs) (*getNodeSummariesResult, error) {
	nodes, total, err := queryNodePage(ctx, sa, args, nodeSummaryColumns, func(row pgx.CollectableRow) (*NodeSummary, error) {
		var node NodeSummary
		err := row.Scan(&node.NodeID, &node.ScontrolState, &node.Reason, &node.ActiveReservations, &node.InactiveReservations)
		return &node, err
	})
	if err != nil {
		return nil, err
	}
	return &getNodeSummariesResult{Nodes: nodes, Total: total}, nil
}

type (
	getAllReservationsArgs   struct{}
	getAllReservationsResult struct {
		Reservations []string
	}
	getNodeReservationConflictsArgs struct {
		NodeID          string
		ReservationName string
	}
	getNodeReservationConflictsResult struct {
		Reservations []string
	}
	getActiveReservationsArgs   struct{}
	getActiveReservationsResult struct {
		Reservations []*Reservation
	}
)

// Reservation represents a SLURM reservation
type Reservation struct {
	ClusterID string
	Name      string
	StartTime time.Time
	EndTime   time.Time
	Flags     []string
	UpdatedAt time.Time
}

func (sa *slurmActivities) getAllReservations(ctx context.Context, args getAllReservationsArgs) (*getAllReservationsResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	rows, err := sa.pool.Query(ctx, `
		SELECT name FROM slurm_reservations
		WHERE tenant_uuid = @tenant_uuid
	`, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to query reservations: %w", err)
	}
	defer rows.Close()

	reservations, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var reservation string
		err = row.Scan(&reservation)
		return reservation, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to collect reservations: %w", err)
	}

	return &getAllReservationsResult{Reservations: reservations}, nil
}

func (sa *slurmActivities) getNodeReservationConflicts(ctx context.Context, args getNodeReservationConflictsArgs) (*getNodeReservationConflictsResult, error) {
	var targetExists bool
	var reservations []string
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	err := sa.pool.QueryRow(ctx, `
		WITH target_reservation AS (
			SELECT start_time, end_time
			FROM slurm_reservations
			WHERE tenant_uuid = @tenant_uuid AND name = @reservation_name
		), conflicting_reservations AS (
			SELECT DISTINCT r.name
			FROM slurm_nodes_reservations nr
			JOIN slurm_reservations r ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name
			CROSS JOIN target_reservation target
			WHERE nr.tenant_uuid = @tenant_uuid
			  AND nr.node_id = @node_id
			  AND nr.reservation_name != @reservation_name
			  AND r.end_time > now()
			  AND r.start_time < target.end_time
			  AND target.start_time < r.end_time
		)
		SELECT
			EXISTS(SELECT 1 FROM target_reservation),
			ARRAY(SELECT name FROM conflicting_reservations ORDER BY name)
	`, pgx.NamedArgs{
		"tenant_uuid":      tenantUUID,
		"node_id":          args.NodeID,
		"reservation_name": args.ReservationName,
	}).Scan(&targetExists, &reservations)
	if err != nil {
		return nil, fmt.Errorf("failed to query reservation conflicts: %w", err)
	}
	if !targetExists {
		return nil, fmt.Errorf("reservation %s not found", args.ReservationName)
	}

	return &getNodeReservationConflictsResult{Reservations: reservations}, nil
}

func (sa *slurmActivities) getActiveReservations(ctx context.Context, _ getActiveReservationsArgs) (*getActiveReservationsResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	rows, err := sa.pool.Query(ctx, `
		SELECT cluster_id, name, start_time, end_time, flags, updated_at
		FROM slurm_reservations 
		WHERE tenant_uuid = @tenant_uuid AND now() >= start_time AND now() < end_time
		ORDER BY name
	`, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to query reservations: %w", err)
	}
	defer rows.Close()

	reservations, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Reservation, error) {
		var r Reservation
		if scanErr := row.Scan(&r.ClusterID, &r.Name, &r.StartTime, &r.EndTime, &r.Flags, &r.UpdatedAt); scanErr != nil {
			return nil, scanErr
		}
		return &r, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to collect reservations: %w", err)
	}

	return &getActiveReservationsResult{Reservations: reservations}, nil
}

type (
	getLastUpdateTimeArgs   struct{}
	getLastUpdateTimeResult struct {
		LastUpdateTime time.Time
		// Now is the database time of the read, the clock syncs stamp their rows with.
		Now time.Time
	}
)

// minimumTime is the time a sync must have started reading Slurm after to end
// a wait that began with this result. A sync that read before the wait began
// can hold state from before the waiting script's own change. Results recorded
// before Now existed carry a zero Now and keep waiting for any later update.
func (r *getLastUpdateTimeResult) minimumTime() time.Time {
	if r.LastUpdateTime.After(r.Now) {
		return r.LastUpdateTime
	}
	return r.Now
}

func (sa *slurmActivities) getLastUpdateTime(ctx context.Context, args getLastUpdateTimeArgs) (*getLastUpdateTimeResult, error) {
	var result getLastUpdateTimeResult
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	err := sa.pool.QueryRow(ctx, `
		SELECT COALESCE(MAX(updated_at), '0001-01-01 00:00:00+00'::timestamptz), now()
		FROM slurm_nodes
		WHERE tenant_uuid = @tenant_uuid
	`, pgx.NamedArgs{"tenant_uuid": tenantUUID}).Scan(&result.LastUpdateTime, &result.Now)
	if err != nil {
		return nil, fmt.Errorf("failed to get last update time: %w", err)
	}

	return &result, nil
}

type (
	checkIfLastUpdateAfterArgs struct {
		MinimumTime time.Time
	}
	checkIfLastUpdateAfterResult struct{}
)

const (
	defaultSyncWaitPollingInterval = 5 * time.Second
	syncWaitPollingJitterRatio     = 0.2
	defaultSyncWaitFastPollWindow  = 10 * time.Minute
	slurmSyncPendingErrorType      = "SlurmSyncPending"
)

func (sa *slurmActivities) checkIfLastUpdateAfter(ctx context.Context, args checkIfLastUpdateAfterArgs) (*checkIfLastUpdateAfterResult, error) {
	result, err := sa.getLastUpdateTime(ctx, getLastUpdateTimeArgs{})
	if err != nil {
		return nil, fmt.Errorf("failed to get last update time: %w", err)
	}

	if !result.LastUpdateTime.After(args.MinimumTime) {
		return nil, sa.syncPendingError(result.LastUpdateTime, args.MinimumTime, result.Now)
	}

	return &checkIfLastUpdateAfterResult{}, nil
}

func (sa *slurmActivities) syncPendingError(lastUpdateTime, minimumTime, now time.Time) error {
	return temporal.NewApplicationErrorWithOptions(
		fmt.Sprintf("last update time %v is not after minimum time %v", lastUpdateTime, minimumTime),
		slurmSyncPendingErrorType,
		temporal.ApplicationErrorOptions{
			Category:       temporal.ApplicationErrorCategoryBenign,
			NextRetryDelay: sa.syncWaitNextRetryDelay(now.Sub(minimumTime)),
		},
	)
}

// syncWaitNextRetryDelay returns a jittered ~5s retry delay while waiting for
// a normal sync cycle to commit. Returning 0 defers to the activity retry
// policy when polling_interval_override is configured or after two missed sync
// cycles so prolonged outages back off instead of polling every 5s.
func (sa *slurmActivities) syncWaitNextRetryDelay(elapsed time.Duration) time.Duration {
	if sa.hasPollingIntervalOverride {
		return 0
	}
	fastPollWindow := defaultSyncWaitFastPollWindow
	if sa.syncInterval > 0 {
		fastPollWindow = 2 * sa.syncInterval
	}
	if elapsed > fastPollWindow {
		return 0
	}
	jitterUnit := rand.Float64()
	if sa.jitterFraction != nil {
		jitterUnit = sa.jitterFraction()
	}
	scale := 1 - syncWaitPollingJitterRatio + 2*syncWaitPollingJitterRatio*jitterUnit
	return time.Duration(float64(defaultSyncWaitPollingInterval) * scale)
}

// RackUnhealthyDistributionRow represents a row of rack unhealthy distribution data
type RackUnhealthyDistributionRow struct {
	UnhealthyCount int `json:"unhealthyCount"`
	RackCount      int `json:"rackCount"`
}

type (
	getRackUnhealthyDistributionArgs struct {
		// RackPattern is a PostgreSQL regex pattern to extract rack name from node_id
		RackPattern string
		// RackNameMatchGroup is the group index of the rack name in the regex pattern
		RackNameMatchGroup int
	}
	getRackUnhealthyDistributionResult struct {
		Distribution []RackUnhealthyDistributionRow
	}
)

// getRackUnhealthyDistribution aggregates rack unhealthy node counts directly in SQL.
// It uses a regex pattern to extract rack names from node IDs and counts unhealthy nodes per rack.
func (sa *slurmActivities) getRackUnhealthyDistribution(ctx context.Context, args getRackUnhealthyDistributionArgs) (*getRackUnhealthyDistributionResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Query explanation:
	// 1. rack_nodes CTE: Extract rack name from node_id using regex, mark each node as healthy/unhealthy
	// 2. rack_counts CTE: Group by rack and count unhealthy nodes per rack
	// 3. Final query: Group by unhealthy count to get distribution
	query := `
		WITH rack_nodes AS (
			SELECT
				n.cluster_id,
				(regexp_match(n.node_id, @rack_pattern))[@rack_name_match_group] as rack_name,
				CASE WHEN n.scontrol_state && ARRAY['DOWN', 'DRAIN', 'NOT_RESPONDING', 'FUTURE']::text[]
					THEN 1 ELSE 0 END as is_unhealthy
			FROM slurm_nodes n
			WHERE n.tenant_uuid = @tenant_uuid AND n.stale = false
		),
		rack_counts AS (
			SELECT 
				cluster_id,
				rack_name,
				SUM(is_unhealthy)::int as unhealthy_count
			FROM rack_nodes
			WHERE rack_name IS NOT NULL AND rack_name != ''
			GROUP BY cluster_id, rack_name
		)
		SELECT 
			unhealthy_count,
			COUNT(*)::int as rack_count
		FROM rack_counts
		GROUP BY unhealthy_count
		ORDER BY unhealthy_count
	`

	rows, err := sa.pool.Query(ctx, query, pgx.NamedArgs{
		"rack_pattern":          args.RackPattern,
		"rack_name_match_group": args.RackNameMatchGroup,
		"tenant_uuid":           tenantUUID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query rack unhealthy distribution: %w", err)
	}
	defer rows.Close()

	var distribution []RackUnhealthyDistributionRow
	for rows.Next() {
		var row RackUnhealthyDistributionRow
		if err := rows.Scan(&row.UnhealthyCount, &row.RackCount); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		distribution = append(distribution, row)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	return &getRackUnhealthyDistributionResult{Distribution: distribution}, nil
}

// ReservationDistributionRow represents a row of reservation distribution data
type ReservationDistributionRow struct {
	Reservation string `json:"reservation"`
	NodeCount   int    `json:"nodeCount"`
}

type (
	getReservationDistributionArgs   struct{}
	getReservationDistributionResult struct {
		Distribution []ReservationDistributionRow
	}
)

// getReservationDistribution aggregates node counts per reservation directly in SQL.
// Nodes without active reservations are counted under "No Reservation".
func (sa *slurmActivities) getReservationDistribution(ctx context.Context, args getReservationDistributionArgs) (*getReservationDistributionResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Query explanation:
	// 1. Left join nodes to reservations (only active ones based on time window)
	// 2. Group by reservation name, using 'No Reservation' for nulls
	// 3. Order by node count descending
	query := `
		WITH active_node_reservations AS (
			SELECT nr.tenant_uuid, nr.cluster_id, nr.node_id, nr.reservation_name
			FROM slurm_nodes_reservations nr
			JOIN slurm_reservations r
				ON nr.tenant_uuid = r.tenant_uuid AND nr.reservation_name = r.name AND nr.cluster_id = r.cluster_id
			WHERE nr.tenant_uuid = @tenant_uuid AND now() >= r.start_time AND now() < r.end_time
		)
		SELECT
			COALESCE(anr.reservation_name, 'No Reservation') as reservation,
			COUNT(DISTINCT (n.cluster_id, n.node_id))::int as node_count
		FROM slurm_nodes n
		LEFT JOIN active_node_reservations anr
			ON n.tenant_uuid = anr.tenant_uuid AND n.node_id = anr.node_id AND n.cluster_id = anr.cluster_id
		WHERE n.tenant_uuid = @tenant_uuid AND n.stale = false
		GROUP BY COALESCE(anr.reservation_name, 'No Reservation')
		ORDER BY node_count DESC
	`

	rows, err := sa.pool.Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to query reservation distribution: %w", err)
	}
	defer rows.Close()

	var distribution []ReservationDistributionRow
	for rows.Next() {
		var row ReservationDistributionRow
		if err := rows.Scan(&row.Reservation, &row.NodeCount); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		distribution = append(distribution, row)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	return &getReservationDistributionResult{Distribution: distribution}, nil
}

// NodeReservation pairs a node with the reservation name it recently entered.
type NodeReservation struct {
	Node            *Node
	ReservationName string
}

type (
	getReservedNodesArgs struct {
		PageSize int `json:",omitempty"`
		// Both fields advance together so pagination matches the query's
		// (node_id, reservation_name) ordering.
		AfterNodeID          string     `json:",omitempty"`
		AfterReservationName string     `json:",omitempty"`
		AsOf                 *time.Time `json:",omitempty"`
	}
	getReservedNodesResult struct {
		NodeReservations []*NodeReservation
	}
)

func (sa *slurmActivities) getReservedNodes(ctx context.Context, args getReservedNodesArgs) (*getReservedNodesResult, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Pick the page's (node, reservation) keys first, so node details and the reservation
	// and partition arrays are read only for the page's rows instead of the whole tenant.
	rows, err := sa.pool.Query(ctx, `
		WITH page AS (
			SELECT nr.tenant_uuid, nr.cluster_id, nr.node_id, nr.reservation_name
			FROM slurm_nodes_reservations nr
			WHERE nr.tenant_uuid = @tenant_uuid
			  AND (@after_node_id = '' OR (nr.node_id, nr.reservation_name) > (@after_node_id, @after_reservation_name))
			  AND (nr.cluster_id, nr.reservation_name) IN (
				SELECT r.cluster_id, r.name
				FROM slurm_reservations r
				WHERE r.tenant_uuid = @tenant_uuid
					AND COALESCE(@as_of::timestamptz, now()) >= r.start_time
					AND COALESCE(@as_of::timestamptz, now()) < r.end_time
			  )
			  AND NOT EXISTS (
				SELECT 1
				FROM slurm_nodes n
				WHERE n.tenant_uuid = nr.tenant_uuid
					AND n.cluster_id = nr.cluster_id
					AND n.node_id = nr.node_id
					AND n.stale
			  )
			ORDER BY nr.node_id, nr.reservation_name
			LIMIT NULLIF(@page_size, 0)
		)
		SELECT
			n.cluster_id,
			n.node_id,
			n.scontrol_state,
			n.reason,
			COALESCE(n.reason_set_by_user, '') as reason_set_by_user,
			n.reason_changed_at AT TIME ZONE 'UTC' as reason_changed_at,
			ARRAY(
				SELECT nr.reservation_name
				FROM slurm_nodes_reservations nr
				JOIN slurm_reservations r
					ON nr.tenant_uuid = r.tenant_uuid
					AND nr.reservation_name = r.name
					AND nr.cluster_id = r.cluster_id
				WHERE nr.tenant_uuid = n.tenant_uuid
					AND nr.cluster_id = n.cluster_id
					AND nr.node_id = n.node_id
					AND COALESCE(@as_of::timestamptz, now()) >= r.start_time
					AND COALESCE(@as_of::timestamptz, now()) < r.end_time
			) as active_reservations,
			ARRAY(
				SELECT nr.reservation_name
				FROM slurm_nodes_reservations nr
				JOIN slurm_reservations r
					ON nr.tenant_uuid = r.tenant_uuid
					AND nr.reservation_name = r.name
					AND nr.cluster_id = r.cluster_id
				WHERE nr.tenant_uuid = n.tenant_uuid
					AND nr.cluster_id = n.cluster_id
					AND nr.node_id = n.node_id
					AND NOT (
						COALESCE(@as_of::timestamptz, now()) >= r.start_time
						AND COALESCE(@as_of::timestamptz, now()) < r.end_time
					)
			) as inactive_reservations,
			ARRAY(
				SELECT np.partition_name
				FROM slurm_nodes_partitions np
				WHERE np.tenant_uuid = n.tenant_uuid
					AND np.cluster_id = n.cluster_id
					AND np.node_id = n.node_id
			) as partitions,
			n.stale,
			n.updated_at AT TIME ZONE 'UTC' as updated_at,
			n.last_busy_at AT TIME ZONE 'UTC' as last_busy_at,
			p.reservation_name
		FROM page p
		JOIN slurm_nodes n
			ON p.tenant_uuid = n.tenant_uuid
			AND p.cluster_id = n.cluster_id
			AND p.node_id = n.node_id
		ORDER BY p.node_id, p.reservation_name`, pgx.NamedArgs{
		"tenant_uuid":            tenantUUID,
		"after_node_id":          args.AfterNodeID,
		"after_reservation_name": args.AfterReservationName,
		"page_size":              args.PageSize,
		"as_of":                  args.AsOf,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query reserved nodes: %w", err)
	}
	defer rows.Close()

	nodeReservations, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*NodeReservation, error) {
		var node Node
		var reservationName string
		scanErr := row.Scan(
			&node.ClusterID,
			&node.NodeID,
			&node.ScontrolState,
			&node.Reason,
			&node.ReasonSetByUser,
			&node.ReasonChangedAt,
			&node.ActiveReservations,
			&node.InactiveReservations,
			&node.Partitions,
			&node.Stale,
			&node.UpdatedAt,
			&node.LastBusyAt,
			&reservationName,
		)
		return &NodeReservation{Node: &node, ReservationName: reservationName}, scanErr
	})
	if err != nil {
		return nil, fmt.Errorf("failed to collect reserved nodes: %w", err)
	}

	return &getReservedNodesResult{NodeReservations: nodeReservations}, nil
}

type (
	triggerOnReserveNodeCallbacksArgs struct {
		NodeReservation *NodeReservation
	}
	triggerOnReserveNodeCallbacksResult struct {
		Results []triggerCallbackResult `json:"results"`
	}
	triggerOnReserveNodeCallbackBatchArgs struct {
		NodeReservations []*NodeReservation
	}
)

func (sa *slurmActivities) triggerOnReserveNodeCallbackBatch(ctx context.Context, args triggerOnReserveNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
	logger := activity.GetLogger(ctx)
	// Every row gets the same callbacks, and each lookup loads every matching
	// script, so look them up once for the whole batch.
	onReserveNodeCallbacks, err := sa.store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnReserveNode)
	if err != nil {
		return nil, fmt.Errorf("failed to get on_reserve_node callbacks: %w", err)
	}
	return triggerCallbackBatch(
		ctx,
		args.NodeReservations,
		func(ctx context.Context, nodeReservation *NodeReservation) error {
			_, err := sa.triggerEachOnReserveNodeCallback(ctx, triggerOnReserveNodeCallbacksArgs{NodeReservation: nodeReservation}, onReserveNodeCallbacks)
			return err
		},
		func(nodeReservation *NodeReservation, err error) {
			logger.Error(
				"failed to trigger on_reserve_node callbacks in batch",
				"node_id", nodeReservation.Node.NodeID,
				"reservation_name", nodeReservation.ReservationName,
				"error", err,
			)
		},
	)
}

func (sa *slurmActivities) triggerOnReserveNodeCallbacks(ctx context.Context, args triggerOnReserveNodeCallbacksArgs) (*triggerOnReserveNodeCallbacksResult, error) {
	onReserveNodeCallbacks, err := sa.store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnReserveNode)
	if err != nil {
		return nil, fmt.Errorf("failed to get on_reserve_node callbacks: %w", err)
	}
	return sa.triggerEachOnReserveNodeCallback(ctx, args, onReserveNodeCallbacks)
}

func (sa *slurmActivities) triggerEachOnReserveNodeCallback(ctx context.Context, args triggerOnReserveNodeCallbacksArgs, onReserveNodeCallbacks []*scriptrt.Entrypoint) (*triggerOnReserveNodeCallbacksResult, error) {
	results := make([]triggerCallbackResult, 0, len(onReserveNodeCallbacks))
	var errs []error
	for _, callback := range onReserveNodeCallbacks {
		result, err := sa.triggerOnReserveNodeCallback(ctx, args, callback)
		if err != nil {
			errs = append(errs, fmt.Errorf("error in script %q and callback %q: %w", callback.ScriptName(), callback.Name(), err))
			continue
		}
		results = append(results, *result)
	}

	if len(errs) > 0 {
		msg := fmt.Sprintf("failed to trigger some on_reserve_node callbacks: %v", errs)
		if allRetryableWorkflowStartErrors(errs) {
			return nil, errors.New(msg)
		}
		return nil, temporal.NewNonRetryableApplicationError(
			msg,
			"FailedToTriggerSomeOnReserveNodeCallbacks",
			nil,
		)
	}

	return &triggerOnReserveNodeCallbacksResult{Results: results}, nil
}

func (sa *slurmActivities) triggerOnReserveNodeCallback(ctx context.Context, args triggerOnReserveNodeCallbacksArgs, callback *scriptrt.Entrypoint) (*triggerCallbackResult, error) {
	opts, err := scriptrt.GetEntrypointOpt[reserveNodeCallbackSpecOpts](callback, "opts")
	if err != nil {
		return nil, fmt.Errorf("couldn't get opts: %w", err)
	}

	matched, err := regexp.MatchString(opts.ReservationPattern, args.NodeReservation.ReservationName)
	if err != nil {
		return nil, fmt.Errorf("failed to match reservation pattern %q: %w", opts.ReservationPattern, err)
	}
	if !matched {
		reason := fmt.Sprintf("reservation %q did not match pattern %q", args.NodeReservation.ReservationName, opts.ReservationPattern)
		return &triggerCallbackResult{
			ScriptName:   callback.ScriptName(),
			CallbackName: callback.Name(),
			Status:       triggerCallbackStatusSkipped,
			Reason:       reason,
		}, nil
	}

	// Refetch the node to get the latest state, as it may have changed since the slurm-sync started.
	node, err := sa.getNodeByKey(ctx, getNodeByKeyArgs{ClusterID: args.NodeReservation.Node.ClusterID, NodeID: args.NodeReservation.Node.NodeID})
	if err != nil {
		return nil, fmt.Errorf("failed to get node by ID: %w", err)
	}

	if node.Node.Stale {
		return &triggerCallbackResult{
			ScriptName:   callback.ScriptName(),
			CallbackName: callback.Name(),
			Status:       triggerCallbackStatusSkipped,
			Reason:       "node is stale",
		}, nil
	}

	if opts.ExcludeNodeFn != nil {
		var handle *scriptrt.ExecuteHandle
		handle, err = sa.executeFn(ctx, opts.ExcludeNodeFn, map[string]any{"node": node.Node})
		if err != nil {
			return nil, fmt.Errorf("failed to execute check if node is excluded: %w", err)
		}
		if handle.Value() == true {
			return &triggerCallbackResult{
				ScriptName:   callback.ScriptName(),
				CallbackName: callback.Name(),
				Status:       triggerCallbackStatusSkipped,
				Reason:       "exclude_node_fn returned true",
			}, nil
		}
	}

	wfArgs := callback.Args()
	wfArgs["node"] = args.NodeReservation.Node
	wfArgs["reservation_name"] = args.NodeReservation.ReservationName

	prefix := fmt.Sprintf("%s_%s_%s", scriptrt.EntrypointTypeOnReserveNode, callback.ScriptName(), callback.Name())
	wfID := fmt.Sprintf("%s-%s-%s", prefix, args.NodeReservation.Node.ClusterID, args.NodeReservation.Node.NodeID)

	if opts.WorkflowIDFn != nil {
		var handle *scriptrt.ExecuteHandle
		handle, err = sa.executeFn(ctx, opts.WorkflowIDFn, map[string]any{
			"node":             args.NodeReservation.Node,
			"reservation_name": args.NodeReservation.ReservationName,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to execute workflow_id_fn: %w", err)
		}
		customID, ok := handle.Value().(string)
		if !ok {
			return nil, fmt.Errorf("workflow_id_fn must return a string")
		}
		wfID = customID
	}

	req := core.NewEntrypointWorkflowExecutionRequestFromActivity(
		ctx,
		activity.GetInfo(ctx).TaskQueue,
		&core.FilteredEntrypoint{
			Entrypoint: callback,
			WorkflowID: wfID,
			ClusterID:  args.NodeReservation.Node.ClusterID,
			Args:       wfArgs,
		},
		false,
	)
	req.Options = append(req.Options, core.WithWorkflowIDConflictPolicy(enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL))

	run, err := sa.executeWorkflow(ctx, req)
	if err != nil {
		if reason, ok := callbackWorkflowStartSkipReason(err); ok {
			return &triggerCallbackResult{
				ScriptName:   callback.ScriptName(),
				CallbackName: callback.Name(),
				Status:       triggerCallbackStatusSkipped,
				Reason:       reason,
				WorkflowID:   req.WorkflowID,
			}, nil
		}

		startErr := callbackWorkflowStartError(err)
		var retryableStartErr *retryableWorkflowStartError
		if errors.As(startErr, &retryableStartErr) {
			return nil, startErr
		}

		if opts.ErrorHandlerFn != nil {
			if _, handlerErr := sa.executeFn(ctx, opts.ErrorHandlerFn, map[string]any{"error": err.Error()}); handlerErr != nil {
				return nil, fmt.Errorf("failed to execute error_handler_fn: %w", handlerErr)
			}
			reason := fmt.Sprintf("error_handler_fn handled workflow start error: %s", err.Error())
			return &triggerCallbackResult{
				ScriptName:   callback.ScriptName(),
				CallbackName: callback.Name(),
				Status:       triggerCallbackStatusHandled,
				Reason:       reason,
				WorkflowID:   req.WorkflowID,
			}, nil
		}

		return nil, startErr
	}

	return &triggerCallbackResult{
		ScriptName:   callback.ScriptName(),
		CallbackName: callback.Name(),
		Status:       triggerCallbackStatusStarted,
		Reason:       "workflow started",
		WorkflowID:   run.GetID(),
		RunID:        run.GetRunID(),
	}, nil
}
