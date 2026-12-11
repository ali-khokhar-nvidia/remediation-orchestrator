// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"encoding/json"
	"errors"
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/tracker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

// childTenantIdentityFromContext returns the tenant identity (ID and UUID) to scope a
// child validation workflow ID with, or empty strings for a legacy run before the version
// gate. It resolves the canonical execution tenant, so a partially propagated identity (a
// tenant ID with no UUID) still scopes via tenant.ScopedID rather than silently
// reintroducing a cross-tenant collision. Version-gated by
// tenant_scope_screentest_child_workflow_id so in-flight phase runners keep producing the
// pre-change ID on replay. Split out so the version/identity decision is directly testable.
func childTenantIdentityFromContext(ctx workflow.Context) (tenantID, tenantUUID string) {
	if workflow.GetVersion(ctx, "tenant_scope_screentest_child_workflow_id", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return "", ""
	}
	id := tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx)
	return id.TenantID, id.TenantUUID
}

func PhaseRunnerWorkflow_v1(ctx workflow.Context, m *Module, input PhaseRunInput) (PhaseRunResult, error) {
	logger := workflow.GetLogger(ctx)
	results := make(map[string]GroupResults)
	dispatchPreflightFailed := false
	startedGroups := make(map[string]bool)
	nodeGroupRunIDs := map[string]int64{}
	nodeGroupScheduledRows := make(map[string]NodeGroupRunRow)

	info := workflow.GetInfo(ctx)
	insertFuture := m.insertPhaseTemporalRunFn(ctx, insertPhaseTemporalRunArgs{
		WorkflowID: info.WorkflowExecution.ID,
		RunID:      info.WorkflowExecution.RunID,
	})
	if _, err := insertFuture.Get(ctx); err != nil {
		workflow.GetLogger(ctx).Warn("Failed to insert phase temporal run", "error", err)
	}

	type groupFuture struct {
		grp     *tracker.NodeGroup
		childWf *core.ChildWorkflowResult
	}
	inFlight := make([]groupFuture, 0, DefaultMaxParallelTests)

	// Query handler: expose phase input, results, in-flight workflow IDs, and which groups have been started
	workflow.SetQueryHandler(ctx, "phase_result", func() (PhaseResultQuery, error) {
		runningWorkflows := make(map[string]WorkflowInfo)
		for _, gf := range inFlight {
			runningWorkflows[gf.grp.ID] = WorkflowInfo{
				WorkflowID: gf.childWf.WorkflowID,
				RunID:      gf.childWf.RunID,
			}
		}
		return PhaseResultQuery{
			Input:            input,
			Results:          results,
			RunningWorkflows: runningWorkflows,
			StartedGroups:    startedGroups,
		}, nil
	})

	// Record phase start event
	recordFuture := m.recordEventFn(ctx, history.RecordEventArgs{
		OrchestrationID: input.OrchestrationID,
		PhaseNumber:     &input.PhaseNum,
		PhaseName:       &input.PhaseName,
		TestKind:        input.Options.EntrypointName,
		EventType:       history.EventTypeRunning,
	})
	_, _ = recordFuture.Get(ctx)

	defer func() {
		phaseCanceled := false

		if ctx.Err() != nil {
			// if the workflow is canceled, we need to create a disconnected context
			// since the workflow is canceled at this point
			if errors.Is(ctx.Err(), workflow.ErrCanceled) {
				phaseCanceled = true
				ctx, _ = workflow.NewDisconnectedContext(ctx)
			}
		}

		// After phase completion, record phase result
		phaseFailed := dispatchPreflightFailed
		if !phaseCanceled {
			// Check if any groups failed
			for _, group := range input.Groups {
				if results[group.ID].Error != "" {
					phaseFailed = true
					break
				}
			}
		}

		var eventType history.EventType
		if phaseCanceled {
			eventType = history.EventTypeCanceled
		} else if phaseFailed {
			eventType = history.EventTypeFailed
		} else {
			eventType = history.EventTypePassed
		}

		recordFuture := m.recordEventFn(ctx, history.RecordEventArgs{
			OrchestrationID: input.OrchestrationID,
			PhaseNumber:     &input.PhaseNum,
			PhaseName:       &input.PhaseName,
			TestKind:        input.Options.EntrypointName,
			EventType:       eventType,
		})
		_, _ = recordFuture.Get(ctx)
	}()

	validationEntrypoint, err := m.getValidationEntrypoint(
		ctx,
		input.Options.EntrypointName,
		input.Options.ScriptName,
		input.Options.ScriptID,
	)
	if err != nil {
		return PhaseRunResult{}, fmt.Errorf("failed to get validation entrypoint: %w", err)
	}
	scriptID := validationEntrypoint.ScriptID()
	declaredContract, contractErr := scriptrt.GetOptionalEntrypointOpt[ValidatorContract](validationEntrypoint, ScreenTestContractOptionsKey)
	if contractErr != nil {
		return PhaseRunResult{}, fmt.Errorf("read validator contract: %w", contractErr)
	}
	var resultPublication *dispatchResultPublication
	if *declaredContract == ContractDispatch && sharedStoreExecutionEnabled(ctx) {
		resultPublication, err = m.prepareDispatchExecution(ctx, input)
		if err != nil {
			dispatchPreflightFailed = true
			return PhaseRunResult{}, newDispatchPreflightFailure(err)
		}
	}

	logger.Info("resolved validation entrypoint for phase",
		"entrypoint_name", validationEntrypoint.Name(),
		"script_name", validationEntrypoint.ScriptName(),
		"script_id", scriptID,
		"phase_num", input.PhaseNum)

	// Concurrency control based on module configuration
	maxParallel := input.Options.MaxParallelTests
	if maxParallel <= 0 {
		maxParallel = DefaultMaxParallelTests
	}

	// This is used to collect the error(s) if the child workflow fails.
	var childWorkflowErrs []error

	// cluster_id is sunset and no longer resolved: entrypoints that declare a
	// cluster_id arg receive input.ClusterID as-is (empty under v3
	// orchestration). Version 1 histories recorded a SideEffect that resolved
	// it via slurm; keep a SideEffect call in that branch so their replays
	// consume the recorded value. The fn body never runs during replay, so
	// returning "" is safe.
	entrypointClusterID := input.ClusterID
	if entrypointClusterID == "" &&
		workflow.GetVersion(ctx, "screentest_phase_resolve_empty_cluster_id", workflow.DefaultVersion, 2) == 1 {
		if e := workflow.SideEffect(ctx, func(ctx workflow.Context) any {
			return ""
		}).Get(&entrypointClusterID); e != nil {
			return PhaseRunResult{}, fmt.Errorf("failed to resolve cluster_id for entrypoint: %w", e)
		}
	}

	// Tenant-scope the child validation workflow IDs so two tenants running the same
	// script on the same node group concurrently can't collide on the Temporal ID
	// (the child mirror of the parent orchestration scoping).
	childTenantID, childTenantUUID := childTenantIdentityFromContext(ctx)

	startChild := func(group *tracker.NodeGroup) {
		workflowID := nodeGroupScheduledRows[group.ID].WorkflowID
		if workflowID == "" {
			workflowID = computePhaseWorkflowId(&input, group, childTenantID, childTenantUUID)
		}

		args := make(map[string]any)
		for _, argName := range workflow.DeterministicKeys(validationEntrypoint.ArgTypes().Args) {
			switch argName {
			case "node_group":
				args[argName] = NodeGroup{
					ID:    group.ID,
					Nodes: group.Nodes,
				}
			case "phase_name":
				args[argName] = input.PhaseName
			case "launch_args":
				args[argName] = input.Options.LaunchArgs
			case "cluster_id":
				args[argName] = entrypointClusterID
			default:
				logger.Warn("Unknown entrypoint argument", "arg_name", argName)
				continue
			}
		}

		logger.Info("starting script workflow",
			"group_id", group.ID,
			"nodes", group.Nodes,
			"workflow_id", workflowID,
			"script_id", scriptID)

		res, err := m.wfOps.ExecuteChildWorkflow(
			ctx,
			core.WorkflowExecutionRequest{
				ScriptName:   validationEntrypoint.ScriptName(),
				ScriptID:     &scriptID,
				WorkflowName: validationEntrypoint.WorkflowName(),
				WorkflowID:   workflowID,
				TaskQueue:    m.Worker.TaskQueue(),
				Args:         args,
			},
		)
		if err != nil {
			logger.Error("failed to start script workflow", "group_id", group.ID, "nodes", group.Nodes, "error", err)
			childWorkflowErrs = append(childWorkflowErrs, err)

			// If we couldn't even start the workflow, record the error immediately.
			results[group.ID] = GroupResults{
				Error:           fmt.Sprintf("failed to start child workflow: %s", unwrapChildWorkflowError(err)),
				GroupID:         group.ID,
				NodeResults:     nil,
				ValidatorResult: nil,
			}
			// Checkpoint: record node group as failed since the child workflow could not be started
			errMsg := results[group.ID].Error
			now := workflow.Now(ctx)
			if _, cpErr := m.checkpointNodeGroupRunUpdateFn(ctx, checkpointNodeGroupRunUpdateArgs{
				ID:          nodeGroupRunIDs[group.ID],
				Status:      ScreenTestRunStatusFailed,
				TestStatus:  HostStatusErrored,
				Error:       &errMsg,
				CompletedAt: &now,
			}).Get(ctx); cpErr != nil {
				workflow.GetLogger(ctx).Warn("failed to checkpoint node group run error", "group_id", group.ID, "error", cpErr)
			}
			return
		}
		startedGroups[group.ID] = true
		inFlight = append(inFlight, groupFuture{grp: group, childWf: res})

		// Record group start events
		if m.batchRecordEventFn != nil {
			var events []history.RecordEventArgs
			events = append(events, createInitialHistoryEventsForNodeGroup(&input, group)...)
			if len(events) > 0 {
				batchFuture := m.batchRecordEventForWorkflowFn(ctx, history.BatchRecordEventForWorkflowArgs{
					BatchRecordEventArgs: history.BatchRecordEventArgs{
						Events: events,
					},
					WorkflowID: res.WorkflowID,
					RunID:      res.RunID,
				})
				_, _ = batchFuture.Get(ctx)
			}
		}

		// Checkpoint: record run_id now that the child workflow has been successfully started
		now := workflow.Now(ctx)
		if _, cpErr := m.checkpointNodeGroupRunUpdateFn(ctx, checkpointNodeGroupRunUpdateArgs{
			ID:         nodeGroupRunIDs[group.ID],
			Status:     ScreenTestRunStatusRunning,
			TestStatus: HostStatusRunning,
			RunID:      &res.RunID,
			StartedAt:  &now,
		}).Get(ctx); cpErr != nil {
			workflow.GetLogger(ctx).Warn("failed to checkpoint node group run start", "group_id", group.ID, "error", cpErr)
		}
	}

	// Helper to wait for the first in-flight future to finish and record its result
	completeFirst := func() {
		gf := inFlight[0]
		defer func() { inFlight = inFlight[1:] }()

		gfWorkflowID := gf.childWf.WorkflowID
		gfRunID := gf.childWf.RunID

		// Record group completion events
		defer func() {
			if m.batchRecordEventFn != nil {
				groupID := gf.grp.ID
				res := results[gf.grp.ID]
				logger.Info("processing group result", "group_id", groupID, "result", res)

				events := createFinalHistoryEventsForNodeGroup(&input, gf.grp, res)

				if len(events) > 0 {
					ctx2 := ctx
					if errors.Is(ctx.Err(), workflow.ErrCanceled) {
						logger.Info("generating disconnected context due to request to cancel made on this workflow")
						ctx2, _ = workflow.NewDisconnectedContext(ctx)
					}
					batchFuture := m.batchRecordEventForWorkflowFn(ctx2, history.BatchRecordEventForWorkflowArgs{
						BatchRecordEventArgs: history.BatchRecordEventArgs{
							Events: events,
						},
						WorkflowID: gfWorkflowID,
						RunID:      gfRunID,
					})
					_, _ = batchFuture.Get(ctx2)
				}
			}
		}()

		defer func() {
			res := results[gf.grp.ID]
			now := workflow.Now(ctx)

			var wfStatus ScreenTestRunStatus
			var testStatus HostStatus
			if res.Canceled {
				wfStatus = ScreenTestRunStatusCanceled
				testStatus = HostStatusCancelled
			} else if res.ValidatorResult != nil {
				wfStatus = ScreenTestRunStatusCompleted
				if res.ValidatorResult.Result {
					testStatus = HostStatusPassed
				} else {
					testStatus = HostStatusFailed
				}
			} else {
				wfStatus = ScreenTestRunStatusFailed
				testStatus = HostStatusErrored
			}

			// File references are workflow handoff state, not part of the stored verdict.
			checkpointResult := res.ValidatorResult
			if checkpointResult != nil {
				resultCopy := *checkpointResult
				resultCopy.ResultRecord = nil
				checkpointResult = &resultCopy
			}

			// Checkpoint: persist final node group run status and validator result
			cpArgs := checkpointNodeGroupRunUpdateArgs{
				ID:              nodeGroupRunIDs[gf.grp.ID],
				Status:          wfStatus,
				TestStatus:      testStatus,
				CompletedAt:     &now,
				ValidatorResult: toJSONOrNil(ctx, "validator_result", checkpointResult),
			}
			if res.Error != "" {
				cpArgs.Error = &res.Error
			}
			ctx2 := ctx
			if errors.Is(ctx.Err(), workflow.ErrCanceled) {
				ctx2, _ = workflow.NewDisconnectedContext(ctx)
			}
			if _, cpErr := m.checkpointNodeGroupRunUpdateFn(ctx2, cpArgs).Get(ctx2); cpErr != nil {
				workflow.GetLogger(ctx2).Warn("failed to checkpoint node group run complete", "group_id", gf.grp.ID, "error", cpErr)
			}
		}()

		err := gf.childWf.Future.Get(ctx, nil)
		if err != nil {
			childWorkflowErrs = append(childWorkflowErrs, err)

			if errors.Is(ctx.Err(), workflow.ErrCanceled) {
				logger.Info("script workflow canceled", "group_id", gf.grp.ID, "nodes", gf.grp.Nodes)

				results[gf.grp.ID] = GroupResults{
					Canceled:   true,
					Error:      fmt.Sprintf("validation canceled: %s", unwrapChildWorkflowError(err)),
					GroupID:    gf.grp.ID,
					WorkflowID: gfWorkflowID,
					RunID:      gfRunID,
				}
			} else {
				logger.Error("script workflow failed", "group_id", gf.grp.ID, "nodes", gf.grp.Nodes, "error", err)

				results[gf.grp.ID] = GroupResults{
					Error:           fmt.Sprintf("validation failed: %s", unwrapChildWorkflowError(err)),
					GroupID:         gf.grp.ID,
					NodeResults:     nil,
					ValidatorResult: nil,
					WorkflowID:      gfWorkflowID,
					RunID:           gfRunID,
				}
			}
			return
		}

		queryResult, queryErr := m.wfOps.QueryWorkflowResult(ctx, gf.childWf.WorkflowID, gf.childWf.RunID, validationEntrypoint.WorkflowName(), scriptrt.WorkFlowQueryName, true)
		if queryErr != nil {
			logger.Error("failed to query script workflow result", "group_id", gf.grp.ID, "nodes", gf.grp.Nodes, "error", queryErr)
			childWorkflowErrs = append(childWorkflowErrs, queryErr)

			results[gf.grp.ID] = GroupResults{
				Error:           fmt.Sprintf("failed to query workflow result for group %s: %s", gf.grp.ID, queryErr.Error()),
				GroupID:         gf.grp.ID,
				NodeResults:     nil,
				ValidatorResult: nil,
				WorkflowID:      gfWorkflowID,
				RunID:           gfRunID,
			}
			return
		}

		// Convert the interface{} result to tracker.ValidatorResult
		var validatorResult ValidatorResult
		if queryResult != nil {
			// Marshal the interface{} back to JSON and then unmarshal into the concrete type
			jsonData, marshalErr := json.Marshal(queryResult)
			if marshalErr != nil {
				// this is not a critical error as user may have accidentally returned a non-json result.
				logger.Error("failed to marshal query script workflow result", "group_id", gf.grp.ID, "nodes", gf.grp.Nodes, "error", marshalErr)
				childWorkflowErrs = append(childWorkflowErrs, marshalErr)

				results[gf.grp.ID] = GroupResults{
					Error:           fmt.Sprintf("failed to marshal query result: %v", marshalErr),
					GroupID:         gf.grp.ID,
					NodeResults:     nil,
					ValidatorResult: nil,
					WorkflowID:      gfWorkflowID,
					RunID:           gfRunID,
				}
				return
			}

			if unmarshalErr := json.Unmarshal(jsonData, &validatorResult); unmarshalErr != nil {
				// this is not a critical error as user may have accidentally returned a result that doesn't conform to ValidatorResult type.
				logger.Error("failed to unmarshal script workflow json result", "group_id", gf.grp.ID, "nodes", gf.grp.Nodes, "error", unmarshalErr)
				childWorkflowErrs = append(childWorkflowErrs, unmarshalErr)

				results[gf.grp.ID] = GroupResults{
					Error:           fmt.Sprintf("failed to unmarshal query result: %v", unmarshalErr),
					GroupID:         gf.grp.ID,
					NodeResults:     nil,
					ValidatorResult: nil,
					WorkflowID:      gfWorkflowID,
					RunID:           gfRunID,
				}
				return
			}
		}

		// Mark all KnownBadNodes as permanently failed, so that the orchestrator can skip them in all future phases/groups.
		nodeResults := make(map[string]tracker.NodeResult)
		for node, reason := range wfutil.Iterate(validatorResult.KnownBadNodes) {
			nodeResults[node] = tracker.NodeResult{
				Passed:                 false,
				PermanentFailureReason: fmt.Sprintf("node identified as bad by validator: %s", reason),
				Error:                  reason,
				FailureCount:           0,
			}
		}

		for node, reason := range wfutil.Iterate(validatorResult.SkippedNodes) {
			if _, exists := nodeResults[node]; exists {
				// in case a node is present in both bad AND skipped list, treat it as bad.
				continue
			}
			nodeResults[node] = tracker.NodeResult{
				Passed:                 false,
				PermanentFailureReason: fmt.Sprintf("node identified as skipped by validator: %s", reason),
				Error:                  reason,
				FailureCount:           0,
			}
		}
		filterUnexpectedValidatorNodes(ctx, gf.grp, nodeResults, &validatorResult)

		// If the validator returned a failure, record the failure.
		if !validatorResult.Result {
			results[gf.grp.ID] = GroupResults{
				Error:           fmt.Sprintf("validator returned a failure: %s", validatorResult.FailureReason),
				GroupID:         gf.grp.ID,
				NodeResults:     nodeResults,
				ValidatorResult: &validatorResult,
				WorkflowID:      gfWorkflowID,
				RunID:           gfRunID,
			}
			return
		}

		// If the validator returned a success, store empty string for error.
		// IMPORTANT: Always include nodeResults (from known_bad_nodes) so they get applied to the tracker
		results[gf.grp.ID] = GroupResults{
			Error:           "",
			GroupID:         gf.grp.ID,
			NodeResults:     nodeResults,
			ValidatorResult: &validatorResult,
			WorkflowID:      gfWorkflowID,
			RunID:           gfRunID,
		}
	}

	// Pre-compute per-group schedule rows and batch-insert all node group runs before launching any children.
	rows := make([]NodeGroupRunRow, 0, len(input.Groups))
	for _, group := range input.Groups {
		if group == nil {
			continue
		}
		row := NodeGroupRunRow{
			WorkflowID:    computePhaseWorkflowId(&input, group, childTenantID, childTenantUUID),
			NodeHostnames: group.Nodes,
			GroupID:       group.ID,
			GroupType:     group.Type.String(),

			Status:     ScreenTestRunStatusNotStarted,
			TestStatus: HostStatusScheduled,
		}
		nodeGroupScheduledRows[group.ID] = row
		rows = append(rows, row)
	}
	// Checkpoint: insert all node group runs before launching any child workflows
	batchResult, cpErr := m.checkpointNodeGroupBatchInsertFn(ctx, checkpointNodeGroupBatchInsertArgs{
		PhaseRunID: workflow.GetInfo(ctx).WorkflowExecution.ID,
		Rows:       rows,
	}).Get(ctx)
	if cpErr != nil {
		return PhaseRunResult{}, fmt.Errorf("failed to batch checkpoint node group runs: %w", cpErr)
	}
	for _, groupID := range workflow.DeterministicKeys(batchResult.IDs) {
		nodeGroupRunIDs[groupID] = batchResult.IDs[groupID]
	}

	// Iterate over all groups, launching children up to maxParallel concurrently.
	for _, group := range input.Groups {
		if group == nil {
			continue
		}

		// Start child workflow for the group
		startChild(group)

		// If we've reached the concurrency limit, wait for the earliest one to finish.
		if len(inFlight) >= maxParallel {
			completeFirst()
		}
	}

	// Wait for any remaining futures.
	for len(inFlight) > 0 {
		completeFirst()
	}

	combinedChildWorkflowErr := errors.Join(childWorkflowErrs...)
	return PhaseRunResult{
		Results:             results,
		DispatchPublication: resultPublication,
	}, combinedChildWorkflowErr
}

// The tracker rejects a whole group if any reported node is outside it. Keep the
// validator's original report for diagnosis and filter only the tracker input.
func filterUnexpectedValidatorNodes(ctx workflow.Context, group *tracker.NodeGroup, nodeResults map[string]tracker.NodeResult, validator *ValidatorResult) {
	if len(nodeResults) == 0 {
		return
	}
	members := group.NodeSet()
	for node := range wfutil.DeterministicKeys(nodeResults) {
		if members.Contains(node) {
			continue
		}
		// Pre-marker histories returned every reported node to the parent.
		if workflow.GetVersion(ctx, "screentest_filter_unexpected_validator_nodes", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
			return
		}
		delete(nodeResults, node)
		validator.NonFatalErrors = append(validator.NonFatalErrors, fmt.Sprintf("validator reported unexpected hostname %q outside the tested group", node))
	}
}
