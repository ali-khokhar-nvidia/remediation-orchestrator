// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/tracker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// ScreenTestOrchestrationWorkflow_v3 uses no cluster_id: the activities it calls
// (topology, node locks) resolve the deployment cluster_id internally.
func ScreenTestOrchestrationWorkflow_v3(ctx workflow.Context, module *Module, options ScreenTestOptions) error {
	if err := validateDispatchSingleGroupOptions(options); err != nil {
		return err
	}

	// Track overall workflow start time for total duration metric
	workflowStartTime := workflow.Now(ctx)

	// Helper to record orchestration metrics with the same status as events
	recordOrchestrationMetrics := func(eventType history.EventType) {
		if module.metrics != nil && !workflow.IsReplaying(ctx) {
			totalDuration := workflow.Now(ctx).Sub(workflowStartTime)
			status := eventTypeToMetricStatus(eventType)
			module.metrics.recordTotalDuration(options.ScriptName, options.EntrypointName, totalDuration.Seconds(), status)
			module.metrics.recordOrchestrationCount(options.ScriptName, options.EntrypointName, status)
		}
	}

	// all workflows _must_ set this by default
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 15 * time.Second,
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	// NOTE(ian c, parth s): the tracker. module is a _best effort_, not a perfect algorithm for multi-rack
	// screen tests. It's not ideal, but aims to get the "best" results in a given timeframe. There are many
	// dragons within, we try to optimize using real world patterns and ideas from NVL72 bring up to optimize
	// our "good node" yield as a result.

	// Initialize defaults for sieve config
	minGroupSize := 1
	maxNodeAttempts := 5
	sieveEnabled := false // Default to disabled if no sieve config provided

	if options.SieveConfig != nil {
		sieveEnabled = options.SieveConfig.SieveEnabled
		if options.SieveConfig.MinimumGroupSize > 0 {
			minGroupSize = options.SieveConfig.MinimumGroupSize
		}
		if options.SieveConfig.MaxNodeAttempts > 0 {
			maxNodeAttempts = options.SieveConfig.MaxNodeAttempts
		}
	}

	// track whether we are awaiting node locks
	awaitingNodeLocks := false

	// immediately set query handler for initial state, so we can see the initial state
	workflow.SetQueryHandler(ctx, "tracker_state", func() (TrackerStateQuery, error) {
		return TrackerStateQuery{
			Phases:              make([]*tracker.Phase, 0),
			NodeResults:         make(map[string]tracker.NodeResult),
			Converged:           make([]*SimpleNodeGroup, 0),
			PhaseWorkflows:      make(map[string]string),
			PhaseWorkflowRunIDs: make(map[string]string),
			PhaseTiming:         make(map[string]*PhaseTimingInfo),
			AwaitingNodeLocks:   awaitingNodeLocks,
		}, nil
	})

	runID := workflow.GetInfo(ctx).WorkflowExecution.RunID
	workflowID := workflow.GetInfo(ctx).WorkflowExecution.ID

	if _, err := module.insertOrchestrationTemporalRunFn(ctx, insertOrchestrationTemporalRunArgs{
		WorkflowID: workflowID,
		RunID:      runID,
	}).Get(ctx); err != nil {
		workflow.GetLogger(ctx).Warn("Failed to insert orchestration temporal run", "error", err)
	}

	// Create the screentest_run record in the database
	createRunRecordFuture := module.createRunRecordFn(ctx, createRunRecordArgs{WorkflowID: workflowID, RunID: runID, Options: options})
	_, err := createRunRecordFuture.Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to create run record: %w", err)
	}

	logger := workflow.GetLogger(ctx)

	// Pin Remediation Orchestrator script workflow version for this orchestration run
	if options.ScriptID == nil {
		// Get the latest version of the script using the public method
		script, getScriptErr := module.wfOps.GetLatestScript(ctx, options.ScriptName)
		if getScriptErr != nil {
			return fmt.Errorf("failed to get latest version of script %s: %w", options.ScriptName, getScriptErr)
		}

		// Extract and pin the script ID
		scriptID := script.ID
		options.ScriptID = &scriptID

		logger.Info("pinned maestro script version for orchestration",
			"script_name", options.ScriptName,
			"script_id", options.ScriptID)
	}

	// Fetch candidate nodes
	nodeFuture := module.fetchCandidateNodesFn(ctx, fetchCandidateNodesArgs{Options: options})

	nodesResult, err := nodeFuture.Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch candidate nodes: %w", err)
	}

	candidateNodes := nodesResult.Nodes

	// Generate orchestration ID (using workflow start time as unique ID)
	orchestrationID := workflow.Now(ctx).UnixNano()

	recordOrchestrationStart := func() {
		_, _ = module.recordEventFn(ctx, history.RecordEventArgs{
			OrchestrationID: orchestrationID,
			TestKind:        options.EntrypointName,
			EventType:       history.EventTypeRunning,
			Tags: map[string]string{
				"script_name": options.ScriptName,
			},
		}).Get(ctx)
	}

	// trk is declared here so it is captured by the recordOrchestrationComplete closure below.
	// It is assigned after node candidate selection and tracker initialization.
	var trk *tracker.Tracker

	recordOrchestrationComplete := func(orchestrationFailed bool) {
		// TODO: when the versionSucceedOnZeroCandidates check is removed, this function can take orchestrationID in closure
		orchestrationCanceled := false
		if ctx.Err() != nil {
			// if the workflow is canceled, we need to create a disconnected context
			// since the workflow is canceled at this point
			if errors.Is(ctx.Err(), workflow.ErrCanceled) {
				orchestrationCanceled = true
				ctx, _ = workflow.NewDisconnectedContext(ctx)
			}
		}

		// Record orchestration completion
		var eventType history.EventType
		var status ScreenTestRunStatus
		if orchestrationCanceled {
			eventType = history.EventTypeCanceled
			status = ScreenTestRunStatusCanceled
		} else if orchestrationFailed {
			eventType = history.EventTypeFailed
			status = ScreenTestRunStatusFailed
		} else {
			eventType = history.EventTypePassed
			status = ScreenTestRunStatusCompleted
		}

		recordFuture := module.recordEventFn(ctx, history.RecordEventArgs{
			OrchestrationID: orchestrationID,
			TestKind:        options.EntrypointName,
			EventType:       eventType,
		})
		_, _ = recordFuture.Get(ctx)

		recordOrchestrationMetrics(eventType)

		// Compute shared tracker state for checkpoint.
		var resultGroups []*tracker.NodeGroup
		var failGroups []tracker.ReasonNodeGroup
		var totalNodes, passedCount, failedCount int
		if trk != nil {
			resultGroups = trk.GetResultGroups()
			failGroups = trk.GetFailureReasonGroups()
			totalNodes = trk.GetNodeCount()
			passedCount = trk.GetTotalYield()
			failedCount = failedNodeCount(failGroups)
		}

		// Checkpoint: persist final run state
		now := workflow.Now(ctx)
		args := checkpointScreentestRunArgs{
			RunID:       runID,
			Status:      &status,
			CompletedAt: &now,
		}
		if parent := workflow.GetInfo(ctx).ParentWorkflowExecution; parent != nil {
			args.ParentWorkflowID = parent.ID
		}
		if trk != nil {
			resultGroupsCount := len(resultGroups)
			finalPhaseCount := len(trk.GetPhases())
			args.PhaseCount = &finalPhaseCount
			args.NodeCount = &totalNodes
			args.ResultGroupsCount = &resultGroupsCount
			args.FailSummaries = toJSONOrNil(ctx, "fail_summaries", failGroups)
			args.ConvergedList = toJSONOrNil(ctx, "converged_list", convertNodeGroupsToSimple(resultGroups))
			args.PassedNodeCount = &passedCount
			args.FailedNodeCount = &failedCount
		}
		if _, checkpointErr := module.checkpointScreentestRunFn(ctx, args).Get(ctx); checkpointErr != nil {
			workflow.GetLogger(ctx).Warn("failed to persist run checkpoint", "run_id", runID, "status", status, "error", checkpointErr)
		}

		// Deployment config only affects activity internals, not the workflow command sequence.
		if _, notifyErr := module.sendCompletionNotificationV2Fn(ctx, args).Get(ctx); notifyErr != nil {
			workflow.GetLogger(ctx).Warn("failed to run screentest v2 completion notification activity", "run_id", runID, "error", notifyErr)
		}

		if workflow.GetVersion(ctx, screentest_dispatch_run_analysis_v3, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			if !orchestrationCanceled {
				module.dispatchRunAnalysisAndLog(ctx, workflowID, runID)
			}
		}
	}

	orchestrationFailed := false

	// acquire node locks and filter out any nodes that are already locked by other workflows
	mode := options.effectiveNodeLockMode()
	switch mode {
	case NodeLockNone:
		// lock-free: no acquire, no release; candidateNodes pass through unfiltered
	default:
		bestEffort := mode == NodeLockBestEffort
		acquireNodeLocksResultFuture := module.acquireNodeLocksFn(ctx, AcquireNodeLocksArgs{Nodes: candidateNodes, BestEffort: bestEffort, RunID: runID, WorkflowID: workflowID})
		awaitingNodeLocks = true
		var acquireNodeLocksResult *AcquireNodeLocksResult
		acquireNodeLocksResult, err = acquireNodeLocksResultFuture.Get(ctx)
		if err != nil {
			return fmt.Errorf("failed to acquire node locks: %w", err)
		}
		if len(acquireNodeLocksResult.LockedNodes) > 0 {
			defer func() {
				// release the node locks after the workflow completes
				// use a disconnected context so the cleanup continues even if the workflow was canceled
				cleanupCtx, _ := workflow.NewDisconnectedContext(ctx)
				_, releaseErr := module.releaseNodeLocksFn(cleanupCtx, ReleaseNodeLocksArgs{Nodes: acquireNodeLocksResult.LockedNodes, RunID: runID}).Get(cleanupCtx)
				if releaseErr != nil {
					logger.Error("failed to release node locks", "error", releaseErr)
				}
			}()
		}
		candidateNodes = acquireNodeLocksResult.LockedNodes
		awaitingNodeLocks = false
	}

	if len(candidateNodes) == 0 {
		logger.Info("no candidate nodes found")
		// Since this workflow is a no-op, record it as started, then immediately completed
		recordOrchestrationStart()
		recordOrchestrationComplete(false)
		return nil
	}

	defer func() { recordOrchestrationComplete(orchestrationFailed) }()

	// Update the database to associate the run with the candidate nodes
	_, err = module.updateRunNodesFn(ctx, updateRunNodesArgs{
		RunID:         runID,
		NodeHostnames: candidateNodes,
	}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to update run nodes: %w", err)
	}

	// Parse fixed phase configurations
	computedFixedPhases, err := module.computeGroupingStrategies(ctx, options.FixedPhaseConfigs, minGroupSize)
	if err != nil {
		return fmt.Errorf("failed to compute grouping strategies: %w", err)
	}

	phaseNames := make([]string, 0, len(options.FixedPhaseConfigs))
	phaseTypesByName := make(map[string]string) // Map phase name to phase type for metrics
	for _, fpc := range options.FixedPhaseConfigs {
		phaseNames = append(phaseNames, fpc.PhaseName)
		phaseTypesByName[fpc.PhaseName] = fpc.PhaseType
	}

	// Create tracker with parsed configuration
	trackerOpts := []tracker.TrackerOption{
		tracker.WithMaxNodeFailures(maxNodeAttempts),
		tracker.WithNow(func() time.Time { return workflow.Now(ctx) }),
		tracker.WithRNG(temporalutil.NewTemporalRandomNumberGenerator(ctx)),
		tracker.WithMinGroupSize(minGroupSize),
		tracker.WithFixedPhases(computedFixedPhases, phaseNames),
		tracker.WithSieveEnabled(sieveEnabled),
	}

	trk = tracker.NewTracker(candidateNodes, trackerOpts...)

	// Checkpoint: mark run as RUNNING. recordOrchestrationComplete defer must be registered before this fires so that
	// integration tests canceling upon observing Status==RUNNING are guaranteed the defer is in place.
	now := workflow.Now(ctx)
	running := ScreenTestRunStatusRunning
	if _, checkpointErr := module.checkpointScreentestRunFn(ctx, checkpointScreentestRunArgs{
		RunID:     runID,
		Status:    &running,
		StartedAt: &now,
		ScriptID:  options.ScriptID,
	}).Get(ctx); checkpointErr != nil {
		return fmt.Errorf("failed to persist run start: %w", checkpointErr)
	}

	// Map of phase number to phase child-workflow ID and run ID – populated as we launch phases
	phaseWFIDs := make(map[string]string)
	phaseWFRunIDs := make(map[string]string)
	phaseRunIDs := make(map[string]int64)
	phaseTiming := make(map[string]*PhaseTimingInfo)

	scriptID := options.ScriptID

	// Update the run record with the script ID
	// New workflows have version pinning, so we update the run record with the script ID
	if scriptID != nil {
		_, err = module.updateScreenTestRunScriptIDFn(ctx, UpdateScreenTestRunScriptIDArgs{RunID: runID, ScriptID: scriptID}).Get(ctx)
		if err != nil {
			logger.Warn("failed to update run record with script ID during orchestration start", "error", err)
		}
	}

	// Query handler: expose tracker state, node results, phase workflow IDs, and timing
	workflow.SetQueryHandler(ctx, "tracker_state", func() (TrackerStateQuery, error) {
		return TrackerStateQuery{
			Phases:              trk.GetPhases(),
			NodeResults:         trk.GetNodeResults(),
			Converged:           convertNodeGroupsToSimple(trk.GetResultGroups()),
			PhaseWorkflows:      phaseWFIDs,
			PhaseWorkflowRunIDs: phaseWFRunIDs,
			PhaseTiming:         phaseTiming,
			NodeCounts: func() NodeCounts {
				nc := NodeCounts{
					Total:  trk.GetNodeCount(),
					Failed: len(trk.GetPermanentFailures()),
				}
				if trk.IsInFinalPhase() {
					nc.Passed = trk.GetTotalYield()
				}
				nc.Processed = nc.Passed + nc.Failed
				nc.Unknown = max(0, nc.Total-nc.Passed-nc.Failed)
				return nc
			}(),
		}, nil
	})

	recordOrchestrationStart()

	phaseNum := 1

	for {
		phase, err := trk.NewPhase()
		if errors.Is(err, tracker.ErrConverged) || errors.Is(err, tracker.ErrNoProgress) || errors.Is(err, tracker.ErrDiverging) {
			break
		}
		if err != nil {
			orchestrationFailed = true
			break
		}

		phaseNumStr := fmt.Sprintf("%d", phaseNum)

		// Record phase start time
		phaseStartTime := workflow.Now(ctx)
		phaseTiming[phaseNumStr] = &PhaseTimingInfo{
			PhaseNumber: phaseNum,
			StartTime:   phaseStartTime,
			Status:      "running",
		}

		phaseInput := PhaseRunInput{
			ScreenTestRunID: runID,
			Tracker:         phase,
			Groups:          phase.Groups,
			Options:         options,
			Logger:          module.logger,
			OrchestrationID: orchestrationID,
			PhaseNum:        phaseNum,
			PhaseName:       phase.Name,
		}
		phaseWorkflowID := fmt.Sprintf("screen-test-phase-%d-%d", phaseNum, workflow.Now(ctx).UnixNano())
		if workflow.GetVersion(ctx, "tenant_scope_screentest_phase_workflow_id", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			// Derive the phase-runner child ID from the tenant-scoped orchestration
			// workflow ID plus the phase number so two tenants running the same
			// orchestration cannot collide; UnixNano is not a cross-tenant uniqueness
			// guarantee. Deterministic, and version-gated so in-flight orchestrations
			// keep producing the pre-change ID on replay.
			phaseWorkflowID = computePhaseRunnerWorkflowID(workflow.GetInfo(ctx).WorkflowExecution.ID, phaseNum, workflowIDLengthLimit(postgresWorkflowIDBoundInWorkflow(ctx)))
		}
		childOpts := workflow.ChildWorkflowOptions{
			TaskQueue: module.Worker.TaskQueue(),
		}
		// Dispatch by registered name (not a method reference) so the child
		// routes under the dynamic loader, where PhaseRunnerWorkflow is not
		// natively registered. The name equals the static-loader registration
		// alias, so this is replay-safe for in-flight executions.
		childFuture, childErr := module.tenantWorkflowExecutor.ExecuteChild(ctx, workflowexec.TenantChildRequest{
			ID:      workflowexec.LogicalID(phaseWorkflowID),
			Options: childOpts,
		}, ScreenTestPhaseWorkflowName, phaseInput)
		if childErr != nil {
			return fmt.Errorf("failed to prepare screen test phase %d: %w", phaseNum, childErr)
		}

		// Capture the child execution ID early for live phase tracking
		var childExec workflow.Execution
		if errExec := childFuture.GetChildWorkflowExecution().Get(ctx, &childExec); errExec == nil {
			phaseWFIDs[phaseNumStr] = childExec.ID
			phaseWFRunIDs[phaseNumStr] = childExec.RunID

			// Checkpoint: record phase start. Use a disconnected context so the insert
			// completes even if the workflow is canceled mid-flight — the cancel path
			// needs the phase run ID to write the CANCELED checkpoint.
			inputJSON := toJSONOrNil(ctx, "phase_input", convertNodeGroupsToSimple(phase.Groups))
			startedAt := workflow.Now(ctx)
			insertCtx, _ := workflow.NewDisconnectedContext(ctx)
			insertResult, cpErr := module.checkpointPhaseRunInsertFn(insertCtx, checkpointPhaseRunStartArgs{
				ScreenTestRunID: runID,
				WorkflowID:      childExec.ID,
				RunID:           childExec.RunID,
				PhaseNumber:     phaseNum,
				PhaseName:       phase.Name,
				StartedAt:       startedAt,
				Input:           inputJSON,
			}).Get(insertCtx)
			if cpErr != nil {
				workflow.GetLogger(ctx).Warn("failed to checkpoint phase run start", "phase", phaseNum, "error", cpErr)
			} else {
				phaseRunIDs[phaseNumStr] = insertResult.PhaseID
			}
		}

		var phaseResult PhaseRunResult
		err = childFuture.Get(ctx, &phaseResult)

		// Record phase end time and duration
		phaseEndTime := workflow.Now(ctx)
		duration := phaseEndTime.Sub(phaseStartTime)

		if err != nil {
			// Phase failed
			phaseTiming[phaseNumStr].EndTime = phaseEndTime
			phaseTiming[phaseNumStr].Duration = duration
			phaseTiming[phaseNumStr].Status = "failed"

			if module.metrics != nil && !workflow.IsReplaying(ctx) {
				phaseType := phaseTypesByName[phase.Name]
				normalizedPhaseName := normalizeScreenTestPhaseName(phaseType, phase.Name)
				module.metrics.recordPhaseDuration(normalizedPhaseName, options.ScriptName, options.EntrypointName, duration.Seconds(), metricStatusFailed)
			}

			// If the phase failed due to cancellation, checkpoint with CANCELED status then return.
			if errors.Is(ctx.Err(), workflow.ErrCanceled) {
				cancelCtx, _ := workflow.NewDisconnectedContext(ctx)
				module.checkpointPhaseRunEnd(cancelCtx, phaseRunIDs[phaseNumStr], phase, ScreenTestRunStatusCanceled)
				//
				// Same tracker inconsistency as the failure path: groups remain Pending
				// in tracker_state while the child workflow query shows them as canceled.
				cancelMsg := ctx.Err().Error()
				for _, group := range phase.Groups {
					if markErr := phase.FailGroup(group.ID, cancelMsg, nil); markErr != nil {
						workflow.GetLogger(ctx).Warn("could not mark group failed in tracker on cancellation",
							"group_id", group.ID, "phase", phaseNum, "error", markErr)
					}
				}
				return ctx.Err()
			}

			orchestrationFailed = true

			// Checkpoint: record phase failure
			module.checkpointPhaseRunEnd(ctx, phaseRunIDs[phaseNumStr], phase, ScreenTestRunStatusFailed)
			if isDispatchPreflightFailure(err) {
				return fmt.Errorf("phase %d failed before validation: %w", phaseNum, err)
			}

			// Without this, tracker_state returns groups as Pending while the phase detail
			// (which reads the child workflow's phase_result query) returns them as Failed —
			// the two status pages disagree whenever the phase fails before reaching the
			// success-path PassGroup/FailGroup loop.
			phaseErr := unwrapChildWorkflowError(err)
			for _, group := range phase.Groups {
				if markErr := phase.FailGroup(group.ID, phaseErr, nil); markErr != nil {
					workflow.GetLogger(ctx).Warn("could not mark group failed in tracker",
						"group_id", group.ID, "phase", phaseNum, "error", markErr)
				}
			}

			return fmt.Errorf("phase %d failed: %s", phaseNum, phaseErr)
		}

		// Phase completed successfully
		phaseTiming[phaseNumStr].EndTime = phaseEndTime
		phaseTiming[phaseNumStr].Duration = duration
		phaseTiming[phaseNumStr].Status = "completed"

		// Record phase duration metric for completed phase
		if module.metrics != nil && !workflow.IsReplaying(ctx) {
			phaseType := phaseTypesByName[phase.Name]
			normalizedPhaseName := normalizeScreenTestPhaseName(phaseType, phase.Name)
			module.metrics.recordPhaseDuration(normalizedPhaseName, options.ScriptName, options.EntrypointName, duration.Seconds(), metricStatusCompleted)
		}

		for _, group := range phase.Groups {
			if phaseResult.Results[group.ID].Error == "" {
				phase.PassGroup(group.ID, phaseResult.Results[group.ID].NodeResults)
			} else {
				phase.FailGroup(group.ID, phaseResult.Results[group.ID].Error, phaseResult.Results[group.ID].NodeResults)
			}
		}

		// Update failure counts for the completed phase to process known_bad_nodes
		// This must be done after the phase is completed and the results are recorded.
		trk.UpdateFailureCounts(phase)

		// Checkpoint: mark phase COMPLETED
		module.checkpointPhaseRunEnd(ctx, phaseRunIDs[phaseNumStr], phase, ScreenTestRunStatusCompleted)

		// Checkpoint: persist run state after each completed phase
		if _, err := module.checkpointScreentestRunFn(ctx, buildCheckpointScreentestRunArgs(ctx, runID, nil, trk)).Get(ctx); err != nil {
			workflow.GetLogger(ctx).Warn("failed to persist phase checkpoint", "run_id", runID, "phase", phaseNum, "error", err)
		}

		// Delivery follows test settlement so cancellation cannot turn a completed
		// validator result into a phase or group execution failure.
		if err := module.publishPhaseDispatchResults(ctx, phaseResult); err != nil {
			return err
		}

		phaseNum++
	}

	return nil
}
