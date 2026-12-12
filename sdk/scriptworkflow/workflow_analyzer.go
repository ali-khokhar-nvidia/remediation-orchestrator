// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/log"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

// ErrWorkflowNotFound is returned by AnalyzeWorkflow when the workflow does not
// exist or belongs to another tenant.
var ErrWorkflowNotFound = errors.New("workflow not found")

// WorkflowAnalyzer replays script workflow runs into analysis logs.
type WorkflowAnalyzer struct {
	logger         *slog.Logger
	runtime        *scriptrt.Runtime
	runtimeBuilder RuntimeBuilder
}

// NewWorkflowAnalyzer returns a WorkflowAnalyzer. The runtime must be the
// runtime the worker runs default-tenant workflows with, and runtimeBuilder
// must build the runtime of other tenants from their recorded config.
func NewWorkflowAnalyzer(logger *slog.Logger, runtime *scriptrt.Runtime, runtimeBuilder RuntimeBuilder) *WorkflowAnalyzer {
	return &WorkflowAnalyzer{logger: logger, runtime: runtime, runtimeBuilder: runtimeBuilder}
}

// AnalyzeWorkflow replays one run of a workflow in the caller's tenant and
// returns its analysis log. An empty runID selects the latest run. The caller
// must Close the returned log.
func (a *WorkflowAnalyzer) AnalyzeWorkflow(ctx context.Context, workflowID, runID string) (*AnalysisLog, error) {
	temporalClient := temporalutil.ClientFromContext(ctx)
	info, err := core.DescribeWorkflowForTenant(ctx, temporalClient, workflowID, runID)
	var notFound *serviceerror.NotFound
	if errors.Is(err, core.ErrWorkflowNotInTenant) || errors.As(err, &notFound) {
		return nil, ErrWorkflowNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to describe workflow: %w", err)
	}
	// Resolve an omitted run ID once so replay and metadata describe the same
	// execution even if the workflow starts another run during the request.
	if execution := info.Execution; execution != nil {
		runID = execution.RunId
	}
	a.logger.Info("Starting workflow analysis replay", "workflowID", workflowID, "runID", runID)
	workflowStatus := enums.WorkflowExecutionStatus_name[int32(info.Status)]

	analysisLog, err := ReplayAndAnalyze(
		ctx,
		temporalClient,
		log.NewStructuredLogger(a.logger),
		a.runtime,
		workflowID,
		runID,
		WithReplayLogging(false),
		WithReplayRuntimeBuilder(a.runtimeBuilder),
	)
	if err != nil {
		if analysisLog != nil {
			if closeErr := analysisLog.Close(); closeErr != nil {
				a.logger.Error("Failed to remove workflow analysis spool", "error", closeErr)
			}
		}
		return nil, fmt.Errorf("failed to analyze workflow %s/%s: %w", workflowID, runID, err)
	}
	analysisLog.WorkflowExecutionInfo["workflow_id"] = workflowID
	analysisLog.WorkflowExecutionInfo["run_id"] = runID

	analysisLog.WorkflowStatus = workflowStatus
	if info.StartTime != nil {
		analysisLog.WorkflowStartTime = info.StartTime.AsTime()
	}
	if info.CloseTime != nil {
		analysisLog.WorkflowCloseTime = info.CloseTime.AsTime()
	}
	if workflowStatus == "RUNNING" {
		analysisLog.WorkflowExecutionInfo["is_running"] = true
		analysisLog.WorkflowExecutionInfo["message"] = "This workflow is currently running. Analysis data may be incomplete."
	}
	if info.Type != nil {
		analysisLog.WorkflowExecutionInfo["type"] = info.Type.Name
	}

	a.logger.Info("Workflow analysis replay completed",
		"workflowID", workflowID,
		"runID", runID,
		"eventCount", analysisLog.EventCount(),
		"status", workflowStatus)
	return analysisLog, nil
}
