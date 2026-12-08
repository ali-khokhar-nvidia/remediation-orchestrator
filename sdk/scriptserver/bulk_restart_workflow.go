// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
)

const BulkRestartWorkflowName = "bulk-restart-workflow"

type BulkRestartWorkflowArgs struct {
	PreflightErrors []WorkflowError      `json:"preflight_errors,omitempty"`
	Workflows       []WorkflowIdentifier `json:"workflows"`
	Reason          string               `json:"reason"`
	UserEmail       string               `json:"user_email"`
}

type WorkflowIdentifier = core.WorkflowIdentifier

type BulkRestartWorkflowResult struct {
	TotalCount   int             `json:"total_count"`
	SuccessCount int             `json:"success_count"`
	FailedCount  int             `json:"failed_count"`
	Errors       []WorkflowError `json:"errors,omitempty"`
	Completed    bool            `json:"completed"`
	InProgress   bool            `json:"in_progress"`
}

type WorkflowError = core.WorkflowError

// BulkRestartWorkflow is a Temporal workflow that signals multiple workflows to restart
func BulkRestartWorkflow(ctx workflow.Context, args BulkRestartWorkflowArgs) (*BulkRestartWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting bulk restart workflow", "workflow_count", len(args.Workflows), "reason", args.Reason, "user_email", args.UserEmail)

	result := &BulkRestartWorkflowResult{
		TotalCount:  len(args.Workflows) + len(args.PreflightErrors),
		FailedCount: len(args.PreflightErrors),
		Errors:      args.PreflightErrors,
		InProgress:  true,
		Completed:   false,
	}

	// Register query handlers for progress tracking
	err := workflow.SetQueryHandler(ctx, "get_progress", func() (*BulkRestartWorkflowResult, error) {
		return result, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to register query handler: %w", err)
	}

	// Execute the signal activity for each workflow
	activityArgs := BulkRestartActivityArgs{Workflows: args.Workflows, Reason: args.Reason, UserEmail: args.UserEmail}
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    10 * time.Minute, // Allow 10 minutes for bulk signaling
		ScheduleToCloseTimeout: 15 * time.Minute, // Total timeout including scheduling
	})
	signalActivityFn := workflow.ExecuteActivity(activityCtx, "scriptserver-bulk-restart-signal", activityArgs)

	var activityResult BulkRestartActivityResult
	if err := signalActivityFn.Get(ctx, &activityResult); err != nil {
		logger.Error("Failed to execute bulk restart activity", "error", err)
		return nil, fmt.Errorf("failed to execute bulk restart activity: %w", err)
	}

	result.SuccessCount = activityResult.SuccessCount
	result.FailedCount += activityResult.FailedCount
	result.Errors = append(result.Errors, activityResult.Errors...)
	result.InProgress = false
	result.Completed = true

	logger.Info("Bulk restart workflow completed",
		"total", result.TotalCount,
		"success", result.SuccessCount,
		"failed", result.FailedCount)

	return result, nil
}

type BulkRestartActivityArgs struct {
	Workflows []WorkflowIdentifier `json:"workflows"`
	Reason    string               `json:"reason"`
	UserEmail string               `json:"user_email"`
}

type BulkRestartActivityResult struct {
	SuccessCount int             `json:"success_count"`
	FailedCount  int             `json:"failed_count"`
	Errors       []WorkflowError `json:"errors,omitempty"`
}

type BulkRestartSignalActivity struct{}

func NewBulkRestartSignalActivity() *BulkRestartSignalActivity {
	return &BulkRestartSignalActivity{}
}

func (a *BulkRestartSignalActivity) Execute(ctx context.Context, args BulkRestartActivityArgs) (*BulkRestartActivityResult, error) {
	result := &BulkRestartActivityResult{}

	for _, wf := range args.Workflows {
		if wf.WorkflowID == "" {
			result.FailedCount++
			result.Errors = append(result.Errors, WorkflowError{
				WorkflowID: wf.WorkflowID,
				RunID:      wf.RunID,
				Error:      "Empty workflow ID",
			})
			continue
		}

		commandArgs := make(url.Values)
		commandArgs.Set("reason", args.Reason)
		commandWithReason := scriptworkflow.MakeScriptWorkflowControlCommand(
			scriptworkflow.ScriptWorkflowControlCommandRestartWithLatest,
			commandArgs,
		)

		err := activity.GetClient(ctx).SignalWorkflow(ctx, wf.WorkflowID, wf.RunID, scriptworkflow.ScriptWorkflowControlSignalName, commandWithReason)
		if err != nil {
			result.FailedCount++

			errorMsg := err.Error()
			if strings.Contains(errorMsg, "already completed") {
				errorMsg = fmt.Sprintf("run %s already completed", wf.RunID[:8])
			} else if strings.Contains(errorMsg, "not found") {
				errorMsg = fmt.Sprintf("run %s not found - may be superseded by newer run", wf.RunID[:8])
			} else if strings.Contains(errorMsg, "not current") || strings.Contains(errorMsg, "superseded") {
				errorMsg = fmt.Sprintf("run %s superseded by newer execution", wf.RunID[:8])
			}

			result.Errors = append(result.Errors, WorkflowError{
				WorkflowID: wf.WorkflowID,
				RunID:      wf.RunID,
				Error:      errorMsg,
			})
		} else {
			result.SuccessCount++
		}
	}

	return result, nil
}
