// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"
)

const BulkCancelWorkflowName = "bulk-cancel-workflow"

type BulkCancelWorkflowArgs struct {
	PreflightErrors []WorkflowError      `json:"preflight_errors,omitempty"`
	Workflows       []WorkflowIdentifier `json:"workflows"`
	Reason          string               `json:"reason"`
	UserEmail       string               `json:"user_email"`
}

type BulkCancelWorkflowResult struct {
	TotalCount   int             `json:"total_count"`
	SuccessCount int             `json:"success_count"`
	FailedCount  int             `json:"failed_count"`
	Errors       []WorkflowError `json:"errors,omitempty"`
	Completed    bool            `json:"completed"`
	InProgress   bool            `json:"in_progress"`
}

func BulkCancelWorkflow(ctx workflow.Context, args BulkCancelWorkflowArgs) (*BulkCancelWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting bulk cancel workflow", "workflow_count", len(args.Workflows), "reason", args.Reason, "user_email", args.UserEmail)

	result := &BulkCancelWorkflowResult{
		TotalCount:  len(args.Workflows) + len(args.PreflightErrors),
		FailedCount: len(args.PreflightErrors),
		Errors:      args.PreflightErrors,
		InProgress:  true,
		Completed:   false,
	}

	// Register query handlers for progress tracking
	err := workflow.SetQueryHandler(ctx, "get_progress", func() (*BulkCancelWorkflowResult, error) {
		return result, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to register query handler: %w", err)
	}

	// Execute the cancel activity for each workflow
	activityArgs := BulkCancelActivityArgs{Workflows: args.Workflows, Reason: args.Reason, UserEmail: args.UserEmail}
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    10 * time.Minute, // Allow 10 minutes for bulk cancellation
		ScheduleToCloseTimeout: 15 * time.Minute, // Total timeout including scheduling
	})
	cancelActivityFn := workflow.ExecuteActivity(activityCtx, "scriptserver-bulk-cancel", activityArgs)

	var activityResult BulkCancelActivityResult
	if err := cancelActivityFn.Get(ctx, &activityResult); err != nil {
		logger.Error("Failed to execute bulk cancel activity", "error", err)
		return nil, fmt.Errorf("failed to execute bulk cancel activity: %w", err)
	}

	result.SuccessCount = activityResult.SuccessCount
	result.FailedCount += activityResult.FailedCount
	result.Errors = append(result.Errors, activityResult.Errors...)
	result.InProgress = false
	result.Completed = true

	logger.Info("Bulk cancel workflow completed",
		"total", result.TotalCount,
		"success", result.SuccessCount,
		"failed", result.FailedCount)

	return result, nil
}

type BulkCancelActivityArgs struct {
	Workflows []WorkflowIdentifier `json:"workflows"`
	Reason    string               `json:"reason"`
	UserEmail string               `json:"user_email"`
}

type BulkCancelActivityResult struct {
	SuccessCount int             `json:"success_count"`
	FailedCount  int             `json:"failed_count"`
	Errors       []WorkflowError `json:"errors,omitempty"`
}

type BulkCancelActivity struct{}

func NewBulkCancelActivity() *BulkCancelActivity {
	return &BulkCancelActivity{}
}

func (a *BulkCancelActivity) Execute(ctx context.Context, args BulkCancelActivityArgs) (*BulkCancelActivityResult, error) {
	result := &BulkCancelActivityResult{}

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

		// Check workflow status before attempting to cancel
		desc, err := activity.GetClient(ctx).DescribeWorkflowExecution(ctx, wf.WorkflowID, wf.RunID)
		if err != nil {
			result.FailedCount++
			errorMsg := "Failed to describe workflow"
			if strings.Contains(err.Error(), "not found") {
				errorMsg = "workflow or run not found"
			}
			result.Errors = append(result.Errors, WorkflowError{
				WorkflowID: wf.WorkflowID,
				RunID:      wf.RunID,
				Error:      errorMsg,
			})
			continue
		}

		// Check if workflow is already in a terminal state
		status := desc.WorkflowExecutionInfo.Status.String()
		if status != "Running" {
			result.FailedCount++
			errorMsg := fmt.Sprintf("workflow already %s - cannot cancel", strings.ToLower(status))
			result.Errors = append(result.Errors, WorkflowError{
				WorkflowID: wf.WorkflowID,
				RunID:      wf.RunID,
				Error:      errorMsg,
			})
			continue
		}

		err = activity.GetClient(ctx).CancelWorkflow(ctx, wf.WorkflowID, wf.RunID)
		if err != nil {
			result.FailedCount++

			errorMsg := err.Error()
			if strings.Contains(errorMsg, "already completed") || strings.Contains(errorMsg, "already closed") {
				errorMsg = "workflow already finished - cannot cancel"
			} else if strings.Contains(errorMsg, "not found") {
				errorMsg = "workflow or run not found - may have already finished"
			} else if strings.Contains(errorMsg, "cancelled") || strings.Contains(errorMsg, "canceled") {
				errorMsg = "workflow already cancelled"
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
