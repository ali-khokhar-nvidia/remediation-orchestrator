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

const BulkTerminateWorkflowName = "bulk-terminate-workflow"

type BulkTerminateWorkflowArgs struct {
	PreflightErrors []WorkflowError      `json:"preflight_errors,omitempty"`
	Workflows       []WorkflowIdentifier `json:"workflows"`
	Reason          string               `json:"reason"`
	UserEmail       string               `json:"user_email"`
}

type BulkTerminateWorkflowResult struct {
	TotalCount   int             `json:"total_count"`
	SuccessCount int             `json:"success_count"`
	FailedCount  int             `json:"failed_count"`
	Errors       []WorkflowError `json:"errors,omitempty"`
	Completed    bool            `json:"completed"`
	InProgress   bool            `json:"in_progress"`
}

func BulkTerminateWorkflow(ctx workflow.Context, args BulkTerminateWorkflowArgs) (*BulkTerminateWorkflowResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting bulk terminate workflow", "workflow_count", len(args.Workflows), "reason", args.Reason, "user_email", args.UserEmail)

	result := &BulkTerminateWorkflowResult{
		TotalCount:  len(args.Workflows) + len(args.PreflightErrors),
		FailedCount: len(args.PreflightErrors),
		Errors:      args.PreflightErrors,
		InProgress:  true,
		Completed:   false,
	}

	// Register query handlers for progress tracking
	err := workflow.SetQueryHandler(ctx, "get_progress", func() (*BulkTerminateWorkflowResult, error) {
		return result, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to register query handler: %w", err)
	}

	// Execute the terminate activity for each workflow
	activityArgs := BulkTerminateActivityArgs{Workflows: args.Workflows, Reason: args.Reason, UserEmail: args.UserEmail}
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    10 * time.Minute, // Allow 10 minutes for bulk termination
		ScheduleToCloseTimeout: 15 * time.Minute, // Total timeout including scheduling
	})
	terminateActivityFn := workflow.ExecuteActivity(activityCtx, "scriptserver-bulk-terminate", activityArgs)

	var activityResult BulkTerminateActivityResult
	if err := terminateActivityFn.Get(ctx, &activityResult); err != nil {
		logger.Error("Failed to execute bulk terminate activity", "error", err)
		return nil, fmt.Errorf("failed to execute bulk terminate activity: %w", err)
	}

	result.SuccessCount = activityResult.SuccessCount
	result.FailedCount += activityResult.FailedCount
	result.Errors = append(result.Errors, activityResult.Errors...)
	result.InProgress = false
	result.Completed = true

	logger.Info("Bulk terminate workflow completed",
		"total", result.TotalCount,
		"success", result.SuccessCount,
		"failed", result.FailedCount)

	return result, nil
}

type BulkTerminateActivityArgs struct {
	Workflows []WorkflowIdentifier `json:"workflows"`
	Reason    string               `json:"reason"`
	UserEmail string               `json:"user_email"`
}

type BulkTerminateActivityResult struct {
	SuccessCount int             `json:"success_count"`
	FailedCount  int             `json:"failed_count"`
	Errors       []WorkflowError `json:"errors,omitempty"`
}

type BulkTerminateActivity struct{}

func NewBulkTerminateActivity() *BulkTerminateActivity {
	return &BulkTerminateActivity{}
}

func (a *BulkTerminateActivity) Execute(ctx context.Context, args BulkTerminateActivityArgs) (*BulkTerminateActivityResult, error) {
	result := &BulkTerminateActivityResult{}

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

		// Check workflow status before attempting to terminate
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
			errorMsg := fmt.Sprintf("workflow already %s - cannot terminate", strings.ToLower(status))
			result.Errors = append(result.Errors, WorkflowError{
				WorkflowID: wf.WorkflowID,
				RunID:      wf.RunID,
				Error:      errorMsg,
			})
			continue
		}

		err = activity.GetClient(ctx).TerminateWorkflow(ctx, wf.WorkflowID, wf.RunID, args.Reason)
		if err != nil {
			result.FailedCount++

			errorMsg := err.Error()
			if strings.Contains(errorMsg, "already completed") || strings.Contains(errorMsg, "already closed") {
				errorMsg = "workflow already finished - cannot terminate"
			} else if strings.Contains(errorMsg, "not found") {
				errorMsg = "workflow or run not found - may have already finished"
			} else if strings.Contains(errorMsg, "terminated") {
				errorMsg = "workflow already terminated"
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
