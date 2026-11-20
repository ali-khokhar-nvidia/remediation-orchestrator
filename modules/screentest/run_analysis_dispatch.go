// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// Page cap bounds the scan against a pathological summary count.
const (
	runAnalysisSummariesPerPage = 200
	runAnalysisSummariesMaxPage = 10000
)

type dispatchRunAnalysisArgs struct {
	OrchestrationWorkflowID string
}

type dispatchRunAnalysisResult struct {
	Dispatched     int
	AlreadyRunning int
	SkippedPassing int
}

// dispatchRunAnalysis starts one ScreenTestRunAnalysisWorkflow per non-passing
// summary. Passing summaries are skipped — there is nothing to classify. The
// workflow itself gates on failure_classification_enabled.
func (sta *screentestActivities) dispatchRunAnalysis(ctx context.Context, args dispatchRunAnalysisArgs) (*dispatchRunAnalysisResult, error) {
	if args.OrchestrationWorkflowID == "" {
		return nil, temporal.NewNonRetryableApplicationError("dispatchRunAnalysis: empty orchestration workflow id", "InvalidArgument", nil)
	}
	// Start on the activity's own queue: a tenant runtime builds the module
	// against a worker with no queue.
	result, err := dispatchRunAnalysisForNonPassingSummaries(ctx, activity.GetClient(ctx), sta.module.resultsStore, sta.module.metrics, activity.GetInfo(ctx).TaskQueue, args.OrchestrationWorkflowID, sta.module.tenantWorkflowExecutor)
	if err != nil {
		activity.GetLogger(ctx).Warn("screentest.dispatch_run_analysis failed",
			"orchestration_workflow_id", args.OrchestrationWorkflowID,
			"dispatched", result.Dispatched,
			"already_running", result.AlreadyRunning,
			"skipped_passing", result.SkippedPassing,
			"error", err)
		return result, err
	}
	activity.GetLogger(ctx).Info("screentest.dispatch_run_analysis",
		"orchestration_workflow_id", args.OrchestrationWorkflowID,
		"dispatched", result.Dispatched,
		"already_running", result.AlreadyRunning,
		"skipped_passing", result.SkippedPassing)
	return result, nil
}

// dispatchRunAnalysisForNonPassingSummaries starts one analysis workflow per non-passing summary of the run.
func dispatchRunAnalysisForNonPassingSummaries(ctx context.Context, tc client.Client, store ResultsStoreProvider, metrics *ScreenTestMetrics, taskQueue, orchestrationWorkflowID string, tenantWorkflowExecutor *workflowexec.TenantExecutor) (*dispatchRunAnalysisResult, error) {
	if tenantWorkflowExecutor == nil {
		return nil, fmt.Errorf("tenant workflow executor is required")
	}
	result := &dispatchRunAnalysisResult{}
	for page := 1; page <= runAnalysisSummariesMaxPage; page++ {
		summaries, _, err := store.GetSummariesForWorkflow(ctx, orchestrationWorkflowID, page, runAnalysisSummariesPerPage)
		if err != nil {
			return result, fmt.Errorf("dispatchRunAnalysis: list summaries for %q: %w", orchestrationWorkflowID, err)
		}
		if len(summaries) == 0 {
			return result, nil
		}
		for _, s := range summaries {
			// A passing run has no failures to classify. Analyzing it would
			// only produce a meaningless recommendation for a healthy node.
			if s.OverallPassed {
				result.SkippedPassing++
				metrics.recordRunAnalysisDispatch(runAnalysisDispatchSkippedPassing)
				continue
			}
			workflowID := fmt.Sprintf("prism-run-analysis-%d", s.ID)
			opts := client.StartWorkflowOptions{
				TaskQueue:             taskQueue,
				WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
			}
			if _, err := tenantWorkflowExecutor.Execute(ctx, tc, workflowexec.TenantStartRequest{
				ID:      workflowexec.LogicalID(workflowID),
				Options: opts,
			}, ScreenTestRunAnalysisWorkflowName, ScreenTestRunAnalysisArgs{SummaryID: s.ID}); err != nil {
				var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
				if errors.As(err, &alreadyStarted) {
					// Idempotent dispatch — not a failure.
					result.AlreadyRunning++
					metrics.recordRunAnalysisDispatch(runAnalysisDispatchAlreadyRunning)
					continue
				}
				metrics.recordRunAnalysisDispatch(runAnalysisDispatchFailed)
				return result, fmt.Errorf("dispatchRunAnalysis: start analysis for summary %d: %w", s.ID, err)
			}
			result.Dispatched++
			metrics.recordRunAnalysisDispatch(runAnalysisDispatchSucceeded)
		}
		if len(summaries) < runAnalysisSummariesPerPage {
			return result, nil
		}
	}
	return result, fmt.Errorf("dispatchRunAnalysis: summary enumeration for %q exceeded %d pages", orchestrationWorkflowID, runAnalysisSummariesMaxPage)
}
