// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalstorage"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflownames"
)

// isMetricsActivity returns true if the activity is a metrics activity.
func isMetricsActivity(activityType string) bool {
	return strings.HasPrefix(activityType, "metrics/")
}

func isAgentInternalActivity(activityType string) bool {
	switch activityType {
	case "agent/generate_code",
		"agent/get_all_feature_flags",
		"agent/index_run",
		"agent/index_message",
		"agent/index_tool_call",
		"agent/index_state_update",
		"agent/index_complete",
		"agent/summarize_messages":
		return true
	default:
		return false
	}
}

// HydrateAgentsWorkflowName is the Temporal workflow name for hydrating agent data.
var HydrateAgentsWorkflowName = "hydrate-agents"

type HydrateAgentsArgs struct{}

type HydrateAgentsResult struct {
	ProcessedCount int `json:"processed_count"`
	SkippedCount   int `json:"skipped_count"`
	ErrorCount     int `json:"error_count"`
}

type hydratePageArgs struct {
	PageToken []byte `json:"page_token,omitempty"`
}

type hydratePageResult struct {
	ProcessedCount int    `json:"processed_count"`
	SkippedCount   int    `json:"skipped_count"`
	ErrorCount     int    `json:"error_count"`
	NextPageToken  []byte `json:"next_page_token,omitempty"`
	HasMore        bool   `json:"has_more"`
}

func agentHydrationVisibilityQuery(tenantUUID uuid.UUID) string {
	query := fmt.Sprintf(
		"(WorkflowType = '%s' OR WorkflowType = '%s')",
		workflownames.AgentWorkflow,
		workflownames.DynamicAgentWorkflow,
	)
	if tenantClause := core.WorkflowTenantVisibilityQueryClause(tenantUUID); tenantClause != "" {
		query += " AND " + tenantClause
	}
	return query
}

// HydrateAgentsWorkflow discovers and indexes historical agent workflows from Temporal.
func (mod *Module) HydrateAgentsWorkflow(ctx workflow.Context, args HydrateAgentsArgs) (*HydrateAgentsResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting agent hydration workflow")

	result := &HydrateAgentsResult{}
	var pageToken []byte

	for {
		pageResult, err := mod.hydratePage(ctx, hydratePageArgs{PageToken: pageToken}).Get(ctx)
		if err != nil {
			logger.Error("Failed to hydrate page", "error", err)
			return result, err
		}

		result.ProcessedCount += pageResult.ProcessedCount
		result.SkippedCount += pageResult.SkippedCount
		result.ErrorCount += pageResult.ErrorCount

		logger.Info("Hydrated page",
			"processed", pageResult.ProcessedCount,
			"skipped", pageResult.SkippedCount,
			"errors", pageResult.ErrorCount,
			"has_more", pageResult.HasMore,
		)

		if !pageResult.HasMore {
			break
		}
		pageToken = pageResult.NextPageToken
	}

	logger.Info("Agent hydration complete",
		"total_processed", result.ProcessedCount,
		"total_skipped", result.SkippedCount,
		"total_errors", result.ErrorCount,
	)

	return result, nil
}

// hydratePageActivity processes a page of agent workflows from Temporal.
func (mod *Module) hydratePageActivity(ctx context.Context, args hydratePageArgs) (*hydratePageResult, error) {
	if mod.indexStore == nil {
		return nil, fmt.Errorf("index store not configured")
	}

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	req := &workflowservice.ListWorkflowExecutionsRequest{
		Query:         agentHydrationVisibilityQuery(tenantUUID),
		PageSize:      50,
		NextPageToken: args.PageToken,
	}

	resp, err := activity.GetClient(ctx).ListWorkflow(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to list workflows: %w", err)
	}

	result := &hydratePageResult{
		NextPageToken: resp.NextPageToken,
		HasMore:       len(resp.NextPageToken) > 0,
	}

	for _, exec := range resp.Executions {
		if !core.WorkflowExecutionMatchesTenant(exec, tenantUUID) {
			result.SkippedCount++
			continue
		}
		workflowID := exec.Execution.WorkflowId
		runID := exec.Execution.RunId

		err := mod.hydrateOneWorkflow(ctx, workflowID, runID, exec)
		if err != nil {
			mod.logger.Warn("Failed to hydrate workflow", "workflow_id", workflowID, "error", err)
			result.ErrorCount++
			continue
		}
		result.ProcessedCount++
	}

	return result, nil
}

// hydrateOneWorkflow processes a single workflow execution.
func (mod *Module) hydrateOneWorkflow(ctx context.Context, workflowID, runID string, exec *workflowpb.WorkflowExecutionInfo) error {
	// Get workflow input args from history
	var wfArgs AgentWorkflowArgs
	historyIter := temporalstorage.GetWorkflowHistory(ctx, activity.GetClient(ctx), workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)

	var startTime time.Time
	var completedAt *time.Time
	var wfResult *AgentWorkflowResults
	var usage AgentRunUsage
	var completionUsage AgentRunUsage
	var parentWorkflowID, parentRunID *string

	// Collect messages and tool calls from activity events
	var messages []indexMessageArgs
	var indexedToolCalls []indexToolCallArgs
	var legacyToolCalls []indexToolCallArgs
	var allLLMMessages []llm.Message // For older workflows without index_* activities

	// Track activity scheduled events to correlate with completed events
	scheduledActivities := make(map[int64]string) // eventID -> activityType
	toolCallSeq := 0

	for historyIter.HasNext() {
		event, historyErr := historyIter.Next()
		if historyErr != nil {
			return fmt.Errorf("failed to read history: %w", historyErr)
		}

		switch event.EventType {
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
			attrs := event.GetWorkflowExecutionStartedEventAttributes()
			if attrs != nil && attrs.Input != nil && len(attrs.Input.Payloads) > 0 {
				if err := temporalcodec.FromPayload(attrs.Input.Payloads[0], &wfArgs); err != nil {
					return fmt.Errorf("failed to unmarshal workflow args: %w", err)
				}
			}
			if event.EventTime != nil {
				startTime = event.EventTime.AsTime()
			}
			if attrs.ParentWorkflowExecution != nil {
				parentWorkflowID = &attrs.ParentWorkflowExecution.WorkflowId
				parentRunID = &attrs.ParentWorkflowExecution.RunId
			}

		case enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			attrs := event.GetActivityTaskScheduledEventAttributes()
			if attrs == nil {
				continue
			}

			activityType := attrs.ActivityType.GetName()
			scheduledActivities[event.EventId] = activityType

			if attrs.Input == nil || len(attrs.Input.Payloads) == 0 {
				continue
			}

			if activityType == "agent/index_complete" {
				var args indexCompleteArgs
				if err := temporalcodec.FromPayload(attrs.Input.Payloads[0], &args); err != nil {
					return fmt.Errorf("decode indexed completion: %w", err)
				}
				if args.WorkflowID == workflowID && args.RunID == runID {
					completionUsage = args.AgentRunUsage
				}
			}

			// Extract messages from index_message activities (new workflows)
			if activityType == "agent/index_message" {
				var msgArgs indexMessageArgs
				if err := temporalcodec.FromPayload(attrs.Input.Payloads[0], &msgArgs); err != nil {
					return fmt.Errorf("decode indexed message: %w", err)
				}
				messages = append(messages, msgArgs)
			}

			// Extract tool calls from index_tool_call activities (new workflows)
			if activityType == "agent/index_tool_call" {
				var toolArgs indexToolCallArgs
				if err := temporalcodec.FromPayload(attrs.Input.Payloads[0], &toolArgs); err != nil {
					return fmt.Errorf("decode indexed tool call: %w", err)
				}
				indexedToolCalls = append(indexedToolCalls, toolArgs)
			}

			// For older workflows without index_* activities, extract from generate_code
			if activityType == "agent/generate_code" {
				var genArgs generateCodeArgs
				if err := temporalcodec.FromPayload(attrs.Input.Payloads[0], &genArgs); err != nil {
					return fmt.Errorf("decode generated messages: %w", err)
				}
				// Each call contains the full message history; use the last one.
				allLLMMessages = genArgs.Messages
			}

		case enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
			attrs := event.GetActivityTaskCompletedEventAttributes()
			if attrs == nil {
				continue
			}

			// Find the activity type from the scheduled event
			activityType := scheduledActivities[attrs.ScheduledEventId]

			// Extract tool calls from actual tool activities (not agent internal)
			if activityType != "" &&
				!isAgentInternalActivity(activityType) &&
				!isMetricsActivity(activityType) {

				toolCallSeq++
				var toolOutput *string
				if attrs.Result != nil && len(attrs.Result.Payloads) > 0 {
					decoded, err := temporalcodec.DecodePayload(attrs.Result.Payloads[0])
					if err != nil {
						return fmt.Errorf("decode tool result for event %d: %w", event.EventId, err)
					}
					output := string(decoded.Data)
					toolOutput = &output
				}

				legacyToolCalls = append(legacyToolCalls, indexToolCallArgs{
					WorkflowID: workflowID,
					RunID:      runID,
					SequenceID: toolCallSeq,
					Iteration:  0,
					ToolName:   activityType,
					ToolOutput: toolOutput,
				})
			}

		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
			attrs := event.GetWorkflowExecutionCompletedEventAttributes()
			if attrs != nil && attrs.Result != nil && len(attrs.Result.Payloads) > 0 {
				var err error
				wfResult, usage, err = decodeAgentWorkflowResult(attrs.Result.Payloads[0])
				if err != nil {
					return fmt.Errorf("decode workflow result: %w", err)
				}
				// Early completion can precede index_run. Its activity payload retains
				// known zeros that the result omits. Results remain authoritative;
				// synthetic failures and timeouts must not infer usage from this payload.
				if usage.Model == nil {
					usage.Model = completionUsage.Model
				}
				if usage.TokensInput == nil {
					usage.TokensInput = completionUsage.TokensInput
				}
				if usage.TokensOutput == nil {
					usage.TokensOutput = completionUsage.TokensOutput
				}
			}
			if event.EventTime != nil {
				t := event.EventTime.AsTime()
				completedAt = &t
			}

		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT:
			if event.EventTime != nil {
				t := event.EventTime.AsTime()
				completedAt = &t
			}
			wfResult = &AgentWorkflowResults{Choice: "TIMEOUT", Description: "Workflow timed out"}

		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
			if event.EventTime != nil {
				t := event.EventTime.AsTime()
				completedAt = &t
			}
			attrs := event.GetWorkflowExecutionFailedEventAttributes()
			errMsg := "Workflow failed"
			if attrs != nil && attrs.Failure != nil {
				errMsg = attrs.Failure.Message
			}
			wfResult = &AgentWorkflowResults{Choice: "ERROR", Description: errMsg}
		}
	}

	toolCalls := indexedToolCalls
	if len(toolCalls) == 0 {
		toolCalls = legacyToolCalls
	}

	// Build tools info
	toolsInfo := make([]ToolInfo, 0, len(wfArgs.Tools))
	for _, t := range wfArgs.Tools {
		toolsInfo = append(toolsInfo, ToolInfo{Name: t.Name, Description: t.Docstring})
	}
	toolsJSON, _ := json.Marshal(toolsInfo)
	choicesJSON, _ := json.Marshal(wfArgs.Choices)

	agentLabel := wfArgs.Label
	if agentLabel == "" {
		agentLabel = "failure_handler"
	}

	// Determine status from Temporal execution info
	status := "RUNNING"
	switch exec.Status {
	case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		status = "COMPLETED"
	case enums.WORKFLOW_EXECUTION_STATUS_FAILED:
		status = "FAILED"
	case enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		status = "TIMED_OUT"
	case enums.WORKFLOW_EXECUTION_STATUS_CANCELED:
		status = "CANCELLED"
	case enums.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		status = "TERMINATED"
	}

	// Get iteration count and errors from result if available
	var currentIteration int
	var totalErrors *int
	if wfResult != nil {
		currentIteration = wfResult.IterationsToChoice
		if wfResult.TotalErrors > 0 {
			totalErrors = &wfResult.TotalErrors
		}
	}

	var debugMetaJSON json.RawMessage
	if len(wfArgs.DebugMetadata) > 0 {
		if b, err := json.Marshal(wfArgs.DebugMetadata); err == nil {
			debugMetaJSON = b
		}
	}

	// Insert the run record
	rec := AgentRunRow{
		WorkflowID:       workflowID,
		RunID:            runID,
		ParentWorkflowID: parentWorkflowID,
		ParentRunID:      parentRunID,
		ParentHost:       hostnameFromParentSearchAttribute(ctx, activity.GetClient(ctx), mod.logger, parentWorkflowID, parentRunID),
		AgentLabel:       agentLabel,
		InitialPrompt:    wfArgs.InitialPrompt,
		Choices:          choicesJSON,
		Tools:            toolsJSON,
		DebugMetadata:    debugMetaJSON,
		Status:           status,
		CurrentIteration: currentIteration,
		TotalErrors:      totalErrors,
		StartedAt:        startTime,
		IndexedByVersion: 1,
	}

	if err := mod.indexStore.InsertRun(ctx, rec); err != nil {
		return fmt.Errorf("failed to insert run: %w", err)
	}

	// If no index_message activities found, use messages from generate_code activity
	if len(messages) == 0 && len(allLLMMessages) > 0 {
		for i, msg := range allLLMMessages {
			messages = append(messages, indexMessageArgs{
				WorkflowID: workflowID,
				RunID:      runID,
				SequenceID: i + 1,
				Iteration:  0, // We don't have iteration info from old workflows
				Role:       msg.Role,
				Content:    msg.Content,
			})
		}

		// Add final choice as assistant message if workflow completed
		if wfResult != nil && wfResult.Choice != "" {
			messages = append(messages, indexMessageArgs{
				WorkflowID: workflowID,
				RunID:      runID,
				SequenceID: len(messages) + 1,
				Iteration:  0,
				Role:       "assistant",
				Content:    fmt.Sprintf("```starlark\nchoose(\"%s\", \"%s\")\n```", wfResult.Choice, wfResult.Description),
			})
		}
	}

	mod.logger.Info("Hydrating workflow data", "workflow_id", workflowID, "messages_found", len(messages), "tool_calls_found", len(toolCalls))

	// Insert messages
	for _, msg := range messages {
		if err := mod.indexStore.InsertMessage(ctx, workflowID, runID, msg.SequenceID, msg.Iteration, msg.Role, msg.Content); err != nil {
			mod.logger.Warn("Failed to insert message during hydration", "workflow_id", workflowID, "error", err)
		}
	}

	// Insert tool calls
	for _, tc := range toolCalls {
		if err := mod.indexStore.InsertToolCall(ctx, workflowID, runID, tc.SequenceID, tc.Iteration, tc.ToolName, tc.ToolInput, tc.ToolOutput, tc.Error, tc.DurationMs); err != nil {
			mod.logger.Warn("Failed to insert tool call during hydration", "workflow_id", workflowID, "error", err)
		}
	}

	// Update completion if workflow is done
	if wfResult != nil && completedAt != nil {
		var elapsedSeconds *int64
		if !startTime.IsZero() {
			elapsed := int64(completedAt.Sub(startTime).Seconds())
			elapsedSeconds = &elapsed
		}
		err := mod.indexStore.UpdateRunCompletion(
			ctx, workflowID, runID, status, *completedAt, elapsedSeconds,
			&wfResult.Choice, &wfResult.Description, &wfResult.TotalErrors, usage,
		)
		if err != nil {
			return fmt.Errorf("failed to update completion: %w", err)
		}
	}

	return nil
}

// ReconcileAgentsWorkflowName is the Temporal workflow name for reconciling stale agent states.
var ReconcileAgentsWorkflowName = "reconcile-agents"

type ReconcileAgentsArgs struct{}

type ReconcileAgentsResult struct {
	CheckedCount   int `json:"checked_count"`
	CorrectedCount int `json:"corrected_count"`
}

type reconcileStaleArgs struct{}

type reconcileStaleResult struct {
	CheckedCount   int `json:"checked_count"`
	CorrectedCount int `json:"corrected_count"`
}

// ReconcileAgentsWorkflow checks for stale RUNNING agent workflows and corrects their status.
func (mod *Module) ReconcileAgentsWorkflow(ctx workflow.Context, args ReconcileAgentsArgs) (*ReconcileAgentsResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting agent reconciliation workflow")

	result, err := mod.reconcileStale(ctx, reconcileStaleArgs{}).Get(ctx)
	if err != nil {
		logger.Error("Failed to reconcile stale agents", "error", err)
		return nil, err
	}

	logger.Info("Agent reconciliation completed", "checked", result.CheckedCount, "corrected", result.CorrectedCount)
	return &ReconcileAgentsResult{
		CheckedCount:   result.CheckedCount,
		CorrectedCount: result.CorrectedCount,
	}, nil
}

// reconcileStaleActivity checks RUNNING agents against Temporal and corrects status if needed.
func (mod *Module) reconcileStaleActivity(ctx context.Context, args reconcileStaleArgs) (*reconcileStaleResult, error) {
	if mod.indexStore == nil {
		return nil, fmt.Errorf("index store not configured")
	}

	staleRuns, err := mod.indexStore.GetStaleRunningRuns(ctx, time.Hour)
	if err != nil {
		return nil, fmt.Errorf("failed to get stale runs: %w", err)
	}

	result := &reconcileStaleResult{CheckedCount: len(staleRuns)}

	for _, run := range staleRuns {
		desc, err := activity.GetClient(ctx).DescribeWorkflowExecution(ctx, run.WorkflowID, run.RunID)
		if err != nil {
			continue
		}

		if desc.WorkflowExecutionInfo == nil {
			continue
		}

		status, choice := mapTemporalStatus(desc.WorkflowExecutionInfo.Status)
		if status != "" {
			if err := mod.indexStore.CorrectStatus(ctx, run.WorkflowID, run.RunID, status, choice); err == nil {
				result.CorrectedCount++
			}
		}
	}

	return result, nil
}

func mapTemporalStatus(s enums.WorkflowExecutionStatus) (status, choice string) {
	switch s {
	case enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		return "TIMED_OUT", "TIMEOUT"
	case enums.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		return "TERMINATED", "TERMINATED"
	case enums.WORKFLOW_EXECUTION_STATUS_CANCELED:
		return "CANCELED", "CANCELED"
	case enums.WORKFLOW_EXECUTION_STATUS_FAILED:
		return "FAILED", "ERROR"
	default:
		return "", ""
	}
}
