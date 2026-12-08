// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"errors"
	"fmt"
	"net/http"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/log"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func (ss *ScriptServer) getWorkflowAnalysisHandler(w http.ResponseWriter, r *http.Request) {
	ss.serveWorkflowAnalysis(w, r, false)
}

func (ss *ScriptServer) downloadWorkflowAnalysisHandler(w http.ResponseWriter, r *http.Request) {
	ss.serveWorkflowAnalysis(w, r, true)
}

// Both entrypoints share replay and tenant checks so exporting cannot bypass
// the visibility rules applied to the interactive analysis.
func (ss *ScriptServer) serveWorkflowAnalysis(w http.ResponseWriter, r *http.Request, download bool) {
	workflowID := r.URL.Query().Get("workflow_id")
	runID := r.URL.Query().Get("run_id")

	if workflowID == "" {
		http.Error(w, `{"error": "workflow_id query parameter is required"}`, http.StatusBadRequest)
		return
	}

	info, err := core.DescribeWorkflowForTenant(r.Context(), temporalutil.ClientFromContext(r.Context()), workflowID, runID)
	var notFound *serviceerror.NotFound
	if errors.Is(err, core.ErrWorkflowNotInTenant) || errors.As(err, &notFound) {
		http.Error(w, "workflow not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to describe workflow: %v", err), http.StatusInternalServerError)
		return
	}
	// Resolve an omitted run ID once so replay and metadata describe the same
	// execution even if the workflow starts another run during the request.
	if execution := info.Execution; execution != nil {
		runID = execution.RunId
	}
	ss.logger.Info("Starting workflow analysis replay", "workflowID", workflowID, "runID", runID)
	workflowStatus := enums.WorkflowExecutionStatus_name[int32(info.Status)]

	analysisLog, err := scriptworkflow.ReplayAndAnalyze(
		r.Context(),
		temporalutil.ClientFromContext(r.Context()),
		log.NewStructuredLogger(ss.logger),
		ss.m.Runtime,
		workflowID,
		runID,
		scriptworkflow.WithReplayLogging(false),
		scriptworkflow.WithReplayRuntimeBuilder(ss.replayRuntimeBuilder),
	)
	if analysisLog != nil {
		defer func() {
			if closeErr := analysisLog.Close(); closeErr != nil {
				ss.logger.Error("Failed to remove workflow analysis spool", "error", closeErr)
			}
		}()
	}
	if err != nil {
		errMsg := fmt.Sprintf("Failed to analyze workflow %s/%s: %v", workflowID, runID, err)
		ss.logger.Error(errMsg)
		http.Error(w, fmt.Sprintf(`{"error": %q}`, errMsg), http.StatusInternalServerError)
		return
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

	ss.logger.Info("Workflow analysis replay completed",
		"workflowID", workflowID,
		"runID", runID,
		"eventCount", analysisLog.EventCount(),
		"status", workflowStatus)

	if download {
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", "workflow-analysis-"+runID+".json"))
		w.Header().Set("Cache-Control", "no-store")
	}
	w.Header().Set("Content-Type", "application/json")
	if err := analysisLog.WriteJSON(w); err != nil {
		errMsg := fmt.Sprintf("Failed to encode or write analysis log for %s/%s: %v", workflowID, runID, err)
		ss.logger.Error(errMsg)
		if download {
			// A clean EOF would mark a truncated export as a successful download.
			panic(http.ErrAbortHandler)
		}
	}
}
