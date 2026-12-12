// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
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

	analysisLog, err := ss.workflowAnalyzer.AnalyzeWorkflow(r.Context(), workflowID, runID)
	if errors.Is(err, scriptworkflow.ErrWorkflowNotFound) {
		http.Error(w, "workflow not found", http.StatusNotFound)
		return
	}
	if err != nil {
		ss.logger.ErrorContext(r.Context(), "workflow analysis failed", "workflowID", workflowID, "runID", runID, "error", err)
		http.Error(w, fmt.Sprintf(`{"error": %q}`, err.Error()), http.StatusInternalServerError)
		return
	}
	defer func() {
		if closeErr := analysisLog.Close(); closeErr != nil {
			ss.logger.Error("Failed to remove workflow analysis spool", "error", closeErr)
		}
	}()
	runID, _ = analysisLog.WorkflowExecutionInfo["run_id"].(string)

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
