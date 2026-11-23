// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"errors"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
)

func (m *Module) handleScreenTestReportV2(w http.ResponseWriter, r *http.Request) {
	workflowID, runID := r.PathValue("workflowID"), r.URL.Query().Get("runID")
	if strings.TrimSpace(runID) == "" {
		http.Error(w, "runID is required", http.StatusBadRequest)
		return
	}
	scoped := router.RequestWithTenantQuery(r)
	if scoped.URL.RawQuery != r.URL.RawQuery {
		http.Redirect(w, r, scoped.URL.RequestURI(), http.StatusTemporaryRedirect)
		return
	}
	run, err := m.screenTestRunInWorkflow(r.Context(), workflowID, runID)
	if errors.Is(err, pgx.ErrNoRows) {
		htmlutil.WriteNotFound(w, r, "Screen test execution not found")
		return
	}
	if err != nil {
		m.logger.ErrorContext(r.Context(), "failed to read screen test execution", "error", err, "workflow_id", workflowID, "run_id", runID)
		htmlutil.WriteInternalServerError(w, r, "Failed to read screen test execution")
		return
	}
	m.renderScreenTestReportV2(w, r, run)
}

func (m *Module) renderScreenTestReportV2(w http.ResponseWriter, r *http.Request, run *ScreenTestRun) {
	page := htmlutil.MapPage{
		"Title":      "Screen Test Report",
		"Bootstrap":  map[string]string{"workflow_id": run.WorkflowID, "run_id": run.RunID},
		"WorkflowID": run.WorkflowID,
		"RunID":      run.RunID,
		"Links":      m.externalLinks(),
	}
	if run.StartedAt != nil {
		page["StartTime"] = run.StartedAt.UnixMilli()
	}
	if run.CompletedAt != nil {
		page["EndTime"] = run.CompletedAt.UnixMilli()
	}
	htmlutil.RenderTemplate(r.Context(), templateFS, "templates/screen_test_report_v2.html", w, page)
}
