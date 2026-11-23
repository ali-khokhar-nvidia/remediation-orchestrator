// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestHandleScreenTestReportV2(t *testing.T) {
	db := dbtest.NewMaestroTestDB(t)
	runID, pendingRunID, runningRunID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	started := time.Date(2026, 10, 20, 8, 30, 0, 0, time.UTC)
	ended := started.Add(40 * time.Minute)
	completed, running := ScreenTestRunStatusCompleted, ScreenTestRunStatusRunning
	for _, id := range []string{runID, pendingRunID, runningRunID} {
		err := Insert(t.Context(), db, &ScreenTestRun{
			WorkflowID: "report-v2-wf", RunID: id, ScriptName: "test.star", EntrypointName: "fn",
			NodeSelection: &NodeSelectionConfig{}, MaxParallelTests: 1, CreatedAt: started, UpdatedAt: started,
		})
		if err != nil {
			t.Fatalf("record run %s: %v", id, err)
		}
	}
	for _, update := range []UpdateScreentestRunArgs{
		{RunID: runID, Status: &completed, StartedAt: &started, CompletedAt: &ended},
		{RunID: runningRunID, Status: &running, StartedAt: &started},
	} {
		if err := UpdateScreentestRun(t.Context(), db, update); err != nil {
			t.Fatalf("update run %s: %v", update.RunID, err)
		}
	}
	temporalAction := []string{
		`<temporal-button`, `workflow-id="report-v2-wf"`, `run-id="` + runID + `"`,
		`temporal-ui-base-path="https://temporal.test"`, `not-script-workflow`,
		fmt.Sprintf(`start-time="%d"`, started.UnixMilli()), fmt.Sprintf(`end-time="%d"`, ended.UnixMilli()),
	}

	for _, tc := range []struct {
		name, workflowID, query string
		accept                  string
		tenantInContext         bool
		foreignTenant           bool
		siteAdmin               bool
		cancelled               bool
		temporalBase            string
		wantStatus              int
		wantLocation            string
		wantBody, notBody       []string
	}{
		{name: "missing runID", workflowID: "report-v2-wf", wantStatus: http.StatusBadRequest},
		{name: "blank runID", workflowID: "report-v2-wf", query: "runID=%20", wantStatus: http.StatusBadRequest},
		{
			name: "unknown runID", workflowID: "report-v2-wf", query: "runID=" + uuid.NewString(), accept: "text/html",
			wantStatus: http.StatusNotFound, wantBody: []string{"Page not found.", "Screen test execution not found"},
		},
		{name: "other tenant", workflowID: "report-v2-wf", query: "runID=" + runID + "&tenant=default", foreignTenant: true, wantStatus: http.StatusNotFound},
		{name: "workflowID mismatch", workflowID: "other-wf", query: "runID=" + runID, wantStatus: http.StatusNotFound},
		{
			name: "failed lookup is a server error", workflowID: "report-v2-wf", query: "runID=" + runID + "&tenant=default",
			accept: "text/html", cancelled: true, wantStatus: http.StatusInternalServerError,
			wantBody: []string{"Something went wrong.", "Failed to read screen test execution"}, notBody: []string{"screen-test-report-bootstrap"},
		},
		{
			name: "missing tenant redirects to the tenant-scoped URL before the run is read", workflowID: "report-v2-wf", query: "runID=" + runID,
			tenantInContext: true, cancelled: true, wantStatus: http.StatusTemporaryRedirect,
			wantLocation: "/screen-test/report-v2/report-v2-wf?runID=" + runID + "&tenant=default",
		},
		{
			name: "valid run renders the report page without the admin action", workflowID: "report-v2-wf",
			query: "runID=" + runID + "&tenant=default", temporalBase: "https://temporal.test",
			wantStatus: http.StatusOK, wantBody: []string{"screen-test-report-bootstrap"}, notBody: []string{"<temporal-button"},
		},
		{
			name: "admin gets the Temporal action for the selected execution", workflowID: "report-v2-wf",
			query: "runID=" + runID + "&tenant=default", siteAdmin: true, temporalBase: "https://temporal.test",
			wantStatus: http.StatusOK, wantBody: temporalAction,
		},
		{
			name: "admin gets no Temporal action without a Temporal URL", workflowID: "report-v2-wf",
			query: "runID=" + runID + "&tenant=default", siteAdmin: true,
			wantStatus: http.StatusOK, wantBody: []string{"screen-test-report-bootstrap"}, notBody: []string{"<temporal-button"},
		},
		{
			name: "pending run's Temporal action has no times", workflowID: "report-v2-wf",
			query: "runID=" + pendingRunID + "&tenant=default", siteAdmin: true, temporalBase: "https://temporal.test",
			wantStatus: http.StatusOK, wantBody: []string{`<temporal-button`, `run-id="` + pendingRunID + `"`},
			notBody: []string{`start-time=`, `end-time=`},
		},
		{
			name: "running run's Temporal action has a start but no end", workflowID: "report-v2-wf",
			query: "runID=" + runningRunID + "&tenant=default", siteAdmin: true, temporalBase: "https://temporal.test",
			wantStatus: http.StatusOK,
			wantBody:   []string{`<temporal-button`, `run-id="` + runningRunID + `"`, fmt.Sprintf(`start-time="%d"`, started.UnixMilli())},
			notBody:    []string{`end-time=`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &Module{logger: slogt.New(t), pool: db, config: &ModuleConfig{}, temporalUIBaseURL: tc.temporalBase}
			req := httptest.NewRequest(http.MethodGet, "/screen-test/report-v2/"+tc.workflowID+"?"+tc.query, nil)
			req.SetPathValue("workflowID", tc.workflowID)
			if tc.accept != "" {
				req.Header.Set("Accept", tc.accept)
			}
			if tc.foreignTenant {
				req = req.WithContext(ctxForTenant(t, uuid.New()))
			}
			if tc.tenantInContext {
				req = req.WithContext(tenant.NewContext(req.Context(), &tenant.TenantContext{TenantID: tenant.DefaultTenantID}))
			}
			if tc.siteAdmin {
				req = req.WithContext(withScopes(req.Context(), rbac.ScopeSiteAdmin))
			}
			if tc.cancelled {
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				req = req.WithContext(ctx)
			}
			w := httptest.NewRecorder()
			m.handleScreenTestReportV2(w, req)

			if w.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", w.Code, tc.wantStatus, w.Body.String())
			}
			if got := w.Header().Get("Location"); got != tc.wantLocation {
				t.Errorf("Location = %q, want %q", got, tc.wantLocation)
			}
			for _, want := range tc.wantBody {
				if !strings.Contains(w.Body.String(), want) {
					t.Errorf("body lacks %s", want)
				}
			}
			for _, unwanted := range tc.notBody {
				if strings.Contains(w.Body.String(), unwanted) {
					t.Errorf("body has %s", unwanted)
				}
			}
		})
	}
}
