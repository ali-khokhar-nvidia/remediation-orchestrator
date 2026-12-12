// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestWorkflowAnalysisDownloadFailuresAreNotAttachments(t *testing.T) {
	for _, path := range []string{"/api/v1/script/debug", "/api/v1/script/debug/download"} {
		t.Run(path, func(t *testing.T) {
			for _, tc := range []struct {
				name, workflowID     string
				describeErr          error
				status, historyCalls int
				body                 string
			}{
				{name: "missing ID", status: http.StatusBadRequest, body: "workflow_id query parameter is required"},
				{name: "missing history", workflowID: "workflow", describeErr: serviceerror.NewNotFound("expired"), status: http.StatusNotFound, body: "workflow not found"},
				{name: "describe failure", workflowID: "workflow", describeErr: serviceerror.NewUnavailable("offline"), status: http.StatusInternalServerError, body: "failed to describe workflow"},
				{name: "replay failure", workflowID: "workflow", status: http.StatusInternalServerError, historyCalls: 1, body: "history is empty"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					_, _, mux := setupScriptServerTest(t)
					fake := &tenantRunClient{describeErr: tc.describeErr, resolvedRunID: "resolved-run"}
					ctx := temporalutil.WithClient(t.Context(), fake)
					ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})
					fake.searchAttrData = []byte(`"` + tenant.DefaultTenantUUID.String() + `"`)
					req := httptest.NewRequestWithContext(ctx, http.MethodGet, path+"?test=true&workflow_id="+url.QueryEscape(tc.workflowID), nil)
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, req)
					if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.body) {
						t.Fatalf("status = %d, body = %q", rec.Code, rec.Body.String())
					}
					if got := rec.Header().Get("Content-Disposition"); got != "" {
						t.Errorf("error response has attachment header %q", got)
					}
					if fake.historyCalls != tc.historyCalls {
						t.Errorf("history calls = %d, want %d", fake.historyCalls, tc.historyCalls)
					}
					if tc.historyCalls > 0 && fake.historyRunID != "resolved-run" {
						t.Errorf("replayed run = %q, want the execution verified by describe", fake.historyRunID)
					}
				})
			}
		})
	}
}

func TestWorkflowAnalysisDownloadRequiresScriptRead(t *testing.T) {
	ss, _, _ := setupScriptServerTest(t)
	mux := http.NewServeMux()
	ss.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewRBACAuthorizer()))
	ctx := token.ContextWithClaims(t.Context(), &token.Claims{})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/script/debug/download?workflow_id=workflow", nil))
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), rbac.ScopeScriptRead) {
		t.Fatalf("status = %d, body = %q", rec.Code, rec.Body.String())
	}
}
