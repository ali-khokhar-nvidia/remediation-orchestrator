// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporalindexer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type mockBulkReindexClient struct {
	client.Client
	executeCalls   int
	executedTenant string
	executedWfName interface{}
	queryCalls     int
}

func (m *mockBulkReindexClient) DescribeWorkflowExecution(_ context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if runID == "" {
		runID = "resolved-run"
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			core.SearchAttributeTenantUUID: {Data: []byte(`"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"`)},
		}},
	}}, nil
}

func (m *mockBulkReindexClient) QueryWorkflow(context.Context, string, string, string, ...interface{}) (converter.EncodedValue, error) {
	m.queryCalls++
	return bulkReindexProgressValue{}, nil
}

type bulkReindexProgressValue struct{}

func (bulkReindexProgressValue) HasValue() bool { return true }
func (bulkReindexProgressValue) Get(out interface{}) error {
	return json.Unmarshal([]byte(`{}`), out)
}

func (m *mockBulkReindexClient) ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow interface{}, args ...interface{}) (client.WorkflowRun, error) {
	m.executeCalls++
	m.executedTenant = tenantcontext.FromActivityContext(ctx)
	m.executedWfName = workflow
	return &mockBulkReindexWorkflowRun{id: options.ID, runID: "test-run-id"}, nil
}

type mockBulkReindexWorkflowRun struct {
	client.WorkflowRun
	id    string
	runID string
}

func (m *mockBulkReindexWorkflowRun) GetID() string                  { return m.id }
func (m *mockBulkReindexWorkflowRun) GetFirstExecutionRunID() string { return m.GetRunID() }

func (m *mockBulkReindexWorkflowRun) GetRunID() string { return m.runID }

func TestTemporalWorkflowHref(t *testing.T) {
	tests := []struct {
		name    string
		baseURL string
		wfID    string
		runID   string
		want    string
	}{
		{
			name:    "valid destination",
			baseURL: "https://temporal.example/namespaces/default/",
			wfID:    "workflow/id",
			runID:   "run/id",
			want:    "https://temporal.example/namespaces/default/workflows/workflow%2Fid/run%2Fid/history",
		},
		{name: "missing base URL", wfID: "workflow", runID: "run"},
		{name: "missing workflow ID", baseURL: "https://temporal.example/", runID: "run"},
		{name: "missing run ID", baseURL: "https://temporal.example/", wfID: "workflow"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := temporalWorkflowHref(test.baseURL, test.wfID, test.runID); got != test.want {
				t.Errorf("temporalWorkflowHref() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestRegisteredBulkReindexRoutesRespectTenant(t *testing.T) {
	fake := &mockBulkReindexClient{}
	server := NewServer(nil, fake, "queue", "", workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))
	for _, operation := range []string{"query", "start"} {
		for _, selected := range []struct {
			name, id string
			uuid     uuid.UUID
			want     int
		}{
			{"other", "tenant-b", uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"), http.StatusNotFound},
			{"owner", "tenant-a", uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), http.StatusOK},
		} {
			t.Run(operation+"/"+selected.name, func(t *testing.T) {
				fake.queryCalls, fake.executeCalls = 0, 0
				ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected.uuid}, TenantID: selected.id})
				method, path, body := http.MethodGet, "/api/v1/temporal-indexer/bulk_reindex/run-a", ""
				if operation == "start" {
					method, path, body = http.MethodPost, "/api/v1/temporal-indexer/bulk_reindex", `{"workflows":[{"workflow_id":"run-a"}]}`
				}
				req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != selected.want {
					t.Fatalf("status = %d, want %d: %s", rec.Code, selected.want, rec.Body.String())
				}
				if selected.name == "other" && (fake.queryCalls != 0 || fake.executeCalls != 0) {
					t.Fatalf("cross-tenant operations query=%d execute=%d", fake.queryCalls, fake.executeCalls)
				}
				if selected.name == "owner" && ((operation == "query" && fake.queryCalls != 1) || (operation == "start" && fake.executeCalls != 1)) {
					t.Fatalf("owner operations query=%d execute=%d", fake.queryCalls, fake.executeCalls)
				}
			})
		}
	}
}

func TestServer_StartBulkReindexWorkflow_TenantScope(t *testing.T) {
	body := `{"workflows":[{"workflow_id":"wf-1","run_id":"run-1"}]}`

	t.Run("selected tenant is injected into workflow context", func(t *testing.T) {
		tenantUUID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		mockCli := &mockBulkReindexClient{}
		server := NewServer(nil, mockCli, "test-queue", "", workflowexec.NewTenantExecutor(workflowexec.ModeMulti))

		req := httptest.NewRequest(http.MethodPost, "/api/v1/temporal-indexer/bulk_reindex", strings.NewReader(body))
		req = req.WithContext(tenant.NewContext(req.Context(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantID:        "tenant-a",
		}))
		w := httptest.NewRecorder()

		server.startBulkReindexWorkflow(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("StatusCode = %d, want 200, body=%s", w.Code, w.Body.String())
		}
		if mockCli.executeCalls != 1 {
			t.Fatalf("ExecuteWorkflow calls = %d, want 1", mockCli.executeCalls)
		}
		if mockCli.executedTenant != tenantUUID.String() {
			t.Fatalf("executed tenant = %q, want %q", mockCli.executedTenant, tenantUUID.String())
		}
		if mockCli.executedWfName != TemporalBulkReindexWorkflowName {
			t.Fatalf("workflow = %v, want %q", mockCli.executedWfName, TemporalBulkReindexWorkflowName)
		}
	})

	t.Run("missing tenant returns bad request", func(t *testing.T) {
		mockCli := &mockBulkReindexClient{}
		server := NewServer(nil, mockCli, "test-queue", "", workflowexec.NewTenantExecutor(workflowexec.ModeMulti))

		req := httptest.NewRequest(http.MethodPost, "/api/v1/temporal-indexer/bulk_reindex", strings.NewReader(body))
		w := httptest.NewRecorder()

		server.startBulkReindexWorkflow(w, req)

		if w.Code != http.StatusBadRequest {
			t.Fatalf("StatusCode = %d, want 400, body=%s", w.Code, w.Body.String())
		}
		if mockCli.executeCalls != 0 {
			t.Fatalf("ExecuteWorkflow calls = %d, want 0", mockCli.executeCalls)
		}
		if !strings.Contains(w.Body.String(), "exactly one selected tenant") {
			t.Fatalf("expected missing-tenant error, got %q", w.Body.String())
		}
	})

	t.Run("multiple tenants returns bad request", func(t *testing.T) {
		tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
		mockCli := &mockBulkReindexClient{}
		server := NewServer(nil, mockCli, "test-queue", "", workflowexec.NewTenantExecutor(workflowexec.ModeMulti))

		req := httptest.NewRequest(http.MethodPost, "/api/v1/temporal-indexer/bulk_reindex", strings.NewReader(body))
		req = req.WithContext(tenant.NewContext(req.Context(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantA, tenantB},
		}))
		w := httptest.NewRecorder()

		server.startBulkReindexWorkflow(w, req)

		if w.Code != http.StatusBadRequest {
			t.Fatalf("StatusCode = %d, want 400, body=%s", w.Code, w.Body.String())
		}
		if mockCli.executeCalls != 0 {
			t.Fatalf("ExecuteWorkflow calls = %d, want 0", mockCli.executeCalls)
		}
		if !strings.Contains(w.Body.String(), "exactly one selected tenant") {
			t.Fatalf("expected multi-tenant error, got %q", w.Body.String())
		}
	})
}
