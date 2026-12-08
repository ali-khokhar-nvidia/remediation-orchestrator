// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const tenantRunID = "qa-tenant-a:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:http/run"

type tenantRunClient struct {
	client.Client
	workflowID     string
	queryCalls     int
	cancelCalls    int
	signalCalls    int
	executeCalls   int
	describeCalls  int
	historyCalls   int
	resolvedRunID  string
	historyRunID   string
	describeErr    error
	searchAttrData []byte
}

func (c *tenantRunClient) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.describeCalls++
	c.workflowID = workflowID
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	attr := c.searchAttrData
	if attr == nil {
		attr = []byte(`"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"`)
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Status:    enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: c.resolvedRunID},
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				core.SearchAttributeTenantUUID: {Data: attr},
			}},
		},
	}, nil
}

type emptyTenantHistory struct{ client.HistoryEventIterator }

func (emptyTenantHistory) HasNext() bool { return false }

func (c *tenantRunClient) GetWorkflowHistory(_ context.Context, _ string, runID string, _ bool, _ enums.HistoryEventFilterType) client.HistoryEventIterator {
	c.historyCalls++
	c.historyRunID = runID
	return emptyTenantHistory{}
}

func (c *tenantRunClient) ExecuteWorkflow(_ context.Context, opts client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
	c.executeCalls++
	return fakeWorkflowRun{id: opts.ID}, nil
}

func (c *tenantRunClient) QueryWorkflow(_ context.Context, _, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
	c.queryCalls++
	return tenantRunQueryValue{}, nil
}

type tenantRunQueryValue struct{}

func (tenantRunQueryValue) HasValue() bool { return true }

func (tenantRunQueryValue) Get(valuePtr interface{}) error {
	return json.Unmarshal([]byte(`{"owner":"tenant-a"}`), valuePtr)
}

func (c *tenantRunClient) CancelWorkflow(_ context.Context, _, _ string) error {
	c.cancelCalls++
	return nil
}

func (c *tenantRunClient) SignalWorkflow(_ context.Context, _, _, _ string, _ interface{}) error {
	c.signalCalls++
	return nil
}

func TestWorkflowRunHandlersRespectSelectedTenant(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	paths := []struct{ name, path string }{
		{"status", "/api/v1/script/qa.star/workflow/status?workflow_id=" + tenantRunID},
		{"query", "/api/v1/script/qa.star/qa/workflow/query?workflow_id=" + tenantRunID},
	}
	for _, endpoint := range paths {
		for _, selected := range []struct {
			name string
			uuid uuid.UUID
			want int
		}{
			{"other tenant", tenantB, http.StatusNotFound},
			{"own tenant", tenantA, http.StatusOK},
		} {
			t.Run(endpoint.name+"/"+selected.name, func(t *testing.T) {
				fake := &tenantRunClient{}
				ctx := temporalutil.WithClient(t.Context(), fake)
				ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected.uuid}})
				req := httptest.NewRequestWithContext(ctx, http.MethodGet, endpoint.path, nil)
				req.Header.Set("X-Tenant-UUID", selected.uuid.String())
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != selected.want {
					t.Fatalf("status = %d, want %d: %s", rec.Code, selected.want, rec.Body.String())
				}
				if selected.uuid == tenantB {
					if fake.queryCalls != 0 || strings.Contains(rec.Body.String(), "tenant-a") {
						t.Fatalf("cross-tenant data exposed: query calls %d, body %q", fake.queryCalls, rec.Body.String())
					}
				} else if !strings.Contains(rec.Body.String(), tenantRunID) || (endpoint.name == "query" && !strings.Contains(rec.Body.String(), `"owner":"tenant-a"`)) {
					t.Fatalf("owner response = %q", rec.Body.String())
				}
			})
		}
	}
}

func TestWorkflowRunActionsRespectSelectedTenant(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	for _, endpoint := range []struct {
		name, method, path string
		body               []byte
		contentType        string
	}{
		{"cancel", http.MethodPost, "/api/v1/workflow/cancel", workflowTenantForm(t, map[string]string{"workflow_id": tenantRunID}), "multipart/form-data"},
		{"command", http.MethodPost, "/api/v1/script/command", workflowTenantForm(t, map[string]string{"workflow_id": tenantRunID, "command": "cancel"}), "multipart/form-data"},
		{"analysis", http.MethodGet, "/api/v1/script/debug?workflow_id=" + tenantRunID, nil, ""},
		{"analysis download", http.MethodGet, "/api/v1/script/debug/download?workflow_id=" + tenantRunID, nil, ""},
		{"bulk cancel query", http.MethodGet, "/api/v1/script/bulk_cancel_workflow/" + url.PathEscape(tenantRunID), nil, ""},
		{"bulk restart query", http.MethodGet, "/api/v1/script/bulk_restart_workflow/" + url.PathEscape(tenantRunID), nil, ""},
		{"bulk terminate query", http.MethodGet, "/api/v1/script/bulk_terminate_workflow/" + url.PathEscape(tenantRunID), nil, ""},
		{"bulk cancel", http.MethodPost, "/api/v1/script/bulk_cancel_workflow", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), "application/json"},
		{"bulk restart", http.MethodPost, "/api/v1/script/bulk_restart_workflow", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), "application/json"},
		{"bulk terminate", http.MethodPost, "/api/v1/script/bulk_terminate_workflow", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), "application/json"},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			fake := &tenantRunClient{}
			ctx := temporalutil.WithClient(t.Context(), fake)
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantB}})
			req := httptest.NewRequestWithContext(ctx, endpoint.method, endpoint.path, bytes.NewReader(endpoint.body))
			req.Header.Set("X-Tenant-UUID", tenantB.String())
			if endpoint.contentType == "multipart/form-data" {
				req.Header.Set("Content-Type", "multipart/form-data; boundary=tenant-test")
			} else if endpoint.contentType != "" {
				req.Header.Set("Content-Type", endpoint.contentType)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound || fake.queryCalls != 0 || fake.cancelCalls != 0 || fake.signalCalls != 0 || fake.executeCalls != 0 || fake.historyCalls != 0 {
				t.Fatalf("status = %d, query = %d, cancel = %d, signal = %d, execute = %d: %s", rec.Code, fake.queryCalls, fake.cancelCalls, fake.signalCalls, fake.executeCalls, rec.Body.String())
			}
		})
	}
}

func TestWorkflowRunActionsAllowOwner(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	for _, endpoint := range []struct {
		name, method, path, contentType string
		body                            []byte
		wantCall                        func(*tenantRunClient) int
	}{
		{"cancel", http.MethodPost, "/api/v1/workflow/cancel", "multipart/form-data; boundary=tenant-test", workflowTenantForm(t, map[string]string{"workflow_id": tenantRunID}), func(c *tenantRunClient) int { return c.cancelCalls }},
		{"command", http.MethodPost, "/api/v1/script/command", "multipart/form-data; boundary=tenant-test", workflowTenantForm(t, map[string]string{"workflow_id": tenantRunID, "command": "cancel"}), func(c *tenantRunClient) int { return c.signalCalls }},
		{"bulk cancel", http.MethodPost, "/api/v1/script/bulk_cancel_workflow", "application/json", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), func(c *tenantRunClient) int { return c.executeCalls }},
		{"bulk restart", http.MethodPost, "/api/v1/script/bulk_restart_workflow", "application/json", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), func(c *tenantRunClient) int { return c.executeCalls }},
		{"bulk terminate", http.MethodPost, "/api/v1/script/bulk_terminate_workflow", "application/json", []byte(`{"workflows":[{"workflow_id":"` + tenantRunID + `"}],"reason":"test"}`), func(c *tenantRunClient) int { return c.executeCalls }},
		{"bulk cancel query", http.MethodGet, "/api/v1/script/bulk_cancel_workflow/" + url.PathEscape(tenantRunID), "", nil, func(c *tenantRunClient) int { return c.queryCalls }},
		{"bulk restart query", http.MethodGet, "/api/v1/script/bulk_restart_workflow/" + url.PathEscape(tenantRunID), "", nil, func(c *tenantRunClient) int { return c.queryCalls }},
		{"bulk terminate query", http.MethodGet, "/api/v1/script/bulk_terminate_workflow/" + url.PathEscape(tenantRunID), "", nil, func(c *tenantRunClient) int { return c.queryCalls }},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			fake := &tenantRunClient{resolvedRunID: "verified-run"}
			ctx := temporalutil.WithClient(t.Context(), fake)
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}, TenantID: "qa-tenant-a"})
			req := httptest.NewRequestWithContext(ctx, endpoint.method, endpoint.path, bytes.NewReader(endpoint.body))
			req.Header.Set("X-Tenant-UUID", tenantA.String())
			req.Header.Set("Content-Type", endpoint.contentType)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || endpoint.wantCall(fake) != 1 {
				t.Fatalf("status = %d, operation calls = %d: %s", rec.Code, endpoint.wantCall(fake), rec.Body.String())
			}
		})
	}
}

func TestWorkflowAnalysisRequiresDescribeBeforeReplay(t *testing.T) {
	for _, missing := range []bool{false, true} {
		name := "existing owner"
		if missing {
			name = "unverifiable archived run"
		}
		t.Run(name, func(t *testing.T) {
			ss, _, mux := setupScriptServerTest(t)
			ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
			fake := &tenantRunClient{}
			if missing {
				fake.describeErr = serviceerror.NewNotFound("purged")
			}
			ctx := temporalutil.WithClient(t.Context(), fake)
			selectedTenant := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
			if missing {
				selectedTenant = uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
			}
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{selectedTenant}})
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/script/debug?workflow_id="+url.QueryEscape(tenantRunID), nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if missing {
				if rec.Code != http.StatusNotFound || fake.describeCalls != 1 || fake.historyCalls != 0 {
					t.Fatalf("missing status = %d, describe = %d, history = %d: %s", rec.Code, fake.describeCalls, fake.historyCalls, rec.Body.String())
				}
			} else if rec.Code != http.StatusInternalServerError || fake.describeCalls != 1 || fake.historyCalls != 1 || !strings.Contains(rec.Body.String(), "history is empty") {
				t.Fatalf("owner status = %d, describe = %d, history = %d: %s", rec.Code, fake.describeCalls, fake.historyCalls, rec.Body.String())
			}
		})
	}
}

func TestWorkflowRunWithoutTenantAttributeIsNotVisibleToOtherTenant(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	for _, selected := range []struct {
		name   string
		tenant uuid.UUID
		want   int
	}{
		{"non-default tenant", uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"), http.StatusNotFound},
		{"legacy default tenant", tenant.DefaultTenantUUID, http.StatusOK},
	} {
		t.Run(selected.name, func(t *testing.T) {
			fake := &tenantRunClient{searchAttrData: []byte{}}
			ctx := temporalutil.WithClient(t.Context(), fake)
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected.tenant}})
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/script/qa.star/workflow/status?workflow_id=legacy", nil)
			req.Header.Set("X-Tenant-UUID", selected.tenant.String())
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != selected.want {
				t.Fatalf("status = %d, want %d: %s", rec.Code, selected.want, rec.Body.String())
			}
		})
	}
}

func TestWorkflowStatusMissingRunKeepsServerError(t *testing.T) {
	for _, mode := range []workflowexec.Mode{workflowexec.ModeSingle, workflowexec.ModeMulti} {
		t.Run(string(mode), func(t *testing.T) {
			ss, _, mux := setupScriptServerTest(t)
			ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(mode)
			fake := &tenantRunClient{describeErr: serviceerror.NewNotFound("missing")}
			ctx := temporalutil.WithClient(t.Context(), fake)
			if mode == workflowexec.ModeMulti {
				ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")}, TenantID: "tenant-a"})
			}
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/script/qa.star/workflow/status?workflow_id=missing", nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusInternalServerError || fake.describeCalls != 1 {
				t.Fatalf("status = %d, describe calls = %d: %s", rec.Code, fake.describeCalls, rec.Body.String())
			}
		})
	}
}

func TestSingleTenantRunActionsCheckLegacyOwner(t *testing.T) {
	_, _, mux := setupScriptServerTest(t)
	for _, endpoint := range []struct {
		name, path, contentType string
		body                    []byte
	}{
		{"cancel", "/api/v1/workflow/cancel", "multipart/form-data; boundary=tenant-test", workflowTenantForm(t, map[string]string{"workflow_id": "legacy"})},
		{"command", "/api/v1/script/command", "multipart/form-data; boundary=tenant-test", workflowTenantForm(t, map[string]string{"workflow_id": "legacy", "command": "cancel"})},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			fake := &tenantRunClient{searchAttrData: []byte{}}
			req := httptest.NewRequestWithContext(temporalutil.WithClient(t.Context(), fake), http.MethodPost, endpoint.path, bytes.NewReader(endpoint.body))
			req.Header.Set("Content-Type", endpoint.contentType)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || fake.describeCalls != 1 {
				t.Fatalf("status = %d, describe calls = %d: %s", rec.Code, fake.describeCalls, rec.Body.String())
			}
		})
	}
}

func TestBulkStartReportsUnverifiedTargets(t *testing.T) {
	for _, tc := range []struct {
		name         string
		err          error
		wantStatus   int
		wantExecutes int
	}{
		{"missing", serviceerror.NewNotFound("missing"), http.StatusOK, 1},
		{"unavailable", errors.New("describe unavailable"), http.StatusInternalServerError, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ss, _, mux := setupScriptServerTest(t)
			ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
			var logs bytes.Buffer
			ss.logger = slog.New(slog.NewJSONHandler(&logs, nil))
			fake := &tenantRunClient{describeErr: tc.err}
			ctx := temporalutil.WithClient(t.Context(), fake)
			ctx = tenant.NewContext(ctx, &tenant.TenantContext{
				SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")},
				TenantID:        "tenant-a",
			})
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/script/bulk_cancel_workflow", strings.NewReader(`{"workflows":[{"workflow_id":"target","run_id":"run-1"}],"reason":"test"}`))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus || fake.describeCalls != 1 || fake.executeCalls != tc.wantExecutes {
				t.Fatalf("status=%d describes=%d executes=%d, want status=%d executes=%d: %s", rec.Code, fake.describeCalls, fake.executeCalls, tc.wantStatus, tc.wantExecutes, rec.Body.String())
			}
			if tc.wantStatus != http.StatusOK {
				return
			}
			var entry map[string]any
			if err := json.NewDecoder(&logs).Decode(&entry); err != nil {
				t.Fatalf("expected structured Describe warning: %v", err)
			}
			if entry["level"] != "WARN" || entry["workflow_id"] != "target" || entry["run_id"] != "run-1" || entry["operation"] != "cancel" || entry["error"] != tc.err.Error() {
				t.Fatalf("unexpected Describe warning: %v", entry)
			}
		})
	}
}

func TestSingleTenantBulkStartKeepsMissingTargets(t *testing.T) {
	_, _, mux := setupScriptServerTest(t)
	fake := &tenantRunClient{describeErr: serviceerror.NewNotFound("missing")}
	req := httptest.NewRequestWithContext(temporalutil.WithClient(t.Context(), fake), http.MethodPost, "/api/v1/script/bulk_cancel_workflow", strings.NewReader(`{"workflows":[{"workflow_id":"missing"},{"workflow_id":""}],"reason":"test"}`))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || fake.describeCalls != 1 || fake.executeCalls != 1 {
		t.Fatalf("status = %d, describe calls = %d, execute calls = %d: %s", rec.Code, fake.describeCalls, fake.executeCalls, rec.Body.String())
	}
}

func TestMultiTenantBulkStartKeepsMissingTargets(t *testing.T) {
	ss, _, mux := setupScriptServerTest(t)
	ss.m.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	fake := &tenantRunClient{describeErr: serviceerror.NewNotFound("missing")}
	ctx := temporalutil.WithClient(t.Context(), fake)
	ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}, TenantID: "tenant-a"})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/script/bulk_cancel_workflow", strings.NewReader(`{"workflows":[{"workflow_id":"missing"},{"workflow_id":""}],"reason":"test"}`))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || fake.describeCalls != 1 || fake.executeCalls != 1 {
		t.Fatalf("status = %d, describe calls = %d, execute calls = %d: %s", rec.Code, fake.describeCalls, fake.executeCalls, rec.Body.String())
	}
}

func workflowTenantForm(t *testing.T, values map[string]string) []byte {
	t.Helper()
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	_ = w.SetBoundary("tenant-test")
	for key, value := range values {
		if err := w.WriteField(key, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}
