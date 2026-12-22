// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build !integration

package replserver

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// mockClient implements the minimal client.Client interface needed for this test
type mockClient struct {
	client.Client
	executedWorkflowID     string
	capturedIdentity       identity.Identity
	capturedTenantIdentity identity.TenantIdentity
	capturedArgs           *REPLWorkflowArgs
	capturedSearchAttrs    temporal.SearchAttributes
	signalWorkflowID       string
	signalMessage          string
	signalSenderID         string
	signalCalls            []mockSignalCall
}

type mockSignalCall struct {
	SignalName string
	Arg        interface{}
}

func testTenantWorkflowExecutor(t *testing.T, mode workflowexec.Mode) *workflowexec.TenantExecutor {
	t.Helper()
	return workflowexec.NewTenantExecutor(mode)
}

func testSingleTenantWorkflowExecutor(t *testing.T) *workflowexec.TenantExecutor {
	t.Helper()
	return testTenantWorkflowExecutor(t, workflowexec.ModeSingle)
}

func (m *mockClient) ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow interface{}, args ...interface{}) (client.WorkflowRun, error) {
	m.executedWorkflowID = options.ID
	m.capturedIdentity = identity.FromContext(ctx)
	m.capturedTenantIdentity = identity.TenantIdentity{
		TenantUUID: tenantcontext.FromActivityContext(ctx),
		TenantID:   tenantcontext.TenantIDFromActivityContext(ctx),
	}
	m.capturedSearchAttrs = options.TypedSearchAttributes
	if len(args) > 0 {
		if wfArgs, ok := args[0].(REPLWorkflowArgs); ok {
			m.capturedArgs = &wfArgs
		}
	}
	return &mockWorkflowRun{id: options.ID}, nil
}

func (m *mockClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{}}, nil
}

func (m *mockClient) QueryWorkflow(_ context.Context, _ string, _ string, _ string, _ ...interface{}) (converter.EncodedValue, error) {
	return &mockEncodedValue{value: "[]"}, nil
}

func (m *mockClient) SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg interface{}) error {
	m.signalWorkflowID = workflowID
	m.signalCalls = append(m.signalCalls, mockSignalCall{SignalName: signalName, Arg: arg})
	if msg, ok := arg.(string); ok {
		m.signalMessage = msg
	}
	if sig, ok := arg.(MessageSignal); ok {
		m.signalMessage = sig.Message
		m.signalSenderID = sig.SenderID
	}
	return nil
}

// mockEncodedValue implements converter.EncodedValue for testing.
type mockEncodedValue struct {
	value string
}

func (m *mockEncodedValue) HasValue() bool { return true }

func (m *mockEncodedValue) Get(valuePtr interface{}) error {
	if sp, ok := valuePtr.(*string); ok {
		*sp = m.value
		return nil
	}
	return converter.ErrMetadataIsNotSet
}

type mockWorkflowRun struct {
	client.WorkflowRun
	id string
}

func (m *mockWorkflowRun) GetID() string { return m.id }

func TestStartWorkflowPropagatesIdentity(t *testing.T) {
	mockCli := &mockClient{}
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(mockWorker, rt, true, ms, nil, testSingleTenantWorkflowExecutor(t))

	ctx := temporalutil.WithClient(context.Background(), mockCli)
	workflowID, err := server.startWorkflow(ctx, "user@nvidia.com", "", "", "")
	if err != nil {
		t.Fatalf("startWorkflow: %v", err)
	}

	if got, want := mockCli.capturedIdentity, identity.ForUser("user@nvidia.com", workflowID).WithTenant(identity.TenantIdentity{
		TenantUUID: tenant.DefaultTenantUUID.String(),
		TenantID:   tenant.DefaultTenantID,
	}); got != want {
		t.Errorf("identity = %+v, want %+v", got, want)
	}
	createdBy, ok := mockCli.capturedSearchAttrs.GetKeyword(temporal.NewSearchAttributeKeyKeyword("CreatedBy"))
	if !ok {
		t.Fatal("CreatedBy search attribute missing")
	}
	if createdBy != "user@nvidia.com" {
		t.Errorf("CreatedBy = %q, want user@nvidia.com", createdBy)
	}
}

func TestStartWorkflowPropagatesTenantIdentity(t *testing.T) {
	mockCli := &mockClient{}
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(mockWorker, rt, true, ms, nil, testTenantWorkflowExecutor(t, workflowexec.ModeMulti))

	tenantUUID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	wantTenantIdentity := identity.TenantIdentity{
		TenantUUID: tenantUUID.String(),
		TenantID:   "tenant-a",
	}
	ctx := temporalutil.WithClient(context.Background(), mockCli)
	ctx = tenant.NewContext(ctx, makeTenantContext(tenantUUID, "tenant-a", ""))

	workflowID, err := server.startWorkflow(ctx, "user@nvidia.com", "", "", "")
	if err != nil {
		t.Fatalf("startWorkflow: %v", err)
	}

	physicalPrefix := "tenant-a:" + tenantUUID.String() + ":"
	if !strings.HasPrefix(workflowID, physicalPrefix) {
		t.Fatalf("workflow ID = %q, want prefix %q", workflowID, physicalPrefix)
	}
	logicalWorkflowID := strings.TrimPrefix(workflowID, physicalPrefix)
	want := identity.ForUser("user@nvidia.com", logicalWorkflowID).WithTenant(wantTenantIdentity)
	if got := mockCli.capturedIdentity; got != want {
		t.Errorf("identity = %+v, want %+v", got, want)
	}
	if got := mockCli.capturedTenantIdentity; got != wantTenantIdentity {
		t.Errorf("tenant identity = %+v, want %+v", got, wantTenantIdentity)
	}
}

// TestStartREPLHandler_InitialMessage tests the initial message sent to the REPL workflow
func TestStartREPLHandler_InitialMessage(t *testing.T) {
	mockCli := &mockClient{}
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(mockWorker, rt, false, ms, nil, testSingleTenantWorkflowExecutor(t))

	initialMessage := "print('hello world')"
	formData := url.Values{}
	formData.Set("initialMessage", initialMessage)

	req := httptest.NewRequest("POST", "/debug/repl", strings.NewReader(formData.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req = req.WithContext(temporalutil.WithClient(req.Context(), mockCli))
	w := httptest.NewRecorder()

	server.startREPLHandler(w, req)

	resp := w.Result()
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d, body: %s", resp.StatusCode, string(body))
	}
	if mockCli.signalMessage != initialMessage {
		t.Errorf("expected initialMessage to be sent, got: %q", mockCli.signalMessage)
	}
	if mockCli.signalWorkflowID == "" {
		t.Errorf("expected SignalWorkflow to be called with workflowID, got empty")
	}
	if len(mockCli.signalCalls) != 1 {
		t.Fatalf("expected 1 signal call, got %d", len(mockCli.signalCalls))
	}
	if mockCli.signalCalls[0].SignalName != "message_signal" {
		t.Errorf("expected signal on message_signal, got %q", mockCli.signalCalls[0].SignalName)
	}
	if mockCli.signalSenderID == "" {
		t.Error("expected sender ID to be captured in signal")
	}
	if got := w.Header().Get("HX-Redirect"); got == "" {
		t.Errorf("expected HX-Redirect header to be set, got empty")
	}
}

func TestSessionDetailHandlerTemporalUIBaseURL(t *testing.T) {
	tests := []struct {
		name          string
		tenantContext *tenant.TenantContext
		want          string
	}{
		{
			name: "uses tenant configuration",
			tenantContext: &tenant.TenantContext{
				TemporalUIBaseURL: "https://temporal.example.com/namespaces/maestro/",
			},
			want: "https://temporal.example.com/namespaces/maestro/",
		},
		{
			name: "uses empty path without tenant configuration",
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := &REPLServer{}
			req := httptest.NewRequest(http.MethodGet, "/debug/repl/repl-123", nil)
			req.SetPathValue("workflowID", "repl-123")
			if tt.tenantContext != nil {
				req = req.WithContext(tenant.NewContext(req.Context(), tt.tenantContext))
			}
			req = req.WithContext(rbac.ContextWithScopeChecker(req.Context(), func(_ context.Context, scope string) bool {
				return scope == rbac.ScopeSiteAdmin
			}))
			w := httptest.NewRecorder()

			server.sessionDetailHandler(w, req)

			resp := w.Result()
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read response body: %v", err)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want %d; body: %s", resp.StatusCode, http.StatusOK, body)
			}
			if want := `data-temporal-ui-base-path="` + tt.want + `"`; !strings.Contains(string(body), want) {
				t.Errorf("response body does not contain %q", want)
			}
		})
	}
}

func TestGetCompletionsHandler(t *testing.T) {
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(mockWorker, rt, false, ms, nil, testSingleTenantWorkflowExecutor(t))

	mockCli := &mockClient{}
	req := httptest.NewRequest("GET", "/debug/repl/test-workflow-id/completions", nil)
	req.SetPathValue("workflowID", "test-workflow-id")
	req = req.WithContext(temporalutil.WithClient(req.Context(), mockCli))
	w := httptest.NewRecorder()

	server.getCompletionsHandler(w, req)

	resp := w.Result()
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d, body: %s", resp.StatusCode, string(body))
	}

	contentType := resp.Header.Get("Content-Type")
	if contentType != "application/json" {
		t.Errorf("expected Content-Type application/json, got %s", contentType)
	}

	// Should return valid JSON array
	bodyStr := string(body)
	if !strings.HasPrefix(bodyStr, "[") || !strings.HasSuffix(bodyStr, "]") {
		t.Errorf("expected JSON array response, got: %s", bodyStr[:min(100, len(bodyStr))])
	}
}

func TestGetCompletionsHandler_MissingWorkflowID(t *testing.T) {
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(mockWorker, rt, false, ms, nil, testSingleTenantWorkflowExecutor(t))

	req := httptest.NewRequest("GET", "/debug/repl//completions", nil)
	w := httptest.NewRecorder()

	server.getCompletionsHandler(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", resp.StatusCode)
	}
}

func TestGetVariablesHandler_MissingWorkflowID(t *testing.T) {
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(mockWorker, rt, false, ms, nil, testSingleTenantWorkflowExecutor(t))

	req := httptest.NewRequest("GET", "/debug/repl//variables", nil)
	w := httptest.NewRecorder()

	server.getVariablesHandler(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", resp.StatusCode)
	}
}

// makeTenantContext constructs a TenantContext with a single selected tenant carrying the given ConfigTOML.
// Use a non-default value for tenantID to trigger MT isolation.
func makeTenantContext(tenantUUID uuid.UUID, tenantID string, configTOML string) *tenant.TenantContext {
	return &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
			tenantUUID: {ConfigTOML: configTOML},
		},
		TenantID: tenantID,
	}
}

// TestStartREPLHandler_ConfigTOMLFromTenantContext verifies that when the tenant context
// carries a ConfigTOML value it is forwarded to the workflow as REPLWorkflowArgs.ConfigTOML.
func TestStartREPLHandler_ConfigTOMLFromTenantContext(t *testing.T) {
	const wantTOML = "[module.command]\ndefault_timeout = \"1m\"\n"
	tenantUUID := uuid.New()

	mockCli := &mockClient{}
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	rb := RuntimeBuilder(func(_ string) (*scriptrt.Runtime, error) {
		return rt, nil
	})
	server := NewREPLServer(mockWorker, rt, false, ms, rb, testTenantWorkflowExecutor(t, workflowexec.ModeMulti))

	req := httptest.NewRequest("POST", "/debug/repl", nil)
	ctx := tenant.NewContext(req.Context(), makeTenantContext(tenantUUID, "pdx-prod", wantTOML))
	req = req.WithContext(temporalutil.WithClient(ctx, mockCli))
	w := httptest.NewRecorder()

	server.startREPLHandler(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}
	if mockCli.capturedArgs == nil {
		t.Fatal("expected ExecuteWorkflow to be called with REPLWorkflowArgs")
	}
	if mockCli.capturedArgs.ConfigTOML != wantTOML {
		t.Errorf("expected ConfigTOML = %q, got %q", wantTOML, mockCli.capturedArgs.ConfigTOML)
	}
	if !mockCli.capturedArgs.IsMTSession {
		t.Error("expected IsMTSession = true for non-default tenant with RuntimeBuilder")
	}
}

// TestStartREPLHandler_NoConfigTOMLWithoutRuntimeBuilder verifies that when no
// RuntimeBuilder is configured the workflow is started with an empty ConfigTOML,
// even when the tenant context carries one.
func TestStartREPLHandler_NoConfigTOMLWithoutRuntimeBuilder(t *testing.T) {
	tenantUUID := uuid.New()

	mockCli := &mockClient{}
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	// nil RuntimeBuilder — tenant TOML must not be forwarded to the workflow.
	server := NewREPLServer(mockWorker, rt, false, ms, nil, testTenantWorkflowExecutor(t, workflowexec.ModeMulti))

	req := httptest.NewRequest("POST", "/debug/repl", nil)
	ctx := tenant.NewContext(req.Context(), makeTenantContext(tenantUUID, "pdx-prod", "[module.command]\ndefault_timeout = \"1m\"\n"))
	req = req.WithContext(temporalutil.WithClient(ctx, mockCli))
	w := httptest.NewRecorder()

	server.startREPLHandler(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}
	if mockCli.capturedArgs == nil {
		t.Fatal("expected ExecuteWorkflow to be called")
	}
	if mockCli.capturedArgs.ConfigTOML != "" {
		t.Errorf("expected empty ConfigTOML when mc is nil, got %q", mockCli.capturedArgs.ConfigTOML)
	}
}
