// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	enumspb "go.temporal.io/api/enums/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

type recordingAuthorizer struct {
	scopes []string
}

func TestAgentDetailFinishedUsage(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewAgentIndexStore(pool)
	mod := &Module{indexStore: store, logger: slogt.New(t)}
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})
	if err := store.InsertRun(ctx, AgentRunRow{WorkflowID: "usage", RunID: "run", AgentLabel: "usage", InitialPrompt: "test", Choices: []byte("{}"), Tools: []byte("[]"), Status: "COMPLETED", StartedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, status                     string
		input, output                    *int64
		model                            *string
		wantInput, wantOutput, wantModel string
	}{
		{"legacy", "COMPLETED", nil, nil, nil, "Unavailable", "Unavailable", "Unavailable"},
		{"known", "COMPLETED", ptr(int64(1240)), ptr(int64(287)), ptr("test-model"), "1240", "287", "test-model"},
		{"zero", "ERROR", ptr(int64(0)), ptr(int64(0)), nil, "0", "0", "Unavailable"},
		{"escaped", "TERMINATED", nil, nil, ptr("<img src=x>"), "Unavailable", "Unavailable", "&lt;img src=x&gt;"},
		{"running", "RUNNING", ptr(int64(12)), ptr(int64(3)), ptr("test-model"), "", "", ""},
	} {
		if _, err := pool.Exec(ctx, "UPDATE agent_runs SET status=$1, model=$2, tokens_input=$3, tokens_output=$4 WHERE workflow_id='usage'", tc.status, tc.model, tc.input, tc.output); err != nil {
			t.Fatal(err)
		}
		for _, partial := range []bool{false, true} {
			req := httptest.NewRequest(http.MethodGet, "/system/agents/usage?run_id=run", nil).WithContext(ctx)
			req.SetPathValue("workflowID", "usage")
			if partial {
				req.Header.Set("HX-Request", "true")
			}
			w := httptest.NewRecorder()
			mod.getAgentDetailHandler(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("status=%d: %s", w.Code, w.Body.String())
			}
			if tc.status == "RUNNING" {
				if strings.Contains(w.Body.String(), "Last model") {
					t.Fatal("running run shows final usage")
				}
				continue
			}
			for label, value := range map[string]string{"Last model": tc.wantModel, "Input tokens": tc.wantInput, "Output tokens": tc.wantOutput} {
				pattern := `<dt[^>]*>` + regexp.QuoteMeta(label) + `</dt>\s*<dd[^>]*>` + regexp.QuoteMeta(value) + `</dd>`
				if !regexp.MustCompile(pattern).MatchString(w.Body.String()) {
					t.Errorf("%s partial=%v: missing %s=%s", tc.name, partial, label, value)
				}
			}
			if strings.Contains(w.Body.String(), "<img src=x>") {
				t.Fatal("unescaped model HTML")
			}
		}
	}
}

func TestUIServiceUnavailablePreservesAPIResponses(t *testing.T) {
	mux := http.NewServeMux()
	(&Module{}).RegisterAuthorizedRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))
	for _, test := range []struct {
		name   string
		path   string
		header string
		value  string
		page   bool
	}{
		{name: "agent list", path: "/system/agents", page: true},
		{name: "agent detail", path: "/system/agents/example", page: true},
		{name: "dashboard", path: "/dashboards/agents", page: true},
		{name: "duration JSON API", path: "/dashboards/agents/duration_stats"},
		{name: "choice JSON API", path: "/dashboards/agents/choice_stats"},
		{name: "choice history JSON API", path: "/dashboards/agents/choice_over_time_stats"},
		{name: "HTMX", path: "/system/agents", header: "HX-Request", value: "true"},
		{name: "background fetch", path: "/system/agents", header: "Sec-Fetch-Dest", value: "empty"},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, test.path, nil)
			r.Header.Set("Accept", "text/html")
			r.Header.Set("Sec-Fetch-Dest", "document")
			if test.header != "" {
				r.Header.Set(test.header, test.value)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", w.Code)
			}
			if test.page {
				if w.Header().Get("Content-Type") != "text/html; charset=utf-8" || !strings.Contains(w.Body.String(), "Service unavailable.") || !strings.Contains(w.Body.String(), "Agent index store is not configured") {
					t.Fatalf("missing rendered 503 page with diagnostic: %s", w.Body.String())
				}
			} else if w.Header().Get("Content-Type") != "text/plain; charset=utf-8" || w.Body.String() != "Agent index store is not configured\n" {
				t.Fatalf("payload changed: headers=%v, body=%q", w.Header(), w.Body.String())
			}
		})
	}
}

func (a *recordingAuthorizer) Authorize(_ context.Context, scope string) error {
	a.scopes = append(a.scopes, scope)
	return &authz.ForbiddenError{Scope: scope}
}

func (a *recordingAuthorizer) IsEnforced() bool {
	return true
}

type recordedApprovalSignal struct {
	workflowID string
	runID      string
	signalName string
	arg        interface{}
}

type recordingApprovalClient struct {
	client.Client
	signals             []recordedApprovalSignal
	queries             []*client.QueryWorkflowWithOptionsRequest
	state               string
	queryErr            error
	rejected            bool
	signalErr           error
	queryContext        context.Context
	waitForCancellation bool
}

type approvalQueryValue string

func (v approvalQueryValue) HasValue() bool              { return true }
func (v approvalQueryValue) Get(value interface{}) error { return json.Unmarshal([]byte(v), value) }

func (c *recordingApprovalClient) QueryWorkflowWithOptions(ctx context.Context, request *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error) {
	c.queries = append(c.queries, request)
	c.queryContext = ctx
	if c.waitForCancellation {
		if _, ok := ctx.Deadline(); !ok && ctx.Err() == nil {
			return nil, errors.New("query has no deadline")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if c.queryErr != nil {
		return nil, c.queryErr
	}
	if c.rejected {
		return &client.QueryWorkflowWithOptionsResponse{QueryRejected: &querypb.QueryRejected{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}}, nil
	}
	return &client.QueryWorkflowWithOptionsResponse{QueryResult: approvalQueryValue(c.state)}, nil
}

func (c *recordingApprovalClient) SignalWorkflow(_ context.Context, workflowID, runID, signalName string, arg interface{}) error {
	c.signals = append(c.signals, recordedApprovalSignal{
		workflowID: workflowID,
		runID:      runID,
		signalName: signalName,
		arg:        arg,
	})
	return c.signalErr
}

func TestQueryAgentApprovalBoundsWait(t *testing.T) {
	for _, test := range []struct {
		name          string
		parentTimeout time.Duration
		cancelParent  bool
		wantWait      time.Duration
		wantErr       error
	}{
		{name: "unavailable worker", wantWait: 5 * time.Second, wantErr: context.DeadlineExceeded},
		{name: "earlier request deadline", parentTimeout: time.Second, wantWait: time.Second, wantErr: context.DeadlineExceeded},
		{name: "canceled request", cancelParent: true, wantErr: context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if test.parentTimeout != 0 {
					var deadlineCancel context.CancelFunc
					ctx, deadlineCancel = context.WithTimeout(ctx, test.parentTimeout)
					defer deadlineCancel()
				}
				if test.cancelParent {
					cancel()
				}
				c := &recordingApprovalClient{waitForCancellation: true}
				ctx = temporalutil.WithClient(ctx, c)
				start := time.Now()
				_, _, err := queryAgentApproval(ctx, "workflow", "run")
				if !errors.Is(err, test.wantErr) {
					t.Fatalf("error = %v, want %v", err, test.wantErr)
				}
				if elapsed := time.Since(start); elapsed != test.wantWait {
					t.Fatalf("query wait = %v, want %v", elapsed, test.wantWait)
				}
				if test.parentTimeout == 0 && !test.cancelParent && ctx.Err() != nil {
					t.Fatalf("query timeout canceled request: %v", ctx.Err())
				}
			})
		})
	}
}

func TestQueryAgentApprovalReleasesContextAfterSuccess(t *testing.T) {
	c := &recordingApprovalClient{state: `{"protocol_version":1}`}
	ctx := temporalutil.WithClient(t.Context(), c)
	if _, _, err := queryAgentApproval(ctx, "workflow", "run"); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(c.queryContext.Err(), context.Canceled) {
		t.Fatalf("query context error = %v, want cancellation", c.queryContext.Err())
	}
	if ctx.Err() != nil {
		t.Fatalf("successful query canceled request: %v", ctx.Err())
	}
}

func TestModuleRegisterAuthorizedRoutes(t *testing.T) {
	tests := []struct {
		name      string
		method    string
		path      string
		wantScope string
	}{
		{name: "agent list", method: http.MethodGet, path: "/system/agents", wantScope: rbac.ScopeWorkflowView},
		{name: "dashboard", method: http.MethodGet, path: "/dashboards/agents", wantScope: rbac.ScopeWorkflowView},
		{name: "duration stats", method: http.MethodGet, path: "/dashboards/agents/duration_stats", wantScope: rbac.ScopeWorkflowView},
		{name: "choice stats", method: http.MethodGet, path: "/dashboards/agents/choice_stats", wantScope: rbac.ScopeWorkflowView},
		{name: "choice over time stats", method: http.MethodGet, path: "/dashboards/agents/choice_over_time_stats", wantScope: rbac.ScopeWorkflowView},
		{name: "agent detail", method: http.MethodGet, path: "/system/agents/workflow-id", wantScope: rbac.ScopeWorkflowView},
		{name: "approve agent", method: http.MethodPost, path: "/system/agents/workflow-id/approve", wantScope: rbac.ScopeWorkflowAdmin},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mux := http.NewServeMux()
			authorizer := &recordingAuthorizer{}
			authMux := authz.NewAuthorizedMux(router.WithRouteTags(mux), authorizer)
			(&Module{}).RegisterAuthorizedRoutes(authMux)

			response := httptest.NewRecorder()
			mux.ServeHTTP(response, httptest.NewRequest(test.method, test.path, nil))

			if response.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want %d", response.Code, http.StatusForbidden)
			}
			if len(authorizer.scopes) != 1 {
				t.Fatalf("Authorize calls = %d, want 1", len(authorizer.scopes))
			}
			if authorizer.scopes[0] != test.wantScope {
				t.Errorf("scope = %q, want %q", authorizer.scopes[0], test.wantScope)
			}
		})
	}
}

func TestAgentDetailApprovalControlsRequireWorkflowAdmin(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewAgentIndexStore(pool)
	mod := &Module{indexStore: store, logger: slogt.New(t)}
	tenantUUID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	insertAgentRun(t, pool, tenantUUID, AgentRunRow{
		WorkflowID:         "approval-workflow",
		RunID:              "approval-run",
		AgentLabel:         "test-agent",
		InitialPrompt:      "test prompt",
		Choices:            []byte("{}"),
		Tools:              []byte("[]"),
		Status:             "RUNNING",
		WaitingForApproval: false,
		StartedAt:          time.Now().UTC(),
		IndexedByVersion:   AgentIndexerVersion,
		CreatedAt:          time.Now().UTC(),
	})

	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantUUID}})
	if err := store.InsertMessage(ctx, "approval-workflow", "approval-run", 1, 1, "assistant", "stale_indexed_code()"); err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name         string
		canAdmin     bool
		wantControls bool
		state        string
		queryErr     error
		rejected     bool
	}{
		{name: "admin sees live proposal", canAdmin: true, wantControls: true, state: `{"protocol_version":1,"pending":{"call_id":"live-call-token","tool_name":"bash","code":"live_exact_code()","iteration":2}}`},
		{name: "legacy admin sees live proposal", canAdmin: true, wantControls: true, state: `{"protocol_version":0,"pending":{"tool_name":"bash","code":"live_exact_code()","iteration":2}}`},
		{name: "query unavailable preserves history", canAdmin: true, queryErr: errors.New("query unavailable")},
		{name: "query timeout preserves history", canAdmin: true, queryErr: context.DeadlineExceeded},
		{name: "closed run hides controls", canAdmin: true, rejected: true},
		{name: "no pending proposal hides controls", canAdmin: true, state: `{"protocol_version":1}`},
		{name: "unknown protocol hides controls", canAdmin: true, state: `{"protocol_version":2,"pending":{"call_id":"live-call-token","code":"live_exact_code()"}}`},
		{name: "viewer does not see approval controls", state: `{"protocol_version":1,"pending":{"call_id":"live-call-token","code":"live_exact_code()"}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantUUID}})
			ctx = temporalutil.WithClient(ctx, &recordingApprovalClient{state: test.state, queryErr: test.queryErr, rejected: test.rejected})
			ctx = rbac.ContextWithScopeChecker(ctx, func(_ context.Context, scope string) bool {
				return test.canAdmin && scope == rbac.ScopeWorkflowAdmin
			})
			req := httptest.NewRequest(http.MethodGet, "/system/agents/approval-workflow?run_id=approval-run", nil).WithContext(ctx)
			req.SetPathValue("workflowID", "approval-workflow")
			response := httptest.NewRecorder()

			mod.getAgentDetailHandler(response, req)

			if response.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
			}
			hasControls := strings.Contains(response.Body.String(), "sendApproval('approve')")
			if hasControls != test.wantControls {
				t.Errorf("approval controls present = %t, want %t", hasControls, test.wantControls)
			}
			body := response.Body.String()
			if test.queryErr != nil && !strings.Contains(body, "Approval is temporarily unavailable") {
				t.Error("approval unavailable message missing")
			}
			if !strings.Contains(body, "stale_indexed_code()") {
				t.Error("indexed conversation history missing")
			}
			if test.wantControls && !strings.Contains(body, "live_exact_code()") {
				t.Error("live proposal code missing")
			}
			if test.wantControls && strings.Contains(test.state, `"protocol_version":1`) && !strings.Contains(body, `data-approval-call-id="live-call-token"`) {
				t.Error("live proposal token missing")
			}
			if !strings.Contains(body, "call_id") {
				t.Error("approval submission omits call_id")
			}
		})
	}
}

func TestSendApprovalHandlerScopesSignalsToTenantOwnedRun(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewAgentIndexStore(pool)
	mod := &Module{indexStore: store, logger: slogt.New(t)}
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	startedAt := time.Now().UTC()

	for _, run := range []struct {
		tenantUUID uuid.UUID
		workflowID string
		runID      string
	}{
		{tenantUUID: tenantA, workflowID: "shared-workflow", runID: "tenant-a-run"},
		{tenantUUID: tenantA, workflowID: "other-workflow", runID: "tenant-a-other-workflow"},
		{tenantUUID: tenantB, workflowID: "shared-workflow", runID: "tenant-b-run"},
	} {
		insertAgentRun(t, pool, run.tenantUUID, AgentRunRow{
			WorkflowID:         run.workflowID,
			RunID:              run.runID,
			AgentLabel:         "test-agent",
			InitialPrompt:      "test prompt",
			Choices:            []byte("{}"),
			Tools:              []byte("[]"),
			Status:             "RUNNING",
			WaitingForApproval: true,
			StartedAt:          startedAt,
			IndexedByVersion:   AgentIndexerVersion,
			CreatedAt:          startedAt,
		})
	}

	sendRequest := func(t *testing.T, workflowID string, values url.Values, overrides ...*recordingApprovalClient) (*httptest.ResponseRecorder, *recordingApprovalClient) {
		t.Helper()
		temporalClient := &recordingApprovalClient{state: `{"protocol_version":1,"pending":{"call_id":"pending-call","tool_name":"bash","code":"run()"}}`}
		if len(overrides) != 0 {
			temporalClient = overrides[0]
		}
		ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantA}})
		ctx = temporalutil.WithClient(ctx, temporalClient)
		req := httptest.NewRequest(http.MethodPost, "/system/agents/"+workflowID+"/approve", strings.NewReader(values.Encode())).WithContext(ctx)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetPathValue("workflowID", workflowID)
		response := httptest.NewRecorder()
		mod.sendApprovalHandler(response, req)
		return response, temporalClient
	}

	t.Run("signals the exact tenant-owned run", func(t *testing.T) {
		response, temporalClient := sendRequest(t, "shared-workflow", url.Values{
			"decision": {"approve"},
			"run_id":   {"tenant-a-run"},
			"call_id":  {"pending-call"},
		})
		if response.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
		}
		if len(temporalClient.signals) != 1 {
			t.Fatalf("SignalWorkflow calls = %d, want 1", len(temporalClient.signals))
		}
		got := temporalClient.signals[0]
		if got.workflowID != "shared-workflow" || got.runID != "tenant-a-run" || got.signalName != "approve-deny-call" {
			t.Fatalf("SignalWorkflow call = %+v, want exact tenant-owned run approval", got)
		}
		payload, err := json.Marshal(got.arg)
		if err != nil {
			t.Fatal(err)
		}
		var decision map[string]string
		if err := json.Unmarshal(payload, &decision); err != nil {
			t.Fatal(err)
		}
		if decision["call_id"] != "pending-call" || decision["decision"] != "approve" {
			t.Fatalf("signal payload = %s", payload)
		}
		if len(temporalClient.queries) != 1 {
			t.Fatalf("query count = %d", len(temporalClient.queries))
		}
		query := temporalClient.queries[0]
		if query.WorkflowID != "shared-workflow" || query.RunID != "tenant-a-run" || query.QueryType != "agent-approval-state" || query.QueryRejectCondition != enumspb.QUERY_REJECT_CONDITION_NOT_OPEN {
			t.Fatalf("query = %+v", query)
		}
	})

	for _, test := range []struct {
		name       string
		state      string
		callID     string
		decision   string
		queryErr   error
		signalErr  error
		rejected   bool
		wantStatus int
		legacy     bool
	}{
		{name: "legacy approval explicitly queried", state: `{"protocol_version":0,"pending":{"code":"run()"}}`, decision: "deny", wantStatus: 200, legacy: true},
		{name: "missing call ID", state: `{"protocol_version":1,"pending":{"call_id":"pending-call"}}`, decision: "approve", wantStatus: 400},
		{name: "stale call ID", state: `{"protocol_version":1,"pending":{"call_id":"pending-call"}}`, callID: "old-call", decision: "approve", wantStatus: 409},
		{name: "not pending", state: `{"protocol_version":1}`, callID: "pending-call", decision: "approve", wantStatus: 409},
		{name: "closed with pending state", state: `{"protocol_version":1,"pending":{"call_id":"pending-call"}}`, callID: "pending-call", decision: "approve", rejected: true, wantStatus: 409},
		{name: "query unavailable", queryErr: errors.New("query unavailable"), callID: "pending-call", decision: "approve", wantStatus: 503},
		{name: "query timeout sends no signal", queryErr: context.DeadlineExceeded, callID: "pending-call", decision: "approve", wantStatus: 503},
		{name: "missing query during mixed rollout", queryErr: errors.New("unknown query type"), decision: "approve", wantStatus: 503},
		{name: "malformed query result", state: `not json`, callID: "pending-call", decision: "approve", wantStatus: 503},
		{name: "unrecognized protocol", state: `{"protocol_version":2,"pending":{"call_id":"pending-call"}}`, callID: "pending-call", decision: "approve", wantStatus: 503},
		{name: "missing protocol must not infer legacy", state: `{"pending":{"code":"run()"}}`, decision: "approve", wantStatus: 503},
		{name: "bound proposal missing call ID", state: `{"protocol_version":1,"pending":{"code":"run()"}}`, callID: "pending-call", decision: "approve", wantStatus: 503},
		{name: "legacy without pending", state: `{"protocol_version":0}`, decision: "approve", wantStatus: 409},
		{name: "invalid decision", decision: "accept", wantStatus: 400},
		{name: "signal backend unavailable", state: `{"protocol_version":1,"pending":{"call_id":"pending-call"}}`, callID: "pending-call", decision: "approve", signalErr: errors.New("backend unavailable"), wantStatus: 503},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &recordingApprovalClient{state: test.state, queryErr: test.queryErr, rejected: test.rejected, signalErr: test.signalErr}
			response, _ := sendRequest(t, "shared-workflow", url.Values{"decision": {test.decision}, "run_id": {"tenant-a-run"}, "call_id": {test.callID}}, c)
			if response.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d: %s", response.Code, test.wantStatus, response.Body.String())
			}
			if test.legacy {
				if len(c.signals) != 1 || c.signals[0].signalName != approveOrDenySignalName || c.signals[0].arg != "deny" {
					t.Fatalf("legacy signals = %+v", c.signals)
				}
			} else if test.signalErr == nil && len(c.signals) != 0 {
				t.Fatalf("unexpected signals: %+v", c.signals)
			}
		})
	}

	for _, test := range []struct {
		name       string
		workflowID string
		runID      string
		wantStatus int
	}{
		{name: "rejects another tenant's run", workflowID: "shared-workflow", runID: "tenant-b-run", wantStatus: http.StatusNotFound},
		{name: "rejects a workflow and run mismatch", workflowID: "other-workflow", runID: "tenant-a-run", wantStatus: http.StatusNotFound},
		{name: "rejects a nonexistent run", workflowID: "shared-workflow", runID: "missing-run", wantStatus: http.StatusNotFound},
		{name: "requires a run ID", workflowID: "shared-workflow", runID: "", wantStatus: http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			response, temporalClient := sendRequest(t, test.workflowID, url.Values{
				"decision": {"approve"},
				"run_id":   {test.runID},
			})
			if response.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d: %s", response.Code, test.wantStatus, response.Body.String())
			}
			if len(temporalClient.signals) != 0 {
				t.Fatalf("SignalWorkflow calls = %d, want 0", len(temporalClient.signals))
			}
			if len(temporalClient.queries) != 0 {
				t.Fatalf("queries for inaccessible run = %d, want 0", len(temporalClient.queries))
			}
		})
	}
}

func TestRenderAgentMessageUsesSafeMarkdown(t *testing.T) {
	for _, input := range []string{`<img src=x onerror=alert(1)>`, `[click](javascript:alert%281%29)`, `<script>alert(1)</script>`} {
		rendered, err := renderAgentMessage(input)
		if err != nil {
			t.Fatal(err)
		}
		for _, forbidden := range []string{`<img`, `<script`, `href="javascript:`} {
			if strings.Contains(string(rendered), forbidden) {
				t.Errorf("active content %q in %s", forbidden, rendered)
			}
		}
	}
	rendered, err := renderAgentMessage("**agent response**")
	if err != nil || !strings.Contains(string(rendered), "<strong>agent response</strong>") {
		t.Fatalf("normal message = %s, error = %v", rendered, err)
	}
}

func TestIterationsTimelineEscapesEventType(t *testing.T) {
	rendered := string(iterationsTimelineFormatter(TimelineData{
		Iterations:  []IterationSummary{{ToolName: "choose"}},
		FinalChoice: `"><img src=x onerror=alert(1)>`,
	}))
	if !strings.Contains(rendered, "<timeline-event") {
		t.Fatalf("no timeline event in %s", rendered)
	}
	if strings.Contains(rendered, "<img") {
		t.Errorf("choice injected markup into %s", rendered)
	}
	if !strings.Contains(rendered, `event-type="&#34;&gt;&lt;img src=x onerror=alert(1)&gt;"`) {
		t.Errorf("timeline event does not carry the escaped choice: %s", rendered)
	}
}
