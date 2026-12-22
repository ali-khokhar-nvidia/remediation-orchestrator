// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package replserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const replTenantRunID = "tenant-a:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:repl_1"

type replTenantClient struct {
	client.Client
	queryCalls, signalCalls, describeCalls, historyCalls int
	describeErr                                          error
	legacyOwner                                          bool
	createdBy                                            string
}

func (c *replTenantClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.describeCalls++
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	// startWorkflow records the starting user as CreatedBy, which is
	// store.DefaultUser when auth is off.
	createdBy := c.createdBy
	if createdBy == "" {
		createdBy = store.DefaultUser
	}
	createdByPayload, err := json.Marshal(createdBy)
	if err != nil {
		return nil, err
	}
	attributes := map[string]*commonpb.Payload{"CreatedBy": {Data: createdByPayload}}
	if !c.legacyOwner {
		attributes[core.SearchAttributeTenantUUID] = &commonpb.Payload{Data: []byte(`"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"`)}
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: attributes},
	}}, nil
}

type emptyREPLHistory struct{ client.HistoryEventIterator }

func (emptyREPLHistory) HasNext() bool { return false }

func (c *replTenantClient) GetWorkflowHistory(context.Context, string, string, bool, enums.HistoryEventFilterType) client.HistoryEventIterator {
	c.historyCalls++
	return emptyREPLHistory{}
}

func (c *replTenantClient) QueryWorkflow(context.Context, string, string, string, ...interface{}) (converter.EncodedValue, error) {
	c.queryCalls++
	return replTenantValue{}, nil
}

type replTenantValue struct{}

func (replTenantValue) HasValue() bool { return true }
func (replTenantValue) Get(out interface{}) error {
	switch value := out.(type) {
	case *string:
		*value = `[]`
	case *[]ChatMessage:
		*value = []ChatMessage{}
	default:
		return converter.ErrMetadataIsNotSet
	}
	return nil
}

func (c *replTenantClient) SignalWorkflow(context.Context, string, string, string, interface{}) error {
	c.signalCalls++
	return nil
}

func TestREPLMissingSessionStatusByRoute(t *testing.T) {
	st := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(worker.NewMockWorker(), scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules()), false, st, nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))
	for _, endpoint := range []struct {
		name, method, path, body string
		want                     int
	}{
		{"state", http.MethodGet, "/debug/repl/missing/state", "", http.StatusNotFound},
		{"completions", http.MethodGet, "/debug/repl/missing/completions", "", http.StatusInternalServerError},
		{"module completions", http.MethodGet, "/debug/repl/missing/completions/maestro", "", http.StatusInternalServerError},
		{"variables", http.MethodGet, "/debug/repl/missing/variables", "", http.StatusInternalServerError},
		{"message", http.MethodPost, "/debug/repl/missing/message", "message=hi", http.StatusInternalServerError},
		{"cancel", http.MethodPost, "/debug/repl/missing/cancel", "messageId=cell-1", http.StatusInternalServerError},
		{"rename", http.MethodPut, "/debug/repl/missing/name", "session_name=after", http.StatusInternalServerError},
		{"cell analysis", http.MethodGet, "/api/v1/repl/debug?workflow_id=missing&cell_id=cell-1", "", http.StatusInternalServerError},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			fake := &replTenantClient{describeErr: serviceerror.NewNotFound("missing")}
			req := httptest.NewRequestWithContext(temporalutil.WithClient(t.Context(), fake), endpoint.method, endpoint.path, strings.NewReader(endpoint.body))
			if endpoint.body != "" {
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != endpoint.want || fake.describeCalls != 1 || fake.queryCalls+fake.signalCalls+fake.historyCalls != 0 {
				t.Fatalf("status = %d, want %d; describe = %d, query = %d, signal = %d, history = %d: %s", rec.Code, endpoint.want, fake.describeCalls, fake.queryCalls, fake.signalCalls, fake.historyCalls, rec.Body.String())
			}
		})
	}
}

func TestREPLSingleTenantQueriesCheckLegacyOwner(t *testing.T) {
	st := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(worker.NewMockWorker(), scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules()), false, st, nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))
	for _, endpoint := range []string{"completions", "completions/maestro", "variables"} {
		t.Run(endpoint, func(t *testing.T) {
			fake := &replTenantClient{legacyOwner: true}
			ctx := temporalutil.WithClient(t.Context(), fake)
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/debug/repl/missing/"+endpoint, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || fake.describeCalls != 1 || fake.queryCalls != 1 {
				t.Fatalf("status = %d, describe calls = %d, query calls = %d: %s", rec.Code, fake.describeCalls, fake.queryCalls, rec.Body.String())
			}
		})
	}
}

func TestREPLCellAnalysisOwnerReachesReplay(t *testing.T) {
	st := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(worker.NewMockWorker(), scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules()), false, st, nil, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))
	fake := &replTenantClient{}
	ctx := temporalutil.WithClient(t.Context(), fake)
	ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")}})
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/repl/debug?workflow_id="+url.QueryEscape(replTenantRunID)+"&cell_id=cell-1", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError || fake.describeCalls != 1 || fake.queryCalls != 1 || fake.historyCalls != 1 || !strings.Contains(rec.Body.String(), "history is empty") {
		t.Fatalf("status = %d, describe = %d, query = %d, history = %d: %s", rec.Code, fake.describeCalls, fake.queryCalls, fake.historyCalls, rec.Body.String())
	}
}

func TestREPLRunHTTPRespectsSelectedTenant(t *testing.T) {
	st := mockstore.NewMockStore(mockstore.MockStoreData{})
	server := NewREPLServer(worker.NewMockWorker(), scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules()), false, st, nil, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))
	for _, endpoint := range []struct{ name, method, path, body string }{
		{"state", http.MethodGet, "/debug/repl/" + replTenantRunID + "/state", ""},
		{"completions", http.MethodGet, "/debug/repl/" + replTenantRunID + "/completions", ""},
		{"module completions", http.MethodGet, "/debug/repl/" + replTenantRunID + "/completions/maestro", ""},
		{"variables", http.MethodGet, "/debug/repl/" + replTenantRunID + "/variables", ""},
		{"message", http.MethodPost, "/debug/repl/" + replTenantRunID + "/message", "message=hello"},
		{"cancel", http.MethodPost, "/debug/repl/" + replTenantRunID + "/cancel", "messageId=cell-1"},
		{"rename", http.MethodPut, "/debug/repl/" + replTenantRunID + "/name", "session_name=after"},
		{"cell analysis", http.MethodGet, "/api/v1/repl/debug?workflow_id=" + url.QueryEscape(replTenantRunID) + "&cell_id=cell-1", ""},
	} {
		for _, selected := range []struct {
			name string
			uuid uuid.UUID
			want int
		}{
			{"other", uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"), http.StatusNotFound},
			{"owner", uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), http.StatusOK},
		} {
			if selected.name == "owner" && (endpoint.name == "cell analysis" || endpoint.name == "rename") {
				continue
			}
			t.Run(endpoint.name+"/"+selected.name, func(t *testing.T) {
				fake := &replTenantClient{}
				ctx := temporalutil.WithClient(t.Context(), fake)
				ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected.uuid}})
				req := httptest.NewRequestWithContext(ctx, endpoint.method, endpoint.path, strings.NewReader(endpoint.body))
				req.Header.Set("X-Tenant-UUID", selected.uuid.String())
				if endpoint.body != "" {
					req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				}
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != selected.want {
					t.Fatalf("status = %d, want %d: %s", rec.Code, selected.want, rec.Body.String())
				}
				if selected.name == "other" && (fake.queryCalls != 0 || fake.signalCalls != 0) {
					t.Fatalf("cross-tenant operation: query=%d signal=%d", fake.queryCalls, fake.signalCalls)
				}
				if selected.name == "owner" && fake.queryCalls+fake.signalCalls != 1 {
					t.Fatalf("owner operation: query=%d signal=%d", fake.queryCalls, fake.signalCalls)
				}
			})
		}
	}
}

func TestREPLWritesRequireSessionOwner(t *testing.T) {
	for _, endpoint := range []struct{ name, method, path, body string }{
		{"message", http.MethodPost, "/debug/repl/" + replTenantRunID + "/message", "message=hello"},
		{"cancel", http.MethodPost, "/debug/repl/" + replTenantRunID + "/cancel", "messageId=cell-1"},
		{"rename", http.MethodPut, "/debug/repl/" + replTenantRunID + "/name", "session_name=after"},
	} {
		for _, caller := range []struct {
			name, email, createdBy string
			want                   int
		}{
			{"starter", "starter@example.com", "starter@example.com", http.StatusOK},
			{"other user", "other@example.com", "starter@example.com", http.StatusForbidden},
			{"auth off", "", store.DefaultUser, http.StatusOK},
		} {
			t.Run(endpoint.name+"/"+caller.name, func(t *testing.T) {
				fake := &replTenantClient{createdBy: caller.createdBy}
				ctx := temporalutil.WithClient(t.Context(), fake)
				ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")}})
				st := mockstore.NewMockStore(mockstore.MockStoreData{})
				if _, err := st.InsertREPLSession(ctx, replTenantRunID, "run-1", caller.createdBy, "", "", "before", time.Now()); err != nil {
					t.Fatal(err)
				}
				server := NewREPLServer(worker.NewMockWorker(), scriptrt.NewRuntimeWithModules(nil, scriptrt.NewModules()), false, st, nil, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
				mux := http.NewServeMux()
				server.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))
				if caller.email != "" {
					ctx = token.ContextWithClaims(ctx, &token.Claims{Email: caller.email})
				}
				req := httptest.NewRequestWithContext(ctx, endpoint.method, endpoint.path, strings.NewReader(endpoint.body))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				applied := fake.signalCalls == 1
				if endpoint.method == http.MethodPut {
					name, err := st.GetREPLSessionName(ctx, replTenantRunID)
					if err != nil {
						t.Fatal(err)
					}
					applied = name != nil && *name == "after"
				}
				if rec.Code != caller.want || applied != (caller.want == http.StatusOK) {
					t.Fatalf("status = %d, want %d; applied = %t: %s", rec.Code, caller.want, applied, rec.Body.String())
				}
				if caller.want == http.StatusForbidden && !strings.Contains(rec.Body.String(), "REPL session belongs to a different user") {
					t.Fatalf("body = %s", rec.Body.String())
				}
			})
		}
	}
}
