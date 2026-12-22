// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/agentrelay"
	callhomev1 "github.com/dsx-ai-factory/remediation-orchestrator/sdk/agentrelay/callhome/v1"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestGeneratedRESTSelectsConnectionAndPreservesPagination(t *testing.T) {
	const pagination = `{"pageNumber":2,"pageSize":1,"total":3,"orderBy":"ID_ASC"}`
	for _, transport := range []string{"direct", "agent", "call-home"} {
		t.Run(transport, func(t *testing.T) {
			var calls, wrongCalls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/token" {
					fmt.Fprint(w, `{"access_token":"direct-token","expires_in":3600}`)
					return
				}
				calls.Add(1)
				if r.URL.Path != "/v2/org/ncx/nico/machine" || r.URL.Query().Get("siteId") != "caller-site" || r.URL.Query().Get("pageNumber") != "2" {
					t.Errorf("unexpected native request: %s", r.URL)
				}
				if r.URL.Query().Has("data_hall") {
					t.Error("routing argument was forwarded to NICo")
				}
				wantToken := "direct-token"
				if transport == "agent" {
					wantToken = "agent-token"
				}
				if r.Header.Get("Authorization") != "Bearer "+wantToken {
					t.Error("wrong transport credentials")
				}
				w.Header().Set("X-Pagination", pagination)
				fmt.Fprint(w, `[]`)
			}))
			defer upstream.Close()
			wrong := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wrongCalls.Add(1)
				http.Error(w, "unselected connection", http.StatusBadRequest)
			}))
			defer wrong.Close()

			cfg := validConfig()
			cfg.SSATokenURL = upstream.URL + "/token"
			cfg.DataHalls = []DataHallConfig{
				{Cluster: "wrong-hall", RESTBaseURL: wrong.URL},
				{Cluster: "selected-hall", RESTBaseURL: upstream.URL},
			}
			w := workertest.NewRecordingWorker()
			module, err := NewModule(&cfg, w)
			if err != nil {
				t.Fatal(err)
			}
			defer module.Close()
			selected := module.activities.halls[1].client
			dispatcher := &recordingCallHomeDispatcher{restResult: &callhomev1.RestResponse{StatusCode: 200, BodyJson: []byte(`[]`), PaginationHeader: pagination}}
			switch transport {
			case "agent":
				metrics, err := agentrelay.NewMetrics(noop.NewMeterProvider())
				if err != nil {
					t.Fatal(err)
				}
				executor, err := agentrelay.NewRESTExecutor(agentrelay.RESTConfig{NICoBaseURL: upstream.URL, Tokens: agentRelayTestTokenSource("agent-token"), Metrics: metrics})
				if err != nil {
					t.Fatal(err)
				}
				handler, err := agentrelay.NewRESTHandler(executor, slogt.New(t), metrics)
				if err != nil {
					t.Fatal(err)
				}
				server := httptest.NewServer(handler)
				defer server.Close()
				selected.agent = &agentRESTClient{endpoint: server.URL + "/v1/relay/rest", httpClient: server.Client()}
			case "call-home":
				selected.callHome = &callHomeRESTClient{dispatcher: dispatcher, cluster: "selected-hall", requestTimeout: time.Second}
			}

			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", module)))
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			tenantUUID := uuid.New()
			env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())})
			env.RegisterActivityWithOptions(w.Activities["nico/rest/get_all_machine"], activity.RegisterOptions{Name: "nico/rest/get_all_machine"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
				_, _, err := repl.Execute(`request = nico.rest.GetAllMachineRequest(siteId="caller-site", pageNumber=2, pageSize=1, orderBy="ID_ASC")
page = nico.rest.get_all_machine(request=request, data_hall="selected-hall")`)
				if err != nil {
					return err
				}
				value, _, err := repl.Execute(`page.pagination.page_number == 2 and page.pagination.has_next and page.pagination.total == 3 and request.siteId == "caller-site" and request.pageNumber == 2`)
				if err != nil {
					return err
				}
				if value.String() != "True" {
					return fmt.Errorf("pagination or request changed: %s", value)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if wrongCalls.Load() != 0 {
				t.Fatal("request reached the unselected connection")
			}
			if transport == "call-home" {
				if calls.Load() != 0 || dispatcher.restKey.TenantUUID != tenantUUID || dispatcher.restKey.SiteID != "selected-hall" {
					t.Fatalf("wrong Agent route: %+v", dispatcher.restKey)
				}
				if dispatcher.restRequest.GetPath() != "v2/org/ncx/nico/machine" || dispatcher.restRequest.GetQuery()["siteId"].GetValues()[0] != "caller-site" {
					t.Fatalf("native request changed: %+v", dispatcher.restRequest)
				}
			} else if calls.Load() != 1 {
				t.Fatalf("upstream calls=%d, want 1", calls.Load())
			}
		})
	}
}

func TestGeneratedRESTRejectsAmbiguousAndUnknownConnections(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); fmt.Fprint(w, `[]`) }))
	defer server.Close()
	cfg := validConfig()
	cfg.DataHalls = []DataHallConfig{{Cluster: "first", RESTBaseURL: server.URL}, {Cluster: "second", RESTBaseURL: server.URL}}
	w := workertest.NewRecordingWorker()
	module, err := NewModule(&cfg, w)
	if err != nil {
		t.Fatal(err)
	}
	defer module.Close()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", module)))
	for _, tc := range []struct{ argument, want string }{
		{``, "data_hall is required"},
		{`, data_hall="missing"`, "unknown data hall"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(w.Activities["nico/rest/get_all_machine"], activity.RegisterOptions{Name: "nico/rest/get_all_machine"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, _, err := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx)).Execute(`nico.rest.get_all_machine(request=nico.rest.GetAllMachineRequest()` + tc.argument + `)`)
				return err
			})
			if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error=%v, want %s", err, tc.want)
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatal("invalid route contacted NICo")
	}
}

func TestResolveRESTClientRejectsGRPCOnlyHall(t *testing.T) {
	a := &activities{halls: []dataHallEntry{{cluster: "grpc-only"}}}
	if _, err := a.resolveRESTClient("grpc-only"); err == nil || !strings.Contains(err.Error(), "REST client not configured") {
		t.Fatalf("resolve error=%v", err)
	}
}
