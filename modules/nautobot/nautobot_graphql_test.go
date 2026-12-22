// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func newTestRuntime(t *testing.T, logger *slog.Logger, modules *scriptrt.Modules) *scriptrt.Runtime {
	t.Helper()
	rt, err := scriptrt.NewRuntimeWithModules(logger, modules)
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

func TestGraphQLRequest(t *testing.T) {
	query := `query ($role: String!, $offset: Int!) { devices(role: $role, offset: $offset) { id name serial } }`
	variables := map[string]any{"role": `server"quoted`, "offset": 500}
	wantVariables, err := json.Marshal(variables)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/graphql/" {
			t.Errorf("request = %s %s, want POST /api/graphql/", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Token "+testToken {
			t.Error("request did not use the configured Nautobot token")
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", got)
		}
		var request graphqlArgs
		if decodeErr := json.NewDecoder(r.Body).Decode(&request); decodeErr != nil {
			t.Error(decodeErr)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if request.Query != query {
			t.Errorf("query = %q, want %q", request.Query, query)
		}
		gotVariables, encodeErr := json.Marshal(request.Variables)
		if encodeErr != nil || string(gotVariables) != string(wantVariables) {
			t.Errorf("variables = %s, want %s (error: %v)", gotVariables, wantVariables, encodeErr)
		}
		fmt.Fprint(w, `{"data":{"devices":[{"id":"device-1","name":"host-1","serial":"SERIAL-1"}]}}`)
	}))
	t.Cleanup(server.Close)
	m := newGraphQLTestModule(t, server.URL)
	result, err := m.activities.graphql(t.Context(), graphqlArgs{Query: query, Variables: variables})
	if err != nil {
		t.Fatalf("graphql() error = %v", err)
	}
	if got, want := string(result.Data), `{"devices":[{"id":"device-1","name":"host-1","serial":"SERIAL-1"}]}`; got != want {
		t.Errorf("data = %s, want %s", got, want)
	}
}

func TestLookupIDRequests(t *testing.T) {
	for _, field := range []string{"device", "nvlink_domains"} {
		t.Run(field, func(t *testing.T) {
			requests := make(chan graphqlArgs, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req graphqlArgs
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				requests <- req
				if field == "device" {
					fmt.Fprint(w, `{"data":{"device":{"name":"host"}}}`)
				} else {
					fmt.Fprint(w, `{"data":{"nvlink_domains":[{"name":"domain"}]}}`)
				}
			}))
			t.Cleanup(server.Close)
			a := newGraphQLTestModule(t, server.URL).activities
			var firstQuery string
			for i, id := range []string{"device-1", `opaque "id"\2`} {
				if field == "device" {
					result, err := a.dcimGet(t.Context(), dcimGetArgs{Id: id})
					if err != nil || result.Data.Device.Name != "host" {
						t.Fatalf("dcimGet = %+v, %v", result, err)
					}
				} else {
					result, err := a.getNvlinkDomain(t.Context(), GetNvlinkDomainArgs{Id: id})
					if err != nil || len(result.Data.NvlinkDomains) != 1 || result.Data.NvlinkDomains[0].Name != "domain" {
						t.Fatalf("getNvlinkDomain = %+v, %v", result, err)
					}
				}
				var req graphqlArgs
				select {
				case req = <-requests:
				default:
					t.Fatal("lookup sent no HTTP request")
				}
				if i == 0 {
					firstQuery = req.Query
				} else if req.Query != firstQuery {
					t.Errorf("query changed across IDs: %q vs %q", firstQuery, req.Query)
				}
				if field == "device" {
					if !strings.Contains(req.Query, "$id: ID!") || !strings.Contains(req.Query, "device(id: $id)") || req.Variables["id"] != id {
						t.Errorf("expected device lookup bound to %q, got %+v", id, req)
					}
				} else {
					ids, ok := req.Variables["ids"].([]any)
					if !strings.Contains(req.Query, "$ids: [String]") || !strings.Contains(req.Query, "nvlink_domains(id: $ids)") || !ok || len(ids) != 1 || ids[0] != id {
						t.Errorf("expected domain filter bound to [%q], got %+v", id, req)
					}
				}
			}
		})
	}
}

func TestGraphQLActivityValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		query   string
		wantErr string
	}{
		{name: "named query", query: `query Inventory { devices { id } }`},
		{name: "shorthand query", query: `{ devices { id } }`},
		{name: "comments", query: "# mutation and subscription are words in a comment\nquery { devices { id } }"},
		{name: "fragments", query: `fragment Identity on DeviceType { id } query Inventory { devices { ...Identity } }`},
		{name: "query named mutation", query: `query mutation { devices { id } }`},
		{name: "alias named mutation", query: `{ mutation: devices { id } }`},
		{name: "block string", query: `{ devices(name: """mutation { subscription }""") { id } }`},
		{name: "introspection", query: `{ __schema { types { name } } }`},
		{name: "server validates fields", query: `{ plugin_inventory { custom_field } }`},
		{name: "empty", wantErr: "exactly one query operation"},
		{name: "comment only", query: "# inventory", wantErr: "exactly one query operation"},
		{name: "fragment only", query: `fragment Identity on DeviceType { id }`, wantErr: "exactly one query operation"},
		{name: "malformed", query: `query { devices { id }`, wantErr: "invalid GraphQL query"},
		{name: "mutation", query: `mutation { update_device { id } }`, wantErr: "only GraphQL query operations are allowed"},
		{name: "subscription", query: `subscription { devices { id } }`, wantErr: "only GraphQL query operations are allowed"},
		{name: "multiple queries", query: `query First { devices { id } } query Second { devices { name } }`, wantErr: "exactly one query operation"},
		{name: "query and mutation", query: `query { devices { id } } mutation { update_device { id } }`, wantErr: "exactly one query operation"},
		{name: "query and subscription", query: `query { devices { id } } subscription { devices { id } }`, wantErr: "exactly one query operation"},
		{name: "schema definition", query: `type Query { devices: String }`, wantErr: "invalid GraphQL query"},
		{name: "token limit", query: `{ devices { ` + strings.Repeat("id ", 10_000) + `} }`, wantErr: "exceeded token limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				fmt.Fprint(w, `{"data":{"devices":[]}}`)
			}))
			t.Cleanup(server.Close)
			m := newGraphQLTestModule(t, server.URL)
			_, err := m.activities.graphql(t.Context(), graphqlArgs{Query: tc.query})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("graphql() error = %v, want %q", err, tc.wantErr)
				}
				var applicationError *temporal.ApplicationError
				if !errors.As(err, &applicationError) || !applicationError.NonRetryable() || applicationError.Type() != "InvalidArgument" {
					t.Fatalf("graphql() error = %v, want non-retryable InvalidArgument", err)
				}
				if got := requests.Load(); got != 0 {
					t.Fatalf("sent %d HTTP requests for a rejected query, want 0", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := requests.Load(); got != 1 {
				t.Fatalf("sent %d HTTP requests for an accepted query, want 1", got)
			}
		})
	}
}

func TestGraphQLActivityErrors(t *testing.T) {
	for _, tc := range []struct {
		name             string
		status           int
		body             string
		wantErr          string
		wantNonRetryable bool
	}{
		{name: "bad request", status: http.StatusBadRequest, body: `{"detail":"invalid variables"}`, wantErr: "400", wantNonRetryable: true},
		{name: "authentication", status: http.StatusUnauthorized, body: `{"detail":"unauthorized"}`, wantErr: "401", wantNonRetryable: true},
		{name: "permissions", status: http.StatusForbidden, body: `{"detail":"forbidden"}`, wantErr: "403", wantNonRetryable: true},
		{name: "missing endpoint", status: http.StatusNotFound, body: `not found`, wantErr: "404", wantNonRetryable: true},
		{name: "invalid input", status: http.StatusUnprocessableEntity, body: `invalid variables`, wantErr: "422", wantNonRetryable: true},
		{name: "request timeout", status: http.StatusRequestTimeout, body: `timed out`, wantErr: "408"},
		{name: "too early", status: http.StatusTooEarly, body: `try again`, wantErr: "425"},
		{name: "rate limit", status: http.StatusTooManyRequests, body: `slow down`, wantErr: "429"},
		{name: "server error", status: http.StatusInternalServerError, body: `unavailable`, wantErr: "500"},
		{name: "service unavailable", status: http.StatusServiceUnavailable, body: `unavailable`, wantErr: "503"},
		{name: "GraphQL error", status: http.StatusOK, body: `{"errors":[{"message":"Cannot query field unknown"}]}`, wantErr: "Cannot query field unknown", wantNonRetryable: true},
		{name: "partial data", status: http.StatusOK, body: `{"data":{"devices":[]},"errors":[{"message":"permission denied","path":["devices"]}]}`, wantErr: "permission denied", wantNonRetryable: true},
		{name: "unsupported operation", status: http.StatusOK, body: `{"errors":[{"message":"Mutations are not supported"}]}`, wantErr: "Mutations are not supported", wantNonRetryable: true},
		{name: "invalid JSON", status: http.StatusOK, body: `not JSON`, wantErr: "failed to unmarshal GraphQL response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			t.Cleanup(server.Close)
			m := newGraphQLTestModule(t, server.URL)
			_, err := m.activities.graphql(context.Background(), graphqlArgs{Query: "query { devices { id } }"})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("graphql() error = %v, want %q", err, tc.wantErr)
			}
			var applicationError *temporal.ApplicationError
			gotNonRetryable := errors.As(err, &applicationError) && applicationError.NonRetryable()
			if gotNonRetryable != tc.wantNonRetryable {
				t.Fatalf("graphql() non-retryable = %v, want %v (error: %v)", gotNonRetryable, tc.wantNonRetryable, err)
			}
		})
	}
}

func TestGraphQLTransportErrorRemainsRetryable(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	m := newGraphQLTestModule(t, server.URL)
	server.Close()
	_, err := m.activities.graphql(t.Context(), graphqlArgs{Query: "{ devices { id } }"})
	if err == nil || !strings.Contains(err.Error(), "failed to execute GraphQL request") {
		t.Fatalf("graphql() error = %v, want transport failure", err)
	}
	var applicationError *temporal.ApplicationError
	if errors.As(err, &applicationError) && applicationError.NonRetryable() {
		t.Fatalf("transport failure must remain retryable: %v", err)
	}
}

func TestGraphQLStarlark(t *testing.T) {
	for _, tc := range []struct {
		name        string
		body        string
		script      string
		wantErr     string
		noRequests  bool
		status      int
		retryStatus int
	}{
		{
			name: "nested data and integer precision across Temporal",
			body: `{"data":{"devices":[{"name":"host-1","location":null}],"count":9007199254740993,"enabled":true,"ratio":1.25}}`,
			script: `
def main():
    data = nautobot.graphql("query($offset: Int!) { devices(offset: $offset) { name } }", variables = {"offset": 0})
    if type(data) != "dict" or data["devices"][0]["name"] != "host-1":
        fail("nested GraphQL data was not returned as dictionaries and lists")
    if type(data["count"]) != "int" or data["count"] != 9007199254740993:
        fail("GraphQL integer lost precision")
    if data["devices"][0]["location"] != None or data["enabled"] != True or data["ratio"] != 1.25:
        fail("GraphQL scalar types changed")
`,
		},
		{
			name: "variables are optional",
			body: `{"data":{"devices":[]}}`,
			script: `
def main():
    data = nautobot.graphql(query = "query { devices { id } }")
    if data["devices"] != []:
        fail("empty inventory changed")
`,
		},
		{
			name: "GraphQL errors support maestro results",
			body: `{"data":{"devices":[]},"errors":[{"message":"permission denied"}]}`,
			script: `
def main():
    result = nautobot.graphql("query { devices { id } }", maestro = {"use_result": True})
    if not result.is_err() or "permission denied" not in str(result.error):
        fail("partial data was accepted instead of the GraphQL error")
`,
		},
		{
			name:    "GraphQL errors raise by default",
			body:    `{"errors":[{"message":"permission denied"}]}`,
			script:  "def main():\n    nautobot.graphql(\"query { devices { id } }\")\n",
			wantErr: "permission denied",
		},
		{
			name:   "HTTP errors support maestro results",
			status: http.StatusForbidden,
			body:   `{"detail":"forbidden"}`,
			script: `
def main():
    result = nautobot.graphql("{ devices { id } }", maestro = {"use_result": True})
    if not result.is_err() or "403" not in str(result.error):
        fail("HTTP error did not return a Result error")
`,
		},
		{
			name:    "HTTP errors raise by default",
			status:  http.StatusUnauthorized,
			body:    `{"detail":"unauthorized"}`,
			script:  "def main():\n    nautobot.graphql(\"{ devices { id } }\")\n",
			wantErr: "401",
		},
		{
			name:        "server failure retries and recovers",
			retryStatus: http.StatusServiceUnavailable,
			body:        `{"data":{"devices":[]}}`,
			script:      "def main():\n    nautobot.graphql(\"{ devices { id } }\")\n",
		},
		{
			name:        "rate limit retries and recovers",
			retryStatus: http.StatusTooManyRequests,
			body:        `{"data":{"devices":[]}}`,
			script:      "def main():\n    nautobot.graphql(\"{ devices { id } }\")\n",
		},
		{
			name:    "null data",
			body:    `{"data":null}`,
			script:  "def main():\n    nautobot.graphql(\"query { devices { id } }\")\n",
			wantErr: "data must be an object",
		},
		{
			name:       "validation errors support maestro results",
			noRequests: true,
			script: `
def main():
    result = nautobot.graphql("mutation { update_device { id } }", maestro = {"use_result": True})
    if not result.is_err() or "only GraphQL query operations are allowed" not in str(result.error):
        fail("query validation did not return a Result error")
`,
		},
		{
			name:       "validation errors raise by default",
			noRequests: true,
			script:     "def main():\n    nautobot.graphql(\"subscription { devices { id } }\")\n",
			wantErr:    "only GraphQL query operations are allowed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) == 1 && tc.retryStatus != 0 {
					http.Error(w, "temporary failure", tc.retryStatus)
					return
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				fmt.Fprint(w, tc.body)
			}))
			t.Cleanup(server.Close)
			m := newGraphQLTestModule(t, server.URL)
			rt := newTestRuntime(t, slogt.New(t), scriptrt.NewModules(
				scriptrt.WithModule("nautobot", m),
			))
			session, err := rt.LoadScript(&scriptrt.Script{Name: "graphql.star", Contents: tc.script})
			if err != nil {
				t.Fatal(err)
			}
			main, err := session.GetGlobal("main")
			if err != nil {
				t.Fatal(err)
			}
			suite := &testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(m.activities.graphql, activity.RegisterOptions{Name: "nautobot/graphql"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, executeErr := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
				return executeErr
			})
			err = env.GetWorkflowError()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("workflow error = %v, want %q", err, tc.wantErr)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			wantRequests := int32(1)
			if tc.noRequests {
				wantRequests = 0
			} else if tc.retryStatus != 0 {
				wantRequests = 2
			}
			if got := requests.Load(); got != wantRequests {
				t.Fatalf("sent %d HTTP requests, want %d", got, wantRequests)
			}
		})
	}
}

func TestGraphQLDocumentation(t *testing.T) {
	m := newGraphQLTestModule(t, "https://nautobot.example.com")
	rt := newTestRuntime(t, slogt.New(t), scriptrt.NewModules(
		scriptrt.WithModule("nautobot", m),
	))
	for _, tc := range []struct {
		name      string
		generator scriptrt.DocGenerator
	}{
		{name: "JSON", generator: scriptrt.JSONDocGenerator()},
		{name: "Markdown", generator: scriptrt.MarkdownDocGenerator()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			docs, err := scriptrt.GenerateModuleDocs(rt, tc.generator)
			if err != nil {
				t.Fatalf("failed to generate module docs: %v", err)
			}
			if !strings.Contains(docs, "graphql") || !strings.Contains(docs, "dict[any:any]") {
				t.Fatal("module docs must include the GraphQL binding and dictionary return type")
			}
		})
	}
}

func newGraphQLTestModule(t *testing.T, serverURL string) *Module {
	t.Helper()
	w := worker.NewMockWorker()
	m, err := NewModule(&ModuleConfig{URL: serverURL, Token: testToken}, w, mockstore.NewMockStore(mockstore.MockStoreData{}), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return m
}
