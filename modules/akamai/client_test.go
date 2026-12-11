// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package akamai

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func testClient(f roundTripFunc) *apiClient {
	return &apiClient{config: (ModuleConfig{Token: "test-token"}).WithDefaults(), http: &http.Client{Transport: f, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func response(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func errorType(t *testing.T, err error, want string) {
	t.Helper()
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != want {
		t.Fatalf("error = %v, want application error %s", err, want)
	}
}

const (
	instanceJSON = `{"id":42,"label":"worker","region":"us-east","status":"running","host_uuid":"host","lke_cluster_id":7}`
	nodeJSON     = `{"id":"7-opaque","instance_id":42,"pool_id":9,"status":"ready"}`
	ticketJSON   = `{"id":12,"summary":"GPU fault","description":"diagnostics","status":"open","updated":"2026-10-01T10:00:00","opened":"2026-10-01T09:00:00","closed":null,"closable":true,"entity":{"id":42,"type":"linode"},"severity":"moderate","attachments":["evidence.txt"]}`
)

func TestIdentityParsing(t *testing.T) {
	for _, s := range []string{"x/y", "x\\y", ".", "..", "x\x00y", ""} {
		if validNodeID(s) {
			t.Fatalf("unsafe node ID accepted: %q", s)
		}
	}
	if !validNodeID("7-opaque:node") {
		t.Fatal("opaque node ID rejected")
	}
	if _, e := positiveID(starlark.String("42")); e == nil {
		t.Fatal("endpoint accepted string ID")
	}
}

func TestRequestContracts(t *testing.T) {
	config := int64(17)
	severity := int64(2)
	for _, tc := range []struct {
		r                  request
		method, path, body string
	}{
		{request{Action: "get_instance", InstanceID: 42}, "GET", "/v4/linode/instances/42", ""},
		{request{Action: "get_lke_node", ClusterID: 7, NodeID: "opaque:worker"}, "GET", "/v4/lke/clusters/7/nodes/opaque:worker", ""},
		{request{Action: "reboot_instance", InstanceID: 42, ConfigID: &config}, "POST", "/v4/linode/instances/42/reboot", `{"config_id":17}`},
		{request{Action: "start_instance", InstanceID: 42}, "POST", "/v4/linode/instances/42/boot", `{}`},
		{request{Action: "stop_instance", InstanceID: 42}, "POST", "/v4/linode/instances/42/shutdown", `{}`},
		{request{Action: "recycle_lke_node", ClusterID: 7, NodeID: "7-opaque", InstanceID: 42}, "POST", "/v4/lke/clusters/7/nodes/7-opaque/recycle", `{}`},
		{request{Action: "create_support_ticket", InstanceID: 42, Summary: "GPU fault", Description: "details", Severity: &severity}, "POST", "/v4/support/tickets", `{"description":"details","linode_id":42,"request_type":"service_issue","severity":2,"summary":"GPU fault"}`},
	} {
		t.Run(tc.r.Action, func(t *testing.T) {
			c := testClient(func(r *http.Request) (*http.Response, error) {
				if r.Method != tc.method || r.URL.RequestURI() != tc.path {
					t.Errorf("request = %s %s", r.Method, r.URL.RequestURI())
				}
				if r.URL.Scheme != "https" || r.URL.Host != "api.linode.com" || r.Header.Get("Authorization") != "Bearer test-token" {
					t.Error("unexpected origin/authentication")
				}
				var b []byte
				if r.Body != nil {
					b, _ = io.ReadAll(r.Body)
				}
				if string(b) != tc.body {
					t.Errorf("body = %s, want %s", b, tc.body)
				}
				body := "{}"
				switch tc.r.Action {
				case "get_instance":
					body = instanceJSON
				case "get_lke_node":
					body = strings.ReplaceAll(nodeJSON, "7-opaque", "opaque:worker")
				case "create_support_ticket":
					body = ticketJSON
				}
				return response(200, body), nil
			})
			if _, e := c.attempt(context.Background(), tc.r); e != nil {
				t.Fatal(e)
			}
		})
	}
}

func TestValidationBeforeHTTP(t *testing.T) {
	for _, r := range []request{
		{Action: "get_instance"},
		{Action: "get_lke_node", ClusterID: 1, NodeID: "../x"},
		{Action: "list_lke_node_pools", ClusterID: 7, Page: 1, PageSize: 24},
		{Action: "list_lke_node_pools", ClusterID: 7, Page: 1, PageSize: 501},
		{Action: "create_support_ticket", InstanceID: 42, ClusterID: 7, Summary: "x", Description: "y"},
		{Action: "create_support_ticket", Summary: "x", Description: "y"},
		{Action: "create_support_ticket", InstanceID: 42, Summary: strings.Repeat("x", 65), Description: "y"},
	} {
		c := testClient(func(*http.Request) (*http.Response, error) { t.Fatal("invalid input reached HTTP"); return nil, nil })
		_, e := c.attempt(context.Background(), r)
		errorType(t, e, "InvalidArgument")
	}
	if !textLength(strings.Repeat("é", 64), 1, 64) {
		t.Fatal("UTF-8 character count uses bytes")
	}
}

func TestReadAndWriteFailures(t *testing.T) {
	for _, tc := range []struct {
		status      int
		read, write string
	}{
		{201, "ProviderContractError", ""},
		{202, "ProviderContractError", ""},
		{204, "ProviderContractError", ""},
		{401, "PermissionDenied", "PermissionDenied"},
		{403, "PermissionDenied", "PermissionDenied"},
		{404, "NotFound", "NotFound"},
		{429, "RateLimited", "RateLimited"},
		{500, "ProviderUnavailable", "SubmissionUnknown"},
		{503, "ProviderUnavailable", "SubmissionUnknown"},
		{302, "ProviderRejected", "ProviderRejected"},
		{400, "ProviderRejected", "ProviderRejected"},
	} {
		for _, mutation := range []bool{false, true} {
			action, want := "get_instance", tc.read
			if mutation {
				action, want = "reboot_instance", tc.write
			}
			calls := 0
			c := testClient(func(*http.Request) (*http.Response, error) {
				calls++
				body := "secret provider body"
				if tc.status >= 200 && tc.status < 300 {
					body = "{}"
				}
				r := response(tc.status, body)
				r.Header.Set("Retry-After", "30")
				return r, nil
			})
			_, e := c.attempt(context.Background(), request{Action: action, InstanceID: 42})
			if want == "" {
				if e != nil {
					t.Fatal(e)
				}
				if calls != 1 {
					t.Fatal("write retried")
				}
				continue
			}
			errorType(t, e, want)
			if calls != 1 || strings.Contains(e.Error(), "secret") {
				t.Fatal("retried or leaked provider body")
			}
		}
	}
	for _, action := range []string{"get_instance", "reboot_instance"} {
		c := testClient(func(*http.Request) (*http.Response, error) { return nil, errors.New("secret transport details") })
		_, e := c.attempt(context.Background(), request{Action: action, InstanceID: 42})
		want := "ProviderUnavailable"
		if action != "get_instance" {
			want = "SubmissionUnknown"
		}
		errorType(t, e, want)
		if strings.Contains(e.Error(), "secret") {
			t.Fatal("transport details leaked")
		}
	}
}

func TestResponseValidationAndLimits(t *testing.T) {
	for _, tc := range []struct {
		r          request
		body, want string
	}{
		{request{Action: "get_instance", InstanceID: 42}, `null`, "ProviderContractError"},
		{request{Action: "get_instance", InstanceID: 43}, instanceJSON, "ProviderContractError"},
		{request{Action: "get_instance", InstanceID: 42}, `{"id":42}`, "ProviderContractError"},
		{request{Action: "get_instance", InstanceID: 42}, strings.Repeat("x", maxJSONBytes+1), "ResponseTooLarge"},
		{request{Action: "list_lke_node_pools", ClusterID: 7, Page: 1, PageSize: 100}, `{"data":[],"page":1,"pages":0}`, "ProviderContractError"},
		{request{Action: "list_lke_node_pools", ClusterID: 7, Page: 1, PageSize: 100}, `{"data":null,"page":1,"pages":0,"results":0}`, "ProviderContractError"},
		{request{Action: "create_support_ticket", InstanceID: 42, Summary: "x", Description: "y"}, `{}`, "AcceptedUnresolved"},
		{request{Action: "reboot_instance", InstanceID: 42}, `garbage`, "AcceptedUnresolved"},
	} {
		c := testClient(func(*http.Request) (*http.Response, error) { return response(200, tc.body), nil })
		_, e := c.attempt(context.Background(), tc.r)
		errorType(t, e, tc.want)
	}
	c := testClient(func(*http.Request) (*http.Response, error) {
		return response(200, strings.ReplaceAll(instanceJSON, "running", "future_status")), nil
	})
	v, e := c.attempt(context.Background(), request{Action: "get_instance", InstanceID: 42})
	if e != nil || v.Instance.Status != "future_status" {
		t.Fatalf("unknown status rejected: %v", e)
	}
	e = checkResultSize(&result{Ticket: &Ticket{Description: strings.Repeat("x", maxResultBytes)}})
	errorType(t, e, "ResponseTooLarge")
	for _, b := range []string{"", `{}`} {
		v, e := decodeResponse(request{Action: "reboot_instance", InstanceID: 42}, []byte(b))
		if e != nil || v.Receipt.InstanceID == nil || *v.Receipt.InstanceID != 42 {
			t.Fatalf("empty acknowledgement rejected: %v", e)
		}
	}
}

func TestCreateTicketResponseEntity(t *testing.T) {
	r := request{Action: "create_support_ticket", InstanceID: 42, Summary: "fault", Description: "evidence"}
	for _, tc := range []struct {
		name, body string
		wantErr    bool
	}{
		{"omitted", `{"id":12}`, false},
		{"null", `{"id":12,"entity":null}`, false},
		{"matching", `{"id":12,"entity":{"id":42,"type":"linode"}}`, false},
		{"mismatched", `{"id":12,"entity":{"id":43,"type":"linode"}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(func(*http.Request) (*http.Response, error) { return response(200, tc.body), nil })
			v, err := c.attempt(context.Background(), r)
			if tc.wantErr {
				errorType(t, err, "AcceptedUnresolved")
				return
			}
			if err != nil || v == nil || v.Ticket == nil || v.Ticket.ID != 12 {
				t.Fatalf("ticket = %+v, error = %v", v, err)
			}
		})
	}
}

func TestRetryAfterAndTransport(t *testing.T) {
	now := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		s    string
		want time.Duration
	}{{"30", 30 * time.Second}, {"bad", 0}, {"-1", 0}, {now.Add(time.Minute).Format(http.TimeFormat), time.Minute}} {
		if got := retryDelay(tc.s, now); got != tc.want {
			t.Fatalf("Retry-After %q = %s", tc.s, got)
		}
	}
	if got := retryDelayForAttempt(context.Background(), request{PollInterval: 5 * time.Minute}, "1"); got != 5*time.Minute {
		t.Fatalf("wait retry delay = %s", got)
	}
	c := newAPIClient((ModuleConfig{Token: "test"}).WithDefaults())
	if c.http.CheckRedirect(&http.Request{}, nil) != http.ErrUseLastResponse {
		t.Fatal("redirects enabled")
	}
	// Integration against a local redirect proves credentials do not reach a second origin.
	leaked := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked = true }))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, http.StatusFound) }))
	defer origin.Close()
	req, _ := http.NewRequest("GET", origin.URL, nil)
	req.Header.Set("Authorization", "Bearer test")
	resp, e := c.http.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	resp.Body.Close()
	if leaked || resp.StatusCode != 302 {
		t.Fatal("redirect followed")
	}
}

func TestNullableFields(t *testing.T) {
	v, e := decodeResponse(request{Action: "get_instance", InstanceID: 42}, []byte(strings.ReplaceAll(instanceJSON, "7}", "null}")))
	if e != nil || v.Instance.LKEClusterID != nil {
		t.Fatalf("nullable membership = %+v %v", v, e)
	}
	if reflect.TypeOf(v.Instance.Attrs()["lke_cluster_id"]) == nil {
		t.Fatal("optional attribute omitted")
	}
}

func TestWaitForClosedTicket(t *testing.T) {
	for _, status := range []string{"open", "closed"} {
		t.Run(status, func(t *testing.T) {
			c := testClient(func(*http.Request) (*http.Response, error) {
				return response(http.StatusOK, strings.Replace(ticketJSON, `"status":"open"`, `"status":"`+status+`"`, 1)), nil
			})
			v, err := c.waitForState(context.Background(), request{Action: "get_support_ticket", TicketID: 12, State: "closed"})
			if status == "open" {
				errorType(t, err, "NotReady")
				return
			}
			if err != nil || v.Ticket.Status != "closed" {
				t.Fatalf("closed ticket = %+v, error = %v", v, err)
			}
		})
	}
}

func TestStableV4NodeAndTicketContracts(t *testing.T) {
	// The pool_id field is beta-only, and an unprovisioned stable API node has no instance.
	r := request{Action: "get_lke_node", ClusterID: 7, NodeID: "7-opaque"}
	v, e := decodeResponse(r, []byte(`{"id":"7-opaque","instance_id":null,"status":"not_ready"}`))
	if e != nil || v.Node.InstanceID != nil || v.Node.PoolID != nil {
		t.Fatalf("unprovisioned node = %+v, %v", v, e)
	}
	v, e = decodeResponse(r, []byte(`{"id":"7-opaque","status":"ready"}`))
	if e != nil || v.Node.InstanceID != nil {
		t.Fatalf("unreported allocation rejected or invented: %+v %v", v, e)
	}
	ticket, e := decodeResponse(request{Action: "get_support_ticket", TicketID: 12}, []byte(ticketJSON))
	if e != nil {
		t.Fatal(e)
	}
	if ticket.Ticket.Severity == nil || *ticket.Ticket.Severity != "moderate" {
		t.Fatalf("severity=%v", ticket.Ticket.Severity)
	}
	for _, tc := range []struct {
		input string
		want  string
	}{
		{`2`, "2"},
		{`4`, "4"},
		{`"moderate"`, "moderate"},
	} {
		ticket, err := decodeResponse(request{Action: "get_support_ticket", TicketID: 12}, []byte(strings.Replace(ticketJSON, `"moderate"`, tc.input, 1)))
		if err != nil || ticket.Ticket.Severity == nil || *ticket.Ticket.Severity != tc.want {
			t.Fatalf("severity %s: ticket=%+v, err=%v", tc.input, ticket, err)
		}
	}
	for _, input := range []string{`5`, `"unrecognized"`, `{"new":"format"}`} {
		body := []byte(strings.Replace(ticketJSON, `"moderate"`, input, 1))
		_, err := decodeResponse(request{Action: "get_support_ticket", TicketID: 12}, body)
		if err == nil || !strings.Contains(err.Error(), "severity is invalid") {
			t.Fatalf("invalid severity %s: %v", input, err)
		}
		state, err := decodeResponse(request{Action: "get_support_ticket", TicketID: 12, State: "closed"}, body)
		if err != nil || state.Ticket.ID != 12 || state.Ticket.Status != "open" {
			t.Fatalf("status read %s: ticket=%+v, err=%v", input, state, err)
		}
	}
}

func TestInternalLKEReads(t *testing.T) {
	pool := `{"id":9,"count":1,"type":"g6-standard-2","nodes":[{"id":"7-opaque","instance_id":42,"status":"ready"}],"labels":{"role":"worker"},"taints":[],"autoscaler":{"enabled":false,"min":1,"max":1}}`
	page := func(item string) string { return `{"data":[` + item + `],"page":1,"pages":1,"results":1}` }
	for _, tc := range []struct {
		r          request
		path, body string
	}{
		{request{Action: "get_lke_node_pool", ClusterID: 7, PoolID: 9}, "/v4/lke/clusters/7/pools/9", pool},
		{request{Action: "list_lke_node_pools", ClusterID: 7, Page: 1, PageSize: 100}, "/v4/lke/clusters/7/pools", page(pool)},
		{request{Action: "get_support_ticket", TicketID: 12}, "/v4/support/tickets/12", ticketJSON},
	} {
		t.Run(tc.r.Action, func(t *testing.T) {
			c := testClient(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path != tc.path || r.Method != http.MethodGet {
					t.Errorf("request = %s %s", r.Method, r.URL.Path)
				}
				return response(200, tc.body), nil
			})
			if _, e := c.attempt(context.Background(), tc.r); e != nil {
				t.Fatal(e)
			}
		})
	}
}

func TestPaginatedReadContracts(t *testing.T) {
	for _, action := range []string{"list_instances", "list_lke_node_pools"} {
		t.Run(action, func(t *testing.T) {
			r := request{Action: action, ClusterID: 7, TicketID: 12, Page: 1, PageSize: 100}
			for _, body := range []string{
				`null`,
				`{"data":[],"page":1,"pages":null,"results":0}`,
				`{"data":[],"page":1,"pages":0}`,
				`{"data":[],"page":2,"pages":2,"results":0}`,
				`{"data":[],"page":1,"pages":-1,"results":0}`,
			} {
				_, err := decodeResponse(r, []byte(body))
				errorType(t, err, "ProviderContractError")
			}
			if _, err := decodeResponse(r, []byte(`{"data":[],"page":1,"pages":0,"results":0}`)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPartialInventory(t *testing.T) {
	for _, tc := range []struct{ action, good, bad string }{
		{"list_instances", instanceJSON, `{"id":"not-a-number"}`},
		{"list_lke_node_pools", `{"id":9,"nodes":[{"id":"pending"},{"id":"worker","instance_id":42}]}`, `{"id":10,"nodes":[{"id":"broken","instance_id":"unknown"}]}`},
	} {
		t.Run(tc.action, func(t *testing.T) {
			r := request{Action: tc.action, ClusterID: 7, TicketID: 12, Page: 1, PageSize: 100}
			b := []byte(`{"data":[` + tc.bad + `,` + tc.good + `],"page":1,"pages":1,"results":2}`)
			v, err := decodeResponse(r, b)
			if err != nil {
				t.Fatal(err)
			}
			var count int
			var issues []PageIssue
			switch tc.action {
			case "list_instances":
				count, issues = len(v.Instances.Items), v.Instances.Issues
			case "list_lke_node_pools":
				count, issues = len(v.Pools.Items), v.Pools.Issues
				if v.Pools.Items[0].Nodes[0].InstanceID != nil {
					t.Fatal("unknown allocation invented")
				}

			}
			if count != 1 || len(issues) != 1 || issues[0].Index != 0 || !strings.Contains(issues[0].Reason, tc.action) {
				t.Fatalf("count=%d issues=%+v", count, issues)
			}
			if strings.Contains(issues[0].Reason, "not-a-number") {
				t.Fatal("provider value leaked in diagnostics")
			}
			encoded, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			var roundTrip result
			if err := json.Unmarshal(encoded, &roundTrip); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConfiguredEndpointWithRealTransport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/v4/linode/instances?page=1&page_size=100" || r.Header.Get("Authorization") != "Bearer test" {
			t.Errorf("unexpected request %s", r.URL.RequestURI())
		}
		_, _ = io.WriteString(w, `{"data":[{"id":42,"label":"worker","ipv4":["192.0.2.1"],"ipv6":null,"tags":["repair"],"type":"example-plan"}],"page":1,"pages":1,"results":1}`)
	}))
	defer server.Close()
	config := (ModuleConfig{Token: "test", BaseURL: server.URL + "/v4/"}).WithDefaults()
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	v, err := newAPIClient(config).attempt(context.Background(), request{Action: "list_instances", Page: 1, PageSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	instance := v.Instances.Items[0]
	if instance.ID != 42 || len(instance.IPv4) != 1 || instance.IPv6 != nil || len(instance.Tags) != 1 || instance.Type != "example-plan" {
		t.Fatalf("inventory=%+v", instance)
	}
}

func TestAcceptedWithoutResourceIdentity(t *testing.T) {
	for _, action := range []string{"create_support_ticket"} {
		for _, status := range []int{201, 202, 204} {
			c := testClient(func(*http.Request) (*http.Response, error) { return response(status, ""), nil })
			_, err := c.attempt(context.Background(), request{Action: action, InstanceID: 42, TicketID: 12, Summary: "fault", Description: "evidence"})
			errorType(t, err, "AcceptedUnresolved")
		}
	}
	_, err := decodeResponse(request{Action: "get_instance", InstanceID: 42}, []byte(`{"id":42}`))
	errorType(t, err, "ProviderContractError")
	if !strings.Contains(err.Error(), "get_instance") || !strings.Contains(err.Error(), "status") {
		t.Fatalf("unhelpful contract diagnostic: %v", err)
	}
}

func TestTicketWaitIgnoresUnrelatedSeverity(t *testing.T) {
	c := testClient(func(*http.Request) (*http.Response, error) {
		return response(200, `{"id":12,"status":"closed","severity":{"unexpected":true}}`), nil
	})
	got, err := c.waitForState(context.Background(), request{Action: "get_support_ticket", TicketID: 12, State: "closed"})
	if err != nil || got.Ticket.ID != 12 || got.Ticket.Status != "closed" {
		t.Fatalf("status wait=%+v err=%v", got, err)
	}
	if got.Ticket.Severity != nil {
		t.Fatalf("unexpected severity: %v", got.Ticket.Severity)
	}
}
