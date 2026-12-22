// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/agentrelay"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

// rackAPIClient serves the token endpoint and delegates everything else to the
// supplied handler, so tests assert on the real request NICo would receive.
func rackAPIClient(t *testing.T, handler http.HandlerFunc) *client {
	return rackAPIClientWithTokenURL(t, "", handler)
}

func rackAPIClientWithTokenURL(t *testing.T, tokenURL string, handler http.HandlerFunc) *client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			// oauth2's client-credentials flow only parses a JSON body when the
			// response says so; without this it reports a missing access_token.
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"access_token":"t","expires_in":3600,"token_type":"Bearer"}`)
			return
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	if tokenURL == "" {
		tokenURL = srv.URL + "/token"
	}
	return newClient(&resolvedRESTConfig{
		RESTBaseURL:    srv.URL,
		Org:            "test org",
		RequestTimeout: 5 * time.Second,
	}, testTokenSource(t, tokenURL))
}

func rackActivities(t *testing.T, c *client) *activities {
	t.Helper()
	return &activities{halls: []dataHallEntry{{cluster: "dh1", client: c}}}
}

func agentRackAPIClient(t *testing.T, handler http.HandlerFunc) *client {
	t.Helper()
	nicoServer := httptest.NewServer(handler)
	t.Cleanup(nicoServer.Close)
	relayMetrics, err := agentrelay.NewMetrics(noop.NewMeterProvider())
	if err != nil {
		t.Fatalf("create Agent relay metrics: %v", err)
	}
	restExecutor, err := agentrelay.NewRESTExecutor(agentrelay.RESTConfig{
		NICoBaseURL: nicoServer.URL,
		Tokens:      agentRelayTestTokenSource("agent-token"),
		Metrics:     relayMetrics,
	})
	if err != nil {
		t.Fatalf("create Agent REST executor: %v", err)
	}
	relayHandler, err := agentrelay.NewRESTHandler(restExecutor, slogt.New(t), relayMetrics)
	if err != nil {
		t.Fatalf("create Agent REST handler: %v", err)
	}
	agentServer := httptest.NewServer(relayHandler)
	t.Cleanup(agentServer.Close)
	c := newClient(&resolvedRESTConfig{
		Org: "test org",
		AgentREST: &resolvedAgentRESTConfig{
			URL:           agentServer.URL,
			TLSServerName: "agent.example.com",
		},
		RequestTimeout: 5 * time.Second,
	}, nil)
	c.agent.httpClient = agentServer.Client()
	return c
}

func executeTestActivity[I, O any](
	t *testing.T,
	activityFn func(context.Context, I) (*O, error),
	args I,
) (*O, error) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activityFn)
	value, err := env.ExecuteActivity(activityFn, args)
	if err != nil {
		return nil, err
	}
	var result O
	if err := value.Get(&result); err != nil {
		return nil, err
	}
	return &result, nil
}

func newRackReadBindingModule(a *activities) *Module {
	return &Module{
		activities: a,
		listRacksActFn: temporalutil.NewExecuteActivityFunc[ListRacksArgs, ListRacksResult](
			"nico", "list_racks", nil, temporalutil.DefaultFastTimeout,
		),
		getRackActFn: temporalutil.NewExecuteActivityFunc[GetRackArgs, GetRackResult](
			"nico", "get_rack", nil, temporalutil.DefaultFastTimeout,
		),
		validateRacksActFn: temporalutil.NewExecuteActivityFunc[ValidateRacksArgs, ValidateRacksResult](
			"nico", "validate_racks", nil, temporalutil.DefaultFastTimeout,
		),
		validateRackActFn: temporalutil.NewExecuteActivityFunc[ValidateRackArgs, ValidateRackResult](
			"nico", "validate_rack", nil, temporalutil.DefaultFastTimeout,
		),
		listRackTasksActFn: temporalutil.NewExecuteActivityFunc[ListRackTasksArgs, ListRackTasksResult](
			"nico", "list_rack_tasks", nil, temporalutil.DefaultFastTimeout,
		),
	}
}

// Activity-only tests miss argument binding and result conversion failures, so
// these tests need the same Starlark-to-Temporal path as workflow scripts.
func executeRackBinding(t *testing.T, env *testsuite.TestWorkflowEnvironment, m *Module, script string) (any, error) {
	t.Helper()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", m)))
	var result any
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		session, err := rt.LoadScript(&scriptrt.Script{Name: "rack_binding_test.star", Contents: script}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return fmt.Errorf("load rack binding script: %w", err)
		}
		main, err := session.GetGlobal("main")
		if err != nil {
			return fmt.Errorf("get main: %w", err)
		}
		handle, err := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		if err != nil {
			return fmt.Errorf("execute rack binding: %w", err)
		}
		result = handle.Value()
		return nil
	})
	return result, env.GetWorkflowError()
}

func firstRack(values []any) (*Rack, bool) {
	if len(values) != 1 {
		return nil, false
	}
	rack, ok := values[0].(*Rack)
	return rack, ok
}

func assertApplicationError(t *testing.T, err error, wantType string, wantNonRetryable bool) {
	t.Helper()
	if err == nil {
		t.Fatal("expected application error")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("error type = %T, want *temporal.ApplicationError: %v", err, err)
	}
	if appErr.Type() != wantType || appErr.NonRetryable() != wantNonRetryable {
		t.Fatalf("application error type=%q nonRetryable=%v, want type=%q nonRetryable=%v",
			appErr.Type(), appErr.NonRetryable(), wantType, wantNonRetryable)
	}
}

// --- rack reads ---

func TestListRacks_RequestAndComponents(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		if r.URL.Path != "/v2/org/test org/nico/rack" {
			t.Errorf("path = %s", r.URL.Path)
		}
		query := r.URL.Query()
		for key, want := range map[string]string{
			"siteId":            "site-1",
			"includeComponents": "true",
			"name":              "rack-a",
			"pageNumber":        "2",
			"pageSize":          "50",
		} {
			if got := query.Get(key); got != want {
				t.Errorf("query %s = %q, want %q", key, got, want)
			}
		}
		fmt.Fprint(w, `[{"id":"rack-1","name":"rack-a","components":[
			{"id":"c1","type":"ComponentTypeCompute","firmwareVersion":"2.1.0"},
			{"id":"c2","type":"ComponentTypeCompute","firmwareVersion":"1.0.0"}]}]`)
	})

	racks, err := c.ListRacks(context.Background(), ListRacksArgs{
		SiteID: "site-1", IncludeComponents: true, Name: "rack-a", PageNumber: 2, PageSize: 50,
	})
	if err != nil {
		t.Fatalf("ListRacks: %v", err)
	}
	if len(racks) != 1 || len(racks[0].Components) != 2 {
		t.Fatalf("racks = %#v", racks)
	}
	// The firmware version is the field a campaign compares against its
	// milestone, so it must survive decoding.
	if got := racks[0].Components[0].FirmwareVersion; got != "2.1.0" {
		t.Fatalf("component firmware version = %q, want 2.1.0", got)
	}
}

func TestListRacks_OmitsComponentsByDefault(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if _, ok := r.URL.Query()["includeComponents"]; ok {
			t.Error("includeComponents should be omitted when not requested")
		}
		if got := r.URL.Query().Get("pageNumber"); got != "1" {
			t.Errorf("default pageNumber = %q, want 1", got)
		}
		fmt.Fprint(w, `[{"id":"rack-1"}]`)
	})
	if _, err := c.ListRacks(context.Background(), ListRacksArgs{}); err != nil {
		t.Fatalf("ListRacks: %v", err)
	}
}

func TestGetRack_RequestAndResponse(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != "/v2/org/test%20org/nico/rack/rack-1" {
			t.Errorf("path = %s", r.URL.EscapedPath())
		}
		if got := r.URL.Query().Get("siteId"); got != "site-1" {
			t.Errorf("siteId = %q", got)
		}
		fmt.Fprint(w, `{"id":"rack-1","name":"rack-a","location":{"room":"Room-A"}}`)
	})

	rack, err := c.GetRack(context.Background(), "rack-1", "site-1", false)
	if err != nil {
		t.Fatalf("GetRack: %v", err)
	}
	if rack.ID != "rack-1" || rack.Location == nil || rack.Location.Room != "Room-A" {
		t.Fatalf("rack = %#v", rack)
	}
}

func TestClientDoJSONGenericStatusPreservesHTTPStatus(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusPreconditionFailed)
		fmt.Fprint(w, `{"message":"precondition failed"}`)
	})
	err := c.doJSON(context.Background(), http.MethodGet, "nico/rack/rack-1", nil, nil, nil, http.StatusOK)
	responseErr, ok := err.(*httpResponseError)
	if !ok {
		t.Fatalf("error type = %T, want *httpResponseError: %v", err, err)
	}
	if responseErr.statusCode != http.StatusPreconditionFailed {
		t.Errorf("status code = %d, want %d", responseErr.statusCode, http.StatusPreconditionFailed)
	}
	if got, want := err.Error(), `GET nico/rack/rack-1: status 412: {"message":"precondition failed"}`; got != want {
		t.Errorf("error = %q, want %q", got, want)
	}
}

func TestGetRack_NotFound(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "missing", http.StatusNotFound)
	})
	_, err := c.GetRack(context.Background(), "missing", "site-1", false)
	if !errors.As(err, new(*notFoundError)) {
		t.Fatalf("error type = %T, want *notFoundError", err)
	}
}

func TestValidateRacks_RequestAndResponse(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		if r.URL.Path != "/v2/org/test org/nico/rack/validation" {
			t.Errorf("path = %s", r.URL.Path)
		}
		fmt.Fprint(w, `{"totalDiffs":1,"mismatchCount":1,"matchCount":9,"diffs":[
			{"type":"Mismatch","id":"c2","fieldDiffs":[
				{"fieldName":"firmware_version","expectedValue":"2.0.0","actualValue":"1.0.0"}]}]}`)
	})

	result, err := c.ValidateRacks(context.Background(), ValidateRacksArgs{})
	if err != nil {
		t.Fatalf("ValidateRacks: %v", err)
	}
	if result.TotalDiffs != 1 || result.MismatchCount != 1 || len(result.Diffs) != 1 {
		t.Fatalf("result = %#v", result)
	}
	diff := result.Diffs[0]
	if diff.Type != ComponentDiffMismatch || len(diff.FieldDiffs) != 1 ||
		diff.FieldDiffs[0].FieldName != "firmware_version" {
		t.Fatalf("diff = %#v", diff)
	}
}

func TestValidateRack_PathAndCleanReport(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/org/test org/nico/rack/rack-1/validation" {
			t.Errorf("path = %s", r.URL.Path)
		}
		fmt.Fprint(w, `{"totalDiffs":0,"matchCount":10,"diffs":[]}`)
	})

	result, err := c.ValidateRack(context.Background(), "rack-1", "site-1")
	if err != nil {
		t.Fatalf("ValidateRack: %v", err)
	}
	if clean := result.Attrs()["clean"]; clean == nil {
		t.Fatal("validation result missing .clean")
	}
	if result.TotalDiffs != 0 || result.MatchCount != 10 {
		t.Fatalf("result = %#v", result)
	}
}

// --- firmware update ---

func TestFirmwareUpdateRack_RequestAndResponse(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch {
			t.Errorf("method = %s, want PATCH", r.Method)
		}
		if r.URL.EscapedPath() != "/v2/org/test%20org/nico/rack/rack-1/firmware" {
			t.Errorf("path = %s", r.URL.EscapedPath())
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("content-type = %q", got)
		}
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body["siteId"] != "site-1" || body["version"] != "24.11.0" {
			t.Errorf("body = %#v", body)
		}
		if _, present := body["overrideVersionCheck"]; present {
			t.Errorf("default overrideVersionCheck must be omitted: %#v", body)
		}
		fmt.Fprint(w, `{"taskIds":["task-1"]}`)
	})

	taskID, err := c.FirmwareUpdateRack(context.Background(), FirmwareUpdateRackArgs{RackID: "rack-1", SiteID: "site-1", Version: "24.11.0"})
	if err != nil {
		t.Fatalf("FirmwareUpdateRack: %v", err)
	}
	if taskID != "task-1" {
		t.Fatalf("task ID = %q", taskID)
	}
}

// TestFirmwareUpdateRack_PassesSOTMilestoneJSONThrough pins the actual contract:
// NICo's "version" is an opaque targeted-firmware-version string that it does not
// interpret, and for RMS-backed racks it carries the SOT milestone JSON. Remediation Orchestrator
// must forward it byte-for-byte rather than parsing, reformatting, or validating
// it. The neighbouring test uses a semver-looking value, which is legal but is
// not the shape a DS9 campaign actually sends.
func TestFirmwareUpdateRack_PassesSOTMilestoneJSONThrough(t *testing.T) {
	const milestone = `{"components":[{"name":"bmc","version":"1.2.3","location":"https://cache.example/bmc.fwpkg"}]}`
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Version string `json:"version"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body.Version != milestone {
			t.Errorf("version was not forwarded verbatim:\n got: %s\nwant: %s", body.Version, milestone)
		}
		fmt.Fprint(w, `{"taskIds":["task-1"]}`)
	})
	if _, err := c.FirmwareUpdateRack(context.Background(), FirmwareUpdateRackArgs{RackID: "rack-1", Version: milestone}); err != nil {
		t.Fatalf("FirmwareUpdateRack: %v", err)
	}
}

func TestFirmwareUpdateRack_OmitsEmptyVersion(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if _, ok := body["version"]; ok {
			t.Errorf("empty version should be omitted: %#v", body)
		}
		fmt.Fprint(w, `{"taskIds":["task-1"]}`)
	})
	if _, err := c.FirmwareUpdateRack(context.Background(), FirmwareUpdateRackArgs{RackID: "rack-1"}); err != nil {
		t.Fatalf("FirmwareUpdateRack: %v", err)
	}
}

func TestFirmwareUpdateRack_UsesArgsSiteIDAndRejectsBadCardinality(t *testing.T) {
	configuredElsewhere := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		body := taskRunBody(t, r)
		if body["siteId"] != "args-site" {
			t.Errorf("siteId = %v, want activity args site", body["siteId"])
		}
		fmt.Fprint(w, `{"taskIds":["task-1"]}`)
	})
	if _, err := configuredElsewhere.FirmwareUpdateRack(context.Background(), FirmwareUpdateRackArgs{
		RackID: "rack-1", SiteID: "args-site",
	}); err != nil {
		t.Fatalf("FirmwareUpdateRack: %v", err)
	}

	for name, response := range map[string]string{
		"empty":    `{"taskIds":[]}`,
		"multiple": `{"taskIds":["task-1","task-2"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, response)
			})
			_, err := c.FirmwareUpdateRack(context.Background(), FirmwareUpdateRackArgs{RackID: "rack-1", SiteID: "site-1"})
			if !errors.As(err, new(*acceptedResponseError)) {
				t.Fatalf("error type = %T, want *acceptedResponseError", err)
			}
		})
	}
}

// Target, rule, and readiness handling stay isolated here; the binding test
// below covers the version override through the full Starlark-to-HTTP path.
func TestFirmwareUpdateRack_TargetsRuleAndReadinessOverride(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		targets, _ := body["targets"].([]interface{})
		if len(targets) != 2 || targets[0] != "bmc" || targets[1] != "bios" {
			t.Errorf("targets = %#v", body["targets"])
		}
		if body["ruleId"] != "rule-1" || body["overrideReadinessCheck"] != true {
			t.Errorf("body = %#v", body)
		}
		fmt.Fprint(w, `{"taskIds":["task-1"]}`)
	})
	_, err := c.FirmwareUpdateRack(context.Background(), FirmwareUpdateRackArgs{
		RackID: "rack-1", Version: "24.11.0", Targets: []string{"bmc", "bios"},
		RuleID: "rule-1", OverrideReadinessCheck: true,
	})
	if err != nil {
		t.Fatalf("FirmwareUpdateRack: %v", err)
	}
}

func TestFirmwareUpdateRack_RejectsBadTargets(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("API should not be called for a locally rejectable request")
	})
	// Unknown target names are rejected by NICo; catch them before the round trip.
	_, err := c.FirmwareUpdateRack(context.Background(), FirmwareUpdateRackArgs{
		RackID: "rack-1", Version: "24.11.0", Targets: []string{"gpu"},
	})
	if !errors.As(err, new(*definitiveResponseError)) {
		t.Fatalf("unknown target: error = %T %v", err, err)
	}
	// NICo requires version whenever targets narrows the update.
	_, err = c.FirmwareUpdateRack(context.Background(), FirmwareUpdateRackArgs{
		RackID: "rack-1", Targets: []string{"bmc"},
	})
	if !errors.As(err, new(*definitiveResponseError)) {
		t.Fatalf("targets without version: error = %T %v", err, err)
	}
}

func TestFirmwareUpdateRacks_BatchFilterAndTaskList(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/org/test org/nico/rack/firmware" {
			t.Errorf("path = %s", r.URL.Path)
		}
		var body struct {
			SiteID               string `json:"siteId"`
			OverrideVersionCheck *bool  `json:"overrideVersionCheck"`
			Filter               *struct {
				Names []string `json:"names"`
			} `json:"filter"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body.SiteID != "site-1" || body.Filter == nil || len(body.Filter.Names) != 2 {
			t.Errorf("body = %#v", body)
		}
		if body.OverrideVersionCheck != nil {
			t.Errorf("default overrideVersionCheck must be omitted: %#v", body)
		}
		fmt.Fprint(w, `{"taskIds":["task-1","task-2"]}`)
	})

	taskIDs, err := c.FirmwareUpdateRacks(context.Background(), FirmwareUpdateRacksArgs{SiteID: "site-1", RackNames: []string{"rack-a", "rack-b"}})
	if err != nil {
		t.Fatalf("FirmwareUpdateRacks: %v", err)
	}
	if len(taskIDs) != 2 {
		t.Fatalf("task IDs = %#v", taskIDs)
	}
}

func TestFirmwareUpdateRacks_EmptyNamesOmitsFilter(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		// An absent filter is how the spec expresses "every rack in the site".
		if _, ok := body["filter"]; ok {
			t.Errorf("empty rack names should omit the filter: %#v", body)
		}
		fmt.Fprint(w, `{"taskIds":["task-1"]}`)
	})
	if _, err := c.FirmwareUpdateRacks(context.Background(), FirmwareUpdateRacksArgs{}); err != nil {
		t.Fatalf("FirmwareUpdateRacks: %v", err)
	}
}

// --- power control ---

func TestPowerControlRack_RequestAndResponse(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch {
			t.Errorf("method = %s, want PATCH", r.Method)
		}
		if r.URL.EscapedPath() != "/v2/org/test%20org/nico/rack/rack-1/power" {
			t.Errorf("path = %s", r.URL.EscapedPath())
		}
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body["siteId"] != "site-1" || body["state"] != PowerStateCycle {
			t.Errorf("body = %#v", body)
		}
		fmt.Fprint(w, `{"taskIds":["task-1"]}`)
	})

	taskID, err := c.PowerControlRack(context.Background(), PowerControlRackArgs{RackID: "rack-1", SiteID: "site-1", State: PowerStateCycle})
	if err != nil {
		t.Fatalf("PowerControlRack: %v", err)
	}
	if taskID != "task-1" {
		t.Fatalf("task ID = %q", taskID)
	}
}

func TestPowerControl_RejectsInvalidState(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("API should not be called with an invalid power state")
	})
	if _, err := c.PowerControlRack(context.Background(), PowerControlRackArgs{RackID: "rack-1", State: "reboot"}); err == nil {
		t.Fatal("expected invalid power state error")
	}
	if _, err := c.PowerControlRacks(context.Background(), PowerControlRacksArgs{State: "reboot"}); err == nil {
		t.Fatal("expected invalid power state error")
	}
}

func TestPowerControlRacks_AcceptsEveryValidState(t *testing.T) {
	for _, state := range validPowerStateNames() {
		t.Run(state, func(t *testing.T) {
			c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v2/org/test org/nico/rack/power" {
					t.Errorf("path = %s", r.URL.Path)
				}
				fmt.Fprint(w, `{"taskIds":["task-1"]}`)
			})
			if _, err := c.PowerControlRacks(context.Background(), PowerControlRacksArgs{RackNames: []string{"rack-a"}, State: state}); err != nil {
				t.Fatalf("PowerControlRacks(%s): %v", state, err)
			}
		})
	}
}

// --- task tracking ---

func TestListRackTasks_RequestAndResponse(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		if r.URL.EscapedPath() != "/v2/org/test%20org/nico/rack/rack%201/task" {
			t.Errorf("path = %s", r.URL.EscapedPath())
		}
		for key, want := range map[string]string{
			"siteId": "site-1", "activeOnly": "true", "includeReport": "true",
			"pageNumber": "2", "pageSize": "25",
		} {
			if got := r.URL.Query().Get(key); got != want {
				t.Errorf("query %s = %q, want %q", key, got, want)
			}
		}
		fmt.Fprint(w, `[{
			"id":"task-1","status":"Running","ruleId":"rule-1",
			"report":{"version":1,"stages":[{"number":1,"status":"running","steps":[{
				"componentType":"Compute","status":"running","totalComponents":8,"completedComponents":3
			}]}]}
		}]`)
	})

	tasks, err := c.ListRackTasks(context.Background(), ListRackTasksArgs{
		RackID: "rack 1", SiteID: "site-1", ActiveOnly: true, IncludeReport: true,
		PageNumber: 2, PageSize: 25,
	})
	if err != nil {
		t.Fatalf("ListRackTasks: %v", err)
	}
	if len(tasks) != 1 || tasks[0].ID != "task-1" || tasks[0].RuleID != "rule-1" {
		t.Fatalf("tasks = %#v", tasks)
	}
	if tasks[0].Report == nil || len(tasks[0].Report.Stages) != 1 ||
		len(tasks[0].Report.Stages[0].Steps) != 1 || tasks[0].Report.Stages[0].Steps[0].CompletedComponents != 3 {
		t.Fatalf("task report = %#v", tasks[0].Report)
	}
}

func TestListRackTasks_OmitsOptionalFiltersByDefault(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		for _, key := range []string{"activeOnly", "includeReport"} {
			if _, present := query[key]; present {
				t.Errorf("query unexpectedly contains %s", key)
			}
		}
		if query.Get("pageNumber") != "1" || query.Get("pageSize") != "100" {
			t.Errorf("default pagination = %q", query.Encode())
		}
		fmt.Fprint(w, `[]`)
	})

	if _, err := c.ListRackTasks(context.Background(), ListRackTasksArgs{
		RackID: "rack-1", SiteID: "site-1",
	}); err != nil {
		t.Fatalf("ListRackTasks: %v", err)
	}
}

func TestGetTask_RequestAndResponse(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/org/test org/nico/task/task-1" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if got := r.URL.Query().Get("siteId"); got != "site with spaces" {
			t.Errorf("siteId = %q", got)
		}
		fmt.Fprint(w, `{"id":"task-1","status":"Running","message":"working"}`)
	})

	task, err := c.GetTask(context.Background(), "task-1", "site with spaces")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if task.ID != "task-1" || task.Status != TaskStatusRunning || task.Message != "working" {
		t.Fatalf("task = %#v", task)
	}
}

func TestGetTask_RejectsMismatchedOrUnknownResponses(t *testing.T) {
	for name, response := range map[string]string{
		"id mismatch":    `{"id":"other","status":"Running"}`,
		"unknown status": `{"id":"task-1","status":"Surprising"}`,
	} {
		t.Run(name, func(t *testing.T) {
			c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, response)
			})
			_, err := c.GetTask(context.Background(), "task-1", "site-1")
			if !errors.As(err, new(*definitiveResponseError)) {
				t.Fatalf("error type = %T, want *definitiveResponseError", err)
			}
		})
	}
}

func TestTaskStatusClassification(t *testing.T) {
	for _, status := range []string{TaskStatusSucceeded, TaskStatusFailed, TaskStatusTerminated} {
		if !isKnownTaskStatus(status) || !isTerminalTaskStatus(status) {
			t.Errorf("status %q should be known and terminal", status)
		}
	}
	for _, status := range []string{TaskStatusUnknown, TaskStatusPending, TaskStatusWaiting, TaskStatusRunning} {
		if !isKnownTaskStatus(status) || isTerminalTaskStatus(status) {
			t.Errorf("status %q should be known and non-terminal", status)
		}
	}
	if isKnownTaskStatus("Surprising") {
		t.Fatal("unexpected status should not be known")
	}
}

// --- activity behavior ---

func TestFirmwareUpdateRackActivity_ReturnsTaskID(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"taskIds":["task-1"]}`)
	})
	a := rackActivities(t, c)

	taskID, err := executeTestActivity(t, a.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{
		DataHall: "dh1",
		RackID:   "rack-1", SiteID: "site-1",
	})
	if err != nil {
		t.Fatalf("FirmwareUpdateRackActivity: %v", err)
	}
	if taskID == nil || taskID.TaskID != "task-1" {
		t.Fatalf("task id = %v", taskID)
	}
}

func TestBatchActivities_ReturnRoutedHandlePerTask(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"taskIds":["task-1","task-2","task-3"]}`)
	})
	a := rackActivities(t, c)

	firmware, err := executeTestActivity(t, a.FirmwareUpdateRacksActivity, FirmwareUpdateRacksArgs{
		DataHall:  "dh1",
		RackNames: []string{"rack-a"}, SiteID: "site-1",
	})
	if err != nil {
		t.Fatalf("FirmwareUpdateRacksActivity: %v", err)
	}
	if !reflect.DeepEqual(firmware.TaskIDs, []string{"task-1", "task-2", "task-3"}) {
		t.Fatalf("firmware result = %#v", firmware)
	}

	power, err := executeTestActivity(t, a.PowerControlRacksActivity, PowerControlRacksArgs{
		DataHall:  "dh1",
		RackNames: []string{"rack-a"}, SiteID: "site-1", State: PowerStateCycle,
	})
	if err != nil {
		t.Fatalf("PowerControlRacksActivity: %v", err)
	}
	if !reflect.DeepEqual(power.TaskIDs, []string{"task-1", "task-2", "task-3"}) {
		t.Fatalf("power result = %#v", power)
	}
}

func TestTaskCreatingActivitiesRejectEmptySiteID(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("API should not be called without a site id")
	})
	a := rackActivities(t, c)

	_, err := executeTestActivity(t, a.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{DataHall: "dh1", RackID: "rack-1"})
	assertApplicationError(t, err, nicoAPIErrorType, true)

	_, err = executeTestActivity(t, a.PowerControlRackActivity, PowerControlRackArgs{
		DataHall: "dh1",
		RackID:   "rack-1", State: PowerStateCycle,
	})
	assertApplicationError(t, err, nicoAPIErrorType, true)

	_, err = executeTestActivity(t, a.GetTaskActivity, GetTaskArgs{DataHall: "dh1", TaskID: "task-1"})
	assertApplicationError(t, err, nicoAPIErrorType, true)
}

func TestListRackTasksActivityRejectsEmptyRackIDWithoutIO(t *testing.T) {
	c := rackAPIClient(t, func(http.ResponseWriter, *http.Request) {
		t.Error("request must not reach NICo")
	})

	_, err := executeTestActivity(t, rackActivities(t, c).ListRackTasksActivity,
		ListRackTasksArgs{DataHall: "dh1", SiteID: "site-1"})
	assertApplicationError(t, err, nicoAPIErrorType, true)
}

func TestActivity_DefinitiveResponseIsNonRetryable(t *testing.T) {
	for name, status := range map[string]int{
		"bad request":  http.StatusBadRequest,
		"unauthorized": http.StatusUnauthorized,
		"conflict":     http.StatusConflict,
	} {
		t.Run(name, func(t *testing.T) {
			c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "rejected", status)
			})
			a := rackActivities(t, c)
			_, err := executeTestActivity(t, a.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{
				DataHall: "dh1",
				RackID:   "rack-1", SiteID: "site-1",
			})
			assertApplicationError(t, err, nicoAPIErrorType, true)
		})
	}
}

// Refusals only; 5xx belongs to TestSubmissionsDoNotRetryUnconfirmedOutcomes.
func TestActivity_OverloadResponseIsRetryable(t *testing.T) {
	for name, status := range map[string]int{
		"request timeout": http.StatusRequestTimeout,
		"too early":       http.StatusTooEarly,
		"rate limited":    http.StatusTooManyRequests,
	} {
		t.Run(name, func(t *testing.T) {
			c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "try later", status)
			})
			a := rackActivities(t, c)
			_, err := executeTestActivity(t, a.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{
				DataHall: "dh1",
				RackID:   "rack-1", SiteID: "site-1",
			})
			if err == nil {
				t.Fatal("expected retryable error")
			}
			var appErr *temporal.ApplicationError
			if errors.As(err, &appErr) && appErr.NonRetryable() {
				t.Fatalf("error is non-retryable: %v", err)
			}
		})
	}
}

func TestActivity_HTTP200ProtocolErrorIsUnconfirmed(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"taskIds":["task-1","task-2"]}`)
	})
	a := rackActivities(t, c)
	_, err := executeTestActivity(t, a.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{
		DataHall: "dh1",
		RackID:   "rack-1", SiteID: "site-1",
	})
	assertApplicationError(t, err, nicoSubmissionUnconfirmedErrorType, true)
	if !strings.Contains(err.Error(), "NICo answered with a successful response") ||
		!strings.Contains(err.Error(), "the work exists") {
		t.Fatalf("accepted-but-unusable response does not explain that NICo created work: %v", err)
	}
}

func TestWaitForTaskActivity_RetriesNonTerminalStatuses(t *testing.T) {
	for _, status := range []string{TaskStatusUnknown, TaskStatusPending, TaskStatusWaiting, TaskStatusRunning} {
		t.Run(status, func(t *testing.T) {
			c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"id":"task-1","status":%q}`, status)
			})
			a := rackActivities(t, c)
			_, err := executeTestActivity(t, a.WaitForTaskActivity, GetTaskArgs{DataHall: "dh1", TaskID: "task-1", SiteID: "site-1"})
			assertApplicationError(t, err, nicoTaskPendingErrorType, false)
		})
	}
}

func TestWaitForTaskActivity_ReturnsEveryTerminalStatus(t *testing.T) {
	for _, status := range []string{TaskStatusSucceeded, TaskStatusFailed, TaskStatusTerminated} {
		t.Run(status, func(t *testing.T) {
			c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"id":"task-1","status":%q,"message":"terminal"}`, status)
			})
			a := rackActivities(t, c)
			task, err := executeTestActivity(t, a.WaitForTaskActivity, GetTaskArgs{DataHall: "dh1", TaskID: "task-1", SiteID: "site-1"})
			if err != nil {
				t.Fatalf("WaitForTaskActivity: %v", err)
			}
			if task.Task.Status != status || task.Task.Message != "terminal" {
				t.Fatalf("task = %#v", task)
			}
		})
	}
}

func TestWaitForTaskActivity_TemporalRetriesPendingThenReturnsFailedTask(t *testing.T) {
	var lookups atomic.Int32
	c := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		status := TaskStatusPending
		if lookups.Add(1) > 1 {
			status = TaskStatusFailed
		}
		fmt.Fprintf(w, `{"id":"task-1","status":%q,"message":"reported outcome"}`, status)
	})
	a := rackActivities(t, c)

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivity(a.WaitForTaskActivity)
	env.ExecuteWorkflow(func(ctx workflow.Context) (*Task, error) {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout:    time.Second,
			ScheduleToCloseTimeout: time.Minute,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    time.Millisecond,
				BackoffCoefficient: 1,
				MaximumInterval:    time.Millisecond,
			},
		})
		var result WaitForTaskResult
		err := workflow.ExecuteActivity(ctx, a.WaitForTaskActivity, GetTaskArgs{
			DataHall: "dh1",
			TaskID:   "task-1", SiteID: "site-1",
		}).Get(ctx, &result)
		return result.Task, err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	var task Task
	if err := env.GetWorkflowResult(&task); err != nil {
		t.Fatalf("GetWorkflowResult: %v", err)
	}
	if task.Status != TaskStatusFailed || task.Message != "reported outcome" {
		t.Fatalf("task = %#v", task)
	}
	if got := lookups.Load(); got != 2 {
		t.Fatalf("task lookups = %d, want 2", got)
	}
}

func TestPowerControlRacksBindingRoutesByDataHall(t *testing.T) {
	var calls atomic.Int32
	client := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		filter := body["filter"].(map[string]any)
		if r.Method != http.MethodPatch || r.URL.Path != "/v2/org/test org/nico/rack/power" || body["siteId"] != "site-2" || body["state"] != PowerStateOff || !reflect.DeepEqual(filter["names"], []any{"rack-a"}) {
			t.Errorf("request path=%s body=%#v", r.URL.Path, body)
		}
		fmt.Fprint(w, `{"taskIds":["task-a"]}`)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "hall-2", client: client}}}
	m := &Module{activities: a, powerControlRacksActFn: temporalutil.NewExecuteActivityFunc[PowerControlRacksArgs, PowerControlRacksResult](
		"nico", "power_cycle_racks", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.PowerControlRacksActivity, activity.RegisterOptions{Name: "nico/power_cycle_racks"})
	result, err := executeRackBinding(t, env, m, "def main():\n    return nico.power_cycle_racks(\"hall-2\", [\"rack-a\"], \"site-2\", state=nico.POWER_STATE_OFF)\n")
	if err != nil {
		t.Fatalf("power_cycle_racks binding: %v", err)
	}
	if got, ok := result.([]any); !ok || !reflect.DeepEqual(got, []any{"task-a"}) || calls.Load() != 1 {
		t.Fatalf("result=%#v calls=%d", result, calls.Load())
	}
}

func TestPowerControlRackBindingRoutesByDataHall(t *testing.T) {
	var calls atomic.Int32
	client := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if r.Method != http.MethodPatch || r.URL.Path != "/v2/org/test org/nico/rack/rack-2/power" || body["siteId"] != "site-2" || body["state"] != PowerStateForceCycle || body["ruleId"] != "rule-2" || body["overrideReadinessCheck"] != true {
			t.Errorf("request path=%s body=%#v", r.URL.Path, body)
		}
		fmt.Fprint(w, `{"taskIds":["task-2"]}`)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "hall-2", client: client}}}
	m := &Module{activities: a, powerControlRackActFn: temporalutil.NewExecuteActivityFunc[PowerControlRackArgs, PowerControlRackResult](
		"nico", "power_cycle_rack", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.PowerControlRackActivity, activity.RegisterOptions{Name: "nico/power_cycle_rack"})
	result, err := executeRackBinding(t, env, m, "def main():\n    return nico.power_cycle_rack(\"hall-2\", \"rack-2\", \"site-2\", state=nico.POWER_STATE_FORCE_CYCLE, rule_id=\"rule-2\", override_readiness_check=True)\n")
	if err != nil {
		t.Fatalf("power_cycle_rack binding: %v", err)
	}
	if result != "task-2" || calls.Load() != 1 {
		t.Fatalf("result=%#v calls=%d", result, calls.Load())
	}
}

func TestPowerControlRackBindingRejectsInvalidIdentityWithoutIO(t *testing.T) {
	for name, script := range map[string]string{
		"missing rack id": "def main():\n    return nico.power_cycle_rack(\"hall-1\", \"\", \"site-1\")\n",
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			client := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
			a := &activities{halls: []dataHallEntry{{cluster: "hall-1", client: client}}}
			m := &Module{activities: a, powerControlRackActFn: temporalutil.NewExecuteActivityFunc[PowerControlRackArgs, PowerControlRackResult](
				"nico", "power_cycle_rack", nil, temporalutil.DefaultFastTimeout,
			)}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(a.PowerControlRackActivity, activity.RegisterOptions{Name: "nico/power_cycle_rack"})
			if _, err := executeRackBinding(t, env, m, script); err == nil {
				t.Fatal("power_cycle_rack succeeded, want identity error")
			}
			if calls.Load() != 0 {
				t.Fatalf("NICo requests = %d, want zero", calls.Load())
			}
		})
	}
}

func TestFirmwareUpdateRacksBindingRoutesByDataHall(t *testing.T) {
	var calls atomic.Int32
	client := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		filter := body["filter"].(map[string]any)
		if r.Method != http.MethodPatch || r.URL.Path != "/v2/org/test org/nico/rack/firmware" || body["siteId"] != "site-2" || body["overrideVersionCheck"] != true || !reflect.DeepEqual(filter["names"], []any{"rack-a", "rack-b"}) {
			t.Errorf("request path=%s body=%#v", r.URL.Path, body)
		}
		fmt.Fprint(w, `{"taskIds":["task-a","task-b"]}`)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "hall-2", client: client}}}
	m := &Module{activities: a, firmwareUpdateRacksActFn: temporalutil.NewExecuteActivityFunc[FirmwareUpdateRacksArgs, FirmwareUpdateRacksResult](
		"nico", "firmware_update_racks", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.FirmwareUpdateRacksActivity, activity.RegisterOptions{Name: "nico/firmware_update_racks"})
	result, err := executeRackBinding(t, env, m, `def main():
    return nico.firmware_update_racks("hall-2", ["rack-a", "rack-b"], "site-2", version="bundle", rule_id="rule-2", override_version_check=True, override_readiness_check=True)
`)
	if err != nil {
		t.Fatalf("firmware_update_racks binding: %v", err)
	}
	if got, ok := result.([]any); !ok || !reflect.DeepEqual(got, []any{"task-a", "task-b"}) || calls.Load() != 1 {
		t.Fatalf("result=%#v calls=%d", result, calls.Load())
	}
}

func TestFirmwareUpdateRackBindingRoutesByDataHall(t *testing.T) {
	var wrongCalls atomic.Int32
	wrong := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { wrongCalls.Add(1) })
	var selectedCalls atomic.Int32
	selected := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		selectedCalls.Add(1)
		if r.Method != http.MethodPatch || r.URL.Path != "/v2/org/test org/nico/rack/rack-2/firmware" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if body["siteId"] != "site-2" || body["version"] != "bundle" || body["ruleId"] != "rule-2" || body["overrideVersionCheck"] != true || body["overrideReadinessCheck"] != true {
			t.Errorf("body = %#v", body)
		}
		if !reflect.DeepEqual(body["targets"], []any{"bmc", "bios"}) {
			t.Errorf("targets = %#v", body["targets"])
		}
		fmt.Fprint(w, `{"taskIds":["task-2"]}`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-1", client: wrong},
		{cluster: "hall-2", client: selected},
	}}
	m := &Module{activities: a, firmwareUpdateRackActFn: temporalutil.NewExecuteActivityFunc[FirmwareUpdateRackArgs, FirmwareUpdateRackResult](
		"nico", "firmware_update_rack", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.FirmwareUpdateRackActivity, activity.RegisterOptions{Name: "nico/firmware_update_rack"})
	result, err := executeRackBinding(t, env, m, `def main():
    return nico.firmware_update_rack("hall-2", "rack-2", "site-2", version="bundle", targets=["bmc", "bios"], rule_id="rule-2", override_version_check=True, override_readiness_check=True)
`)
	if err != nil {
		t.Fatalf("firmware_update_rack binding: %v", err)
	}
	if result != "task-2" || wrongCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Fatalf("result=%#v wrong=%d selected=%d", result, wrongCalls.Load(), selectedCalls.Load())
	}
}

func TestFirmwareUpdateRackBindingRejectsInvalidIdentityWithoutIO(t *testing.T) {
	for name, script := range map[string]string{
		"missing rack id": "def main():\n    return nico.firmware_update_rack(\"hall-1\", \"\", \"site-1\")\n",
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			client := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
			a := &activities{halls: []dataHallEntry{{cluster: "hall-1", client: client}}}
			m := &Module{activities: a, firmwareUpdateRackActFn: temporalutil.NewExecuteActivityFunc[FirmwareUpdateRackArgs, FirmwareUpdateRackResult](
				"nico", "firmware_update_rack", nil, temporalutil.DefaultFastTimeout,
			)}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(a.FirmwareUpdateRackActivity, activity.RegisterOptions{Name: "nico/firmware_update_rack"})
			if _, err := executeRackBinding(t, env, m, script); err == nil {
				t.Fatal("firmware_update_rack succeeded, want identity error")
			}
			if calls.Load() != 0 {
				t.Fatalf("NICo requests = %d, want zero", calls.Load())
			}
		})
	}
}

func TestListRackTasksBindingRoutesByDataHall(t *testing.T) {
	var wrongCalls atomic.Int32
	wrong := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { wrongCalls.Add(1) })
	var selectedCalls atomic.Int32
	selected := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		selectedCalls.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test org/nico/rack/rack-2/task" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		for key, want := range map[string]string{
			"siteId": "site-2", "activeOnly": "true", "includeReport": "true",
			"pageNumber": "2", "pageSize": "7",
		} {
			if got := r.URL.Query().Get(key); got != want {
				t.Errorf("query %s = %q, want %q", key, got, want)
			}
		}
		fmt.Fprint(w, `[{"id":"task-new","status":"Running"},{"id":"task-old","status":"Succeeded"}]`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-1", client: wrong},
		{cluster: "hall-2", client: selected},
	}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ListRackTasksActivity, activity.RegisterOptions{Name: "nico/list_rack_tasks"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a), `def main():
    return nico.list_rack_tasks("hall-2", "rack-2", "site-2", active_only=True, include_report=True, page_number=2, page_size=7)
`)
	if err != nil {
		t.Fatalf("list_rack_tasks binding: %v", err)
	}
	tasks, ok := result.([]any)
	if !ok || len(tasks) != 2 {
		t.Fatalf("list_rack_tasks result = %#v", result)
	}
	newest, newestOK := tasks[0].(*Task)
	oldest, oldestOK := tasks[1].(*Task)
	if !newestOK || !oldestOK || newest.ID != "task-new" || oldest.ID != "task-old" {
		t.Fatalf("list_rack_tasks tasks = %#v", tasks)
	}
	if wrongCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Fatalf("requests: wrong=%d selected=%d", wrongCalls.Load(), selectedCalls.Load())
	}
}

func TestGetTaskBindingRoutesByDataHall(t *testing.T) {
	var wrongCalls atomic.Int32
	wrong := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { wrongCalls.Add(1) })
	var selectedCalls atomic.Int32
	selected := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		selectedCalls.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test org/nico/task/task-2" || r.URL.Query().Get("siteId") != "site-2" {
			t.Errorf("request = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		fmt.Fprint(w, `{"id":"task-2","status":"Running","ruleId":"rule-2","report":{"version":1,"stages":[{"number":2,"status":"running","steps":[{"componentType":"Compute","status":"completed","totalComponents":8,"completedComponents":8,"startedAt":"start","finishedAt":"finish"}]}]}}`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-1", client: wrong},
		{cluster: "hall-2", client: selected},
	}}
	m := &Module{activities: a, getTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, GetTaskResult](
		"nico", "get_task", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.GetTaskActivity, activity.RegisterOptions{Name: "nico/get_task"})
	result, err := executeRackBinding(t, env, m, "def main():\n    return nico.get_task(\"hall-2\", \"task-2\", \"site-2\")\n")
	if err != nil {
		t.Fatalf("get_task binding: %v", err)
	}
	task, ok := result.(*Task)
	if !ok || task.ID != "task-2" || task.Status != TaskStatusRunning || task.RuleID != "rule-2" {
		t.Fatalf("get_task result = %#v", result)
	}
	if task.Report == nil || task.Report.Version != 1 || len(task.Report.Stages) != 1 ||
		len(task.Report.Stages[0].Steps) != 1 || task.Report.Stages[0].Steps[0].CompletedComponents != 8 {
		t.Fatalf("get_task report = %#v", task.Report)
	}
	if got := toAnyMap(task.Attrs())["report"]; got == nil {
		t.Fatal("get_task Starlark value omitted native report")
	}
	if _, present := task.Attrs()["data_hall"]; present {
		t.Fatal("Task exposes routing metadata")
	}
	if wrongCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Fatalf("requests: wrong=%d selected=%d", wrongCalls.Load(), selectedCalls.Load())
	}
}

func TestGetTaskBindingRejectsInvalidIdentityWithoutIO(t *testing.T) {
	for name, script := range map[string]string{
		"missing task id": "def main():\n    return nico.get_task(\"hall-1\", \"\", \"site-1\")\n",
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			client := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
			a := &activities{halls: []dataHallEntry{{cluster: "hall-1", client: client}}}
			m := &Module{activities: a, getTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, GetTaskResult](
				"nico", "get_task", nil, temporalutil.DefaultFastTimeout,
			)}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(a.GetTaskActivity, activity.RegisterOptions{Name: "nico/get_task"})
			if _, err := executeRackBinding(t, env, m, script); err == nil {
				t.Fatal("get_task succeeded, want identity error")
			}
			if calls.Load() != 0 {
				t.Fatalf("NICo requests = %d, want zero", calls.Load())
			}
		})
	}
}

func TestWaitForTaskBindingPollsByDataHall(t *testing.T) {
	var calls atomic.Int32
	client := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test org/nico/task/task-1" || r.URL.Query().Get("siteId") != "site-1" {
			t.Errorf("request = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		status := TaskStatusPending
		if calls.Add(1) > 1 {
			status = TaskStatusSucceeded
		}
		if status == TaskStatusSucceeded {
			fmt.Fprintf(w, `{"id":"task-1","status":%q,"description":"native field","report":{"version":1,"stages":[{"number":1,"status":"completed","steps":[{"componentType":"BMC","status":"completed","totalComponents":2}]}]}}`, status)
			return
		}
		fmt.Fprintf(w, `{"id":"task-1","status":%q,"description":"native field"}`, status)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "hall-1", client: client}}}
	m := &Module{activities: a, waitForTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, WaitForTaskResult](
		"nico", "wait_for_task", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.WaitForTaskActivity, activity.RegisterOptions{Name: "nico/wait_for_task"})
	result, err := executeRackBinding(t, env, m, `def main():
    return nico.wait_for_task("hall-1", "task-1", "site-1", timeout="1m", poll_interval="1ms")
`)
	if err != nil {
		t.Fatalf("wait_for_task binding: %v", err)
	}
	task, ok := result.(*Task)
	if !ok || task.Status != TaskStatusSucceeded || task.Description != "native field" || calls.Load() != 2 {
		t.Fatalf("wait_for_task result=%#v calls=%d", result, calls.Load())
	}
	if task.Report == nil || task.Report.Stages[0].Steps[0].ComponentType != "BMC" {
		t.Fatalf("wait_for_task report = %#v", task.Report)
	}
}

func TestWaitForTasksBindingPollsConcurrentlyAndPreservesOrder(t *testing.T) {
	var failedTaskObserved atomic.Bool
	waitActivity := func(_ context.Context, args GetTaskArgs) (*WaitForTaskResult, error) {
		if args.DataHall != "hall-1" || args.SiteID != "site-1" {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("unexpected wait_for_task args: %#v", args), "TestError", nil,
			)
		}
		switch args.TaskID {
		case "task-succeeded":
			if !failedTaskObserved.Load() {
				return nil, temporal.NewApplicationError("task is still running", nicoTaskPendingErrorType)
			}
			return &WaitForTaskResult{Task: &Task{ID: args.TaskID, Status: TaskStatusSucceeded}}, nil
		case "task-failed":
			failedTaskObserved.Store(true)
			return &WaitForTaskResult{Task: &Task{ID: args.TaskID, Status: TaskStatusFailed}}, nil
		default:
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("unexpected task ID %q", args.TaskID), "TestError", nil,
			)
		}
	}
	m := &Module{
		activities: &activities{halls: []dataHallEntry{{cluster: "hall-1"}}},
		waitForTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, WaitForTaskResult](
			"nico", "wait_for_task", nil, temporalutil.DefaultFastTimeout,
		),
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(waitActivity, activity.RegisterOptions{Name: "nico/wait_for_task"})
	result, err := executeRackBinding(t, env, m, `def main():
    return nico.wait_for_tasks("hall-1", ["task-succeeded", "task-failed"], "site-1", timeout="1m", poll_interval="1ms")
`)
	if err != nil {
		t.Fatalf("wait_for_tasks binding: %v", err)
	}
	tasks, ok := result.([]any)
	if !ok || len(tasks) != 2 {
		t.Fatalf("wait_for_tasks result = %#v", result)
	}
	succeeded, succeededOK := tasks[0].(*Task)
	failed, failedOK := tasks[1].(*Task)
	if !succeededOK || !failedOK || succeeded.ID != "task-succeeded" ||
		succeeded.Status != TaskStatusSucceeded || failed.ID != "task-failed" ||
		failed.Status != TaskStatusFailed {
		t.Fatalf("wait_for_tasks tasks = %#v", tasks)
	}
}

func TestWaitForTasksBindingReturnsEmptyWithoutActivity(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := &Module{activities: &activities{halls: []dataHallEntry{{cluster: "hall-1"}}}}
	result, err := executeRackBinding(t, env, m,
		"def main():\n    return nico.wait_for_tasks(\"hall-1\", [], \"site-1\")\n")
	if err != nil {
		t.Fatalf("wait_for_tasks binding: %v", err)
	}
	if tasks, ok := result.([]any); !ok || len(tasks) != 0 {
		t.Fatalf("wait_for_tasks result = %#v, want empty list", result)
	}
}

func TestWaitForTasksBindingRejectsEmptyTaskIDBeforeActivity(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	_, err := executeRackBinding(t, env, &Module{},
		"def main():\n    return nico.wait_for_tasks(\"hall-1\", [\"task-1\", \"\"], \"site-1\")\n")
	if err == nil || !strings.Contains(err.Error(), "task_ids[1] is required") {
		t.Fatalf("wait_for_tasks error = %v, want empty task ID rejection", err)
	}
}

func TestGetTaskBindingPreservesAbsentReport(t *testing.T) {
	client := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"id":"task-1","status":"Succeeded"}`)
	})
	a := rackActivities(t, client)
	m := &Module{activities: a, getTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, GetTaskResult](
		"nico", "get_task", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.GetTaskActivity, activity.RegisterOptions{Name: "nico/get_task"})
	result, err := executeRackBinding(t, env, m, "def main():\n    return nico.get_task(\"dh1\", \"task-1\", \"site-1\")\n")
	if err != nil {
		t.Fatalf("get_task binding: %v", err)
	}
	if task, ok := result.(*Task); !ok || task.Report != nil {
		t.Fatalf("get_task report = %#v, want absent", result)
	}
}

func TestWaitForTaskBindingRejectsInvalidIdentityWithoutIO(t *testing.T) {
	for name, script := range map[string]string{
		"missing task id": "def main():\n    return nico.wait_for_task(\"hall-1\", \"\", \"site-1\")\n",
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			client := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
			a := &activities{halls: []dataHallEntry{{cluster: "hall-1", client: client}}}
			m := &Module{activities: a, waitForTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, WaitForTaskResult](
				"nico", "wait_for_task", nil, temporalutil.DefaultFastTimeout,
			)}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(a.WaitForTaskActivity, activity.RegisterOptions{Name: "nico/wait_for_task"})
			if _, err := executeRackBinding(t, env, m, script); err == nil {
				t.Fatal("wait_for_task succeeded, want identity error")
			}
			if calls.Load() != 0 {
				t.Fatalf("NICo requests = %d, want zero", calls.Load())
			}
		})
	}
}

func TestWaitForTaskBindingRejectsInvalidDurationsWithoutIO(t *testing.T) {
	for name, script := range map[string]string{
		"unparseable timeout":   "def main():\n    return nico.wait_for_task(\"dh1\", \"task-1\", \"site-1\", timeout=\"later\")\n",
		"zero timeout":          "def main():\n    return nico.wait_for_task(\"dh1\", \"task-1\", \"site-1\", timeout=\"0s\")\n",
		"negative timeout":      "def main():\n    return nico.wait_for_task(\"dh1\", \"task-1\", \"site-1\", timeout=\"-1s\")\n",
		"unparseable interval":  "def main():\n    return nico.wait_for_task(\"dh1\", \"task-1\", \"site-1\", poll_interval=\"later\")\n",
		"zero interval":         "def main():\n    return nico.wait_for_task(\"dh1\", \"task-1\", \"site-1\", poll_interval=\"0s\")\n",
		"negative interval":     "def main():\n    return nico.wait_for_task(\"dh1\", \"task-1\", \"site-1\", poll_interval=\"-1s\")\n",
		"interval over timeout": "def main():\n    return nico.wait_for_task(\"dh1\", \"task-1\", \"site-1\", timeout=\"1s\", poll_interval=\"2s\")\n",
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			client := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
			a := rackActivities(t, client)
			m := &Module{activities: a, waitForTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, WaitForTaskResult](
				"nico", "wait_for_task", nil, temporalutil.DefaultFastTimeout,
			)}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(a.WaitForTaskActivity, activity.RegisterOptions{Name: "nico/wait_for_task"})
			if _, err := executeRackBinding(t, env, m, script); err == nil {
				t.Fatal("wait_for_task succeeded, want duration error")
			}
			if calls.Load() != 0 {
				t.Fatalf("NICo requests = %d, want zero", calls.Load())
			}
		})
	}
}

func TestListRacksBindingRoutesByDataHall(t *testing.T) {
	var wrongCalls atomic.Int32
	wrong := rackAPIClient(t, func(http.ResponseWriter, *http.Request) {
		wrongCalls.Add(1)
	})
	var selectedCalls atomic.Int32
	selected := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		selectedCalls.Add(1)
		if r.URL.Path != "/v2/org/test org/nico/rack" {
			t.Errorf("path = %q", r.URL.Path)
		}
		want := map[string]string{
			"siteId": "site-2", "includeComponents": "true", "name": "rack-b",
			"manufacturer": "vendor", "pageNumber": "2", "pageSize": "7",
		}
		for key, value := range want {
			if got := r.URL.Query().Get(key); got != value {
				t.Errorf("query %s = %q, want %q", key, got, value)
			}
		}
		fmt.Fprint(w, `[{"id":"rack-2","name":"rack-b"}]`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-1", client: wrong},
		{cluster: "hall-2", client: selected},
	}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ListRacksActivity, activity.RegisterOptions{Name: "nico/list_racks"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a), `def main():
    return nico.list_racks("hall-2", "site-2", include_components=True, name="rack-b", manufacturer="vendor", page_number=2, page_size=7)
`)
	if err != nil {
		t.Fatalf("list_racks binding: %v", err)
	}
	racks, ok := result.([]any)
	if !ok {
		t.Fatalf("list_racks result type = %T, want native list", result)
	}
	rack, ok := firstRack(racks)
	if !ok || rack.ID != "rack-2" {
		t.Fatalf("list_racks result = %#v", result)
	}
	if wrongCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Fatalf("requests: wrong=%d selected=%d", wrongCalls.Load(), selectedCalls.Load())
	}
}

func TestGetRackActivity_ClassifiesReadErrors(t *testing.T) {
	for name, status := range map[string]int{
		"not found":    http.StatusNotFound,
		"bad request":  http.StatusBadRequest,
		"precondition": http.StatusPreconditionFailed,
		"forbidden":    http.StatusForbidden,
		"unavailable":  http.StatusServiceUnavailable,
	} {
		t.Run(name, func(t *testing.T) {
			c := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "response", status)
			})
			a := rackActivities(t, c)
			_, err := executeTestActivity(t, a.GetRackActivity, GetRackArgs{DataHall: "dh1", RackID: "rack-1", SiteID: "site-1"})
			if status < http.StatusInternalServerError {
				assertApplicationError(t, err, nicoAPIErrorType, true)
				return
			}
			if err == nil {
				t.Fatal("GetRackActivity succeeded, want retryable error")
			}
			var appErr *temporal.ApplicationError
			if errors.As(err, &appErr) && appErr.NonRetryable() {
				t.Fatalf("GetRackActivity error = %v, want retryable", err)
			}
		})
	}
}

func TestGetRackBindingRoutesByDataHall(t *testing.T) {
	var wrongCalls atomic.Int32
	wrong := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { wrongCalls.Add(1) })
	var selectedCalls atomic.Int32
	selected := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		selectedCalls.Add(1)
		if r.URL.EscapedPath() != "/v2/org/test%20org/nico/rack/rack-2" {
			t.Errorf("path = %q", r.URL.EscapedPath())
		}
		if r.URL.Query().Get("siteId") != "site-2" || r.URL.Query().Get("includeComponents") != "true" {
			t.Errorf("query = %q", r.URL.RawQuery)
		}
		fmt.Fprint(w, `{"id":"rack-2","name":"selected"}`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-1", client: wrong},
		{cluster: "hall-2", client: selected},
	}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.GetRackActivity, activity.RegisterOptions{Name: "nico/get_rack"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a), `def main():
    return nico.get_rack("hall-2", "rack-2", "site-2", include_components=True)
`)
	if err != nil {
		t.Fatalf("get_rack binding: %v", err)
	}
	rack, ok := result.(*Rack)
	if !ok || rack.ID != "rack-2" || rack.Name != "selected" {
		t.Fatalf("get_rack result = %#v", result)
	}
	if _, exists := rack.Attrs()["data_hall"]; exists {
		t.Fatal("get_rack returned fabricated data_hall metadata")
	}
	if wrongCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Fatalf("requests: wrong=%d selected=%d", wrongCalls.Load(), selectedCalls.Load())
	}
}

func TestGetRackBindingRejectsInvalidRoutingWithoutIO(t *testing.T) {
	var calls atomic.Int32
	c := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
	a := rackActivities(t, c)
	for name, script := range map[string]string{
		"missing rack id": "def main():\n    return nico.get_rack(\"dh1\", site_id=\"site-1\")\n",
		"empty rack id":   "def main():\n    return nico.get_rack(\"dh1\", \"\", \"site-1\")\n",
	} {
		t.Run(name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(a.GetRackActivity, activity.RegisterOptions{Name: "nico/get_rack"})
			if _, err := executeRackBinding(t, env, newRackReadBindingModule(a), script); err == nil {
				t.Fatal("binding succeeded, want error")
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatalf("NICo requests = %d, want zero", calls.Load())
	}
}

func TestValidateRacksBindingRoutesByDataHall(t *testing.T) {
	var wrongCalls atomic.Int32
	wrong := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { wrongCalls.Add(1) })
	var selectedCalls atomic.Int32
	selected := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		selectedCalls.Add(1)
		if r.URL.Path != "/v2/org/test org/nico/rack/validation" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.URL.Query().Get("siteId") != "site-2" || r.URL.Query().Get("name") != "rack-b" || r.URL.Query().Get("manufacturer") != "vendor" {
			t.Errorf("query = %q", r.URL.RawQuery)
		}
		fmt.Fprint(w, `{"totalDiffs":1,"mismatchCount":1}`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-1", client: wrong},
		{cluster: "hall-2", client: selected},
	}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ValidateRacksActivity, activity.RegisterOptions{Name: "nico/validate_racks"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a), `def main():
    return nico.validate_racks("hall-2", "site-2", name="rack-b", manufacturer="vendor")
`)
	if err != nil {
		t.Fatalf("validate_racks binding: %v", err)
	}
	validation, ok := result.(*RackValidationResult)
	if !ok || validation.TotalDiffs != 1 || validation.MismatchCount != 1 {
		t.Fatalf("validate_racks result = %#v", result)
	}
	attrs := validation.Attrs()
	if _, exists := attrs["success"]; exists {
		t.Fatal("validate_racks returned an envelope")
	}
	if wrongCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Fatalf("requests: wrong=%d selected=%d", wrongCalls.Load(), selectedCalls.Load())
	}
}

func TestValidateRackBindingRoutesByDataHall(t *testing.T) {
	var wrongCalls atomic.Int32
	wrong := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { wrongCalls.Add(1) })
	var selectedCalls atomic.Int32
	selected := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		selectedCalls.Add(1)
		if r.URL.Path != "/v2/org/test org/nico/rack/rack-2/validation" || r.URL.Query().Get("siteId") != "site-2" {
			t.Errorf("request = %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		fmt.Fprint(w, `{"totalDiffs":2,"missingCount":1}`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-1", client: wrong},
		{cluster: "hall-2", client: selected},
	}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ValidateRackActivity, activity.RegisterOptions{Name: "nico/validate_rack"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a), `def main():
    return nico.validate_rack("hall-2", "rack-2", "site-2")
`)
	if err != nil {
		t.Fatalf("validate_rack binding: %v", err)
	}
	validation, ok := result.(*RackValidationResult)
	if !ok || validation.TotalDiffs != 2 || validation.MissingCount != 1 {
		t.Fatalf("validate_rack result = %#v", result)
	}
	if _, exists := validation.Attrs()["success"]; exists {
		t.Fatal("validate_rack returned an envelope")
	}
	if wrongCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Fatalf("requests: wrong=%d selected=%d", wrongCalls.Load(), selectedCalls.Load())
	}
}

func TestValidateRackBindingRejectsInvalidRoutingWithoutIO(t *testing.T) {
	var calls atomic.Int32
	c := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
	a := rackActivities(t, c)
	for name, script := range map[string]string{
		"missing rack id": "def main():\n    return nico.validate_rack(\"dh1\", site_id=\"site-1\")\n",
		"empty rack id":   "def main():\n    return nico.validate_rack(\"dh1\", \"\", \"site-1\")\n",
	} {
		t.Run(name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(a.ValidateRackActivity, activity.RegisterOptions{Name: "nico/validate_rack"})
			if _, err := executeRackBinding(t, env, newRackReadBindingModule(a), script); err == nil {
				t.Fatal("binding succeeded, want error")
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatalf("NICo requests = %d, want zero", calls.Load())
	}
}

func TestListRacksBindingConvertsNICoNullToEmptyList(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "null")
	})
	a := rackActivities(t, c)
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ListRacksActivity, activity.RegisterOptions{Name: "nico/list_racks"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a), "def main():\n    return nico.list_racks(\"dh1\", \"site-1\")\n")
	if err != nil {
		t.Fatalf("list_racks binding: %v", err)
	}
	racks, ok := result.([]any)
	if !ok || racks == nil || len(racks) != 0 {
		t.Fatalf("list_racks result = %#v, want non-nil empty list", result)
	}
}

func TestListRackTasksBindingConvertsNICoNullToEmptyList(t *testing.T) {
	c := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "null")
	})
	a := rackActivities(t, c)
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ListRackTasksActivity, activity.RegisterOptions{Name: "nico/list_rack_tasks"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a),
		"def main():\n    return nico.list_rack_tasks(\"dh1\", \"rack-1\", \"site-1\")\n")
	if err != nil {
		t.Fatalf("list_rack_tasks binding: %v", err)
	}
	if tasks, ok := result.([]any); !ok || tasks == nil || len(tasks) != 0 {
		t.Fatalf("list_rack_tasks result = %#v, want non-nil empty list", result)
	}
}

// The site is a NICo argument, not a route. Only an empty or unknown
// data_hall can fail routing, and it fails before the activity is scheduled.
func TestListRacksBindingRejectsRoutingBeforeScheduling(t *testing.T) {
	tests := []struct {
		name     string
		dataHall string
		wantErr  string
	}{
		{name: "empty data hall", dataHall: "", wantErr: "data_hall is required; configured: hall-1, hall-3"},
		{name: "unknown data hall", dataHall: "hall-9", wantErr: `unknown data hall "hall-9"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			halls := []dataHallEntry{{cluster: "hall-1"}, {cluster: "hall-3"}}
			for i := range halls {
				halls[i].client = rackAPIClient(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
			}
			a := &activities{halls: halls}
			var scheduled atomic.Int32
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(func(ctx context.Context, args ListRacksArgs) (*ListRacksResult, error) {
				scheduled.Add(1)
				return a.ListRacksActivity(ctx, args)
			}, activity.RegisterOptions{Name: "nico/list_racks"})
			script := fmt.Sprintf("def main():\n    return nico.list_racks(%q, \"site-2\")\n", tt.dataHall)
			_, err := executeRackBinding(t, env, newRackReadBindingModule(a), script)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("list_racks binding error = %v, want %q", err, tt.wantErr)
			}
			if scheduled.Load() != 0 || calls.Load() != 0 {
				t.Fatalf("activity scheduled %d time(s), NICo requests = %d, want zero and zero", scheduled.Load(), calls.Load())
			}
		})
	}
}

func TestListRacksBindingRoutesTwoNamedConnections(t *testing.T) {
	var site1Calls, site2Calls atomic.Int32
	site1 := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		site1Calls.Add(1)
		if r.URL.Query().Get("siteId") != "site-1" {
			t.Errorf("site-1 query = %q", r.URL.RawQuery)
		}
		fmt.Fprint(w, `[{"id":"rack-1"}]`)
	})
	site2 := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		site2Calls.Add(1)
		if r.URL.Query().Get("siteId") != "site-2" {
			t.Errorf("site-2 query = %q", r.URL.RawQuery)
		}
		fmt.Fprint(w, `[{"id":"rack-2"}]`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-1", client: site1},
		{cluster: "hall-2", client: site2},
	}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ListRacksActivity, activity.RegisterOptions{Name: "nico/list_racks"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a), `def main():
    return [nico.list_racks("hall-1", "site-1")[0].id, nico.list_racks("hall-2", "site-2")[0].id]
`)
	if err != nil {
		t.Fatalf("two-site list_racks binding: %v", err)
	}
	if got, ok := result.([]any); !ok || !reflect.DeepEqual(got, []any{"rack-1", "rack-2"}) {
		t.Fatalf("two-site result = %#v", result)
	}
	if site1Calls.Load() != 1 || site2Calls.Load() != 1 {
		t.Fatalf("requests: site-1=%d site-2=%d", site1Calls.Load(), site2Calls.Load())
	}
}

func TestListMachinesBindingRoutesToNamedDataHall(t *testing.T) {
	var defaultCalls atomic.Int32
	defaultClient := rackAPIClient(t, func(http.ResponseWriter, *http.Request) { defaultCalls.Add(1) })
	var explicitCalls atomic.Int32
	explicitClient := rackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		explicitCalls.Add(1)
		if r.URL.Path != "/v2/org/test org/nico/machine" {
			t.Errorf("path = %q", r.URL.Path)
		}
		fmt.Fprint(w, `[{"id":"machine-explicit"}]`)
	})
	a := &activities{halls: []dataHallEntry{
		{cluster: "hall-default", client: defaultClient},
		{cluster: "hall-explicit", client: explicitClient},
	}}
	m := &Module{activities: a, listMachinesActFn: temporalutil.NewExecuteActivityFunc[ListMachinesArgs, ListMachinesResult](
		"nico", "list_machines", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ListMachinesActivity, activity.RegisterOptions{Name: "nico/list_machines"})
	result, err := executeRackBinding(t, env, m, "def main():\n    return nico.list_machines(\"hall-explicit\")\n")
	if err != nil {
		t.Fatalf("list_machines binding: %v", err)
	}
	machines, ok := result.(*ListMachinesResult)
	if !ok || machines.Count != 1 || machines.Machines[0].ID != "machine-explicit" || machines.Machines[0].DataHall != "hall-explicit" {
		t.Fatalf("list_machines result = %#v", result)
	}
	if defaultCalls.Load() != 0 || explicitCalls.Load() != 1 {
		t.Fatalf("requests: default=%d explicit=%d", defaultCalls.Load(), explicitCalls.Load())
	}
}

func TestListRacksBindingUsesAgentRelay(t *testing.T) {
	var calls atomic.Int32
	c := agentRackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v2/org/test org/nico/rack" || r.URL.Query().Get("siteId") != "site-agent" {
			t.Errorf("Agent-forwarded request = %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		if r.Header.Get("Authorization") != "Bearer agent-token" {
			t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
		}
		fmt.Fprint(w, `[{"id":"rack-agent"}]`)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "hall-agent", client: c}}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.ListRacksActivity, activity.RegisterOptions{Name: "nico/list_racks"})
	result, err := executeRackBinding(t, env, newRackReadBindingModule(a), "def main():\n    return nico.list_racks(\"hall-agent\", \"site-agent\")\n")
	if err != nil {
		t.Fatalf("list_racks Agent binding: %v", err)
	}
	racks, ok := result.([]any)
	rack, one := firstRack(racks)
	if !ok || !one || rack.ID != "rack-agent" || calls.Load() != 1 {
		t.Fatalf("list_racks Agent result = %#v, calls = %d", result, calls.Load())
	}
}

func TestFirmwareUpdateRackBindingUsesAgentRelay(t *testing.T) {
	var calls atomic.Int32
	c := agentRackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodPatch || r.URL.Path != "/v2/org/test org/nico/rack/rack-agent/firmware" {
			t.Errorf("Agent-forwarded request = %s %s", r.Method, r.URL.Path)
		}
		body := taskRunBody(t, r)
		if body["siteId"] != "site-agent" || body["version"] != "milestone" {
			t.Errorf("Agent-forwarded body = %#v", body)
		}
		fmt.Fprint(w, `{"taskIds":["task-agent"]}`)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "hall-agent", client: c}}}
	m := &Module{activities: a, firmwareUpdateRackActFn: temporalutil.NewExecuteActivityFunc[FirmwareUpdateRackArgs, FirmwareUpdateRackResult](
		"nico", "firmware_update_rack", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.FirmwareUpdateRackActivity, activity.RegisterOptions{Name: "nico/firmware_update_rack"})
	result, err := executeRackBinding(t, env, m, `def main():
    return nico.firmware_update_rack("hall-agent", "rack-agent", "site-agent", version="milestone")
`)
	if err != nil {
		t.Fatalf("firmware_update_rack Agent binding: %v", err)
	}
	if result != "task-agent" || calls.Load() != 1 {
		t.Fatalf("firmware_update_rack Agent result=%#v calls=%d", result, calls.Load())
	}
}

func TestGetTaskBindingUsesAgentRelay(t *testing.T) {
	var calls atomic.Int32
	c := agentRackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test org/nico/task/task-agent" || r.URL.Query().Get("siteId") != "site-agent" {
			t.Errorf("Agent-forwarded request = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		fmt.Fprint(w, `{"id":"task-agent","status":"Succeeded"}`)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "hall-agent", client: c}}}
	m := &Module{activities: a, getTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, GetTaskResult](
		"nico", "get_task", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.GetTaskActivity, activity.RegisterOptions{Name: "nico/get_task"})
	result, err := executeRackBinding(t, env, m, "def main():\n    return nico.get_task(\"hall-agent\", \"task-agent\", \"site-agent\")\n")
	if err != nil {
		t.Fatalf("get_task Agent binding: %v", err)
	}
	if task, ok := result.(*Task); !ok || task.ID != "task-agent" || calls.Load() != 1 {
		t.Fatalf("get_task Agent result=%#v calls=%d", result, calls.Load())
	}
}

func TestWaitForTaskBindingUsesAgentRelay(t *testing.T) {
	var calls atomic.Int32
	c := agentRackAPIClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test org/nico/task/task-agent" || r.URL.Query().Get("siteId") != "site-agent" {
			t.Errorf("Agent-forwarded request = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		status := TaskStatusPending
		if calls.Add(1) > 1 {
			status = TaskStatusSucceeded
		}
		fmt.Fprintf(w, `{"id":"task-agent","status":%q}`, status)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "hall-agent", client: c}}}
	m := &Module{activities: a, waitForTaskActFn: temporalutil.NewExecuteActivityFunc[GetTaskArgs, WaitForTaskResult](
		"nico", "wait_for_task", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.WaitForTaskActivity, activity.RegisterOptions{Name: "nico/wait_for_task"})
	result, err := executeRackBinding(t, env, m, `def main():
    return nico.wait_for_task("hall-agent", "task-agent", "site-agent", timeout="1m", poll_interval="1ms")
`)
	if err != nil {
		t.Fatalf("wait_for_task Agent binding: %v", err)
	}
	if task, ok := result.(*Task); !ok || task.Status != TaskStatusSucceeded || calls.Load() != 2 {
		t.Fatalf("wait_for_task Agent result=%#v calls=%d", result, calls.Load())
	}
}

func TestBatchRackSubmitterBindingsConvertNICoNullToEmptyLists(t *testing.T) {
	for name, script := range map[string]string{
		"firmware_update_racks": "def main():\n    return nico.firmware_update_racks(\"hall-1\", [], \"site-1\")\n",
		"power_cycle_racks":     "def main():\n    return nico.power_cycle_racks(\"hall-1\", [], \"site-1\")\n",
	} {
		t.Run(name, func(t *testing.T) {
			client := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{"taskIds":null}`) })
			a := &activities{halls: []dataHallEntry{{cluster: "hall-1", client: client}}}
			m := &Module{
				activities:               a,
				firmwareUpdateRacksActFn: temporalutil.NewExecuteActivityFunc[FirmwareUpdateRacksArgs, FirmwareUpdateRacksResult]("nico", "firmware_update_racks", nil, temporalutil.DefaultFastTimeout),
				powerControlRacksActFn:   temporalutil.NewExecuteActivityFunc[PowerControlRacksArgs, PowerControlRacksResult]("nico", "power_cycle_racks", nil, temporalutil.DefaultFastTimeout),
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(a.FirmwareUpdateRacksActivity, activity.RegisterOptions{Name: "nico/firmware_update_racks"})
			env.RegisterActivityWithOptions(a.PowerControlRacksActivity, activity.RegisterOptions{Name: "nico/power_cycle_racks"})
			result, err := executeRackBinding(t, env, m, script)
			if err != nil {
				t.Fatalf("%s binding: %v", name, err)
			}
			if got, ok := result.([]any); !ok || len(got) != 0 {
				t.Fatalf("result=%#v, want non-nil empty list", result)
			}
		})
	}
}

// --- module surface ---

func TestWaitForTaskActivityOptions(t *testing.T) {
	options := waitForTaskActivityOptions(30*time.Minute, 45*time.Second)
	activityOptions := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	options(&activityOptions)
	if activityOptions.ScheduleToCloseTimeout != 30*time.Minute {
		t.Fatalf("ScheduleToCloseTimeout = %s", activityOptions.ScheduleToCloseTimeout)
	}
	if activityOptions.RetryPolicy == nil || activityOptions.RetryPolicy.InitialInterval != 45*time.Second ||
		activityOptions.RetryPolicy.BackoffCoefficient != 1 || activityOptions.RetryPolicy.MaximumInterval != 45*time.Second {
		t.Fatalf("RetryPolicy = %#v", activityOptions.RetryPolicy)
	}
}

func TestRackStarTypesCoverEveryReachableType(t *testing.T) {
	// Every type reachable from a rack binding's return value needs a
	// registered StarType, or scripts cannot introspect what they are handed.
	registered := map[reflect.Type]bool{}
	for _, starType := range rackStarTypes() {
		rt := starType.ReflectType()
		if registered[rt] {
			t.Errorf("type %s registered more than once", rt)
		}
		registered[rt] = true
	}
	for _, reachable := range []any{
		Rack{},
		Component{},
		RackLocation{},
		BMCInfo{},
		RackValidationResult{},
		ComponentDiff{},
		FieldDiff{},
		Task{},
		TaskReport{},
		TaskReportStage{},
		TaskReportStep{},
	} {
		if rt := reflect.TypeOf(reachable); !registered[rt] {
			t.Errorf("type %s is returned by a rack binding but has no registered StarType", rt)
		}
	}
}

func TestRackAttrs_Keys(t *testing.T) {
	for name, attrs := range map[string]map[string]interface{}{
		"Rack":                 toAnyMap((&Rack{}).Attrs()),
		"Component":            toAnyMap((&Component{}).Attrs()),
		"RackValidationResult": toAnyMap((&RackValidationResult{}).Attrs()),
		"Task":                 toAnyMap((&Task{}).Attrs()),
		"TaskReport":           toAnyMap((&TaskReport{}).Attrs()),
		"TaskReportStage":      toAnyMap((&TaskReportStage{}).Attrs()),
		"TaskReportStep":       toAnyMap((&TaskReportStep{}).Attrs()),
	} {
		if len(attrs) == 0 {
			t.Errorf("%s.Attrs() is empty", name)
		}
	}
	required := map[string][]string{
		"Rack":                 {"id", "name", "components"},
		"Component":            {"firmware_version", "component_id", "power_state"},
		"RackValidationResult": {"diffs", "total_diffs", "mismatch_count", "clean"},
		"Task":                 {"id", "status", "report", "terminal", "succeeded"},
		"TaskReport":           {"version", "stages", "error"},
		"TaskReportStage":      {"number", "status", "steps", "started_at", "finished_at", "error"},
		"TaskReportStep":       {"component_type", "status", "total_components", "completed_components", "failed_components"},
	}
	actual := map[string]map[string]interface{}{
		"Rack":                 toAnyMap((&Rack{}).Attrs()),
		"Component":            toAnyMap((&Component{}).Attrs()),
		"RackValidationResult": toAnyMap((&RackValidationResult{}).Attrs()),
		"Task":                 toAnyMap((&Task{}).Attrs()),
		"TaskReport":           toAnyMap((&TaskReport{}).Attrs()),
		"TaskReportStage":      toAnyMap((&TaskReportStage{}).Attrs()),
		"TaskReportStep":       toAnyMap((&TaskReportStep{}).Attrs()),
	}
	for typeName, keys := range required {
		for _, key := range keys {
			if _, ok := actual[typeName][key]; !ok {
				t.Errorf("%s.Attrs() missing key %q", typeName, key)
			}
		}
	}
}

func toAnyMap(d scriptrt.StarDict) map[string]interface{} {
	out := make(map[string]interface{}, len(d))
	for k, v := range d {
		out[k] = v
	}
	return out
}

// submissions is the complete set of calls that start work in NICo;
// transitions are deliberately absent.
func TestSubmissionsDoNotRetryUnconfirmedOutcomes(t *testing.T) {
	submissions := map[string]func(*testing.T, *client) error{
		"bmc_reset": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).BmcResetRESTActivity,
				BmcResetArgs{DataHall: "dh1", MachineID: "host-1"})
			return err
		},
		"firmware_update_rack": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).FirmwareUpdateRackActivity,
				FirmwareUpdateRackArgs{DataHall: "dh1", SiteID: "site-1", RackID: "rack-1", Version: "24.11.0"})
			return err
		},
		"firmware_update_racks": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).FirmwareUpdateRacksActivity,
				FirmwareUpdateRacksArgs{DataHall: "dh1", SiteID: "site-1", RackNames: []string{"rack-a"}, Version: "24.11.0"})
			return err
		},
		"power_cycle_rack": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).PowerControlRackActivity,
				PowerControlRackArgs{DataHall: "dh1", SiteID: "site-1", RackID: "rack-1", State: PowerStateCycle})
			return err
		},
		"power_cycle_racks": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).PowerControlRacksActivity,
				PowerControlRacksArgs{DataHall: "dh1", SiteID: "site-1", RackNames: []string{"rack-a"}, State: PowerStateCycle})
			return err
		},
		"firmware_update_tray": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).FirmwareUpdateTrayActivity,
				FirmwareUpdateTrayArgs{DataHall: "dh1", SiteID: "site-1", TrayID: "tray-1", Version: "milestone", Targets: []string{"bmc"}})
			return err
		},
		"firmware_update_trays": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).FirmwareUpdateTraysActivity,
				FirmwareUpdateTraysArgs{DataHall: "dh1", SiteID: "site-1", Version: "milestone", Targets: []string{"bmc"}})
			return err
		},
		"power_cycle_tray": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).PowerControlTrayActivity,
				PowerControlTrayArgs{DataHall: "dh1", SiteID: "site-1", TrayID: "tray-1", State: PowerStateCycle})
			return err
		},
		"power_cycle_trays": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).PowerControlTraysActivity,
				PowerControlTraysArgs{DataHall: "dh1", SiteID: "site-1", State: PowerStateCycle})
			return err
		},
		"create_task_run": func(t *testing.T, c *client) error {
			_, err := executeTestActivity(t, rackActivities(t, c).CreateTaskRunActivity, CreateTaskRunArgs{
				DataHall: "dh1",
				SiteID:   "site-1", Name: "campaign", Operation: firmwareRun("milestone", "bmc"), MaxConcurrentTargets: 1,
			})
			return err
		},
	}

	type submissionFailure struct {
		newClient        func(*testing.T, http.HandlerFunc) *client
		handler          http.HandlerFunc
		wantRetryable    bool
		wantNICoRequests int32
	}
	failures := map[string]submissionFailure{
		"connection dropped": {
			newClient:        rackAPIClient,
			wantNICoRequests: 1,
			handler: func(w http.ResponseWriter, _ *http.Request) {
				hijacked, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					panic(err)
				}
				hijacked.Close()
			},
		},
		"server error": {
			newClient:        rackAPIClient,
			wantNICoRequests: 1,
			handler: func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "boom", http.StatusServiceUnavailable)
			},
		},
		"token endpoint refuses connections": {
			newClient: func(t *testing.T, handler http.HandlerFunc) *client {
				tokenServer := httptest.NewServer(http.NotFoundHandler())
				tokenURL := tokenServer.URL
				tokenServer.Close()
				return rackAPIClientWithTokenURL(t, tokenURL, handler)
			},
			handler:          func(http.ResponseWriter, *http.Request) {},
			wantRetryable:    true,
			wantNICoRequests: 0,
		},
	}

	for name, submit := range submissions {
		t.Run(name, func(t *testing.T) {
			for failure, tc := range failures {
				t.Run(failure, func(t *testing.T) {
					var requests atomic.Int32
					c := tc.newClient(t, func(w http.ResponseWriter, r *http.Request) {
						requests.Add(1)
						tc.handler(w, r)
					})
					err := submit(t, c)
					if got := requests.Load(); got != tc.wantNICoRequests {
						t.Fatalf("NICo requests = %d, want %d", got, tc.wantNICoRequests)
					}
					if tc.wantRetryable {
						if err == nil {
							t.Fatal("submission succeeded, want retryable token-mint error")
						}
						var appErr *temporal.ApplicationError
						if errors.As(err, &appErr) && appErr.NonRetryable() {
							t.Fatalf("token-mint error is non-retryable: %v", err)
						}
						return
					}
					assertApplicationError(t, err, nicoSubmissionUnconfirmedErrorType, true)
					if !strings.Contains(err.Error(), "may already be running") {
						t.Fatalf("error does not say the submission may have landed: %v", err)
					}
				})
			}

			t.Run("rejected request keeps its definitive error", func(t *testing.T) {
				c := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "bad request", http.StatusBadRequest)
				})
				assertApplicationError(t, submit(t, c), nicoAPIErrorType, true)
			})

			t.Run("declined request stays retryable", func(t *testing.T) {
				c := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "slow down", http.StatusTooManyRequests)
				})
				err := submit(t, c)
				var appErr *temporal.ApplicationError
				if errors.As(err, &appErr) && appErr.NonRetryable() {
					t.Fatalf("rate-limited submission is non-retryable: %v", err)
				}
			})
		})
	}
}

// TestSubmissionWorkflowRetriesOnlyNICoRefusal verifies the Temporal retry
// mechanism rather than inferring it from an activity-only environment.
func TestSubmissionWorkflowRetriesOnlyNICoRefusal(t *testing.T) {
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Millisecond,
			BackoffCoefficient: 1,
			MaximumInterval:    time.Millisecond,
			MaximumAttempts:    2,
		},
	}

	t.Run("unconfirmed submission is attempted once", func(t *testing.T) {
		var attempts atomic.Int32
		client := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
			attempts.Add(1)
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		})
		activities := rackActivities(t, client)
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		env.RegisterActivity(activities.FirmwareUpdateRackActivity)
		env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
			ctx = workflow.WithActivityOptions(ctx, activityOptions)
			var result FirmwareUpdateRackResult
			err := workflow.ExecuteActivity(ctx, activities.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{
				DataHall: "dh1",
				RackID:   "rack-1", SiteID: "site-1", Version: "24.11.0",
			}).Get(ctx, &result)
			return result.TaskID, err
		})
		if got := attempts.Load(); got != 1 {
			t.Fatalf("NICo attempts = %d, want 1", got)
		}
		assertApplicationError(t, env.GetWorkflowError(), nicoSubmissionUnconfirmedErrorType, true)
	})

	t.Run("429 is retried then succeeds", func(t *testing.T) {
		var attempts atomic.Int32
		client := rackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
			if attempts.Add(1) == 1 {
				http.Error(w, "slow down", http.StatusTooManyRequests)
				return
			}
			fmt.Fprint(w, `{"taskIds":["task-1"]}`)
		})
		activities := rackActivities(t, client)
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		env.RegisterActivity(activities.FirmwareUpdateRackActivity)
		env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
			ctx = workflow.WithActivityOptions(ctx, activityOptions)
			var result FirmwareUpdateRackResult
			err := workflow.ExecuteActivity(ctx, activities.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{
				DataHall: "dh1",
				RackID:   "rack-1", SiteID: "site-1", Version: "24.11.0",
			}).Get(ctx, &result)
			return result.TaskID, err
		})
		if got := attempts.Load(); got != 2 {
			t.Fatalf("NICo attempts = %d, want 2", got)
		}
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
		var taskID string
		if err := env.GetWorkflowResult(&taskID); err != nil {
			t.Fatalf("get workflow result: %v", err)
		}
		if taskID != "task-1" {
			t.Fatalf("task ID = %q, want task-1", taskID)
		}
	})
}

func TestAgentConnectorFailureIsRetryableBeforeNICo(t *testing.T) {
	var requests atomic.Int32
	agentServer := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	t.Cleanup(agentServer.Close)

	c := &client{agent: &agentRESTClient{
		endpoint: agentServer.URL,
		connect: func() (*http.Client, error) {
			return nil, errors.New("Agent connector unavailable")
		},
	}}
	a := &activities{halls: []dataHallEntry{{cluster: "hall-agent", client: c}}}
	_, err := executeTestActivity(t, a.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{
		DataHall: "hall-agent",
		RackID:   "rack-1", SiteID: "site-agent", Version: "24.11.0",
	})
	if err == nil {
		t.Fatal("submission succeeded, want retryable Agent connector error")
	}
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.NonRetryable() {
		t.Fatalf("Agent connector error is non-retryable: %v", err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("NICo requests = %d, want zero", got)
	}
}

// Covers agentRESTClient.submitTaskRequest's own decoder.
func TestAgentSubmissionAcceptedResponseIsUnconfirmed(t *testing.T) {
	for name, body := range map[string]string{
		// Valid JSON the relay can carry, but not a task list: this reaches the
		// relay client's own decoder rather than failing envelope parsing.
		"undecodable task list": `{"taskIds":"task-1"}`,
		"empty task id":         `{"taskIds":[""]}`,
	} {
		t.Run(name, func(t *testing.T) {
			c := agentRackAPIClient(t, func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, body)
			})
			a := &activities{halls: []dataHallEntry{{cluster: "hall-agent", client: c}}}
			_, err := executeTestActivity(t, a.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{
				DataHall: "hall-agent",
				RackID:   "rack-1", SiteID: "site-agent", Version: "24.11.0",
			})
			assertApplicationError(t, err, nicoSubmissionUnconfirmedErrorType, true)
			if !strings.Contains(err.Error(), "NICo answered with a successful response") ||
				!strings.Contains(err.Error(), "the work exists") {
				t.Fatalf("relayed accepted response does not explain that NICo created work: %v", err)
			}
		})
	}
}
