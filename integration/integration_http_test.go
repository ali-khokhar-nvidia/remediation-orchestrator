// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
)

func TestHTTPModule(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "expected GET", http.StatusMethodNotAllowed)
			return
		}

		switch r.URL.Path {
		case "/with-headers":
			if got := r.Header.Get("X-Test-Header"); got != "literal-value" {
				http.Error(w, "missing literal header", http.StatusBadRequest)
				return
			}
			if got := r.Header.Get("Authorization"); got != "Bearer secret-token {secret:SHOULD_NOT_EXPAND}" {
				http.Error(w, "missing secret header", http.StatusUnauthorized)
				return
			}
		case "/without-headers":
			if got := r.Header.Get("Authorization"); got != "" {
				http.Error(w, "unexpected authorization header", http.StatusBadRequest)
				return
			}
		default:
			http.NotFound(w, r)
			return
		}

		w.WriteHeader(http.StatusCreated)
		if _, err := w.Write([]byte("http-ok")); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	scriptName := "http.star"
	script := fmt.Sprintf(`
def test_http_get():
    result = http.get("%s/with-headers", headers={
        "Authorization": "Bearer {secret:HTTP_TOKEN}",
        "X-Test-Header": "literal-value",
    })
    testing.assert(201, result.status_code)
    testing.assert("http-ok", result.body)

    no_headers_result = http.get("%s/without-headers")
    testing.assert(201, no_headers_result.status_code)
    testing.assert("http-ok", no_headers_result.body)

register_workflow(test_http_get)
	`, server.URL, server.URL)

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ""),
		WithModuleConfig("http", `timeout = "5s"`),
		WithSecrets(map[string]string{
			"HTTP_TOKEN": "secret-token {secret:SHOULD_NOT_EXPAND}",
		}),
		WithScript(scriptName, script),
	)

	workflowRun := env.RunWorkflow(scriptName, "test_http_get", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	assertHTTPActivitySchedule(t, env, workflowRun.GetID(), workflowRun.GetRunID(), "http/get", 2, 0)
}

func TestHTTPExplicitSecretsLeaveRequestDataLiteral(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/resource" || r.Header.Get("Authorization") != "Bearer header-value" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodGet:
			if r.URL.Query().Get("existing") != "keep" || r.URL.Query().Get("project") != "project & one" || r.URL.Query().Get("comment") != "{secret:UNTRUSTED}" || r.URL.Query().Get("malformed") != "{secret:}" {
				http.Error(w, "unexpected query", http.StatusBadRequest)
				return
			}
		case http.MethodPost:
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != `{"error_details":"{secret:UNTRUSTED} {secret:}","project":"body-value"}` {
				http.Error(w, "unexpected body", http.StatusBadRequest)
				return
			}
		default:
			http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	scriptName := "http_secret_fields.star"
	script := `
def test_http_secret_fields():
    headers = {"Authorization": "Bearer {secret:HEADER}"}
    get_result = http.get(
        "/resource?existing=keep",
        url_base_secret = "BASE_URL",
        headers = headers,
        query = {"comment": "{secret:UNTRUSTED}", "malformed": "{secret:}"},
        query_secrets = {"project": "PROJECT"},
        maestro = {"use_result": True},
    )
    testing.assert(False, get_result.is_err())
    testing.assert(200, get_result.unwrap().status_code)
    post_result = http.post(
        "/resource",
        url_base_secret = "BASE_URL",
        body = '{"error_details":"{secret:UNTRUSTED} {secret:}"}',
        body_secrets = {"project": "BODY"},
        headers = headers,
        maestro = {"use_result": True},
    )
    testing.assert(False, post_result.is_err())
    testing.assert(200, post_result.unwrap().status_code)

register_workflow(test_http_secret_fields)
	`
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ""),
		WithModuleConfig("http", `timeout = "5s"`),
		WithSecrets(map[string]string{
			"BASE_URL": server.URL,
			"PROJECT":  "project & one",
			"BODY":     "body-value",
			"HEADER":   "header-value",
		}),
		WithScript(scriptName, script),
	)
	run := env.RunWorkflow(scriptName, "test_http_secret_fields", nil)
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	iter := env.TemporalService.GetClient().GetWorkflowHistory(t.Context(), run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	activities := 0
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			t.Fatalf("read workflow history: %v", err)
		}
		attrs := event.GetActivityTaskScheduledEventAttributes()
		if attrs == nil {
			continue
		}
		name := attrs.GetActivityType().GetName()
		if name != "http/get" && name != "http/post" {
			continue
		}
		activities++
		for _, payload := range attrs.GetInput().GetPayloads() {
			data := string(payload.GetData())
			for _, secret := range []string{server.URL, "project & one", "body-value", "header-value"} {
				if strings.Contains(data, secret) {
					t.Fatalf("%s activity input contains a resolved secret", name)
				}
			}
			if !strings.Contains(data, "BASE_URL") {
				t.Fatalf("%s activity input lacks the URL base secret name", name)
			}
		}
	}
	if activities != 2 {
		t.Fatalf("HTTP activities = %d, want 2", activities)
	}
}

func TestHTTPPollJSON(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	var terminalAttempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "expected GET", http.StatusMethodNotAllowed)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer secret-token" {
			http.Error(w, "missing secret header", http.StatusUnauthorized)
			return
		}
		if got := r.Header.Get("X-Test-Header"); got != "literal-value" {
			http.Error(w, "missing literal header", http.StatusBadRequest)
			return
		}
		if r.URL.Path == "/terminal" {
			terminalAttempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"category":"permanent"}}`))
			return
		}

		switch attempts.Add(1) {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`rate-limited`))
			return
		case 2:
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"result":{}}`))
			return
		}
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":{"pending":0}}`))
	}))
	t.Cleanup(server.Close)

	scriptName := "http_poll_json.star"
	script := fmt.Sprintf(`
def test_http_poll_json():
    response, poll_error = http.poll_json(
        "%s/poll",
        ["result", "pending"],
        [0],
        30 * time.second,
        headers = {
            "Authorization": "Bearer {secret:HTTP_TOKEN}",
            "X-Test-Header": "literal-value",
        },
        retryable_status_codes = [429],
        retry = http.retry_policy(
            initial_interval = 2 * time.second,
            backoff_coefficient = 1.5,
            maximum_interval = 9 * time.second,
            maximum_attempts = 4,
            non_retryable_error_types = ["http.PermanentError"],
        ),
    )
    testing.assert("", poll_error)
    testing.assert(200, response.status_code)
    testing.assert('{"result":{"pending":0}}', response.body)
    testing.assert(7 * time.second, response.retry_after)

    response, poll_error = http.poll_json(
        "%s/terminal",
        ["result", "pending"],
        [0],
        30 * time.second,
        headers = {
            "Authorization": "Bearer {secret:HTTP_TOKEN}",
            "X-Test-Header": "literal-value",
        },
        retryable_status_codes = [503],
        retry = http.retry_policy(
            initial_interval = 2 * time.second,
            backoff_coefficient = 1.5,
            maximum_interval = 9 * time.second,
            maximum_attempts = 4,
            non_retryable_error_types = ["http.PermanentError"],
        ),
        terminal_error_path = ["error", "category"],
        terminal_error_values = ["permanent", "misconfigured"],
    )
    testing.assert("", poll_error)
    testing.assert(503, response.status_code)

register_workflow(test_http_poll_json)
	`, server.URL, server.URL)

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ""),
		WithModuleConfig("http", `timeout = "5s"`),
		WithSecrets(map[string]string{"HTTP_TOKEN": "secret-token"}),
		WithScript(scriptName, script),
	)

	workflowRun := env.RunWorkflow(scriptName, "test_http_poll_json", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("HTTP attempts = %d, want 3", got)
	}
	if got := terminalAttempts.Load(); got != 1 {
		t.Fatalf("terminal HTTP attempts = %d, want 1", got)
	}
	assertHTTPActivitySchedule(t, env, workflowRun.GetID(), workflowRun.GetRunID(), "http/poll_json", 2, 4, true)
	assertHTTPActivityTimeouts(t, env, workflowRun.GetID(), workflowRun.GetRunID(), "http/poll_json", 30*time.Second, 30*time.Second)
}

func TestHTTPRetryPolicy(t *testing.T) {
	t.Parallel()

	var abortedPosts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "expected POST", http.StatusMethodNotAllowed)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer secret-token" {
			http.Error(w, "missing secret header", http.StatusUnauthorized)
			return
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			http.Error(w, "unexpected content type", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "{}" {
			http.Error(w, "unexpected body", http.StatusBadRequest)
			return
		}

		switch r.URL.Path {
		case "/success":
			w.WriteHeader(http.StatusCreated)
			if _, err := w.Write([]byte("http-ok")); err != nil {
				t.Errorf("write response: %v", err)
			}
		case "/abort":
			abortedPosts.Add(1)
			panic(http.ErrAbortHandler)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	scriptName := "http_post.star"
	script := fmt.Sprintf(`
def test_default_retry():
    response = http.post("%s/success", body="{}", headers={"Authorization": "Bearer {secret:HTTP_TOKEN}"})
    testing.assert(201, response.status_code)
    testing.assert("http-ok", response.body)

def test_no_retry():
    result = http.post("%s/abort", body="{}", headers={"Authorization": "Bearer {secret:HTTP_TOKEN}"}, retry=False, maestro={"use_result": True})
    testing.assert(True, result.is_err())

def test_custom_retry_policy():
    response = http.post(
        "%s/success",
        body="{}",
        headers={"Authorization": "Bearer {secret:HTTP_TOKEN}"},
        retry=http.retry_policy(
            initial_interval=2 * time.second,
            backoff_coefficient=1.5,
            maximum_interval=9 * time.second,
            maximum_attempts=4,
            non_retryable_error_types=["http.PermanentError"],
        ),
    )
    testing.assert(201, response.status_code)

register_workflow(test_default_retry)
register_workflow(test_no_retry)
register_workflow(test_custom_retry_policy)
	`, server.URL, server.URL, server.URL)

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ""),
		WithModuleConfig("http", `timeout = "5s"`),
		WithSecrets(map[string]string{"HTTP_TOKEN": "secret-token"}),
		WithScript(scriptName, script),
	)

	tests := []struct {
		workflowName        string
		wantMaximumAttempts int32
		wantCustomPolicy    bool
	}{
		{workflowName: "test_default_retry", wantMaximumAttempts: 0},
		{workflowName: "test_no_retry", wantMaximumAttempts: 1},
		{workflowName: "test_custom_retry_policy", wantMaximumAttempts: 4, wantCustomPolicy: true},
	}
	for _, tt := range tests {
		workflowRun := env.RunWorkflow(scriptName, tt.workflowName, nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("%s workflow failed: %v", tt.workflowName, err)
		}
		assertHTTPActivitySchedule(t, env, workflowRun.GetID(), workflowRun.GetRunID(), "http/post", 1, tt.wantMaximumAttempts, tt.wantCustomPolicy)
	}

	if got := abortedPosts.Load(); got != 1 {
		t.Fatalf("aborted POST count = %d, want 1", got)
	}
}

func assertHTTPActivitySchedule(t *testing.T, env *TestEnvironment, workflowID, runID, activityName string, wantCount int, wantMaximumAttempts int32, wantCustomPolicy ...bool) {
	t.Helper()

	iter := env.TemporalService.GetClient().GetWorkflowHistory(t.Context(), workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	activityCount := 0
	foundSecretPlaceholder := false
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			t.Fatalf("read workflow history: %v", err)
		}

		attrs := event.GetActivityTaskScheduledEventAttributes()
		if attrs == nil || attrs.GetActivityType().GetName() != activityName {
			continue
		}
		activityCount++
		if got := attrs.GetRetryPolicy().GetMaximumAttempts(); got != wantMaximumAttempts {
			t.Fatalf("%s MaximumAttempts = %d, want %d", activityName, got, wantMaximumAttempts)
		}
		if len(wantCustomPolicy) > 0 && wantCustomPolicy[0] {
			policy := attrs.GetRetryPolicy()
			if got := policy.GetInitialInterval().AsDuration(); got != 2*time.Second {
				t.Fatalf("%s InitialInterval = %s, want 2s", activityName, got)
			}
			if got := policy.GetBackoffCoefficient(); got != 1.5 {
				t.Fatalf("%s BackoffCoefficient = %v, want 1.5", activityName, got)
			}
			if got := policy.GetMaximumInterval().AsDuration(); got != 9*time.Second {
				t.Fatalf("%s MaximumInterval = %s, want 9s", activityName, got)
			}
			wantErrorTypes := []string{"http.PermanentError"}
			if got := policy.GetNonRetryableErrorTypes(); !slices.Equal(got, wantErrorTypes) {
				t.Fatalf("%s NonRetryableErrorTypes = %v, want %v", activityName, got, wantErrorTypes)
			}
		}

		for _, payload := range attrs.GetInput().GetPayloads() {
			data := string(payload.GetData())
			if strings.Contains(data, "http.PermanentError") {
				t.Fatalf("http activity input recorded workflow-only retry policy: %s", data)
			}
			if strings.Contains(data, "secret-token") {
				t.Fatalf("http activity input recorded resolved secret: %s", data)
			}
			if strings.Contains(data, "{secret:HTTP_TOKEN}") {
				foundSecretPlaceholder = true
			}
		}
		if header := attrs.GetHeader(); header != nil {
			for key, payload := range header.GetFields() {
				data := string(payload.GetData())
				if strings.Contains(data, "secret-token") {
					t.Fatalf("http activity header %q recorded resolved secret: %s", key, data)
				}
			}
		}
	}
	if activityCount != wantCount {
		t.Fatalf("%s activity count = %d, want %d", activityName, activityCount, wantCount)
	}
	if !foundSecretPlaceholder {
		t.Fatalf("expected %s activity input to retain the {secret:HTTP_TOKEN} placeholder", activityName)
	}
}

func assertHTTPActivityTimeouts(t *testing.T, env *TestEnvironment, workflowID, runID, activityName string, wantStartToClose, wantScheduleToClose time.Duration) {
	t.Helper()

	iter := env.TemporalService.GetClient().GetWorkflowHistory(t.Context(), workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			t.Fatalf("read workflow history: %v", err)
		}
		attrs := event.GetActivityTaskScheduledEventAttributes()
		if attrs == nil || attrs.GetActivityType().GetName() != activityName {
			continue
		}
		if got := attrs.GetStartToCloseTimeout().AsDuration(); got != wantStartToClose {
			t.Fatalf("%s StartToCloseTimeout = %s, want %s", activityName, got, wantStartToClose)
		}
		if got := attrs.GetScheduleToCloseTimeout().AsDuration(); got != wantScheduleToClose {
			t.Fatalf("%s ScheduleToCloseTimeout = %s, want %s", activityName, got, wantScheduleToClose)
		}
		return
	}
	t.Fatalf("did not find scheduled %s activity", activityName)
}
