// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	stdhttp "net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func pollJSONValues(values ...starvalue.Value) *starvalue.List {
	return starvalue.NewList(values)
}

func pollJSONString(value string) pollJSONTerminalValue {
	return pollJSONTerminalValue{Kind: pollJSONScalarString, StringValue: value}
}

func pollJSONBoolean(value bool) pollJSONTerminalValue {
	return pollJSONTerminalValue{Kind: pollJSONScalarBoolean, BooleanValue: value}
}

func pollJSONInteger(value int64) pollJSONTerminalValue {
	return pollJSONTerminalValue{Kind: pollJSONScalarInteger, IntegerValue: value}
}

func TestPollJSONActivityClassifiesResponses(t *testing.T) {
	tests := []struct {
		name                 string
		status               int
		body                 string
		retryAfter           string
		terminalValues       []pollJSONTerminalValue
		retryableStatusCodes []int
		terminalErrorPath    []string
		terminalErrorValues  []pollJSONTerminalValue
		wantResponse         bool
		wantError            string
		wantRetryDelay       time.Duration
	}{
		{name: "string", status: 200, body: `{"result":{"state":"done"}}`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantResponse: true},
		{name: "boolean", status: 201, body: `{"result":{"state":true}}`, terminalValues: []pollJSONTerminalValue{pollJSONBoolean(true)}, wantResponse: true},
		{name: "maximum integer", status: 200, body: `{"result":{"state":9223372036854775807}}`, terminalValues: []pollJSONTerminalValue{pollJSONInteger(math.MaxInt64)}, wantResponse: true},
		{name: "non-2xx returned", status: 503, body: `not-json`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantResponse: true},
		{name: "listed non-2xx retried", status: 503, body: `super-secret-body`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, retryableStatusCodes: []int{503, 503}, wantError: "retryable status 503"},
		{name: "terminal error returned", status: 503, body: `{"error":{"category":"permanent"}}`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, retryableStatusCodes: []int{503}, terminalErrorPath: []string{"error", "category"}, terminalErrorValues: []pollJSONTerminalValue{pollJSONString("permanent"), pollJSONString("misconfigured")}, wantResponse: true},
		{name: "temporary error retried", status: 503, body: `{"error":{"category":"temporary"}}`, retryAfter: "17", terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, retryableStatusCodes: []int{503}, terminalErrorPath: []string{"error", "category"}, terminalErrorValues: []pollJSONTerminalValue{pollJSONString("permanent"), pollJSONString("misconfigured")}, wantError: "retryable status 503", wantRetryDelay: 17 * time.Second},
		{name: "missing path", status: 200, body: `{"result":{}}`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantError: "path is missing"},
		{name: "non-object path", status: 200, body: `{"result":"secret-value"}`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantError: "path is missing"},
		{name: "malformed JSON", status: 200, body: `{"result":`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantError: "not valid JSON"},
		{name: "trailing JSON", status: 200, body: `{"result":{"state":"done"}} {}`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantError: "more than one JSON value"},
		{name: "object selection", status: 200, body: `{"result":{"state":{}}}`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantError: "non-scalar"},
		{name: "array selection", status: 200, body: `{"result":{"state":[]}}`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantError: "non-scalar"},
		{name: "nonmatching string", status: 200, body: `{"result":{"state":"running"}}`, terminalValues: []pollJSONTerminalValue{pollJSONString("done")}, wantError: "has not reached"},
		{name: "string does not match integer", status: 200, body: `{"result":{"state":"1"}}`, terminalValues: []pollJSONTerminalValue{pollJSONInteger(1)}, wantError: "has not reached"},
		{name: "integer does not match boolean", status: 200, body: `{"result":{"state":1}}`, terminalValues: []pollJSONTerminalValue{pollJSONBoolean(true)}, wantError: "has not reached"},
		{name: "decimal does not match integer", status: 200, body: `{"result":{"state":1.0}}`, terminalValues: []pollJSONTerminalValue{pollJSONInteger(1)}, wantError: "has not reached"},
		{name: "exponent does not match integer", status: 200, body: `{"result":{"state":1e3}}`, terminalValues: []pollJSONTerminalValue{pollJSONInteger(1000)}, wantError: "has not reached"},
		{name: "null does not match", status: 200, body: `{"result":{"state":null}}`, terminalValues: []pollJSONTerminalValue{pollJSONString("")}, wantError: "has not reached"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
				if r.Method != stdhttp.MethodGet {
					t.Errorf("method = %s, want GET", r.Method)
				}
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			t.Cleanup(server.Close)

			a := &activities{client: server.Client(), timeout: time.Second}
			response, err := a.PollJSON(t.Context(), pollJSONActivityArgs{
				URL:                  server.URL,
				Path:                 []string{"result", "state"},
				TerminalValues:       tt.terminalValues,
				RetryableStatusCodes: tt.retryableStatusCodes,
				TerminalErrorPath:    tt.terminalErrorPath,
				TerminalErrorValues:  tt.terminalErrorValues,
			})
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("PollJSON() error = %v, want %q", err, tt.wantError)
				}
				if strings.Contains(err.Error(), tt.body) {
					t.Fatalf("PollJSON() error exposed response body: %q", err)
				}
				if tt.wantRetryDelay > 0 {
					var applicationError *temporal.ApplicationError
					if !errors.As(err, &applicationError) || applicationError.NextRetryDelay() != tt.wantRetryDelay {
						t.Fatalf("PollJSON() retry delay = %v, want %s", err, tt.wantRetryDelay)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("PollJSON() error = %v", err)
			}
			if !tt.wantResponse || response == nil || response.StatusCode != tt.status || response.Body != tt.body {
				t.Fatalf("PollJSON() response = %+v, want status %d and body %q", response, tt.status, tt.body)
			}
		})
	}
}

func TestPollJSONActivityRetriesUntilTerminalResponse(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
		switch attempts.Add(1) {
		case 1:
			w.WriteHeader(stdhttp.StatusTooManyRequests)
			_, _ = w.Write([]byte(`rate-limited-secret`))
			return
		case 2:
			w.WriteHeader(stdhttp.StatusCreated)
			_, _ = w.Write([]byte(`{"result":{}}`))
			return
		}
		w.WriteHeader(stdhttp.StatusOK)
		_, _ = w.Write([]byte(`{"result":{"state":"done"}}`))
	}))
	t.Cleanup(server.Close)

	a := &activities{client: server.Client(), timeout: time.Second}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(a.PollJSON, activity.RegisterOptions{Name: "http/poll_json"})
	m := &Module{pollJSONFn: temporalutil.NewExecuteActivityFunc(
		"http",
		"poll_json",
		a.PollJSON,
		temporalutil.Timeout{StartToClose: time.Minute, ScheduleToClose: time.Minute},
	)}

	var response *Response
	var pollError string
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var err error
		response, pollError, err = m.pollJSON(
			ctx,
			server.URL,
			[]string{"result", "state"},
			pollJSONValues(starvalue.String("done")),
			time.Minute,
			nil,
			"",
			pollJSONValues(starvalue.MakeInt(stdhttp.StatusTooManyRequests)),
			&RetryPolicy{InitialInterval: time.Millisecond, BackoffCoefficient: 1, MaximumInterval: time.Millisecond, MaximumAttempts: 3},
			[]string{"error", "category"},
			pollJSONValues(starvalue.String("permanent"), starvalue.String("misconfigured")),
		)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if pollError != "" || response == nil || response.StatusCode != stdhttp.StatusOK {
		t.Fatalf("poll result = (%+v, %q), want terminal HTTP 200", response, pollError)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
}

func TestPollJSONRetryableStatusNormalization(t *testing.T) {
	tests := []struct {
		name  string
		value starvalue.Value
		want  []int
	}{
		{name: "none", value: starvalue.None},
		{name: "empty list", value: pollJSONValues()},
		{name: "status codes", value: pollJSONValues(starvalue.MakeInt(429), starvalue.MakeInt(503), starvalue.MakeInt(429)), want: []int{429, 503, 429}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := normalizePollJSONRetryableStatusCodes(tt.value)
			if err != nil {
				t.Fatalf("normalizePollJSONRetryableStatusCodes() error = %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("normalizePollJSONRetryableStatusCodes() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPollJSONRejectsInvalidArguments(t *testing.T) {
	const validURL = "https://example.invalid"

	tests := []struct {
		name                 string
		url                  string
		path                 []string
		terminalValues       starvalue.Value
		maxDuration          time.Duration
		retryableStatusCodes starvalue.Value
		terminalErrorPath    []string
		terminalErrorValues  starvalue.Value
		wantMessage          string
	}{
		{name: "empty url", url: "", path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, wantMessage: "url must be an absolute HTTP or HTTPS URL"},
		{name: "relative url", url: "/jobs", path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, wantMessage: "url must be an absolute HTTP or HTTPS URL"},
		{name: "malformed url", url: "https://[::1", path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, wantMessage: "url must be an absolute HTTP or HTTPS URL"},
		{name: "unsupported url scheme", url: "ftp://example.invalid/jobs", path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, wantMessage: "url must be an absolute HTTP or HTTPS URL"},
		{name: "empty path", url: validURL, path: nil, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second},
		{name: "empty path key", url: validURL, path: []string{""}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second},
		{name: "terminal values not a list", url: validURL, path: []string{"state"}, terminalValues: starvalue.Tuple{starvalue.String("done")}, maxDuration: time.Second},
		{name: "empty terminal values", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(), maxDuration: time.Second},
		{name: "none terminal value", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.None), maxDuration: time.Second},
		{name: "float terminal value", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.Float(1)), maxDuration: time.Second},
		{name: "out of range terminal value", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.MakeUint64(math.MaxUint64)), maxDuration: time.Second},
		{name: "nonpositive duration", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: 0},
		{name: "retryable statuses not a list", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, retryableStatusCodes: starvalue.Tuple{starvalue.MakeInt(503)}, wantMessage: "retryable_status_codes must be a list"},
		{name: "string retryable status", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, retryableStatusCodes: pollJSONValues(starvalue.String("503")), wantMessage: "must be an integer"},
		{name: "boolean retryable status", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, retryableStatusCodes: pollJSONValues(starvalue.True), wantMessage: "must be an integer"},
		{name: "float retryable status", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, retryableStatusCodes: pollJSONValues(starvalue.Float(503.5)), wantMessage: "must be an integer"},
		{name: "retryable status below range", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, retryableStatusCodes: pollJSONValues(starvalue.MakeInt(99)), wantMessage: "must be a non-2xx HTTP status code"},
		{name: "retryable 2xx status", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, retryableStatusCodes: pollJSONValues(starvalue.MakeInt(200)), wantMessage: "must be a non-2xx HTTP status code"},
		{name: "retryable status above range", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, retryableStatusCodes: pollJSONValues(starvalue.MakeInt(600)), wantMessage: "must be a non-2xx HTTP status code"},
		{name: "terminal error path without values", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, terminalErrorPath: []string{"error", "category"}, wantMessage: "must be provided together"},
		{name: "terminal error values without path", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, terminalErrorValues: pollJSONValues(starvalue.String("permanent")), wantMessage: "must be provided together"},
		{name: "empty terminal error path key", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, terminalErrorPath: []string{"error", ""}, terminalErrorValues: pollJSONValues(starvalue.String("permanent")), wantMessage: "must not contain an empty key"},
		{name: "terminal error values not a list", url: validURL, path: []string{"state"}, terminalValues: pollJSONValues(starvalue.String("done")), maxDuration: time.Second, terminalErrorPath: []string{"error", "category"}, terminalErrorValues: starvalue.Tuple{starvalue.String("permanent")}, wantMessage: "terminal_error_values must be a list"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, _, err := (&Module{}).pollJSON(ctx, tt.url, tt.path, tt.terminalValues, tt.maxDuration, nil, "", tt.retryableStatusCodes, nil, tt.terminalErrorPath, tt.terminalErrorValues)
				return err
			})
			err := env.GetWorkflowError()
			var applicationError *temporal.ApplicationError
			if !errors.As(err, &applicationError) || !applicationError.NonRetryable() || applicationError.Type() != "InvalidArgument" {
				t.Fatalf("workflow error = %v, want non-retryable InvalidArgument", err)
			}
			if tt.wantMessage != "" && !strings.Contains(err.Error(), tt.wantMessage) {
				t.Fatalf("workflow error = %v, want %q", err, tt.wantMessage)
			}
		})
	}

	activityTests := []struct {
		name string
		args pollJSONActivityArgs
	}{
		{
			name: "invalid url",
			args: pollJSONActivityArgs{
				URL:            "/jobs",
				Path:           []string{"state"},
				TerminalValues: []pollJSONTerminalValue{pollJSONString("done")},
			},
		},
		{
			name: "invalid scalar kind",
			args: pollJSONActivityArgs{
				URL:            validURL,
				Path:           []string{"state"},
				TerminalValues: []pollJSONTerminalValue{{Kind: "unknown"}},
			},
		},
		{
			name: "invalid retryable status",
			args: pollJSONActivityArgs{
				URL:                  validURL,
				Path:                 []string{"state"},
				TerminalValues:       []pollJSONTerminalValue{pollJSONString("done")},
				RetryableStatusCodes: []int{200},
			},
		},
		{
			name: "terminal error selector mismatch",
			args: pollJSONActivityArgs{
				URL:                 validURL,
				Path:                []string{"state"},
				TerminalValues:      []pollJSONTerminalValue{pollJSONString("done")},
				TerminalErrorPath:   []string{"error", "category"},
				TerminalErrorValues: nil,
			},
		},
	}
	for _, tt := range activityTests {
		t.Run("activity "+tt.name, func(t *testing.T) {
			_, err := (&activities{}).PollJSON(t.Context(), tt.args)
			var applicationError *temporal.ApplicationError
			if !errors.As(err, &applicationError) || !applicationError.NonRetryable() || applicationError.Type() != "InvalidArgument" {
				t.Fatalf("activity validation error = %v, want non-retryable InvalidArgument", err)
			}
		})
	}
}

func TestPollJSONWorkflowOutcomes(t *testing.T) {
	tests := []struct {
		name          string
		activity      func(context.Context, pollJSONActivityArgs) (*Response, error)
		wantResponse  bool
		wantPollError string
		wantError     string
		wantCanceled  bool
	}{
		{
			name: "response",
			activity: func(context.Context, pollJSONActivityArgs) (*Response, error) {
				return &Response{StatusCode: 503, Body: "unavailable"}, nil
			},
			wantResponse: true,
		},
		{
			name: "retry exhaustion",
			activity: func(context.Context, pollJSONActivityArgs) (*Response, error) {
				return nil, errors.New("request https://private.invalid?token=secret failed")
			},
			wantPollError: pollJSONError,
		},
		{
			name: "defensive invalid argument",
			activity: func(context.Context, pollJSONActivityArgs) (*Response, error) {
				return nil, invalidPollJSONArgument("recorded input is invalid")
			},
			wantError: "recorded input is invalid",
		},
		{
			name: "cancellation",
			activity: func(context.Context, pollJSONActivityArgs) (*Response, error) {
				return nil, temporal.NewCanceledError()
			},
			wantCanceled: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(tt.activity, activity.RegisterOptions{Name: "http/poll_json"})
			m := &Module{pollJSONFn: temporalutil.NewExecuteActivityFunc(
				"http",
				"poll_json",
				tt.activity,
				temporalutil.Timeout{StartToClose: time.Minute, ScheduleToClose: time.Minute},
			)}

			var response *Response
			var pollError string
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				var err error
				response, pollError, err = m.pollJSON(
					ctx,
					"https://example.invalid",
					[]string{"state"},
					pollJSONValues(starvalue.String("done")),
					time.Minute,
					nil,
					"",
					starvalue.None,
					&RetryPolicy{MaximumAttempts: 1},
					nil,
					starvalue.None,
				)
				return err
			})
			err := env.GetWorkflowError()
			if tt.wantCanceled {
				if !temporal.IsCanceledError(err) {
					t.Fatalf("workflow error = %v, want cancellation", err)
				}
				return
			}
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("workflow error = %v, want %q", err, tt.wantError)
				}
				return
			}
			if err != nil {
				t.Fatalf("workflow error = %v", err)
			}
			if (response != nil) != tt.wantResponse || pollError != tt.wantPollError {
				t.Fatalf("poll result = (%+v, %q), want response=%t error=%q", response, pollError, tt.wantResponse, tt.wantPollError)
			}
			if strings.Contains(pollError, "private.invalid") || strings.Contains(pollError, "secret") {
				t.Fatalf("poll error exposed request detail: %q", pollError)
			}
		})
	}
}

func TestPollJSONActivityOptions(t *testing.T) {
	defaultPolicy := &temporal.RetryPolicy{InitialInterval: 5 * time.Second}
	customPolicy := &RetryPolicy{InitialInterval: 2 * time.Second, BackoffCoefficient: 1.5, MaximumInterval: 9 * time.Second, MaximumAttempts: 4}
	options := workflow.ActivityOptions{
		StartToCloseTimeout:    time.Minute,
		ScheduleToCloseTimeout: 3 * time.Minute,
		RetryPolicy:            defaultPolicy,
	}
	pollJSONActivityOptions(30*time.Second, customPolicy)(&options)
	if options.StartToCloseTimeout != 30*time.Second || options.ScheduleToCloseTimeout != 30*time.Second {
		t.Fatalf("timeouts = (%s, %s), want 30s", options.StartToCloseTimeout, options.ScheduleToCloseTimeout)
	}
	if options.RetryPolicy.InitialInterval != 2*time.Second || options.RetryPolicy.BackoffCoefficient != 1.5 || options.RetryPolicy.MaximumInterval != 9*time.Second || options.RetryPolicy.MaximumAttempts != 4 {
		t.Fatalf("retry policy = %+v, want custom policy", options.RetryPolicy)
	}

	options = workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: defaultPolicy}
	pollJSONActivityOptions(2*time.Minute, nil)(&options)
	if options.StartToCloseTimeout != time.Minute || options.ScheduleToCloseTimeout != 2*time.Minute || options.RetryPolicy != defaultPolicy {
		t.Fatalf("default options changed unexpectedly: %+v", options)
	}
}

func TestPollJSONSanitizesRequestErrors(t *testing.T) {
	tests := []struct {
		name             string
		err              error
		wantCanceled     bool
		wantNonRetryable bool
		wantType         string
	}{
		{name: "cancellation", err: fmt.Errorf("wrapped: %w", context.Canceled), wantCanceled: true},
		{name: "permanent DNS", err: fmt.Errorf("private query: %w", &net.DNSError{Err: "no such host", Name: "private.invalid", IsNotFound: true}), wantNonRetryable: true, wantType: "HTTPPollRequestError"},
		{name: "existing nonretryable", err: temporal.NewNonRetryableApplicationError("secret detail", "ExistingPermanent", nil), wantNonRetryable: true, wantType: "ExistingPermanent"},
		{name: "transient", err: errors.New("request https://private.invalid?token=secret failed")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := sanitizePollJSONRequestError(tt.err)
			if tt.wantCanceled {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("error = %v, want context cancellation", err)
				}
				return
			}
			if err.Error() != pollJSONRequestError && !strings.HasPrefix(err.Error(), pollJSONRequestError+" ") {
				t.Fatalf("error = %q, want safe request error", err)
			}
			if strings.Contains(err.Error(), "private.invalid") || strings.Contains(err.Error(), "secret") {
				t.Fatalf("sanitized error exposed request detail: %q", err)
			}
			var applicationError *temporal.ApplicationError
			gotNonRetryable := errors.As(err, &applicationError) && applicationError.NonRetryable()
			if gotNonRetryable != tt.wantNonRetryable {
				t.Fatalf("nonretryable = %t, want %t", gotNonRetryable, tt.wantNonRetryable)
			}
			if tt.wantType != "" && applicationError.Type() != tt.wantType {
				t.Fatalf("error type = %q, want %q", applicationError.Type(), tt.wantType)
			}
		})
	}
}
