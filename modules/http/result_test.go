// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"context"
	"encoding/json"
	"errors"
	stdhttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	startime "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/time"
)

func TestResponseRetryAfter(t *testing.T) {
	now := time.Date(2026, time.September, 3, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name  string
		value string
		want  time.Duration
	}{
		{name: "delta seconds", value: "120", want: 2 * time.Minute},
		{name: "future HTTP date", value: now.Add(3 * time.Minute).Format(stdhttp.TimeFormat), want: 3 * time.Minute},
		{name: "absent"},
		{name: "zero", value: "0"},
		{name: "negative", value: "-1"},
		{name: "nonstandard plus sign", value: "+1"},
		{name: "expired HTTP date", value: now.Add(-time.Second).Format(stdhttp.TimeFormat)},
		{name: "invalid", value: "later"},
		{name: "overflow", value: "9223372036854775807"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := parseRetryAfter(tt.value, now); got != tt.want {
				t.Fatalf("parseRetryAfter(%q) = %s, want %s", tt.value, got, tt.want)
			}
		})
	}

	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
		w.Header().Set("Retry-After", "12")
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(server.Close)
	response, err := (&activities{client: server.Client(), timeout: time.Second}).Get(t.Context(), requestActivityArgs{URL: server.URL})
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if response.RetryAfter != 12*time.Second {
		t.Fatalf("RetryAfter = %s, want 12s", response.RetryAfter)
	}

	var legacy Response
	if legacyErr := json.Unmarshal([]byte(`{"body":"ok","status_code":200}`), &legacy); legacyErr != nil {
		t.Fatalf("decode legacy response: %v", legacyErr)
	}
	if legacy.RetryAfter != 0 {
		t.Fatalf("legacy RetryAfter = %s, want zero", legacy.RetryAfter)
	}

	value, err := scriptrt.ToStarValue(nil, (&Response{RetryAfter: 12 * time.Second}).Attrs()["retry_after"], "retry_after")
	if err != nil {
		t.Fatalf("convert retry_after to Starlark: %v", err)
	}
	duration, ok := value.(startime.Duration)
	if !ok || time.Duration(duration) != 12*time.Second {
		t.Fatalf("retry_after Starlark value = %v (%T), want time.duration(12s)", value, value)
	}
}

func TestHTTPPostResult(t *testing.T) {
	tests := []struct {
		name          string
		activity      func(context.Context, requestActivityArgs) (*Response, error)
		wantResponse  bool
		wantErrorText string
		wantCanceled  bool
	}{
		{
			name: "HTTP response",
			activity: func(context.Context, requestActivityArgs) (*Response, error) {
				return &Response{StatusCode: 503, Body: "unavailable"}, nil
			},
			wantResponse: true,
		},
		{
			name: "retryable activity error",
			activity: func(context.Context, requestActivityArgs) (*Response, error) {
				return nil, errors.New("private request detail")
			},
			wantErrorText: postResultError,
		},
		{
			name: "nonretryable activity error",
			activity: func(context.Context, requestActivityArgs) (*Response, error) {
				return nil, temporal.NewNonRetryableApplicationError("private request detail", "Permanent", nil)
			},
			wantErrorText: postResultError,
		},
		{
			name: "cancellation",
			activity: func(context.Context, requestActivityArgs) (*Response, error) {
				return nil, temporal.NewCanceledError()
			},
			wantCanceled: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(tt.activity, activity.RegisterOptions{Name: "http/post"})
			m := &Module{postFn: temporalutil.NewExecuteActivityFunc(
				"http",
				"post",
				tt.activity,
				temporalutil.Timeout{StartToClose: time.Minute, ScheduleToClose: time.Minute},
			)}

			var response *Response
			var requestError string
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				var err error
				response, requestError, err = m.postResult(
					ctx,
					"https://example.invalid",
					"{}",
					nil,
					"",
					"application/json",
					&RetryPolicy{MaximumAttempts: 1},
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
			if err != nil {
				t.Fatalf("workflow error = %v", err)
			}
			if (response != nil) != tt.wantResponse || requestError != tt.wantErrorText {
				t.Fatalf("post result = (%+v, %q), want response=%t error=%q", response, requestError, tt.wantResponse, tt.wantErrorText)
			}
			if strings.Contains(requestError, "private request detail") {
				t.Fatalf("post result exposed activity error: %q", requestError)
			}
		})
	}
}
