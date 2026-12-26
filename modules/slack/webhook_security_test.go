// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestWebhookDestinationsMustBeConfigured(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Error("webhook request did not preserve the POST JSON contract")
		}
		if r.Header.Get("Authorization") != "" {
			t.Error("webhook request included bot credentials")
		}
		var payload struct {
			Text string `json:"text"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || payload.Text != "test message" {
			t.Errorf("unexpected webhook payload: %+v, error: %v", payload, err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	for _, tc := range []struct {
		name    string
		channel string
		allowed bool
	}{
		{name: "configured default", allowed: true},
		{name: "configured alias", channel: "alerts", allowed: true},
		{name: "configured URL", channel: server.URL + "/hook", allowed: true},
		{name: "unconfigured URL", channel: server.URL},
		{name: "different path", channel: server.URL + "/hook/other"},
		{name: "different query", channel: server.URL + "/hook?target=other"},
	} {
		for _, mode := range []string{"context", "starlark activity"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				w := workertest.NewRecordingWorker()
				module, err := NewModule(&ModuleConfig{
					Default:  server.URL + "/default",
					BotToken: "test-token",
					Channels: map[string]string{"alerts": server.URL + "/hook", "general": "C12345678"},
				}, w)
				if err != nil {
					t.Fatal(err)
				}
				before := requests.Load()
				if mode == "context" {
					_, err = module.SendMessageToThreadCtx(context.Background(), "test message", tc.channel)
				} else {
					suite := &testsuite.WorkflowTestSuite{}
					env := suite.NewTestWorkflowEnvironment()
					env.RegisterActivityWithOptions(w.Activities["slack/send_message"], activity.RegisterOptions{Name: "slack/send_message"})
					env.ExecuteWorkflow(func(ctx workflow.Context) error {
						_, sendErr := module.sendMessageFunc(ctx, "test message", tc.channel, "", false, false)
						return sendErr
					})
					err = env.GetWorkflowError()
				}
				if tc.allowed {
					if err != nil {
						t.Fatal(err)
					}
					if requests.Load()-before != 1 {
						t.Error("configured webhook did not receive exactly one request")
					}
				} else {
					validationErr := err
					var activityErr *temporal.ActivityError
					if errors.As(err, &activityErr) {
						validationErr = activityErr.Unwrap()
					}
					var appErr *temporal.ApplicationError
					if !errors.As(validationErr, &appErr) || !appErr.NonRetryable() || appErr.Type() != "ValidationError" {
						t.Fatalf("expected non-retryable validation error, got %v", err)
					}
					if strings.Contains(err.Error(), tc.channel) {
						t.Error("validation error exposed the destination URL")
					}
					if requests.Load() != before {
						t.Error("unconfigured webhook received a request")
					}
				}
				for channel, want := range map[string]string{"general": "C12345678", "C87654321": "C87654321"} {
					if got, err := module.resolveChannel(channel); err != nil || got != want {
						t.Errorf("Slack API channel %q resolved to %q, %v; want %q", channel, got, err, want)
					}
				}
			})
		}
	}
}

func TestWebhookDoesNotFollowRedirects(t *testing.T) {
	var redirectedRequests atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectedRequests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer destination.Close()
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, destination.URL, status)
			}))
			defer server.Close()
			module, err := NewModule(&ModuleConfig{Default: server.URL, BotToken: "test-token"}, workertest.NewRecordingWorker())
			if err != nil {
				t.Fatal(err)
			}
			_, err = module.SendMessageToThreadCtx(context.Background(), "test message", "")
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || !appErr.NonRetryable() {
				t.Fatalf("expected redirect rejection, got %v", err)
			}
			if redirectedRequests.Load() != 0 {
				t.Error("webhook followed a redirect to an unconfigured destination")
			}
		})
	}
}

func TestWebhookFailuresDoNotExposeDestinationSecrets(t *testing.T) {
	const secret = "dummy-webhook-secret"
	closedServer := httptest.NewServer(http.NotFoundHandler())
	closedServer.Close()
	tlsServer := httptest.NewTLSServer(http.NotFoundHandler())
	defer tlsServer.Close()

	for _, tc := range []struct {
		name         string
		webhookURL   string
		message      string
		contextError error
		wantError    string
		nonRetryable bool
		wantHost     bool
	}{
		{name: "connection failure", webhookURL: closedServer.URL + "/services/" + secret, message: "test message", wantError: "network or TLS failure", wantHost: true},
		{name: "untrusted certificate", webhookURL: tlsServer.URL + "/services/" + secret, message: "test message", wantError: "network or TLS failure", wantHost: true},
		{name: "canceled request", webhookURL: closedServer.URL + "/services/" + secret, message: "test message", contextError: context.Canceled, wantHost: true},
		{name: "expired deadline", webhookURL: closedServer.URL + "/services/" + secret, message: "test message", contextError: context.DeadlineExceeded, wantHost: true},
		{name: "malformed URL", webhookURL: closedServer.URL + "/services/" + secret + "%zz", message: "test message", wantError: "failed to create HTTP request", nonRetryable: true},
		{name: "empty message", webhookURL: closedServer.URL + "/services/" + secret, wantError: "message cannot be empty", nonRetryable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slogt.New(t, slogt.Factory(func(w io.Writer) slog.Handler {
				return slog.NewTextHandler(io.MultiWriter(w, &logs), nil)
			}))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch tc.contextError {
			case context.Canceled:
				cancel()
			case context.DeadlineExceeded:
				var cancelDeadline context.CancelFunc
				ctx, cancelDeadline = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer cancelDeadline()
			}
			sa := &slackActivities{webhookURLs: map[string]struct{}{tc.webhookURL: {}}}
			_, err := sa.send(ctx, logger, sendMessageArgs{Message: tc.message, ChannelValue: tc.webhookURL, IsWebhook: true})
			if err == nil {
				t.Fatal("expected the webhook send to fail")
			}
			if tc.contextError != nil && !errors.Is(err, tc.contextError) {
				t.Errorf("error lost context identity: %v", err)
			}
			if tc.wantError != "" && !strings.Contains(err.Error(), tc.wantError) {
				t.Errorf("error = %v, want %q", err, tc.wantError)
			}
			var appErr *temporal.ApplicationError
			nonRetryable := errors.As(err, &appErr) && appErr.NonRetryable()
			if nonRetryable != tc.nonRetryable {
				t.Errorf("non-retryable = %v, want %v", nonRetryable, tc.nonRetryable)
			}
			for name, output := range map[string]string{"error": err.Error(), "logs": logs.String()} {
				if strings.Contains(output, secret) || strings.Contains(output, tc.webhookURL) {
					t.Errorf("%s exposed the webhook URL or secret", name)
				}
			}
			if logs.Len() == 0 {
				t.Error("failure was not logged")
			}
			if tc.wantHost {
				parsed, parseErr := url.Parse(tc.webhookURL)
				if parseErr != nil {
					t.Fatal(parseErr)
				}
				if !strings.Contains(logs.String(), "host="+parsed.Hostname()) {
					t.Error("failure log omitted the destination host")
				}
			}
		})
	}
}
