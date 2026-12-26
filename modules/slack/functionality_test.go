// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// mockSendMessage replaces sendMessage's call to Temporal logger for testing.
func (sa *slackActivities) mockSendMessage(ctx context.Context, message string, webhookURL string) error {
	// Validate webhook URL
	if webhookURL == "" {
		return errors.New("missing webhook URL")
	}

	// Validate message content
	if strings.TrimSpace(message) == "" {
		return errors.New("message cannot be empty")
	}

	payload := map[string]string{"text": message}
	jsonPayload, err := json.Marshal(payload)
	if err != nil {
		return errors.New("failed to marshal payload")
	}

	req, err := http.NewRequestWithContext(ctx, "POST", webhookURL, bytes.NewBuffer(jsonPayload))
	if err != nil {
		return errors.New("failed to create HTTP request")
	}
	req.Header.Set("Content-Type", "application/json")

	// Create an HTTP client that respects the context's deadline, if it exists
	deadline, ok := ctx.Deadline()
	client := &http.Client{}
	if ok {
		client.Timeout = time.Until(deadline)
	}

	resp, err := client.Do(req)
	if err != nil {
		return err // This should now return "context deadline exceeded" if the deadline is reached
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return errors.New("SlackError: failed to send message to Slack")
	}

	return nil
}

// TestSendMessage_ValidWebhook tests sending a Slack message with a mock server.
func TestSendMessage_ValidWebhook(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))
	defer mockServer.Close()

	sa := slackActivities{}
	err := sa.mockSendMessage(context.Background(), "Test message", mockServer.URL)
	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}
}

// TestSendMessage_InvalidWebhook tests sending a Slack message with an unreachable URL.
func TestSendMessage_InvalidWebhook(t *testing.T) {
	sa := slackActivities{}
	err := sa.mockSendMessage(context.Background(), "Test message", "http://invalid-url")
	if err == nil {
		t.Error("Expected error, got nil")
	}
}

// TestSendMessage_LargePayload tests sending a large message payload.
func TestSendMessage_LargePayload(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))
	defer mockServer.Close()

	largeMessage := strings.Repeat("A", 10000) // Large payload
	sa := slackActivities{}
	err := sa.mockSendMessage(context.Background(), largeMessage, mockServer.URL)
	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}
}

// TestSendMessage_SlowResponse simulates a slow response from the server.
func TestSendMessage_SlowResponse(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second) // Simulate slow response
		w.WriteHeader(http.StatusOK)
	}))
	defer mockServer.Close()

	sa := slackActivities{}
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err := sa.mockSendMessage(ctx, "Test message", mockServer.URL)
	if err == nil || !strings.Contains(err.Error(), "context deadline exceeded") {
		t.Errorf("Expected context deadline exceeded error, got %v", err)
	}
}

// TestSendMessage_NonOKHTTPStatus tests how the function handles non-200 HTTP status codes.
func TestSendMessage_NonOKHTTPStatus(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer mockServer.Close()

	sa := slackActivities{}
	err := sa.mockSendMessage(context.Background(), "Test message", mockServer.URL)
	if err == nil || !strings.Contains(err.Error(), "SlackError") {
		t.Errorf("Expected SlackError for non-OK HTTP status, got %v", err)
	}
}

// TestSendMessage_API_ReturnsThreadTS tests that Slack API mode returns a thread timestamp.
func TestSendMessage_API_ReturnsThreadTS(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify Authorization header
		authHeader := r.Header.Get("Authorization")
		if !strings.HasPrefix(authHeader, "Bearer ") {
			t.Errorf("Expected Bearer token, got %s", authHeader)
		}

		// Return a successful Slack API response with thread_ts
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"ok": true,
			"ts": "1234567890.123456",
		})
	}))
	defer mockServer.Close()

	sa := slackActivities{
		botToken: "xoxb-test-token",
	}
	result, err := sa.sendMessageAPIWithURL(context.Background(), sendMessageArgs{
		Message:      "Test message",
		ChannelValue: "C12345678",
		IsWebhook:    false,
	}, mockServer.URL)
	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}

	if result.ThreadTS != "1234567890.123456" {
		t.Errorf("Expected thread_ts '1234567890.123456', got '%s'", result.ThreadTS)
	}
}

// TestSendMessage_API_ThreadedReply tests sending a threaded reply using thread_ts.
func TestSendMessage_API_ThreadedReply(t *testing.T) {
	parentThreadTS := "1234567890.123456"

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Decode the request body to verify thread_ts is included
		var payload map[string]string
		json.NewDecoder(r.Body).Decode(&payload)

		if payload["thread_ts"] != parentThreadTS {
			t.Errorf("Expected thread_ts '%s', got '%s'", parentThreadTS, payload["thread_ts"])
		}

		if payload["channel"] != "C12345678" {
			t.Errorf("Expected channel 'C12345678', got '%s'", payload["channel"])
		}

		// Return a successful response
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"ok": true,
			"ts": "1234567891.654321",
		})
	}))
	defer mockServer.Close()

	sa := slackActivities{
		botToken: "xoxb-test-token",
	}
	result, err := sa.sendMessageAPIWithURL(context.Background(), sendMessageArgs{
		Message:      "Reply in thread",
		ChannelValue: "C12345678",
		ThreadTS:     parentThreadTS,
		IsWebhook:    false,
	}, mockServer.URL)
	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}

	if result.ThreadTS != "1234567891.654321" {
		t.Errorf("Expected thread_ts '1234567891.654321', got '%s'", result.ThreadTS)
	}
}

// TestSendMessage_Webhook_RejectsThreading tests that webhook mode rejects threading attempts.
func TestSendMessage_Webhook_RejectsThreading(t *testing.T) {
	sm := &Module{
		defaultValue: "https://hooks.slack.com/services/TEST/WEBHOOK",
		channels: map[string]string{
			"test-channel": "https://hooks.slack.com/services/TEST/WEBHOOK",
		},
	}

	// Try to send with thread_ts - should fail
	_, err := sm.sendMessageFunc(nil, "Test message", "test-channel", "1234567890.123456", false, false)

	if err == nil {
		t.Error("Expected error when using thread_ts with webhook URL, got nil")
	}

	if !strings.Contains(err.Error(), "threading is not supported with webhook URLs") {
		t.Errorf("Expected threading not supported error, got: %v", err)
	}
}

// TestSendMessage_API_EmptyThreadTS tests that empty thread_ts works (optional parameter).
func TestSendMessage_API_EmptyThreadTS(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Decode the request body to verify thread_ts is NOT included
		var payload map[string]string
		json.NewDecoder(r.Body).Decode(&payload)

		if _, exists := payload["thread_ts"]; exists {
			t.Error("Expected thread_ts to not be in payload when empty")
		}

		// Return a successful response
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"ok": true,
			"ts": "1234567890.123456",
		})
	}))
	defer mockServer.Close()

	sa := slackActivities{
		botToken: "xoxb-test-token",
	}
	result, err := sa.sendMessageAPIWithURL(context.Background(), sendMessageArgs{
		Message:      "Test message without threading",
		ChannelValue: "C12345678",
		ThreadTS:     "", // Empty thread_ts
		IsWebhook:    false,
	}, mockServer.URL)
	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}

	if result.ThreadTS == "" {
		t.Error("Expected thread_ts to be returned even for non-threaded message")
	}
}

// TestSendMessage_API_SlackError tests handling of Slack API errors.
func TestSendMessage_API_SlackError(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Return a Slack API error
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"ok":    false,
			"error": "channel_not_found",
		})
	}))
	defer mockServer.Close()

	sa := slackActivities{
		botToken: "xoxb-test-token",
	}
	_, err := sa.sendMessageAPIWithURL(context.Background(), sendMessageArgs{
		Message:      "Test message",
		ChannelValue: "C12345678",
		IsWebhook:    false,
	}, mockServer.URL)

	if err == nil {
		t.Error("Expected error for Slack API error response, got nil")
	}

	if !strings.Contains(err.Error(), "channel_not_found") {
		t.Errorf("Expected channel_not_found error, got: %v", err)
	}
}

// TestSendMessage_API_DirectChannelID tests that direct channel IDs work without pre-configuration in API mode.
func TestSendMessage_API_DirectChannelID(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify we received the direct channel ID
		var payload map[string]interface{}
		json.NewDecoder(r.Body).Decode(&payload)

		if payload["channel"] != "C99999999" {
			t.Errorf("Expected channel 'C99999999', got '%s'", payload["channel"])
		}

		// Return a successful response
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"ok": true,
			"ts": "1234567890.123456",
		})
	}))
	defer mockServer.Close()

	sa := slackActivities{
		botToken: "xoxb-test-token",
	}

	// Channel NOT in the pre-configured map, passed directly
	result, err := sa.sendMessageAPIWithURL(context.Background(), sendMessageArgs{
		Message:      "Direct channel test",
		ChannelValue: "C99999999", // Direct channel ID
		IsWebhook:    false,
	}, mockServer.URL)
	if err != nil {
		t.Errorf("Expected no error with direct channel ID, got %v", err)
	}

	if result.ThreadTS != "1234567890.123456" {
		t.Errorf("Expected thread_ts '1234567890.123456', got '%s'", result.ThreadTS)
	}
}

func TestSendMessage_UseThreadForWorkflow(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	type requestLog struct {
		Channel      string
		SentThreadTS string
	}
	var requests []requestLog
	channelThreads := make(map[string]string)

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]interface{}
		json.NewDecoder(r.Body).Decode(&payload)

		channel := payload["channel"].(string)
		sentThreadTS := ""
		if ts, ok := payload["thread_ts"].(string); ok {
			sentThreadTS = ts
		}

		requests = append(requests, requestLog{
			Channel:      channel,
			SentThreadTS: sentThreadTS,
		})

		var returnTS string
		if existingTS, exists := channelThreads[channel]; exists {
			returnTS = existingTS
		} else {
			now := time.Now()
			returnTS = fmt.Sprintf("%d.%06d", now.Unix(), now.Nanosecond()/1000)
			channelThreads[channel] = returnTS
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"ok": true,
			"ts": returnTS,
		})
	}))
	defer mockServer.Close()

	sa := &slackActivities{
		botToken: "test-token",
	}

	mockActivity := func(ctx context.Context, args sendMessageArgs) (*sendMessageResult, error) {
		return sa.sendMessageAPIWithURL(ctx, args, mockServer.URL)
	}

	env.RegisterActivityWithOptions(mockActivity, activity.RegisterOptions{Name: "slack/send_message"})

	sm := &Module{
		botToken: "test-token",
		channels: map[string]string{
			"test-channel":  "C12345678",
			"other-channel": "C99999999",
		},
	}
	sm.sendMessageFn = temporalutil.NewExecuteActivityFunc("slack", "send_message", mockActivity, temporalutil.DefaultFastTimeout, temporalutil.WithQuickPollingRetryPolicy())

	type workflowResult struct {
		TS1, TS2, TS3, TS4 string
		TLSHasTestChannel  bool
		TLSHasOtherChannel bool
	}

	testWorkflow := func(ctx workflow.Context) (*workflowResult, error) {
		localStorage := scriptrt.NewThreadLocalStorage("", "")
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, localStorage)

		ts1, err := sm.sendMessageFunc(ctx, "Msg 1", "test-channel", "", false, true)
		if err != nil {
			return nil, err
		}
		ts2, err := sm.sendMessageFunc(ctx, "Msg 2", "test-channel", "", false, true)
		if err != nil {
			return nil, err
		}
		ts3, err := sm.sendMessageFunc(ctx, "Msg 3", "test-channel", "", false, true)
		if err != nil {
			return nil, err
		}

		ts4, err := sm.sendMessageFunc(ctx, "Msg 4", "other-channel", "", false, true)
		if err != nil {
			return nil, err
		}

		// Check thread local storage
		threadKey1 := fmt.Sprintf("slack_thread_%s", "test-channel")
		threadKey2 := fmt.Sprintf("slack_thread_%s", "other-channel")

		return &workflowResult{
			TS1:                ts1,
			TS2:                ts2,
			TS3:                ts3,
			TS4:                ts4,
			TLSHasTestChannel:  localStorage.Get(threadKey1) != nil,
			TLSHasOtherChannel: localStorage.Get(threadKey2) != nil,
		}, nil
	}

	env.ExecuteWorkflow(testWorkflow)

	if !env.IsWorkflowCompleted() {
		t.Fatal("Workflow did not complete")
	}

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}

	var result workflowResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}

	if result.TS2 != result.TS1 || result.TS3 != result.TS1 {
		t.Errorf("Expected all messages to same channel to share thread_ts, got: %s, %s, %s", result.TS1, result.TS2, result.TS3)
	}

	if result.TS4 == result.TS1 {
		t.Errorf("Expected different channels to have different thread_ts")
	}

	if !result.TLSHasTestChannel || !result.TLSHasOtherChannel {
		t.Errorf("Expected 2 channels in thread local storage")
	}

	if requests[1].SentThreadTS != result.TS1 {
		t.Errorf("Message 2 should send thread_ts from message 1. Expected %s, got %s",
			result.TS1, requests[1].SentThreadTS)
	}
	if requests[2].SentThreadTS != result.TS1 {
		t.Errorf("Message 3 should send thread_ts from message 1. Expected %s, got %s",
			result.TS1, requests[2].SentThreadTS)
	}
}
