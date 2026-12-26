// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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
	_, err := sm.sendMessageFunc(nil, "Test message", "test-channel", "1234567890.123456", false)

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
