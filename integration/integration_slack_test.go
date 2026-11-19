// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/slacksim"
)

// TestSlackIntegration_SendMessageWithChannel verifies sending a message to a specific channel.
func TestSlackIntegration_SendMessageWithChannel(t *testing.T) {
	t.Parallel()

	script := `
def test_send_message_channel():
    slack.send_message("This is a message to #alerts.", channel="#alerts")

register_workflow(test_send_message_channel)
`

	sim := slacksim.NewSlackSimulator()

	env := NewTestEnvironment(t,
		WithSimulator("slack", sim),
		WithScript("test.star", script),
	)

	initialCount := sim.GetSlackSimMessageCount()

	workflowRun := env.RunWorkflow("test.star", "test_send_message_channel", nil)
	err := workflowRun.Get(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}

	finalCount := sim.GetSlackSimMessageCount()

	if finalCount-initialCount != 1 {
		t.Fatalf("expected 1 message to be received by slacksim, but got %d", finalCount-initialCount)
	}
}

// TestSlackIntegration_SendMessageWithDefault verifies sending a message using the default webhook URL.
func TestSlackIntegration_SendMessageWithDefault(t *testing.T) {
	t.Parallel()

	script := `
def test_send_message_default():
    slack.send_message("This message uses the default webhook URL.")

register_workflow(test_send_message_default)
`

	sim := slacksim.NewSlackSimulator()

	env := NewTestEnvironment(t,
		WithSimulator("slack", sim),
		WithScript("test.star", script),
	)

	initialCount := sim.GetSlackSimMessageCount()

	workflowRun := env.RunWorkflow("test.star", "test_send_message_default", nil)
	err := workflowRun.Get(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}

	finalCount := sim.GetSlackSimMessageCount()

	if finalCount-initialCount != 1 {
		t.Fatalf("expected 1 message to be received by slacksim, but got %d", finalCount-initialCount)
	}
}

// TestSlackIntegration_MissingChannel verifies error handling when sending a message to an unconfigured channel.
func TestSlackIntegration_MissingChannel(t *testing.T) {
	t.Parallel()

	script := `
def test_missing_channel():
    slack.send_message("This message uses an unconfigured channel.", channel="#nonexistent")

register_workflow(test_missing_channel)
`

	sim := slacksim.NewSlackSimulator()

	env := NewTestEnvironment(t,
		WithSimulator("slack", sim),
		WithScript("test.star", script),
	)

	initialCount := sim.GetSlackSimMessageCount()

	workflowRun := env.RunWorkflow("test.star", "test_missing_channel", nil)
	err := workflowRun.Get(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "channel #nonexistent is not configured") {
		t.Fatalf("expected error for unconfigured channel, but got: %v", err)
	}

	finalCount := sim.GetSlackSimMessageCount()

	if finalCount != initialCount {
		t.Fatalf("expected no message to be sent, but message count increased")
	}
}

// TestSlackIntegration_SendEmptyMessage verifies that sending an empty message is properly validated.
func TestSlackIntegration_SendEmptyMessage(t *testing.T) {
	t.Parallel()

	script := `
def test_send_empty_message():
    slack.send_message("", channel="#validation_error")

register_workflow(test_send_empty_message)
`

	sim := slacksim.NewSlackSimulator()

	env := NewTestEnvironment(t,
		WithSimulator("slack", sim),
		WithScript("test.star", script),
	)

	initialCount := sim.GetSlackSimMessageCount()

	workflowRun := env.RunWorkflow("test.star", "test_send_empty_message", nil)
	err := workflowRun.Get(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "message cannot be empty") {
		t.Fatalf("expected validation error for empty message but got: %v", err)
	}

	finalCount := sim.GetSlackSimMessageCount()

	if finalCount != initialCount {
		t.Fatalf("expected no message to be sent due to validation error, but message count increased")
	}
}

// TestSlackIntegration_SendMessageTimeout simulates a slow response to test timeout handling.
func TestSlackIntegration_SendMessageTimeout(t *testing.T) {
	t.Parallel()

	script := `
def test_send_message_timeout():
    slack.send_message("This message simulates a slow response in the timeout channel.", channel="#timeout")

register_workflow(test_send_message_timeout)
`

	sim := slacksim.NewSlackSimulator()

	env := NewTestEnvironment(t,
		WithSimulator("slack", sim),
		WithScript("test.star", script),
	)

	initialCount := sim.GetSlackSimMessageCount()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	workflowRun := env.RunWorkflow("test.star", "test_send_message_timeout", nil)
	err := workflowRun.Get(ctx, nil)
	if err == nil {
		t.Fatal("expected timeout error but got nil")
	}

	// Accept both possible timeout error types due to race condition between
	// context deadline and HTTP/2 stream cancellation
	errorMsg := err.Error()
	isTimeoutError := strings.Contains(errorMsg, "context deadline exceeded") ||
		strings.Contains(errorMsg, "RST_STREAM") ||
		strings.Contains(errorMsg, "CANCEL")

	if !isTimeoutError {
		t.Fatalf("expected timeout-related error but got: %v", err)
	}

	// The workflow continues executing after the Get() context expires.
	// Poll for the message to arrive at the simulator.
	pollDeadline := time.After(10 * time.Second)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for sim.GetSlackSimMessageCount()-initialCount != 1 {
		select {
		case <-pollDeadline:
			t.Fatalf("expected 1 message to be received by slacksim despite client timeout, but got %d", sim.GetSlackSimMessageCount()-initialCount)
		case <-tick.C:
		}
	}
}

// TestSlackIntegration_NetworkIssue verifies handling of network issues when sending a message.
func TestSlackIntegration_NetworkIssue(t *testing.T) {
	t.Parallel()

	script := `
def test_network_issue_message():
    slack.send_message("This message simulates a network issue.", channel="#network_error")

register_workflow(test_network_issue_message)
`

	sim := slacksim.NewSlackSimulator()

	env := NewTestEnvironment(t,
		WithSimulator("slack", sim),
		WithScript("test.star", script),
	)

	initialCount := sim.GetSlackSimMessageCount()

	workflowRun := env.RunWorkflow("test.star", "test_network_issue_message", nil)
	err := workflowRun.Get(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "status code: 503") {
		t.Fatalf("expected SlackError with status code 503, but got: %v", err)
	}

	finalCount := sim.GetSlackSimMessageCount()

	if finalCount-initialCount != 1 {
		t.Fatalf("expected 1 message to be received by slacksim, but got %d", finalCount-initialCount)
	}
}
