// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
)

func TestProviderRecidivismModule(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("providerrecidivism", ``),
	)

	// Seed a few ASSIGNED_TO_PROVIDER function call events within the last 7 days
	base := time.Now().UTC().Add(-2 * time.Hour)
	ctx := context.Background()

	// Create a workflow run to satisfy FK
	var runID int64
	if err := env.Pool.QueryRow(ctx, `
		INSERT INTO script_workflow_runs (workflow_id, run_id, script_name, script_sha256, started_at, status, indexed_by_version)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id
	`, "wf", "run", "test-script", "deadbeef", base, "COMPLETED", 1).Scan(&runID); err != nil {
		t.Fatalf("failed to insert workflow run: %v", err)
	}

	type ev struct {
		seq int
		fn  string
		at  time.Time
		js  string
	}
	// add_history_record: args = [hostname, "ASSIGNED_TO_PROVIDER", tags]
	// history.record_v2: args = ["ASSIGNED_TO_PROVIDER", hostname, null, tags]
	events := []ev{
		{1, "add_history_record", base, fmt.Sprintf(`{"details":{"args":["%s","%s", {"failure":"F1"}]}}`, "node-a", history.ASSIGNED_TO_PROVIDER)},
		{2, "history.record_v2", base.Add(1 * time.Hour), fmt.Sprintf(`{"details":{"args":["%s","%s", null, {"FAILURE":"F2"}]}}`, history.ASSIGNED_TO_PROVIDER, "node-a")},
		{3, "add_history_record", base.Add(30 * time.Minute), fmt.Sprintf(`{"details":{"args":["%s","%s", {"failure":"F3"}]}}`, "node-b", history.ASSIGNED_TO_PROVIDER)},
	}
	for _, e := range events {
		if _, err := env.Pool.Exec(ctx, `
			INSERT INTO script_workflow_events (workflow_run_id, sequence_id, event_type, event_data, function_name, event_timestamp)
			VALUES ($1, $2, 'FunctionCall', $3::jsonb, $4, $5)
		`, runID, e.seq, e.js, e.fn, e.at); err != nil {
			t.Fatalf("failed to insert script_workflow_event: %v", err)
		}
	}

	// Hit the module UI endpoint
	resp, err := http.Get(fmt.Sprintf("%s/provider_recidivism?days=7", env.ServerURL))
	if err != nil {
		t.Fatalf("failed to make HTTP request: %v", err)
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read body: %v", err)
	}
	body := string(bodyBytes)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status: %d body=%s", resp.StatusCode, body)
	}
	if !contains(body, "node-a") || !contains(body, "node-b") {
		t.Fatalf("expected response to include nodes; body=%s", body)
	}
}

// contains is a tiny helper to avoid importing strings in multiple places
func contains(s, sub string) bool { return strings.Contains(s, sub) }
