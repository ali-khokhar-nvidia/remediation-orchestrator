// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// TestSharedTemporalWithStarlark tests using a shared Temporal instance
func TestHistoryModulePostgres(t *testing.T) {
	t.Parallel()
	// Create a test environment with shared Temporal
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithScript("shared_temporal.star", `
# Simple test script for shared Temporal
def boop():
	history.record_v2("cluster02", "node01", history.ENTERED_BREAKFIX, tags = {"reason": "test"})
	history.record_v2("cluster02", "node01", history.DIAGNOSED)
	history.record_v2("cluster02", "node01", history.ASSIGNED_TO_ENGINEER)
	history.record_v2("cluster02", "node01", history.VALIDATION)
	history.record_v2("cluster02", "node01", history.REPAIR)
	history.record_v2("cluster02", "node01", history.EXITED_BREAKFIX)
	history.record_v2("cluster01", "node02", history.ENTERED_BREAKFIX, tags = {"reason": "test"})
	history.record_v2("cluster01", "node02", history.DIAGNOSED)
	history.record_v2("cluster01", "node02", history.ASSIGNED_TO_ENGINEER)
	history.record_v2("cluster01", "node02", history.VALIDATION)
	history.record_v2("cluster01", "node02", history.REPAIR)
	history.record_v2("cluster01", "node02", history.EXITED_BREAKFIX)

register_workflow(boop)
		`),
	)

	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", env.Pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("couldn't initialize test history module: %v", err)
	}

	// Run the workflow
	workflowRun := env.RunWorkflow("shared_temporal.star", "boop", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}

	count, err := historyMod.TotalCount(t.Context())
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
	if count != 12 {
		t.Fatalf("Expected 12 records, got %d", count)
	}

	// test cluster01 isolation
	_, records, err := historyMod.Query(t.Context(), history.QueryConditions{
		EventTypes: []string{history.ENTERED_BREAKFIX},
		ClusterID:  "cluster01",
		Limit:      count + 1,
	})
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("Expected one record, got %d", len(records))
	}
	if records[0].RunID != workflowRun.GetRunID() {
		t.Fatalf("Expected run_id %s, got %s", workflowRun.GetRunID(), records[0].RunID)
	}

	// test cluster02 isolation
	_, records, err = historyMod.Query(t.Context(), history.QueryConditions{
		EventTypes: []string{history.ENTERED_BREAKFIX},
		ClusterID:  "cluster02",
		Limit:      count + 1,
	})
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("Expected one record, got %d", len(records))
	}
	if records[0].ClusterID != "cluster02" {
		t.Fatalf("Expected cluster_id cluster02, got %s", records[0].ClusterID)
	}
}
