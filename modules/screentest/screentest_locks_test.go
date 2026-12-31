// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/mocks"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestAcquireNodeLocks(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	tests := []struct {
		name                string
		bestEffort          bool
		setupLocks          map[string][]string // nodes to pre-lock
		setupRunID          string              // run_id for setup locks
		completedRuns       []string            // run_ids of completed runs
		runID               string
		nodes               []string
		expectedLocked      []string
		expectedUnavailable []string
		errorShouldMatch    []string
	}{
		{
			name:                "acquire locks on fresh nodes",
			bestEffort:          false,
			setupLocks:          map[string][]string{},
			runID:               "run-001",
			nodes:               []string{"node-001", "node-002", "node-003"},
			expectedLocked:      []string{"node-001", "node-002", "node-003"},
			expectedUnavailable: []string{},
		},
		{
			name:       "some nodes already locked",
			bestEffort: true,
			setupLocks: map[string][]string{
				"setup": {"node-002"},
			},
			setupRunID:          "run-setup",
			runID:               "run-002",
			nodes:               []string{"node-001", "node-002", "node-003"},
			expectedLocked:      []string{"node-001", "node-003"},
			expectedUnavailable: []string{"node-002"},
		},
		{
			name:       "all nodes already locked",
			bestEffort: true,
			setupLocks: map[string][]string{
				"setup": {"node-001", "node-002", "node-003"},
			},
			setupRunID:          "run-setup",
			runID:               "run-003",
			nodes:               []string{"node-001", "node-002", "node-003"},
			expectedLocked:      []string{},
			expectedUnavailable: []string{"node-001", "node-002", "node-003"},
		},
		{
			name:                "empty node list",
			bestEffort:          true,
			setupLocks:          map[string][]string{},
			runID:               "run-006",
			nodes:               []string{},
			expectedLocked:      []string{},
			expectedUnavailable: []string{},
		},
		{
			name:                "single node lock",
			bestEffort:          true,
			setupLocks:          map[string][]string{},
			runID:               "run-007",
			nodes:               []string{"node-001"},
			expectedLocked:      []string{"node-001"},
			expectedUnavailable: []string{},
		},
		{
			name:             "non-best-effort mode: single node lock - should fail",
			bestEffort:       false,
			setupLocks:       map[string][]string{"setup": {"node-001"}},
			setupRunID:       "run-setup",
			runID:            "run-008",
			nodes:            []string{"node-001"},
			errorShouldMatch: []string{"failed to lock nodes", "duplicate key value violates unique constraint"},
		},
		{
			name:             "non-best-effort mode: entire operation should fail if any node is already locked",
			bestEffort:       false,
			setupLocks:       map[string][]string{"setup": {"node-001"}},
			setupRunID:       "run-setup",
			runID:            "run-009",
			nodes:            []string{"node-001", "node-002", "node-003"},
			errorShouldMatch: []string{"failed to lock nodes", "duplicate key value violates unique constraint"},
		},
		{
			name: "if node locks are held by dead workflows, they should be cleared and not block lock acquisition",
			setupLocks: map[string][]string{
				"setup": {"node-001", "node-002", "node-003"},
			},
			setupRunID:     "run-001",
			completedRuns:  []string{"run-001"},
			runID:          "run-010",
			nodes:          []string{"node-001", "node-002", "node-003"},
			expectedLocked: []string{"node-001", "node-002", "node-003"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Clean up locks and runs before each test
			_, err := pool.Exec(ctx, "DELETE FROM screentest_node_locks")
			if err != nil {
				t.Fatalf("failed to clean up locks: %v", err)
			}
			_, err = pool.Exec(ctx, "DELETE FROM screentest_runs")
			if err != nil {
				t.Fatalf("failed to clean up runs: %v", err)
			}

			// Insert parent screentest_runs rows required by the FK on screentest_node_locks
			runIDsNeeded := map[string]struct{}{tc.runID: {}}
			if tc.setupRunID != "" {
				runIDsNeeded[tc.setupRunID] = struct{}{}
			} else if len(tc.setupLocks) > 0 {
				runIDsNeeded["setup-run-id"] = struct{}{}
			}
			for _, rid := range tc.completedRuns {
				runIDsNeeded[rid] = struct{}{}
			}
			for rid := range runIDsNeeded {
				if rid == "" {
					continue
				}
				insertTestScreentestRun(t, pool, ctx, rid)
			}

			// Set up pre-existing locks using database function directly
			for _, nodes := range tc.setupLocks {
				if len(nodes) > 0 {
					setupRunID := tc.setupRunID
					if setupRunID == "" {
						setupRunID = "setup-run-id"
					}
					_, _, setupErr := AcquireNodeLocksDB(
						ctx,
						pool,
						logger,
						"workflow-001",
						setupRunID,
						nodes,
						false, // bestEffort
					)
					if setupErr != nil {
						t.Fatalf("failed to set up test locks: %v", setupErr)
					}
				}
			}

			// If completedRuns is specified, we need to clean up locks for those runs before acquiring new locks
			// This simulates the behavior of the activity wrapper which calls ClearInactiveNodeLocksDB first
			if len(tc.completedRuns) > 0 {
				mockClient := &mockTemporalClient{Client: mocks.NewClient(t)}
				mockClient.DescribeWorkflowExecutionFunc = func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
					// Return completed status for runs in completedRuns, running for others
					var status enums.WorkflowExecutionStatus
					for _, completedRunID := range tc.completedRuns {
						if runID == completedRunID {
							status = enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
							return &workflowservice.DescribeWorkflowExecutionResponse{
								WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
									Status: status,
								},
							}, nil
						}
					}
					status = enums.WORKFLOW_EXECUTION_STATUS_RUNNING
					return &workflowservice.DescribeWorkflowExecutionResponse{
						WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
							Status: status,
						},
					}, nil
				}
				// Clean up inactive locks before acquiring new ones
				cleanupErr := ClearInactiveNodeLocksDB(ctx, pool, mockClient, logger, nil)
				if cleanupErr != nil {
					t.Fatalf("failed to cleanup inactive locks: %v", cleanupErr)
				}
			}

			// Test acquiring locks using database function directly
			lockedNodes, unavailableNodes, err := AcquireNodeLocksDB(
				ctx,
				pool,
				logger,
				"workflow-001",
				tc.runID,
				tc.nodes,
				tc.bestEffort,
			)
			if len(tc.errorShouldMatch) > 0 {
				if err == nil {
					t.Errorf("expected error but got nil")
					return
				}
				for _, substring := range tc.errorShouldMatch {
					if !strings.Contains(err.Error(), substring) {
						t.Errorf("expected error containing substring %q, got %v", substring, err)
					}
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tc.expectedLocked != nil && !equalStringSlices(lockedNodes, tc.expectedLocked) {
				t.Errorf("locked nodes mismatch:\ngot:  %v\nwant: %v", lockedNodes, tc.expectedLocked)
			}

			if tc.expectedUnavailable != nil && !equalStringSlices(unavailableNodes, tc.expectedUnavailable) {
				t.Errorf("unavailable nodes mismatch:\ngot:  %v\nwant: %v", unavailableNodes, tc.expectedUnavailable)
			}

			// Verify locks in database
			var count int
			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM screentest_node_locks").Scan(&count)
			if err != nil {
				t.Fatalf("failed to query lock count: %v", err)
			}

			if count > 0 {
				// verify that the run_id is set
				var runID string
				err = pool.QueryRow(ctx, "SELECT run_id FROM screentest_node_locks LIMIT 1").Scan(&runID)
				if err != nil {
					t.Fatalf("failed to query run_id: %v", err)
				}
				if runID != tc.runID && runID != tc.setupRunID {
					t.Errorf("run_id mismatch: got %s, want %s or %s", runID, tc.runID, tc.setupRunID)
				}
			}
		})
	}
}

func TestReleaseNodeLocks(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	tests := []struct {
		name                 string
		setupLocks           map[string][]string // nodes to pre-lock
		setupRunID           string              // run_id for setup locks
		releaseRunID         string              // run_id used to release (defaults to setupRunID)
		nodes                []string
		verifyRemainingLocks []string // nodes that should remain locked
	}{
		{
			name: "release all locks",
			setupLocks: map[string][]string{
				"setup": {"node-001", "node-002", "node-003"},
			},
			setupRunID:           "run-release-001",
			nodes:                []string{"node-001", "node-002", "node-003"},
			verifyRemainingLocks: []string{},
		},
		{
			name: "release some locks",
			setupLocks: map[string][]string{
				"setup": {"node-001", "node-002", "node-003"},
			},
			setupRunID:           "run-release-002",
			nodes:                []string{"node-001", "node-003"},
			verifyRemainingLocks: []string{"node-002"},
		},
		{
			name: "release non-existent locks (should not error)",
			setupLocks: map[string][]string{
				"setup": {"node-001"},
			},
			setupRunID:           "run-release-004",
			nodes:                []string{"node-002", "node-003"},
			verifyRemainingLocks: []string{"node-001"},
		},
		{
			name:                 "release from empty set",
			setupLocks:           map[string][]string{},
			nodes:                []string{"node-001", "node-002"},
			verifyRemainingLocks: []string{},
		},
		{
			name: "release empty node list",
			setupLocks: map[string][]string{
				"setup": {"node-001", "node-002"},
			},
			setupRunID:           "run-release-005",
			nodes:                []string{},
			verifyRemainingLocks: []string{"node-001", "node-002"},
		},
		{
			name: "release single lock",
			setupLocks: map[string][]string{
				"setup": {"node-001", "node-002"},
			},
			setupRunID:           "run-release-006",
			nodes:                []string{"node-001"},
			verifyRemainingLocks: []string{"node-002"},
		},
		{
			// A different run must not delete this run's lock on the same hostname
			// (the cancel/cleanup-interleave hazard the run_id scoping guards).
			name: "another run cannot release this run's lock",
			setupLocks: map[string][]string{
				"setup": {"node-001"},
			},
			setupRunID:           "run-owner",
			releaseRunID:         "run-other",
			nodes:                []string{"node-001"},
			verifyRemainingLocks: []string{"node-001"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Clean up locks and runs before each test
			_, err := pool.Exec(ctx, "DELETE FROM screentest_node_locks")
			if err != nil {
				t.Fatalf("failed to clean up locks: %v", err)
			}
			_, err = pool.Exec(ctx, "DELETE FROM screentest_runs")
			if err != nil {
				t.Fatalf("failed to clean up runs: %v", err)
			}

			if tc.setupRunID != "" {
				insertTestScreentestRun(t, pool, ctx, tc.setupRunID)
			}

			// Set up pre-existing locks using database function directly
			for _, nodes := range tc.setupLocks {
				if len(nodes) > 0 {
					setupRunID := tc.setupRunID
					_, _, setupErr := AcquireNodeLocksDB(
						ctx,
						pool,
						logger,
						"workflow-001",
						setupRunID,
						nodes,
						false, // bestEffort
					)
					if setupErr != nil {
						t.Fatalf("failed to set up test locks: %v", setupErr)
					}
				}
			}

			// Release is scoped to a run_id; default to the run that acquired the
			// setup locks.
			releaseRunID := tc.releaseRunID
			if releaseRunID == "" {
				releaseRunID = tc.setupRunID
			}
			err = ReleaseNodeLocksDB(ctx, pool, logger, releaseRunID, tc.nodes)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			// Verify remaining locks in database
			rows, err := pool.Query(ctx, "SELECT hostname FROM screentest_node_locks ORDER BY hostname")
			if err != nil {
				t.Fatalf("failed to query remaining locks: %v", err)
			}

			actualNodes := make([]string, 0)
			for rows.Next() {
				var hostname string
				err = rows.Scan(&hostname)
				if err != nil {
					rows.Close()
					t.Fatalf("failed to scan hostname: %v", err)
				}
				actualNodes = append(actualNodes, hostname)
			}
			rows.Close()

			if !equalStringSlices(actualNodes, tc.verifyRemainingLocks) {
				t.Errorf("remaining locks mismatch:\ngot:  %v\nwant: %v", actualNodes, tc.verifyRemainingLocks)
			}
		})
	}
}

func TestNodeLocksConcurrency(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	// Clean up locks and runs before test
	_, err := pool.Exec(ctx, "DELETE FROM screentest_node_locks")
	if err != nil {
		t.Fatalf("failed to clean up locks: %v", err)
	}
	_, err = pool.Exec(ctx, "DELETE FROM screentest_runs")
	if err != nil {
		t.Fatalf("failed to clean up runs: %v", err)
	}

	for i := 0; i < 5; i++ {
		insertTestScreentestRun(t, pool, ctx, fmt.Sprintf("concurrent-run-%d", i))
	}

	// Try to acquire the same node multiple times concurrently
	// Only one should succeed in locking each node
	nodes := []string{"node-001", "node-002", "node-003"}

	type result struct {
		locked      []string
		unavailable []string
		err         error
	}

	results := make(chan result, 5)

	for i := 0; i < 5; i++ {
		go func(runIndex int) {
			locked, unavailable, acquireErr := AcquireNodeLocksDB(
				ctx,
				pool,
				logger,
				"workflow-001",
				fmt.Sprintf("concurrent-run-%d", runIndex),
				nodes,
				true, // bestEffort
			)
			if acquireErr != nil {
				results <- result{err: acquireErr}
				return
			}
			results <- result{
				locked:      locked,
				unavailable: unavailable,
			}
		}(i)
	}

	// Collect results
	totalLocked := 0
	totalUnavailable := 0
	numAttempts := 5
	for i := 0; i < numAttempts; i++ {
		r := <-results
		if r.err != nil {
			t.Errorf("unexpected error in concurrent acquisition: %v", r.err)
			continue
		}
		totalLocked += len(r.locked)
		totalUnavailable += len(r.unavailable)
	}

	// Verify that exactly 3 nodes were locked total (one by each goroutine's attempt)
	// and the rest saw them as unavailable
	if totalLocked != len(nodes) {
		t.Errorf("expected exactly 3 nodes to be locked across all attempts, got %d", totalLocked)
	}

	// Total locks + unavailable should be 5 attempts * 3 nodes = 15
	if totalLocked+totalUnavailable != numAttempts*len(nodes) {
		t.Errorf("expected total locked + unavailable to be 15, got %d", totalLocked+totalUnavailable)
	}

	// Verify database state
	var count int
	err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM screentest_node_locks").Scan(&count)
	if err != nil {
		t.Fatalf("failed to query lock count: %v", err)
	}

	if count != 3 {
		t.Errorf("expected 3 locks in database, got %d", count)
	}
}

func TestClearInactiveNodeLocks(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	tests := []struct {
		name                     string
		setupLocks               map[string][]string                      // run_id -> nodes to pre-lock
		setupRuns                []string                                 // run_ids to create in screentest_runs table
		workflowTemporalStatuses map[string]enums.WorkflowExecutionStatus // status as reported by the mock Temporal client
		describeError            error                                    // error to return from the mock Temporal client
		expectedRemaining        map[string][]string                      // run_id -> nodes that should remain locked
		expectError              bool
	}{
		{
			name:                     "no locks - does nothing",
			setupLocks:               map[string][]string{},
			setupRuns:                []string{},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{},
			expectedRemaining:        map[string][]string{},
		},
		{
			name: "running workflow - keeps locks",
			setupLocks: map[string][]string{
				"run-001": {"node-001", "node-002"},
			},
			setupRuns: []string{"run-001"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-001": enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			},
			expectedRemaining: map[string][]string{
				"run-001": {"node-001", "node-002"},
			},
		},
		{
			name: "unspecified workflow status- keeps locks",
			setupLocks: map[string][]string{
				"run-002": {"node-003", "node-004"},
			},
			setupRuns: []string{"run-002"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-002": enums.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED,
			},
			expectedRemaining: map[string][]string{
				"run-002": {"node-003", "node-004"},
			},
		},
		{
			name: "completed workflow - removes locks",
			setupLocks: map[string][]string{
				"run-003": {"node-005", "node-006"},
			},
			setupRuns: []string{"run-003"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-003": enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			expectedRemaining: map[string][]string{},
		},
		{
			name: "failed workflow - removes locks",
			setupLocks: map[string][]string{
				"run-004": {"node-007", "node-008"},
			},
			setupRuns: []string{"run-004"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-004": enums.WORKFLOW_EXECUTION_STATUS_FAILED,
			},
			expectedRemaining: map[string][]string{},
		},
		{
			name: "cancelled workflow - removes locks",
			setupLocks: map[string][]string{
				"run-005": {"node-009", "node-010"},
			},
			setupRuns: []string{"run-005"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-005": enums.WORKFLOW_EXECUTION_STATUS_CANCELED,
			},
			expectedRemaining: map[string][]string{},
		},
		{
			name: "terminated workflow - removes locks",
			setupLocks: map[string][]string{
				"run-006": {"node-011", "node-012"},
			},
			setupRuns: []string{"run-006"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-006": enums.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			},
			expectedRemaining: map[string][]string{},
		},
		{
			name: "continued as new workflow - removes locks",
			setupLocks: map[string][]string{
				"run-007": {"node-013", "node-014"},
			},
			setupRuns: []string{"run-007"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-007": enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
			},
			expectedRemaining: map[string][]string{},
		},
		{
			name: "timed out workflow - removes locks",
			setupLocks: map[string][]string{
				"run-008": {"node-015", "node-016"},
			},
			setupRuns: []string{"run-008"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-008": enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
			},
			expectedRemaining: map[string][]string{},
		},
		{
			name: "mixed statuses - removes only inactive",
			setupLocks: map[string][]string{
				"run-009": {"node-017", "node-018"},
				"run-010": {"node-019", "node-020"},
				"run-011": {"node-021", "node-022"},
			},
			setupRuns: []string{"run-009", "run-010", "run-011"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-009": enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
				"run-010": enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				"run-011": enums.WORKFLOW_EXECUTION_STATUS_FAILED,
			},
			expectedRemaining: map[string][]string{
				"run-009": {"node-017", "node-018"},
			},
		},
		{
			name: "temporal describe error - returns error",
			setupLocks: map[string][]string{
				"run-013": {"node-025", "node-026"},
			},
			setupRuns:     []string{"run-013"},
			describeError: fmt.Errorf("temporal service unavailable"),
			expectError:   true,
		},
		{
			name: "multiple runs, some with no locks",
			setupLocks: map[string][]string{
				"run-014": {"node-027", "node-028"},
			},
			setupRuns: []string{"run-014", "run-015"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{
				"run-014": enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				"run-015": enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			},
			expectedRemaining: map[string][]string{},
		},
		{
			name: "runs not known to Temporal - remove locks",
			setupLocks: map[string][]string{
				"run-016": {"node-029", "node-030"},
				"run-017": {"node-031", "node-032"},
			},
			setupRuns:                []string{"run-016", "run-017"},
			workflowTemporalStatuses: map[string]enums.WorkflowExecutionStatus{"run-017": enums.WORKFLOW_EXECUTION_STATUS_RUNNING},
			expectedRemaining:        map[string][]string{"run-017": {"node-031", "node-032"}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Clean up before each test
			_, err := pool.Exec(ctx, "DELETE FROM screentest_node_locks")
			if err != nil {
				t.Fatalf("failed to clean up locks: %v", err)
			}
			_, err = pool.Exec(ctx, "DELETE FROM screentest_runs")
			if err != nil {
				t.Fatalf("failed to clean up runs: %v", err)
			}

			// Set up runs in screentest_runs table
			for _, runID := range tc.setupRuns {
				run := &ScreenTestRun{
					WorkflowID:       fmt.Sprintf("workflow-%s", runID),
					RunID:            runID,
					ScriptName:       "test-script",
					EntrypointName:   "test-entrypoint",
					NodeSelection:    &NodeSelectionConfig{ExplicitNodes: []string{"test-node"}},
					RequestedBy:      "test-user",
					MaxParallelTests: 1,
					CreatedAt:        time.Now(),
					UpdatedAt:        time.Now(),
				}
				err = Insert(ctx, pool, run)
				if err != nil {
					t.Fatalf("failed to insert run: %v", err)
				}
			}

			// Set up pre-existing locks
			for runID, nodes := range tc.setupLocks {
				if len(nodes) > 0 {
					query := "INSERT INTO screentest_node_locks (tenant_uuid, hostname, workflow_id, run_id) SELECT $1, UNNEST($2::text[]), $3, $4"
					_, err = pool.Exec(ctx, query, tenant.DefaultTenantUUID, nodes, fmt.Sprintf("workflow-%s", runID), runID)
					if err != nil {
						t.Fatalf("failed to set up test locks: %v", err)
					}
				}
			}

			// Create mock Temporal client
			mockClient := &mockTemporalClient{Client: mocks.NewClient(t)}
			mockClient.DescribeWorkflowExecutionFunc = func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
				if tc.describeError != nil {
					return nil, tc.describeError
				}
				status, ok := tc.workflowTemporalStatuses[runID]
				if !ok {
					return nil, serviceerror.NewNotFound(fmt.Sprintf("run %s not found", runID))
				}
				return &workflowservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
						Status: status,
					},
				}, nil
			}

			// Test clearing inactive locks using database function directly
			err = ClearInactiveNodeLocksDB(ctx, pool, mockClient, logger, nil)

			if tc.expectError {
				if err == nil {
					t.Errorf("expected error but got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			// Verify remaining locks in database
			rows, err := pool.Query(ctx, "SELECT run_id, hostname FROM screentest_node_locks ORDER BY run_id, hostname")
			if err != nil {
				t.Fatalf("failed to query remaining locks: %v", err)
			}
			defer rows.Close()

			actualRemaining := make(map[string][]string)
			for rows.Next() {
				var runID, hostname string
				err = rows.Scan(&runID, &hostname)
				if err != nil {
					t.Fatalf("failed to scan lock: %v", err)
				}
				actualRemaining[runID] = append(actualRemaining[runID], hostname)
			}

			// Compare expected and actual remaining locks
			for runID, expectedNodes := range tc.expectedRemaining {
				actualNodes, ok := actualRemaining[runID]
				if !ok && len(expectedNodes) > 0 {
					t.Errorf("expected locks for run %s but found none", runID)
					continue
				}
				if !equalStringSlices(actualNodes, expectedNodes) {
					t.Errorf("run %s: locks mismatch\ngot:  %v\nwant: %v", runID, actualNodes, expectedNodes)
				}
			}

			// Check for unexpected locks
			for runID := range actualRemaining {
				if _, expected := tc.expectedRemaining[runID]; !expected {
					t.Errorf("found unexpected locks for run %s: %v", runID, actualRemaining[runID])
				}
			}
		})
	}
}

func TestListLockedNodes(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	// clear locks and runs before test
	_, err := pool.Exec(ctx, "DELETE FROM screentest_node_locks")
	if err != nil {
		t.Fatalf("failed to clean up locks: %v", err)
	}
	_, err = pool.Exec(ctx, "DELETE FROM screentest_runs")
	if err != nil {
		t.Fatalf("failed to clean up runs: %v", err)
	}
	insertTestScreentestRun(t, pool, ctx, "run-001")

	// set up locks
	_, err = pool.Exec(ctx, `
		INSERT INTO screentest_node_locks (tenant_uuid, hostname, workflow_id, run_id) VALUES
		($1, 'node-001', 'workflow-001', 'run-001'),
		($1, 'node-002', 'workflow-001', 'run-001'),
		($1, 'node-003', 'workflow-001', 'run-001');
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("failed to set up locks: %v", err)
	}

	const wantWorkflow = "workflow-001"

	tests := []struct {
		name           string
		requestedNodes []string
		wantHostnames  []string
	}{
		{
			name:           "all nodes locked",
			requestedNodes: []string{"node-001", "node-002", "node-003"},
			wantHostnames:  []string{"node-001", "node-002", "node-003"},
		},
		{
			name:           "partial nodes locked",
			requestedNodes: []string{"node-001", "node-002", "node-004"},
			wantHostnames:  []string{"node-001", "node-002"},
		},
		{
			name:           "no locked nodes",
			requestedNodes: []string{"node-004"},
			wantHostnames:  nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			locked, err := ListLockedNodesDB(ctx, pool, tt.requestedNodes)
			if err != nil {
				t.Fatalf("failed to count locked nodes: %v", err)
			}
			var gotHostnames []string
			for _, e := range locked {
				if e.WorkflowID != wantWorkflow {
					t.Errorf("hostname %q: want workflow_id %q, got %q", e.Hostname, wantWorkflow, e.WorkflowID)
				}
				if e.CreatedAt.IsZero() {
					t.Errorf("hostname %q: created_at is zero", e.Hostname)
				}
				gotHostnames = append(gotHostnames, e.Hostname)
			}
			sort.Strings(gotHostnames)
			want := tt.wantHostnames
			if want == nil {
				want = []string{}
			}
			if gotHostnames == nil {
				gotHostnames = []string{}
			}
			sort.Strings(want)
			if !slices.Equal(gotHostnames, want) {
				t.Errorf("expected locked node hostnames to be %v, got %v", tt.wantHostnames, gotHostnames)
			}
		})
	}
}

func TestCheckNodeConflicts_TenantIsolation(t *testing.T) {
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	tenantA, tenantB := uuid.New(), uuid.New()
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String())

	_, err := pool.Exec(context.Background(), "DELETE FROM screentest_node_locks")
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(context.Background(), "DELETE FROM screentest_runs")
	if err != nil {
		t.Fatal(err)
	}

	insertTestScreentestRun(t, pool, ctxA, "run-a")
	_, _, err = AcquireNodeLocksDB(ctxA, pool, logger, "wf-a", "run-a", []string{"shared-node"}, false)
	if err != nil {
		t.Fatal(err)
	}

	conflicts, err := CheckNodeConflicts(ctxB, pool, logger, []string{"shared-node"})
	if err != nil {
		t.Fatal(err)
	}
	if len(conflicts) != 0 {
		t.Errorf("tenantB should see no conflicts, got %v", conflicts)
	}
}

func TestListLockedNodesDB_TenantIsolation(t *testing.T) {
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	tenantA, tenantB := uuid.New(), uuid.New()
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String())

	_, err := pool.Exec(context.Background(), "DELETE FROM screentest_node_locks")
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(context.Background(), "DELETE FROM screentest_runs")
	if err != nil {
		t.Fatal(err)
	}

	insertTestScreentestRun(t, pool, ctxA, "run-a")
	insertTestScreentestRun(t, pool, ctxB, "run-b")
	_, _, err = AcquireNodeLocksDB(ctxA, pool, logger, "wf-a", "run-a", []string{"shared-node"}, false)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = AcquireNodeLocksDB(ctxB, pool, logger, "wf-b", "run-b", []string{"shared-node"}, false)
	if err != nil {
		t.Fatal(err)
	}

	lockedA, err := ListLockedNodesDB(ctxA, pool, []string{"shared-node"})
	if err != nil {
		t.Fatal(err)
	}
	if len(lockedA) != 1 || lockedA[0].WorkflowID != "wf-a" {
		t.Errorf("tenantA: expected wf-a lock, got %v", lockedA)
	}

	lockedB, err := ListLockedNodesDB(ctxB, pool, []string{"shared-node"})
	if err != nil {
		t.Fatal(err)
	}
	if len(lockedB) != 1 || lockedB[0].WorkflowID != "wf-b" {
		t.Errorf("tenantB: expected wf-b lock, got %v", lockedB)
	}
}

func TestAcquireNodeLocksDB_TenantIsolation(t *testing.T) {
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	tenantA, tenantB := uuid.New(), uuid.New()
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String())

	_, err := pool.Exec(context.Background(), "DELETE FROM screentest_node_locks")
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(context.Background(), "DELETE FROM screentest_runs")
	if err != nil {
		t.Fatal(err)
	}

	insertTestScreentestRun(t, pool, ctxA, "run-a")
	insertTestScreentestRun(t, pool, ctxB, "run-b")

	_, _, err = AcquireNodeLocksDB(ctxA, pool, logger, "wf-a", "run-a", []string{"shared-node"}, false)
	if err != nil {
		t.Fatal(err)
	}

	// tenantB can also acquire the same hostname — different PK partition
	lockedB, unavailableB, err := AcquireNodeLocksDB(ctxB, pool, logger, "wf-b", "run-b", []string{"shared-node"}, false)
	if err != nil {
		t.Fatalf("tenantB should acquire shared-node independently, got error: %v", err)
	}
	if len(lockedB) != 1 || len(unavailableB) != 0 {
		t.Errorf("tenantB: expected 1 locked, 0 unavailable; got locked=%v unavailable=%v", lockedB, unavailableB)
	}
}

func TestReleaseNodeLocksDB_TenantIsolation(t *testing.T) {
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	tenantA, tenantB := uuid.New(), uuid.New()
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String())

	_, err := pool.Exec(context.Background(), "DELETE FROM screentest_node_locks")
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(context.Background(), "DELETE FROM screentest_runs")
	if err != nil {
		t.Fatal(err)
	}

	insertTestScreentestRun(t, pool, ctxA, "run-a")
	insertTestScreentestRun(t, pool, ctxB, "run-b")
	_, _, err = AcquireNodeLocksDB(ctxA, pool, logger, "wf-a", "run-a", []string{"shared-node"}, false)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = AcquireNodeLocksDB(ctxB, pool, logger, "wf-b", "run-b", []string{"shared-node"}, false)
	if err != nil {
		t.Fatal(err)
	}

	err = ReleaseNodeLocksDB(ctxA, pool, logger, "run-a", []string{"shared-node"})
	if err != nil {
		t.Fatal(err)
	}

	// tenantB's lock should survive
	lockedB, err := ListLockedNodesDB(ctxB, pool, []string{"shared-node"})
	if err != nil {
		t.Fatal(err)
	}
	if len(lockedB) != 1 {
		t.Errorf("tenantB lock should survive tenantA release, got %v", lockedB)
	}
}

func TestClearInactiveNodeLocksDB_TenantIsolation(t *testing.T) {
	logger := slogt.New(t)
	pool := dbtest.NewMaestroTestDB(t)

	tenantA, tenantB := uuid.New(), uuid.New()
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String())

	_, err := pool.Exec(context.Background(), "DELETE FROM screentest_node_locks")
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(context.Background(), "DELETE FROM screentest_runs")
	if err != nil {
		t.Fatal(err)
	}

	insertTestScreentestRun(t, pool, ctxA, "stale-run-a")
	insertTestScreentestRun(t, pool, ctxB, "stale-run-b")
	_, _, err = AcquireNodeLocksDB(ctxA, pool, logger, "wf-a", "stale-run-a", []string{"node-a"}, false)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = AcquireNodeLocksDB(ctxB, pool, logger, "wf-b", "stale-run-b", []string{"node-b"}, false)
	if err != nil {
		t.Fatal(err)
	}

	// Both runs are "completed" from Temporal's perspective
	mockClient := &mockTemporalClient{Client: mocks.NewClient(t)}
	mockClient.DescribeWorkflowExecutionFunc = func(_ context.Context, _, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		return &workflowservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
				Status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		}, nil
	}

	// Clear inactive locks for tenantA only
	err = ClearInactiveNodeLocksDB(ctxA, pool, mockClient, logger, nil)
	if err != nil {
		t.Fatal(err)
	}

	// tenantA's lock should be gone
	lockedA, err := ListLockedNodesDB(ctxA, pool, []string{"node-a"})
	if err != nil {
		t.Fatal(err)
	}
	if len(lockedA) != 0 {
		t.Errorf("tenantA lock should be cleared, got %v", lockedA)
	}

	// tenantB's lock should survive
	lockedB, err := ListLockedNodesDB(ctxB, pool, []string{"node-b"})
	if err != nil {
		t.Fatal(err)
	}
	if len(lockedB) != 1 {
		t.Errorf("tenantB lock should survive tenantA clear, got %v", lockedB)
	}
}
