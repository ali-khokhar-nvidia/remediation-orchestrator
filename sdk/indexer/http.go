// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package indexer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"golang.org/x/sync/errgroup"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	DefaultPageSize          = 50
	MaxPageSize              = 1000
	MinPageSize              = 1
	bulkReindexDescribeLimit = 16
)

// IndexedRun is the read-only view of a workflow run that the shared HTTP
// helpers need. Both *store.WorkflowRun and *TemporalWorkflowRun satisfy it.
// The Get* prefix intentionally deviates from the Go "no Get prefix" getter
// convention because both backing structs already expose the same names as
// public fields — methods with the bare field names would collide.
type IndexedRun interface {
	GetLastAnalyzedAt() *time.Time
	GetIndexingError() *string
	GetIndexingRetries() int
	GetStatus() string
	GetCompletedAt() *time.Time
	GetIndexedByVersion() int
}

// GetAnalysisStatus returns "analyzed", "pending", or "error" based on the
// run's indexing state.
func GetAnalysisStatus(r IndexedRun) string {
	if r.GetLastAnalyzedAt() != nil {
		return "analyzed"
	}
	if r.GetIndexingError() != nil && r.GetIndexingRetries() >= MaxRetryAttempts {
		return "error"
	}
	return "pending"
}

// ShouldReindex returns true if the run should be picked up for (re)indexing.
func ShouldReindex(r IndexedRun) bool {
	if r.GetLastAnalyzedAt() == nil {
		return true
	}
	if r.GetStatus() == "RUNNING" {
		return true
	}
	if r.GetIndexingError() != nil && r.GetIndexingRetries() < MaxRetryAttempts {
		return true
	}
	if r.GetIndexedByVersion() < IndexerVersion {
		return true
	}
	if r.GetCompletedAt() != nil && r.GetLastAnalyzedAt() != nil && r.GetCompletedAt().After(*r.GetLastAnalyzedAt()) {
		return true
	}
	return false
}

// ParsePagination extracts page and page_size from query parameters with validation.
func ParsePagination(r *http.Request, defaultSize int) (page, pageSize int) {
	page, _ = strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}
	pageSize, _ = strconv.Atoi(r.URL.Query().Get("page_size"))
	if pageSize < MinPageSize || pageSize > MaxPageSize {
		pageSize = defaultSize
	}
	return page, pageSize
}

// BuildSafeOrderByClause returns an ORDER BY clause using only whitelisted column names.
// If sortBy is empty or not in validColumns, it defaults to "created_at".
func BuildSafeOrderByClause(prefix, sortBy, sortOrder string, validColumns map[string]bool) string {
	if sortBy == "" || !validColumns[sortBy] {
		sortBy = "created_at"
	}
	direction := "DESC"
	if strings.EqualFold(strings.TrimSpace(sortOrder), "asc") {
		direction = "ASC"
	}
	return " ORDER BY " + prefix + sortBy + " " + direction
}

// AppendAnalysisStatusCondition appends the SQL WHERE condition for the given
// analysis_status filter value. Returns the (possibly unchanged) conditions slice.
func AppendAnalysisStatusCondition(conditions []string, analysisStatus string) []string {
	switch analysisStatus {
	case "analyzed":
		conditions = append(conditions, "last_analyzed_at IS NOT NULL")
	case "pending":
		conditions = append(conditions, "last_analyzed_at IS NULL AND indexing_error IS NULL")
	case "error":
		conditions = append(conditions, "indexing_error IS NOT NULL")
	}
	return conditions
}

// BulkReindexResponse is the JSON response returned when a bulk reindex workflow starts.
type BulkReindexResponse struct {
	WorkflowID     string `json:"workflow_id"`
	RunID          string `json:"run_id"`
	Message        string `json:"message"`
	TemporalUILink string `json:"temporal_ui_link,omitempty"`
}

// StartBulkReindexHandler returns an http.HandlerFunc that decodes a BulkReindexArgs
// body, starts the named workflow on the given task queue, and returns the execution IDs.
func StartBulkReindexHandler(tenantWorkflowExecutor *workflowexec.TenantExecutor, getClient func(context.Context) client.Client, taskQueue, workflowIDPrefix, workflowName string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()

		var args BulkReindexArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, fmt.Sprintf("Invalid JSON: %v", err), http.StatusBadRequest)
			return
		}
		if len(args.Workflows) == 0 {
			http.Error(w, "No workflows specified", http.StatusBadRequest)
			return
		}
		checks, checkCtx := errgroup.WithContext(ctx)
		checks.SetLimit(bulkReindexDescribeLimit)
		var targetClient client.Client
		for _, target := range args.Workflows {
			if target.WorkflowID == "" {
				continue
			}
			if checkCtx.Err() != nil {
				break
			}
			if targetClient == nil {
				targetClient = getClient(ctx)
			}
			target := target
			checks.Go(func() error {
				err := describeReindexTarget(checkCtx, targetClient, target.WorkflowID, target.RunID)
				// A run Temporal no longer knows cannot belong to another tenant; the
				// reindex workflow reports it as a per-target result.
				var notFound *serviceerror.NotFound
				if errors.As(err, &notFound) {
					return nil
				}
				return err
			})
		}
		if err := checks.Wait(); err != nil {
			writeReindexTargetError(w, err)
			return
		}

		workflowID := fmt.Sprintf("%s%d", workflowIDPrefix, time.Now().UnixNano())
		opts := client.StartWorkflowOptions{
			TaskQueue: taskQueue,
		}
		execution, err := tenantWorkflowExecutor.Execute(ctx, getClient(ctx), workflowexec.TenantStartRequest{
			ID:      workflowexec.LogicalID(workflowID),
			Options: opts,
		}, workflowName, args)
		if err != nil {
			http.Error(w, fmt.Sprintf("Failed to start bulk reindex workflow: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(BulkReindexResponse{
			WorkflowID: execution.GetID(),
			RunID:      execution.GetRunID(),
			Message:    fmt.Sprintf("Bulk reindex workflow started for %d workflow runs", len(args.Workflows)),
		})
	}
}

func describeReindexTarget(ctx context.Context, temporalClient client.Client, workflowID, runID string) error {
	_, err := core.DescribeWorkflowForTenant(ctx, temporalClient, workflowID, runID)
	return err
}

func writeReindexTargetError(w http.ResponseWriter, err error) {
	if errors.Is(err, core.ErrWorkflowNotInTenant) {
		http.Error(w, "workflow not found", http.StatusNotFound)
	} else {
		http.Error(w, fmt.Sprintf("Failed to describe workflow: %v", err), http.StatusInternalServerError)
	}
}

// QueryBulkReindexHandler returns an http.HandlerFunc that queries the progress
// of a running bulk reindex workflow by its workflow_id path parameter.
func QueryBulkReindexHandler(getClient func(context.Context) client.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		workflowID := r.PathValue("workflow_id")
		if workflowID == "" {
			http.Error(w, "Workflow ID is required", http.StatusBadRequest)
			return
		}

		if err := describeReindexTarget(ctx, getClient(ctx), workflowID, ""); err != nil {
			writeReindexTargetError(w, err)
			return
		}
		resp, err := getClient(ctx).QueryWorkflow(ctx, workflowID, "", "get_progress")
		if err != nil {
			http.Error(w, fmt.Sprintf("Failed to query workflow: %v", err), http.StatusInternalServerError)
			return
		}

		var result BulkReindexResult
		if err := resp.Get(&result); err != nil {
			http.Error(w, fmt.Sprintf("Failed to decode query result: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(result)
	}
}
