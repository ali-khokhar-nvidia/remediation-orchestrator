// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"golang.org/x/sync/errgroup"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

const (
	SearchAttributeCreatedBy          = "CreatedBy"
	SearchAttributeScriptWorkflowName = "ScriptWorkflowName"
	SearchAttributeHostname           = "Hostname"
	SearchAttributeClusterID          = "ClusterID"
	SearchAttributeTenantUUID         = "TenantUUID"
)

func buildScriptWorkflowSearchAttributes(scriptWorkflowName, hostname, clusterID, createdBy string) temporal.SearchAttributes {
	return temporal.NewSearchAttributes(scriptWorkflowSearchAttributeUpdates(scriptWorkflowName, hostname, clusterID, createdBy)...)
}

func scriptWorkflowSearchAttributeUpdates(scriptWorkflowName, hostname, clusterID, createdBy string) []temporal.SearchAttributeUpdate {
	attrs := []temporal.SearchAttributeUpdate{
		temporal.NewSearchAttributeKeyKeyword(SearchAttributeScriptWorkflowName).ValueSet(scriptWorkflowName),
	}
	if hostname != "" {
		attrs = append(attrs, temporal.NewSearchAttributeKeyKeyword(SearchAttributeHostname).ValueSet(hostname))
	}
	if clusterID != "" {
		attrs = append(attrs, temporal.NewSearchAttributeKeyKeyword(SearchAttributeClusterID).ValueSet(clusterID))
	}
	if createdBy != "" {
		attrs = append(attrs, temporal.NewSearchAttributeKeyKeyword(SearchAttributeCreatedBy).ValueSet(createdBy))
	}
	return attrs
}

func buildWorkflowSearchAttributes(scriptWorkflowName, hostname, clusterID, createdBy, tenantUUID string) temporal.SearchAttributes {
	attrs := scriptWorkflowSearchAttributeUpdates(scriptWorkflowName, hostname, clusterID, createdBy)
	if tenantUUID != "" {
		attrs = append(attrs, temporal.NewSearchAttributeKeyKeyword(SearchAttributeTenantUUID).ValueSet(tenantUUID))
	}
	return temporal.NewSearchAttributes(attrs...)
}

// WorkflowKeywordSearchAttribute normalizes Temporal keyword payload decoding for
// visibility post-filters that cannot trust every workflow to have the same payload encoding.
func WorkflowKeywordSearchAttribute(workflowExecution *workflowpb.WorkflowExecutionInfo, name string) (string, bool) {
	searchAttributes := workflowExecution.GetSearchAttributes()
	if searchAttributes == nil {
		return "", false
	}
	payload, ok := searchAttributes.GetIndexedFields()[name]
	if !ok {
		return "", false
	}

	raw := payload.GetData()
	if len(raw) == 0 {
		return "", false
	}
	var value string
	if err := json.Unmarshal(raw, &value); err == nil {
		if value == "" {
			return "", false
		}
		return value, true
	}

	value = strings.Trim(string(raw), "\"")
	if value == "" {
		return "", false
	}
	return value, true
}

// WorkflowExecutionMatchesTenant treats a missing TenantUUID as default-tenant ownership
// so legacy running workflows remain discoverable after the search attribute rollout.
func WorkflowExecutionMatchesTenant(workflowExecution *workflowpb.WorkflowExecutionInfo, tenantUUID uuid.UUID) bool {
	workflowTenantUUID, ok := WorkflowKeywordSearchAttribute(workflowExecution, SearchAttributeTenantUUID)
	if !ok {
		return tenantUUID == tenant.DefaultTenantUUID
	}
	return workflowTenantUUID == tenantUUID.String()
}

// ErrWorkflowNotInTenant indicates that a Temporal run does not belong to the selected tenant.
var ErrWorkflowNotInTenant = errors.New("workflow not found")

// DescribeWorkflowForTenant resolves a run before its status, data, or control is accessed.
func DescribeWorkflowForTenant(ctx context.Context, temporalClient client.Client, workflowID, runID string) (*workflowpb.WorkflowExecutionInfo, error) {
	resp, err := temporalClient.DescribeWorkflowExecution(ctx, workflowID, runID)
	if err != nil {
		return nil, err
	}
	if resp == nil || resp.WorkflowExecutionInfo == nil {
		return nil, errors.New("workflow execution info is missing")
	}
	selectedTenant := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	if !WorkflowExecutionMatchesTenant(resp.WorkflowExecutionInfo, selectedTenant) {
		return nil, ErrWorkflowNotInTenant
	}
	return resp.WorkflowExecutionInfo, nil
}

// WorkflowIdentifier identifies a Temporal execution. A request may omit RunID
// to select the current run. Queued bulk operations always use a concrete run.
type WorkflowIdentifier struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
}

type WorkflowError struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	Error      string `json:"error"`
}

// ResolveBulkWorkflowTargets checks ownership before a batch is queued. Missing
// targets remain per-target errors. Only verified executions reach the worker.
func ResolveBulkWorkflowTargets(ctx context.Context, c client.Client, targets []WorkflowIdentifier, concurrency int) ([]WorkflowIdentifier, []WorkflowError, error) {
	checks, checkCtx := errgroup.WithContext(ctx)
	checks.SetLimit(concurrency)
	runIDs := make([]string, len(targets))
	failures := make([]string, len(targets))
	for i, target := range targets {
		if checkCtx.Err() != nil {
			break
		}
		if target.WorkflowID == "" {
			failures[i] = "Empty workflow ID"
			continue
		}
		i, target := i, target
		checks.Go(func() error {
			info, err := DescribeWorkflowForTenant(checkCtx, c, target.WorkflowID, target.RunID)
			var missing *serviceerror.NotFound
			if errors.As(err, &missing) {
				failures[i] = err.Error()
				if failures[i] == "" {
					failures[i] = "workflow or run not found"
				}
				return nil
			}
			if err != nil {
				return err
			}
			runID := info.GetExecution().GetRunId()
			if runID == "" {
				return errors.New("workflow execution run ID is missing")
			}
			runIDs[i] = runID
			return nil
		})
	}
	if err := checks.Wait(); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	var verified []WorkflowIdentifier
	var skipped []WorkflowError
	for i, target := range targets {
		if failures[i] != "" {
			skipped = append(skipped, WorkflowError{WorkflowID: target.WorkflowID, RunID: target.RunID, Error: failures[i]})
			continue
		}
		verified = append(verified, WorkflowIdentifier{WorkflowID: target.WorkflowID, RunID: runIDs[i]})
	}
	return verified, skipped, nil
}

// WorkflowTenantVisibilityQueryClause omits the default-tenant predicate because default
// discovery still needs post-filter access to legacy workflows without TenantUUID.
func WorkflowTenantVisibilityQueryClause(tenantUUID uuid.UUID) string {
	if tenantUUID == tenant.DefaultTenantUUID {
		return ""
	}
	return fmt.Sprintf("%s = %s", SearchAttributeTenantUUID, strconv.Quote(tenantUUID.String()))
}
