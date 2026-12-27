// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporal

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type activities struct{}

// createOrUpdateEntrypointSchedule is a tenant-aware variant used by the
// moduleloader reconciler. Must be called from a Temporal activity context:
// it uses activity.GetClient(ctx) to obtain the Temporal client and will
// panic otherwise.
func createOrUpdateEntrypointSchedule(ctx context.Context, tenantWorkflowExecutor *workflowexec.TenantExecutor, taskQueue string, e *scriptrt.Entrypoint) (string, error) {
	scheduleID := fmt.Sprintf("%s-%s", getScheduleIDPrefix(e.ScriptName()), e.Name())
	physicalScheduleID, err := tenantWorkflowExecutor.ResolveID(ctx, workflowexec.LogicalID(scheduleID))
	if err != nil {
		return "", fmt.Errorf("couldn't resolve schedule ID %s: %w", scheduleID, err)
	}

	wfArgs, err := e.WorkflowArgs()
	if err != nil {
		return physicalScheduleID, fmt.Errorf("couldn't get workflow args for schedule %s: %w", physicalScheduleID, err)
	}

	crons, err := scriptrt.GetEntrypointOpt[[]string](e, "crons")
	if err != nil {
		return physicalScheduleID, fmt.Errorf("couldn't get crons for schedule %s: %w", physicalScheduleID, err)
	}

	spec := client.ScheduleSpec{
		CronExpressions: *crons,
	}

	skipIndexing := false
	if v, optErr := scriptrt.GetOptionalEntrypointOpt[bool](e, ScheduleOptKeySkipIndexing); optErr == nil && v != nil {
		skipIndexing = *v
	}
	overlapValue, err := scriptrt.GetOptionalEntrypointOpt[string](e, ScheduleOptKeyOverlap)
	if err != nil {
		return physicalScheduleID, fmt.Errorf("couldn't get overlap for schedule %s: %w", physicalScheduleID, err)
	}
	overlap, err := parseScheduleOverlap(*overlapValue)
	if err != nil {
		return physicalScheduleID, fmt.Errorf("invalid overlap for schedule %s: %w", physicalScheduleID, err)
	}
	catchupValue, err := scriptrt.GetOptionalEntrypointOpt[string](e, ScheduleOptKeyCatchup)
	if err != nil {
		return physicalScheduleID, fmt.Errorf("couldn't get catchup window for schedule %s: %w", physicalScheduleID, err)
	}
	catchupWindow, err := parseScheduleCatchupWindow(*catchupValue)
	if err != nil {
		return physicalScheduleID, fmt.Errorf("invalid catchup window for schedule %s: %w", physicalScheduleID, err)
	}

	return core.CreateOrUpdateWorkflowSchedule(ctx, activity.GetClient(ctx), tenantWorkflowExecutor, taskQueue,
		e.ScriptName(), e.WorkflowName(), scheduleID, ScheduleCreatedByKey, spec, wfArgs, skipIndexing, overlap, catchupWindow,
	)
}

// SyncEntrypointSchedules reads all schedule entrypoints from the store and
// creates or updates the corresponding Temporal schedules. Must be called
// from a Temporal activity context: createOrUpdateEntrypointSchedule uses
// activity.GetClient(ctx) to obtain the Temporal client. The moduleloader
// reconciler invokes this from inside its own updateModuleSchedules
// activity, which is the intended call site.
func SyncEntrypointSchedules(ctx context.Context, s store.Store, tenantWorkflowExecutor *workflowexec.TenantExecutor, taskQueue string, tenantIdentity identity.TenantIdentity) (*core.EntrypointSyncResult, error) {
	if tenantIdentity.TenantUUID != "" {
		ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantIdentity.TenantUUID)
	}
	if tenantIdentity.TenantID != "" {
		ctx = tenantcontext.WithTenantIDInContext(ctx, tenantIdentity.TenantID)
	}
	ctx = identity.WithIdentity(ctx, identity.FromContext(ctx).WithTenant(tenantIdentity))

	entrypoints, err := s.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeSchedule)
	if err != nil {
		return nil, fmt.Errorf("couldn't get latest schedules from store: %w", err)
	}

	var syncErrors []string
	var scheduleIDs []string

	for _, e := range entrypoints {
		scheduleID, scheduleErr := createOrUpdateEntrypointSchedule(ctx, tenantWorkflowExecutor, taskQueue, e)
		if scheduleID != "" {
			scheduleIDs = append(scheduleIDs, scheduleID)
		}
		if scheduleErr != nil {
			syncErrors = append(syncErrors, fmt.Sprintf("couldn't create or update schedule %s: %v", scheduleID, scheduleErr))
		}
	}

	return &core.EntrypointSyncResult{
		ScheduleIDs: scheduleIDs,
		Errors:      syncErrors,
	}, nil
}

// FindAndCancelByAttribute cancels running script workflows whose <attribute>
// search attribute matches any of <values>, waits up to waitTimeout in
// parallel for termination, and returns the IDs of workflows that were
// successfully cancelled. The <attribute> name itself must be a trusted
// constant (not user input) since it is interpolated into the visibility
// query unescaped.
func FindAndCancelByAttribute(ctx context.Context, tc client.Client, attribute string, values []string, scriptName, excludeWorkflowID string, waitTimeout time.Duration) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	var attrFilter strings.Builder
	seen := make(map[string]struct{}, len(values))
	for _, v := range values {
		if v == "" {
			continue
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		if attrFilter.Len() > 0 {
			attrFilter.WriteString(" OR ")
		}
		fmt.Fprintf(&attrFilter, "%s = '%s'", attribute, temporalutil.EscapeVisibilityValue(v))
	}
	if attrFilter.Len() == 0 {
		return nil, nil
	}

	query := fmt.Sprintf(
		`WorkflowType = '%s' AND ExecutionStatus = %d AND (%s)`,
		core.ScriptWorkflowName, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, attrFilter.String(),
	)
	if scriptName != "" {
		query += fmt.Sprintf(` AND %s STARTS_WITH '%s'`, core.SearchAttributeScriptWorkflowName, temporalutil.EscapeVisibilityValue(scriptName))
	}
	if tenantClause := core.WorkflowTenantVisibilityQueryClause(tenantUUID); tenantClause != "" {
		query += " AND " + tenantClause
	}

	type workflowRef struct {
		workflowID string
		runID      string
	}
	var toCancel []workflowRef
	var nextPageToken []byte

	for {
		resp, err := tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         query,
			PageSize:      1000,
			NextPageToken: nextPageToken,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to list running workflows: %w", err)
		}
		for _, exec := range resp.Executions {
			if !core.WorkflowExecutionMatchesTenant(exec, tenantUUID) {
				continue
			}
			wfID := exec.Execution.WorkflowId
			if wfID == excludeWorkflowID {
				continue
			}
			toCancel = append(toCancel, workflowRef{workflowID: wfID, runID: exec.Execution.RunId})
		}
		if len(resp.NextPageToken) == 0 {
			break
		}
		nextPageToken = resp.NextPageToken
	}

	logger := activity.GetLogger(ctx)
	var cancelled []string
	for _, wf := range toCancel {
		if err := tc.CancelWorkflow(ctx, wf.workflowID, wf.runID); err != nil {
			logger.Warn("Failed to cancel workflow", "workflow_id", wf.workflowID, "error", err)
			continue
		}
		cancelled = append(cancelled, wf.workflowID)
	}

	if waitTimeout > 0 && len(toCancel) > 0 {
		var wg sync.WaitGroup
		for _, wf := range toCancel {
			wg.Add(1)
			go func(workflowID, runID string) {
				defer wg.Done()
				waitForWorkflowTermination(ctx, tc, workflowID, runID, waitTimeout)
			}(wf.workflowID, wf.runID)
		}
		wg.Wait()
	}

	return cancelled, nil
}

// waitForWorkflowTermination polls until the workflow leaves the RUNNING state or
// maxWait elapses, recording heartbeats so the parent activity does not time out.
func waitForWorkflowTermination(ctx context.Context, tc client.Client, workflowID, runID string, maxWait time.Duration) {
	const pollInterval = 3 * time.Second
	logger := activity.GetLogger(ctx)

	deadline := time.Now().Add(maxWait)
	for time.Now().Before(deadline) {
		desc, err := tc.DescribeWorkflowExecution(ctx, workflowID, runID)
		if err != nil {
			logger.Warn("Failed to describe workflow while waiting for termination", "workflow_id", workflowID, "error", err)
			return
		}
		if desc.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return
		}

		activity.RecordHeartbeat(ctx, fmt.Sprintf("waiting for %s to terminate", workflowID))

		select {
		case <-ctx.Done():
			return
		case <-time.After(pollInterval):
		}
	}
	logger.Warn("Timed out waiting for workflow to terminate", "workflow_id", workflowID)
}

type (
	cancelHostWorkflowsArgs struct {
		Hostname          string        `json:"hostname"`
		ScriptName        string        `json:"script_name"`
		ExcludeWorkflowID string        `json:"exclude_workflow_id"`
		WaitTimeout       time.Duration `json:"wait_timeout"`
	}
	cancelHostWorkflowsResult struct {
		CancelledIDs []string `json:"cancelled_ids"`
	}
)

// cancelHostWorkflows is a thin activity wrapper around FindAndCancelByAttribute
// so Starlark callers can invoke it from a workflow.
func (a *activities) cancelHostWorkflows(ctx context.Context, args cancelHostWorkflowsArgs) (*cancelHostWorkflowsResult, error) {
	ids, err := FindAndCancelByAttribute(ctx, activity.GetClient(ctx), core.SearchAttributeHostname, []string{args.Hostname}, args.ScriptName, args.ExcludeWorkflowID, args.WaitTimeout)
	if err != nil {
		return nil, err
	}
	return &cancelHostWorkflowsResult{CancelledIDs: ids}, nil
}
