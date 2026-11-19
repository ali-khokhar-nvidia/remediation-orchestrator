// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// TestSetFlag_TenantScopedBatchSignalPaths tests whether a FF update batch signal
// is properly tenant-scoped, originating from both workflows,
// and outside of workflows (e.g. API calls)
func TestSetFlag_TenantScopedBatchSignalPaths(t *testing.T) {
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithTenantWorkflowMode(workflowexec.ModeMulti),
		WithModuleConfig("featureflags", `use_ambient_featureflags = true`),
	)

	tenantA := env.CreateTestTenant("featureflags-tenant-a")
	tenantB := env.CreateTestTenant("featureflags-tenant-b")

	outsideFlagName := "tenant_scoped_batch_signal_outside_flag"
	workflowFlagName := "tenant_scoped_batch_signal_workflow_flag"
	scriptName := "tenant_scoped_batch_signal.star"
	script := `
def wait_outside_flag():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.poll_until_flag_disabled("` + outsideFlagName + `")
    return "done"

def wait_workflow_flag():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.poll_until_flag_disabled("` + workflowFlagName + `")
    return "done"

def set_workflow_flag_false():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    featureflags.set_flag("` + workflowFlagName + `", False)
    return "done"

register_workflow(wait_outside_flag)
register_workflow(wait_workflow_flag)
register_workflow(set_workflow_flag_false)
`

	if err := env.AddScript(scriptName, script); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	ctxA := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantB.String())
	if err := env.Store.SetFeatureFlag(ctxA, outsideFlagName, true); err != nil {
		t.Fatalf("failed to seed tenant A outside flag: %v", err)
	}
	if err := env.Store.SetFeatureFlag(ctxB, outsideFlagName, true); err != nil {
		t.Fatalf("failed to seed tenant B outside flag: %v", err)
	}

	wrA := env.RunWorkflow(scriptName, "wait_outside_flag", nil, WithTenantUUID(tenantA.String()))
	if wrA == nil {
		t.Fatal("tenant A workflow was rejected")
	}
	wrB := env.RunWorkflow(scriptName, "wait_outside_flag", nil, WithTenantUUID(tenantB.String()))
	if wrB == nil {
		t.Fatal("tenant B workflow was rejected")
	}

	waitForWorkflowTenantVisibility(t, env, wrA, tenantA)
	waitForWorkflowTenantVisibility(t, env, wrB, tenantB)

	putFeatureFlagForTenant(t, env, tenantA, outsideFlagName, false)
	requireWorkflowCompletes(t, wrA, 30*time.Second, "tenant A outside-path")
	requireWorkflowStillRunning(t, wrB, 3*time.Second, "tenant B outside-path")

	gotA, err := env.Store.GetFeatureFlag(ctxA, outsideFlagName)
	if err != nil {
		t.Fatalf("failed to get tenant A outside flag: %v", err)
	}
	if gotA {
		t.Fatal("tenant A outside flag = true, want false")
	}
	gotB, err := env.Store.GetFeatureFlag(ctxB, outsideFlagName)
	if err != nil {
		t.Fatalf("failed to get tenant B outside flag: %v", err)
	}
	if !gotB {
		t.Fatal("tenant B outside flag = false, want true")
	}

	putFeatureFlagForTenant(t, env, tenantB, outsideFlagName, false)
	requireWorkflowCompletes(t, wrB, 30*time.Second, "tenant B outside-path")

	err = env.Store.SetFeatureFlag(ctxA, workflowFlagName, true)
	if err != nil {
		t.Fatalf("failed to seed tenant A workflow flag: %v", err)
	}
	err = env.Store.SetFeatureFlag(ctxB, workflowFlagName, true)
	if err != nil {
		t.Fatalf("failed to seed tenant B workflow flag: %v", err)
	}

	wfWaitA := env.RunWorkflow(scriptName, "wait_workflow_flag", nil, WithTenantUUID(tenantA.String()))
	if wfWaitA == nil {
		t.Fatal("tenant A workflow-originated waiter was rejected")
	}
	wfWaitB := env.RunWorkflow(scriptName, "wait_workflow_flag", nil, WithTenantUUID(tenantB.String()))
	if wfWaitB == nil {
		t.Fatal("tenant B workflow-originated waiter was rejected")
	}

	waitForWorkflowTenantVisibility(t, env, wfWaitA, tenantA)
	waitForWorkflowTenantVisibility(t, env, wfWaitB, tenantB)

	wfSetterA := env.RunWorkflow(scriptName, "set_workflow_flag_false", nil, WithTenantUUID(tenantA.String()))
	if wfSetterA == nil {
		t.Fatal("tenant A workflow-originated setter was rejected")
	}
	requireWorkflowCompletes(t, wfSetterA, 30*time.Second, "tenant A workflow-originated setter")
	requireWorkflowCompletes(t, wfWaitA, 30*time.Second, "tenant A workflow-originated waiter")
	requireWorkflowStillRunning(t, wfWaitB, 3*time.Second, "tenant B workflow-originated waiter")

	gotA, err = env.Store.GetFeatureFlag(ctxA, workflowFlagName)
	if err != nil {
		t.Fatalf("failed to get tenant A workflow flag: %v", err)
	}
	if gotA {
		t.Fatal("tenant A workflow flag = true, want false")
	}
	gotB, err = env.Store.GetFeatureFlag(ctxB, workflowFlagName)
	if err != nil {
		t.Fatalf("failed to get tenant B workflow flag: %v", err)
	}
	if !gotB {
		t.Fatal("tenant B workflow flag = false, want true")
	}

	wfSetterB := env.RunWorkflow(scriptName, "set_workflow_flag_false", nil, WithTenantUUID(tenantB.String()))
	if wfSetterB == nil {
		t.Fatal("tenant B workflow-originated setter was rejected")
	}
	requireWorkflowCompletes(t, wfSetterB, 30*time.Second, "tenant B workflow-originated setter")
	requireWorkflowCompletes(t, wfWaitB, 30*time.Second, "tenant B workflow-originated waiter")
}

func TestTemporalVisibilityTenantUUIDIsNullMatchesMissingSearchAttribute(t *testing.T) {
	const workflowName = "tenantless-visibility-workflow"
	const unblockSignalName = "unblock"

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSetupEnvBeforeWorkerStartHook(func(env *TestEnvironment) error {
			env.TemporalWorker.RegisterWorkflow(workflowName, func(ctx workflow.Context) error {
				var unblock bool
				workflow.GetSignalChannel(ctx, unblockSignalName).Receive(ctx, &unblock)
				return nil
			})
			return nil
		}),
	)

	wr, err := env.TemporalService.GetClient().ExecuteWorkflow(
		env.ctx,
		client.StartWorkflowOptions{
			ID:        "tenantless-visibility-" + uuid.NewString(),
			TaskQueue: env.TemporalWorker.TaskQueue(),
			// The absence of TypedSearchAttributes means the TenantUUID search attribute
			// is not set, emulating an old workflow.
		},
		workflowName,
	)
	if err != nil {
		t.Fatalf("failed to start tenantless visibility workflow: %v", err)
	}
	t.Cleanup(func() {
		_ = env.TemporalService.GetClient().SignalWorkflow(context.Background(), wr.GetID(), wr.GetRunID(), unblockSignalName, true)
	})

	waitForWorkflowVisibilityQuery(t, env, wr, fmt.Sprintf(
		"WorkflowId = %s AND ExecutionStatus = 'Running'",
		temporalVisibilityQueryStringLiteral(wr.GetID()),
	))
	waitForWorkflowVisibilityQuery(t, env, wr, fmt.Sprintf(
		"WorkflowId = %s AND ExecutionStatus = 'Running' AND TenantUUID IS NULL",
		temporalVisibilityQueryStringLiteral(wr.GetID()),
	))
}

func putFeatureFlagForTenant(t *testing.T, env *TestEnvironment, tenantUUID uuid.UUID, flagName string, enabled bool) {
	t.Helper()

	path, err := url.JoinPath(env.ServerURL, "api/v1/feature-flags", flagName)
	if err != nil {
		t.Fatalf("failed to build feature flag URL: %v", err)
	}

	reqBody := map[string]any{"enabled": enabled, "temporal_namespace": env.TemporalService.GetNamespace()}
	reqBodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		t.Fatalf("failed to marshal feature flag request: %v", err)
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, path, bytes.NewReader(reqBodyBytes))
	if err != nil {
		t.Fatalf("failed to create feature flag request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(router.TenantHeader, tenantUUID.String())

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("feature flag HTTP request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200 updating feature flag, got %d", resp.StatusCode)
	}

	var apiResp struct {
		Success bool `json:"success"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&apiResp); err != nil {
		t.Fatalf("failed to decode feature flag response: %v", err)
	}
	if !apiResp.Success {
		t.Fatal("feature flag API returned success=false")
	}
}

func waitForWorkflowTenantVisibility(t *testing.T, env *TestEnvironment, wr client.WorkflowRun, tenantUUID uuid.UUID) {
	t.Helper()

	waitForWorkflowVisibilityQuery(t, env, wr, fmt.Sprintf(
		"WorkflowId = %s AND ExecutionStatus = 'Running' AND TenantUUID = %s",
		temporalVisibilityQueryStringLiteral(wr.GetID()),
		temporalVisibilityQueryStringLiteral(tenantUUID.String()),
	))
}

func waitForWorkflowVisibilityQuery(t *testing.T, env *TestEnvironment, wr client.WorkflowRun, query string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	var lastErr error
	var lastCount int
	for ctx.Err() == nil {
		resp, err := env.TemporalService.GetClient().ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query: query,
		})
		if err != nil {
			lastErr = err
		} else {
			lastErr = nil
			lastCount = len(resp.GetExecutions())
			for _, execution := range resp.GetExecutions() {
				if execution.GetExecution() != nil && execution.GetExecution().GetRunId() == wr.GetRunID() {
					return
				}
			}
		}
		time.Sleep(200 * time.Millisecond)
	}

	t.Fatalf("workflow %s/%s was not visible with query %q; last count=%d last error=%v",
		wr.GetID(), wr.GetRunID(), query, lastCount, lastErr)
}

func temporalVisibilityQueryStringLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func requireWorkflowCompletes(t *testing.T, wr client.WorkflowRun, timeout time.Duration, description string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	if err := wr.Get(ctx, nil); err != nil {
		t.Fatalf("%s workflow did not complete within %s: %v", description, timeout, err)
	}
}

func requireWorkflowStillRunning(t *testing.T, wr client.WorkflowRun, duration time.Duration, description string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), duration)
	defer cancel()

	start := time.Now()
	err := wr.Get(ctx, nil)
	if err == nil {
		t.Fatalf("%s workflow completed unexpectedly within %s", description, duration)
	}

	// The assertion is only that the workflow did not finish during the
	// observation window. Temporal can surface deadline errors through different
	// wrappers, so use elapsed time as the source of truth for this helper.
	if time.Since(start) >= duration {
		return
	}
	if !errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		t.Fatalf("%s workflow failed before the %s non-completion window elapsed: %v", description, duration, err)
	}
}
