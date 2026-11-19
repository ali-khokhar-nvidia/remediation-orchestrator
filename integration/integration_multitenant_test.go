// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// addScriptForTenant uploads a script via HTTP with the tenant header set.
func addScriptForTenant(env *TestEnvironment, tenantUUID uuid.UUID, scriptName, script string) error {
	addScriptURL, err := url.JoinPath(env.ServerURL, "api/v1/script", scriptName)
	if err != nil {
		return fmt.Errorf("failed to join url path: %w", err)
	}
	req, err := http.NewRequest(http.MethodPost, addScriptURL, bytes.NewReader([]byte(script)))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(router.TenantHeader, tenantUUID.String())

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to post add script: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("got status %d when adding script: %s", resp.StatusCode, string(body))
	}
	return nil
}

// disableWorkflowForTenant disables a workflow via HTTP with the tenant header.
func disableWorkflowForTenant(env *TestEnvironment, tenantUUID uuid.UUID, scriptName, wfName, reason string) error {
	disableURL := fmt.Sprintf("%s/workflows/%s/%s/disable", env.ServerURL, scriptName, wfName)
	req, err := http.NewRequest(http.MethodPost, disableURL, strings.NewReader("reason="+url.QueryEscape(reason)))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set(router.TenantHeader, tenantUUID.String())

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to disable workflow: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("got status %d when disabling workflow: %s", resp.StatusCode, string(body))
	}
	return nil
}

// enableWorkflowForTenant enables a workflow via HTTP with the tenant header.
func enableWorkflowForTenant(env *TestEnvironment, tenantUUID uuid.UUID, scriptName, wfName, reason string) error {
	enableURL := fmt.Sprintf("%s/workflows/%s/%s/enable", env.ServerURL, scriptName, wfName)
	req, err := http.NewRequest(http.MethodPost, enableURL, strings.NewReader("reason="+url.QueryEscape(reason)))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set(router.TenantHeader, tenantUUID.String())

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to enable workflow: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("got status %d when enabling workflow: %s", resp.StatusCode, string(body))
	}
	return nil
}

// executeWorkflowWithCtx executes a workflow using the given context (for tenant selection)
// and waits for its result via query.
func executeWorkflowWithCtx(t *testing.T, env *TestEnvironment, ctx context.Context, req core.WorkflowExecutionRequest) (any, error) {
	t.Helper()

	wfRun, err := env.Maestro.ExecuteWorkflow(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute workflow: %w", err)
	}

	err = wfRun.Get(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("workflow execution failed: %w", err)
	}

	queryResult, err := env.TemporalService.GetClient().QueryWorkflow(
		ctx,
		wfRun.GetID(),
		wfRun.GetRunID(),
		fmt.Sprintf("%s:%s", req.WorkflowName, scriptrt.WorkFlowQueryName),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to query workflow result: %w", err)
	}

	var result any
	err = queryResult.Get(&result)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal query result: %w", err)
	}

	return result, nil
}

func TestMultitenant_ScriptIsolation(t *testing.T) {
	t.Parallel()

	tenantA := uuid.New()
	tenantB := uuid.New()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	registerTestTenant(t, env, tenantA, "tenant-a")
	registerTestTenant(t, env, tenantB, "tenant-b")

	scriptName := "shared.star"
	scriptA := `
def workflow_a():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"tenant": "A"}

register_workflow(workflow_a)
`
	scriptB := `
def workflow_b():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"tenant": "B"}

register_workflow(workflow_b)
`

	if err := addScriptForTenant(env, tenantA, scriptName, scriptA); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err := addScriptForTenant(env, tenantB, scriptName, scriptB); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	ctxA := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantB.String())

	// Each tenant should see its own version of the script
	gotA, err := env.Store.GetLatestVersionOfScript(ctxA, scriptName)
	if err != nil {
		t.Fatalf("tenant A GetLatestVersionOfScript: %v", err)
	}
	if gotA.Contents != scriptA {
		t.Errorf("tenant A script mismatch:\ngot:  %q\nwant: %q", gotA.Contents, scriptA)
	}

	gotB, err := env.Store.GetLatestVersionOfScript(ctxB, scriptName)
	if err != nil {
		t.Fatalf("tenant B GetLatestVersionOfScript: %v", err)
	}
	if gotB.Contents != scriptB {
		t.Errorf("tenant B script mismatch:\ngot:  %q\nwant: %q", gotB.Contents, scriptB)
	}

	// Each tenant's GetAllScriptNames should return the shared name
	namesA, err := env.Store.GetAllScriptNames(ctxA)
	if err != nil {
		t.Fatalf("tenant A GetAllScriptNames: %v", err)
	}
	if len(namesA) != 1 || namesA[0] != scriptName {
		t.Errorf("tenant A expected [%q], got %v", scriptName, namesA)
	}

	namesB, err := env.Store.GetAllScriptNames(ctxB)
	if err != nil {
		t.Fatalf("tenant B GetAllScriptNames: %v", err)
	}
	if len(namesB) != 1 || namesB[0] != scriptName {
		t.Errorf("tenant B expected [%q], got %v", scriptName, namesB)
	}
}

func TestMultitenant_ScriptVersionIsolation(t *testing.T) {
	t.Parallel()

	tenantA := uuid.New()
	tenantB := uuid.New()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	registerTestTenant(t, env, tenantA, "tenant-a")
	registerTestTenant(t, env, tenantB, "tenant-b")

	scriptName := "versioned.star"

	// Tenant A uploads v1 then v2
	scriptAv1 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"tenant": "A", "version": "v1"}

register_workflow(workflow_main)
`
	scriptAv2 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"tenant": "A", "version": "v2"}

register_workflow(workflow_main)
`
	// Tenant B uploads only v1
	scriptBv1 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"tenant": "B", "version": "v1"}

register_workflow(workflow_main)
`

	if err := addScriptForTenant(env, tenantA, scriptName, scriptAv1); err != nil {
		t.Fatalf("failed to add Av1: %v", err)
	}
	if err := addScriptForTenant(env, tenantB, scriptName, scriptBv1); err != nil {
		t.Fatalf("failed to add Bv1: %v", err)
	}
	if err := addScriptForTenant(env, tenantA, scriptName, scriptAv2); err != nil {
		t.Fatalf("failed to add Av2: %v", err)
	}

	ctxA := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantB.String())

	// Tenant A should see v2 (latest)
	gotA, err := env.Store.GetLatestVersionOfScript(ctxA, scriptName)
	if err != nil {
		t.Fatalf("tenant A GetLatestVersionOfScript: %v", err)
	}
	if gotA.Contents != scriptAv2 {
		t.Errorf("tenant A expected v2, got %q", gotA.Contents)
	}

	// Tenant A should have 2 versions
	allA, err := env.Store.GetAllScripts(ctxA, scriptName)
	if err != nil {
		t.Fatalf("tenant A GetAllScripts: %v", err)
	}
	if len(allA) != 2 {
		t.Errorf("tenant A expected 2 versions, got %d", len(allA))
	}

	// Tenant B should still see v1 (only version)
	gotB, err := env.Store.GetLatestVersionOfScript(ctxB, scriptName)
	if err != nil {
		t.Fatalf("tenant B GetLatestVersionOfScript: %v", err)
	}
	if gotB.Contents != scriptBv1 {
		t.Errorf("tenant B expected v1, got %q", gotB.Contents)
	}

	// Tenant B should have only 1 version
	allB, err := env.Store.GetAllScripts(ctxB, scriptName)
	if err != nil {
		t.Fatalf("tenant B GetAllScripts: %v", err)
	}
	if len(allB) != 1 {
		t.Errorf("tenant B expected 1 version, got %d", len(allB))
	}
}

func TestMultitenant_WorkflowEnableDisableIsolation(t *testing.T) {
	t.Parallel()

	tenantA := uuid.New()
	tenantB := uuid.New()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	registerTestTenant(t, env, tenantA, "tenant-a")
	registerTestTenant(t, env, tenantB, "tenant-b")

	scriptName := "toggle.star"
	script := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"status": "ok"}

register_workflow(workflow_main)
`

	if err := addScriptForTenant(env, tenantA, scriptName, script); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err := addScriptForTenant(env, tenantB, scriptName, script); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	// Disable tenant A's workflow
	if err := disableWorkflowForTenant(env, tenantA, scriptName, "workflow_main", "testing isolation"); err != nil {
		t.Fatalf("failed to disable tenant A workflow: %v", err)
	}

	// Verify tenant A's workflow is disabled
	ctxA := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantA.String())
	wfA, err := env.Store.GetWorkflow(ctxA, scriptName, "workflow_main")
	if err != nil {
		t.Fatalf("failed to get tenant A workflow: %v", err)
	}
	if wfA.DisabledAt == nil {
		t.Error("expected tenant A workflow to be disabled")
	}

	// Verify tenant B's workflow is still enabled
	ctxB := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantB.String())
	ctxB = tenantcontext.WithTenantIDInContext(ctxB, "tenant-b")
	wfB, err := env.Store.GetWorkflow(ctxB, scriptName, "workflow_main")
	if err != nil {
		t.Fatalf("failed to get tenant B workflow: %v", err)
	}
	if wfB.DisabledAt != nil {
		t.Error("expected tenant B workflow to be enabled, but it was disabled")
	}

	// Tenant B's workflow should still execute successfully
	resultB, err := executeWorkflowWithCtx(t, env, ctxB, core.WorkflowExecutionRequest{
		TaskQueue:    env.TemporalWorker.TaskQueue(),
		ScriptName:   scriptName,
		WorkflowName: "workflow_main",
	})
	if err != nil {
		t.Fatalf("tenant B workflow should still execute: %v", err)
	}

	resultMap, ok := resultB.(map[string]any)
	if !ok {
		t.Fatalf("expected map result, got %T", resultB)
	}
	if resultMap["status"] != "ok" {
		t.Errorf("tenant B workflow returned %v, want status=ok", resultMap)
	}
}

func TestMultitenant_BlueGreenIsolation(t *testing.T) {
	t.Parallel()

	tenantA := uuid.New()
	tenantB := uuid.New()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	registerTestTenant(t, env, tenantA, "tenant-a")
	registerTestTenant(t, env, tenantB, "tenant-b")

	scriptName := "bg.star"

	// V1 for both tenants
	v1 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v1"}

register_workflow(workflow_main)
`
	// V2 for both tenants
	v2 := `
def workflow_main():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    return {"version": "v2"}

register_workflow(workflow_main)
`

	// Upload v1 then v2 for both tenants
	if err := addScriptForTenant(env, tenantA, scriptName, v1); err != nil {
		t.Fatalf("failed to add v1 for tenant A: %v", err)
	}
	if err := addScriptForTenant(env, tenantB, scriptName, v1); err != nil {
		t.Fatalf("failed to add v1 for tenant B: %v", err)
	}
	if err := addScriptForTenant(env, tenantA, scriptName, v2); err != nil {
		t.Fatalf("failed to add v2 for tenant A: %v", err)
	}
	if err := addScriptForTenant(env, tenantB, scriptName, v2); err != nil {
		t.Fatalf("failed to add v2 for tenant B: %v", err)
	}

	ctxA := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantB.String())

	// Get tenant A's versions
	versionsA, err := env.Store.GetAllScripts(ctxA, scriptName)
	if err != nil || len(versionsA) < 2 {
		t.Fatalf("tenant A: expected >=2 versions, got %d (err: %v)", len(versionsA), err)
	}
	stableIDA := versionsA[0].ID // v1 (oldest)

	// Set tenant A's stable version to 70% traffic
	err = env.Store.UpdateVersionTrafficPercentage(ctxA, stableIDA, store.ScriptVersionDesignationStable, 70, "test")
	if err != nil {
		t.Fatalf("failed to set tenant A stable traffic: %v", err)
	}

	// Verify tenant A's config
	stableA, latestA, err := env.Store.GetStableAndLatestVersions(ctxA, scriptName)
	if err != nil {
		t.Fatalf("tenant A GetStableAndLatestVersions: %v", err)
	}
	if stableA == nil || stableA.Config == nil {
		t.Fatal("tenant A: expected stable version")
	}
	if stableA.Config.TrafficPercentage != 70 {
		t.Errorf("tenant A stable traffic: got %d%%, want 70%%", stableA.Config.TrafficPercentage)
	}
	if latestA.Config.TrafficPercentage != 30 {
		t.Errorf("tenant A latest traffic: got %d%%, want 30%%", latestA.Config.TrafficPercentage)
	}

	// Verify tenant B's config is unaffected.
	// Tenant B has no version configs (none were explicitly created), so
	// GetStableAndLatestVersions returns (nil, nil) -- traffic implicitly
	// goes to the latest version. The key assertion is that tenant A's
	// blue-green config didn't leak to tenant B.
	stableB, latestB, err := env.Store.GetStableAndLatestVersions(ctxB, scriptName)
	if err != nil {
		t.Fatalf("tenant B GetStableAndLatestVersions: %v", err)
	}
	if stableB != nil {
		t.Errorf("tenant B: expected no stable config, got traffic %d%%", stableB.Config.TrafficPercentage)
	}
	if latestB != nil {
		t.Errorf("tenant B: expected no latest config, got traffic %d%%", latestB.Config.TrafficPercentage)
	}
}

func TestMultitenantScriptWorkflowIsolation(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	tenantAUUID := uuid.New()
	tenantBUUID := uuid.New()
	tenantA := tenantAUUID.String()
	tenantB := tenantBUUID.String()

	registerTestTenant(t, env, tenantAUUID, "tenant-a")
	registerTestTenant(t, env, tenantBUUID, "tenant-b")

	scriptName := "mt-isolation-test.star"

	// Each tenant uploads the same script name with different return values
	scriptA := `
def run():
    """
    Returns:
        string: tenant identifier
    """
    return "result-a"

register_workflow(run)
`
	scriptB := `
def run():
    """
    Returns:
        string: tenant identifier
    """
    return "result-b"

register_workflow(run)
`

	if err := env.AddScriptWithTenant(scriptName, scriptA, tenantA); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err := env.AddScriptWithTenant(scriptName, scriptB, tenantB); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	// Run workflow for each tenant and verify isolation
	wrA := env.RunWorkflow(scriptName, "run", nil, WithTenantUUID(tenantA))
	if wrA == nil {
		t.Fatal("tenant A workflow was rejected")
	}
	if err := wrA.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant A workflow failed: %v", err)
	}

	wrB := env.RunWorkflow(scriptName, "run", nil, WithTenantUUID(tenantB))
	if wrB == nil {
		t.Fatal("tenant B workflow was rejected")
	}
	if err := wrB.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant B workflow failed: %v", err)
	}

	// Query workflow results and verify each tenant got its own script's output
	queryName := fmt.Sprintf("%s:%s", "run", scriptrt.WorkFlowQueryName)

	valA, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), wrA.GetID(), wrA.GetRunID(), queryName)
	if err != nil {
		t.Fatalf("failed to query tenant A workflow: %v", err)
	}
	var resultA string
	err = valA.Get(&resultA)
	if err != nil {
		t.Fatalf("failed to decode tenant A result: %v", err)
	}
	if resultA != "result-a" {
		t.Fatalf("tenant A: expected \"result-a\", got %q", resultA)
	}

	valB, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), wrB.GetID(), wrB.GetRunID(), queryName)
	if err != nil {
		t.Fatalf("failed to query tenant B workflow: %v", err)
	}
	var resultB string
	err = valB.Get(&resultB)
	if err != nil {
		t.Fatalf("failed to decode tenant B result: %v", err)
	}
	if resultB != "result-b" {
		t.Fatalf("tenant B: expected \"result-b\", got %q", resultB)
	}
}

func TestMultitenant_HistoryIsolation(t *testing.T) {
	t.Parallel()

	tenantA := uuid.New()
	tenantB := uuid.New()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("history", ``),
	)

	registerTestTenant(t, env, tenantA, "tenant-a")
	registerTestTenant(t, env, tenantB, "tenant-b")

	scriptName := "history-isolation.star"
	script := `
def run_record():
    """Run the workflow.

    Returns:
        bool: workflow result.
    """
    history.record_v2("cluster-a", "node-01", history.ENTERED_BREAKFIX, tags={"reason": "tenant-scope"})
    return history.is_broken("cluster-a", "node-01")

def run_check():
    """Run the workflow.

    Returns:
        bool: workflow result.
    """
    return history.is_broken("cluster-a", "node-01")

register_workflow(run_record)
register_workflow(run_check)
`

	if err := addScriptForTenant(env, tenantA, scriptName, script); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err := addScriptForTenant(env, tenantB, scriptName, script); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	runA := env.RunWorkflow(scriptName, "run_record", nil, WithTenantUUID(tenantA.String()))
	if runA == nil {
		t.Fatal("tenant A workflow was rejected")
	}
	if err := runA.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant A workflow failed: %v", err)
	}

	runB := env.RunWorkflow(scriptName, "run_check", nil, WithTenantUUID(tenantB.String()))
	if runB == nil {
		t.Fatal("tenant B workflow was rejected")
	}
	if err := runB.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant B workflow failed: %v", err)
	}

	resultAValue, queryErr := env.TemporalService.GetClient().QueryWorkflow(t.Context(), runA.GetID(), runA.GetRunID(), fmt.Sprintf("%s:%s", "run_record", scriptrt.WorkFlowQueryName))
	if queryErr != nil {
		t.Fatalf("failed to query tenant A workflow result: %v", queryErr)
	}
	var resultA bool
	if err := resultAValue.Get(&resultA); err != nil {
		t.Fatalf("failed to decode tenant A workflow result: %v", err)
	}
	if !resultA {
		t.Fatal("tenant A expected history.is_broken to return true after recording an event")
	}

	resultBValue, queryErr := env.TemporalService.GetClient().QueryWorkflow(t.Context(), runB.GetID(), runB.GetRunID(), fmt.Sprintf("%s:%s", "run_check", scriptrt.WorkFlowQueryName))
	if queryErr != nil {
		t.Fatalf("failed to query tenant B workflow result: %v", queryErr)
	}
	var resultB bool
	if err := resultBValue.Get(&resultB); err != nil {
		t.Fatalf("failed to decode tenant B workflow result: %v", err)
	}
	if resultB {
		t.Fatal("tenant B expected history.is_broken to remain false")
	}
}

func nodeRegistryAPIGet(env *TestEnvironment, tenantUUID uuid.UUID, pathSegments ...string) (int, []byte, error) {
	u, err := url.JoinPath(env.ServerURL, pathSegments...)
	if err != nil {
		return 0, nil, fmt.Errorf("join url: %w", err)
	}
	req, err := http.NewRequest(http.MethodGet, u, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set(router.TenantHeader, tenantUUID.String())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read body: %w", err)
	}
	return resp.StatusCode, body, nil
}

func TestMultitenant_NodeRegistryIsolation(t *testing.T) {
	t.Parallel()

	tenantA := uuid.New()
	tenantB := uuid.New()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	registerTestTenant(t, env, tenantA, "tenant-a")
	registerTestTenant(t, env, tenantB, "tenant-b")

	nrStore := noderegistry.NewNodeRegistryStore(env.Pool, nil)
	ctxA := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(env.ctx, tenantB.String())

	// Tenant A and tenant B each own a node that shares (cluster_id, hostname) with
	// the other. Under the new unique constraint this is legal; with the query
	// scoping each tenant must see only its own row.
	nodeA := &noderegistry.DatacenterNode{
		DatacenterNodeID: "shared-dcnid",
		ClusterID:        "shared-cluster",
		Hostname:         "shared-host",
		IP:               netip.MustParseAddr("192.0.2.10"),
		Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
			"sysA": {DatacenterNodeID: "shared-dcnid", SystemName: "sysA", SystemNodeID: "tenant-a-id"},
		},
	}
	nodeB := &noderegistry.DatacenterNode{
		DatacenterNodeID: "shared-dcnid",
		ClusterID:        "shared-cluster",
		Hostname:         "shared-host",
		IP:               netip.MustParseAddr("192.0.2.11"),
		Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
			"sysA": {DatacenterNodeID: "shared-dcnid", SystemName: "sysA", SystemNodeID: "tenant-b-id"},
		},
	}

	if _, err := nrStore.SetNodeIdentifiers(ctxA, noderegistry.SetNodeIdentifiersArgs{
		Nodes:      []*noderegistry.DatacenterNode{nodeA},
		SyncSource: noderegistry.SyncSourceDangerousInsert,
	}); err != nil {
		t.Fatalf("seed tenant A: %v", err)
	}
	if _, err := nrStore.SetNodeIdentifiers(ctxB, noderegistry.SetNodeIdentifiersArgs{
		Nodes:      []*noderegistry.DatacenterNode{nodeB},
		SyncSource: noderegistry.SyncSourceDangerousInsert,
	}); err != nil {
		t.Fatalf("seed tenant B: %v", err)
	}

	assertHostnameLookup := func(t *testing.T, tenantUUID uuid.UUID, tenantLabel, wantSystemNodeID string) {
		t.Helper()

		status, body, err := nodeRegistryAPIGet(env, tenantUUID, "api/v0/noderegistry/get_node_by_hostname", "shared-cluster", "shared-host")
		if err != nil {
			t.Fatalf("hostname lookup for %s: %v", tenantLabel, err)
		}
		if status != http.StatusOK {
			t.Fatalf("%s hostname lookup: got status %d, body %s", tenantLabel, status, body)
		}

		var resp struct {
			Node *struct {
				TenantUUID  string `json:"tenant_uuid"`
				Identifiers map[string]struct {
					SystemNodeID string `json:"system_node_id"`
				} `json:"identifiers"`
			} `json:"node"`
		}
		if decodeErr := json.Unmarshal(body, &resp); decodeErr != nil {
			t.Fatalf("%s hostname response unmarshal: %v (body: %s)", tenantLabel, decodeErr, body)
		}
		if resp.Node == nil {
			t.Fatalf("%s hostname response missing node: %s", tenantLabel, body)
		}
		if got := resp.Node.TenantUUID; got != tenantUUID.String() {
			t.Errorf("%s tenant_uuid in response: got %q, want %q", tenantLabel, got, tenantUUID.String())
		}
		sysA, ok := resp.Node.Identifiers["sysA"]
		if !ok {
			t.Fatalf("%s hostname response missing sysA identifier: %+v", tenantLabel, resp.Node.Identifiers)
		}
		if got := sysA.SystemNodeID; got != wantSystemNodeID {
			t.Errorf("%s system_node_id: got %q, want %q", tenantLabel, got, wantSystemNodeID)
		}
	}

	// Hostname lookup: each tenant sees its own system identifier.
	assertHostnameLookup(t, tenantA, "tenant A", "tenant-a-id")
	assertHostnameLookup(t, tenantB, "tenant B", "tenant-b-id")

	// Cross-tenant id lookup must 404. Tenant A inserted dcnid "only-a" under its ctx;
	// tenant B requesting it through the HTTP API must not see it.
	onlyA := &noderegistry.DatacenterNode{
		DatacenterNodeID: "only-a",
		ClusterID:        "cluster-a-exclusive",
		Hostname:         "only-a-host",
		IP:               netip.MustParseAddr("192.0.2.20"),
	}
	if _, seedErr := nrStore.SetNodeIdentifiers(ctxA, noderegistry.SetNodeIdentifiersArgs{
		Nodes:      []*noderegistry.DatacenterNode{onlyA},
		SyncSource: noderegistry.SyncSourceDangerousInsert,
	}); seedErr != nil {
		t.Fatalf("seed only-a: %v", seedErr)
	}

	statusAOwn, _, err := nodeRegistryAPIGet(env, tenantA, "api/v0/noderegistry/get_node_by_id", "only-a")
	if err != nil {
		t.Fatalf("id lookup for tenant A: %v", err)
	}
	if statusAOwn != http.StatusOK {
		t.Errorf("tenant A should see only-a, got status %d", statusAOwn)
	}
	statusBCross, _, err := nodeRegistryAPIGet(env, tenantB, "api/v0/noderegistry/get_node_by_id", "only-a")
	if err != nil {
		t.Fatalf("id lookup for tenant B: %v", err)
	}
	if statusBCross != http.StatusNotFound {
		t.Errorf("tenant B cross-tenant lookup of only-a: got status %d, want 404", statusBCross)
	}

	assertClusters := func(t *testing.T, tenantUUID uuid.UUID, tenantLabel string, wantClusters ...string) {
		t.Helper()

		status, body, err := nodeRegistryAPIGet(env, tenantUUID, "api/v0/noderegistry/clusters")
		if err != nil {
			t.Fatalf("list clusters for %s: %v", tenantLabel, err)
		}
		if status != http.StatusOK {
			t.Fatalf("%s clusters: got status %d, body %s", tenantLabel, status, body)
		}

		var resp struct {
			Clusters []string `json:"clusters"`
		}
		if decodeErr := json.Unmarshal(body, &resp); decodeErr != nil {
			t.Fatalf("%s clusters unmarshal: %v (body: %s)", tenantLabel, decodeErr, body)
		}

		want := make(map[string]bool, len(wantClusters))
		for _, cluster := range wantClusters {
			want[cluster] = true
		}
		got := make(map[string]bool, len(resp.Clusters))
		for _, cluster := range resp.Clusters {
			if got[cluster] {
				t.Fatalf("%s clusters contains duplicate %q in %v", tenantLabel, cluster, resp.Clusters)
			}
			got[cluster] = true
		}

		if len(got) != len(want) {
			t.Errorf("%s clusters: got %v, want %v", tenantLabel, resp.Clusters, wantClusters)
		}
		for cluster := range want {
			if !got[cluster] {
				t.Errorf("%s clusters missing %q in %v", tenantLabel, cluster, resp.Clusters)
			}
		}
		for cluster := range got {
			if !want[cluster] {
				t.Errorf("%s clusters unexpected %q in %v", tenantLabel, cluster, resp.Clusters)
			}
		}
	}

	// Cluster list is tenant-scoped. Tenant A sees "shared-cluster" and
	// "cluster-a-exclusive"; tenant B only sees "shared-cluster".
	assertClusters(t, tenantA, "tenant A", "shared-cluster", "cluster-a-exclusive")
	assertClusters(t, tenantB, "tenant B", "shared-cluster")
}

func TestMultitenantChildWorkflowIsolation(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	tenants := []struct {
		uuid uuid.UUID
		id   string
	}{
		{uuid.New(), "tenant-a"},
		{uuid.New(), "tenant-b"},
	}
	parentScript := `
def parent():
    """Run the workflow.

    Returns:
        dict: workflow result.
    """
    handle = childworkflow.run_workflow("child.star", "child", {}, workflow_id="shared-child")
    result = handle.get()
    if result.status != "passed":
        fail(result.err)
    return {"tenant": result.data, "workflow_id": handle.workflow_id}

register_workflow(parent)
`

	for _, tenant := range tenants {
		registerTestTenant(t, env, tenant.uuid, tenant.id)
		childScript := fmt.Sprintf(`
def child():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    return %q

register_workflow(child)
`, tenant.id)
		if err := env.AddScriptWithTenant("child.star", childScript, tenant.uuid.String()); err != nil {
			t.Fatalf("add child script for %s: %v", tenant.id, err)
		}
		if err := env.AddScriptWithTenant("parent.star", parentScript, tenant.uuid.String()); err != nil {
			t.Fatalf("add parent script for %s: %v", tenant.id, err)
		}
	}

	for _, tenant := range tenants {
		t.Run(tenant.id, func(t *testing.T) {
			run := env.RunWorkflow("parent.star", "parent", nil, WithTenantUUID(tenant.uuid.String()))
			if run == nil {
				t.Fatal("parent workflow was rejected")
			}
			if err := run.Get(t.Context(), nil); err != nil {
				t.Fatalf("parent workflow failed: %v", err)
			}
			value, err := env.TemporalService.GetClient().QueryWorkflow(t.Context(), run.GetID(), run.GetRunID(), "parent:"+scriptrt.WorkFlowQueryName)
			if err != nil {
				t.Fatalf("query parent workflow: %v", err)
			}
			var result struct {
				Tenant     string `json:"tenant"`
				WorkflowID string `json:"workflow_id"`
			}
			if err := value.Get(&result); err != nil {
				t.Fatalf("decode parent result: %v", err)
			}
			if result.Tenant != tenant.id {
				t.Errorf("child result = %q, want %q", result.Tenant, tenant.id)
			}
			if want := tenant.id + ":" + tenant.uuid.String() + ":shared-child"; result.WorkflowID != want {
				t.Errorf("child workflow ID = %q, want %q", result.WorkflowID, want)
			}
		})
	}
}
