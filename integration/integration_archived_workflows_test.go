// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// TestArchivedScriptsWorkflowsExclusion tests that workflows from archived scripts
// do not appear in the /workflows HTTP endpoint
func TestArchivedScriptsWorkflowsExclusion(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("test_script.star", `
def test_workflow():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    print("This is a test workflow")
    return "success"

# Register the workflow
register_workflow(test_workflow)
`),
	)

	// Step 1: Verify the script was created and workflow is registered
	// Check that the script exists
	scriptNames, err := env.Store.GetAllScriptNames(context.Background())
	if err != nil {
		t.Fatalf("Failed to get script names: %v", err)
	}

	found := false
	for _, scriptName := range scriptNames {
		if scriptName == "test_script.star" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("Script 'test_script.star' was not found")
	}

	// Check that the workflow is registered
	workflows, err := env.Store.GetWorkflows(context.Background())
	if err != nil {
		t.Fatalf("Failed to get workflows: %v", err)
	}

	found = false
	for _, workflow := range workflows {
		if workflow.ScriptName == "test_script.star" && workflow.WorkflowName == "test_workflow" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("Workflow 'test_workflow' was not found for script 'test_script.star'")
	}

	// Step 2: Call /workflows endpoint and verify the workflow appears
	html := getWorkflowsPageHTML(t, env)

	// Simple string check to see if the workflow appears in the HTML
	if !strings.Contains(html, "test_script.star") || !strings.Contains(html, "test_workflow") {
		t.Fatal("Workflow 'test_workflow' from 'test_script.star' was not found in /workflows endpoint")
	}

	// Step 3: Archive the script
	err = env.Store.ArchiveScriptsByName(context.Background(), "test_script.star", "test-user")
	if err != nil {
		t.Fatalf("Failed to archive script: %v", err)
	}

	// Verify the script is archived by checking that GetAllScripts returns no results
	// (since GetAllScripts only returns non-archived scripts)
	archivedScripts, err := env.Store.GetAllScripts(context.Background(), "test_script.star")
	if err != nil {
		t.Fatalf("Failed to get scripts: %v", err)
	}

	if len(archivedScripts) != 0 {
		t.Fatal("Script should be archived and not appear in GetAllScripts results")
	}

	// Step 4: Call /workflows endpoint again and verify the workflow is excluded
	html = getWorkflowsPageHTML(t, env)

	// The workflow should NOT be found in the endpoint response
	if strings.Contains(html, "test_script.star") && strings.Contains(html, "test_workflow") {
		t.Fatal("Workflow 'test_workflow' from archived script 'test_script.star' should not appear in /workflows endpoint")
	}

	// Step 5: Verify that GetWorkflow for the archived script returns ErrRowNotFound
	_, err = env.Store.GetWorkflow(context.Background(), "test_script.star", "test_workflow")
	if err == nil {
		t.Fatal("GetWorkflow should return an error for archived script workflow")
	}
	if err != store.ErrRowNotFound {
		t.Fatalf("Expected ErrRowNotFound, got: %v", err)
	}

	// Step 6: Verify that circuit breaker info is also excluded
	_, err = env.Store.GetCircuitBreakerInfo(context.Background(), "test_script.star", "test_workflow")
	if err == nil {
		t.Fatal("GetCircuitBreakerInfo should return an error for archived script workflow")
	}
	if err != store.ErrRowNotFound {
		t.Fatalf("Expected ErrRowNotFound, got: %v", err)
	}
}

// TestArchivedScriptWorkflowExecutionPrevention tests that workflows from archived scripts
// cannot be executed
func TestArchivedScriptWorkflowExecutionPrevention(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("archived_script.star", `
def test_workflow():
    """Run the workflow.

    Returns:
        string: workflow result.
    """
    print("This is a test workflow")
    return "success"

# Register the workflow
register_workflow(test_workflow)
`),
	)

	// Step 1: Verify the script and workflow exist
	scripts, err := env.Store.GetAllScriptNames(context.Background())
	if err != nil {
		t.Fatalf("Failed to get script names: %v", err)
	}

	found := false
	for _, scriptName := range scripts {
		if scriptName == "archived_script.star" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("Script 'archived_script.star' was not found")
	}

	// Step 2: Try to execute the workflow - should succeed
	workflowRun, err := env.Maestro.ExecuteWorkflow(context.Background(), core.WorkflowExecutionRequest{
		ScriptName:   "archived_script.star",
		WorkflowName: "test_workflow",
		WorkflowID:   "test-workflow-1",
		TaskQueue:    core.ScriptWorkflowName,
		Args:         map[string]any{},
	})
	if err != nil {
		t.Fatalf("Expected workflow execution to succeed, got error: %v", err)
	}
	if err = workflowRun.Get(context.Background(), nil); err != nil {
		t.Fatalf("Expected workflow run to complete successfully, got error: %v", err)
	}
	if _, err = env.Store.GetWorkflowRun(
		tenantcontext.WithTenantUUIDInContext(context.Background(), tenant.DefaultTenantUUID.String()),
		"test-workflow-1",
		workflowRun.GetRunID(),
	); err != nil {
		t.Fatalf("Expected workflow run to be readable under the default tenant, got error: %v", err)
	}

	// Step 3: Archive the script
	err = env.Store.ArchiveScriptsByName(context.Background(), "archived_script.star", "test-user")
	if err != nil {
		t.Fatalf("Failed to archive script: %v", err)
	}

	// Step 4: Try to execute the workflow again - should fail with ErrScriptArchived
	_, err = env.Maestro.ExecuteWorkflow(context.Background(), core.WorkflowExecutionRequest{
		ScriptName:   "archived_script.star",
		WorkflowName: "test_workflow",
		WorkflowID:   "test-workflow-2",
		TaskQueue:    core.ScriptWorkflowName,
		Args:         map[string]any{},
	})
	if err == nil {
		t.Fatal("Expected workflow execution to fail for archived script, but it succeeded")
	}

	// Check that the error is the expected one
	if !errors.Is(err, store.ErrRowNotFound) {
		t.Fatalf("Expected ErrRowNotFound, got: %v", err)
	}

	// Also check that the error message contains the expected text
	if !strings.Contains(err.Error(), "failed to get latest version of script") {
		t.Fatalf("Expected error message to contain 'failed to get latest version of script', got: %v", err)
	}
}

// getWorkflowsPageHTML makes a request to the /workflows endpoint and returns the HTML response
func getWorkflowsPageHTML(t *testing.T, env *TestEnvironment) string {
	url := fmt.Sprintf("%s/workflows", env.ServerURL)
	req, err := http.NewRequestWithContext(env.ctx, "GET", url, nil)
	if err != nil {
		t.Fatalf("Failed to create HTTP request: %v", err)
	}

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("Failed to call /workflows endpoint: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("Expected status %d from /workflows endpoint, got %d. Body: %s", http.StatusOK, resp.StatusCode, string(body))
	}

	// The /workflows endpoint returns HTML, not JSON
	// We just need to return the HTML string for simple string matching
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("Failed to read response body: %v", err)
	}

	return string(body)
}
