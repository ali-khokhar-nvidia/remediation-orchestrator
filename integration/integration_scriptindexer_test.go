// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/indexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptindexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestScriptIndexerBasicFlow(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithScript("basic_test.star", `
def main_workflow():
  print("Basic workflow")

register_workflow(main_workflow)
`),
	)

	ctx := context.Background()

	// Execute workflow
	workflowRun := env.RunWorkflow("basic_test.star", "main_workflow", nil)
	if workflowRun == nil {
		t.Fatal("Failed to start workflow")
	}

	err := workflowRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Workflow execution failed: %v", err)
	}

	// Setup script indexer
	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	// Run indexer workflow to index the discovered workflows
	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start indexer workflow: %v", err)
	}

	var indexRes indexer.IndexBatchResult
	err = indexResult.Get(ctx, &indexRes)
	if err != nil {
		t.Fatalf("Indexer workflow failed: %v", err)
	}

	if indexRes.ProcessedCount == 0 {
		t.Error("Indexer should process at least one workflow")
	}

	// Validate the database has the workflow run
	store := scriptIndexer.Store()
	if store == nil {
		t.Fatal("Store should not be nil when indexer is enabled")
	}

	workflowRunDB, err := store.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get workflow run from DB: %v", err)
	}

	// Validate workflow run fields
	if workflowRunDB.WorkflowID != workflowRun.GetID() {
		t.Errorf("Expected workflow_id %s, got %s", workflowRun.GetID(), workflowRunDB.WorkflowID)
	}
	if workflowRunDB.RunID != workflowRun.GetRunID() {
		t.Errorf("Expected run_id %s, got %s", workflowRun.GetRunID(), workflowRunDB.RunID)
	}
	if workflowRunDB.ScriptName != "basic_test.star" {
		t.Errorf("Expected script_name basic_test.star, got %s", workflowRunDB.ScriptName)
	}
	if workflowRunDB.Status != "COMPLETED" {
		t.Errorf("Expected status COMPLETED, got %s", workflowRunDB.Status)
	}
	if workflowRunDB.LastAnalyzedAt == nil {
		t.Error("Expected last_analyzed_at to be set after indexing")
	}

	if workflowRunDB.WorkflowName == nil {
		t.Error("Expected workflow_name to be set after indexing")
	}

	// Validate workflow events were indexed
	events, err := store.GetWorkflowEvents(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get workflow events from DB: %v", err)
	}

	if len(events) == 0 {
		t.Error("Expected at least one workflow event to be indexed")
	}

	// Check for expected event types
	hasCallEvent := false
	hasReturnEvent := false
	for _, event := range events {
		switch event.EventType {
		case "FunctionCall":
			if event.FunctionName != nil && *event.FunctionName == "main_workflow" {
				hasCallEvent = true
			}
		case "FunctionReturn":
			if event.FunctionName != nil && *event.FunctionName == "main_workflow" {
				hasReturnEvent = true
			}
		}
	}

	if !hasCallEvent {
		t.Error("Expected to find a FunctionCall event for main_workflow")
	}
	if !hasReturnEvent {
		t.Error("Expected to find a FunctionReturn event")
	}
}

func TestScriptIndexerUsesTenantRuntime(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(tenantNameModuleSpec()),
	)
	ctx := context.Background()
	tenantUUID := uuid.New()
	const (
		tenantID   = "script-indexer-tenant"
		scriptName = "tenant_runtime.star"
	)
	RegisterTestTenantWithConfig(t, env, tenantUUID, tenantID, `
[modules.tenantname]
name = "script-indexer-tenant"
`)
	if err := env.AddScriptWithTenant(scriptName, `
def main_workflow():
    if tenantname.who() != "script-indexer-tenant":
        fail("unexpected tenant runtime")

register_workflow(main_workflow)
`, tenantUUID.String()); err != nil {
		t.Fatalf("AddScriptWithTenant: %v", err)
	}

	workflowRun := env.RunWorkflow(scriptName, "main_workflow", nil, WithTenantUUID(tenantUUID.String()))
	if workflowRun == nil {
		t.Fatal("workflow was not started")
	}
	if err := workflowRun.Get(ctx, nil); err != nil {
		t.Fatalf("workflow execution failed: %v", err)
	}

	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{EnableSchedules: false},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("start indexer workflow: %v", err)
	}
	var result indexer.IndexBatchResult
	if getErr := indexResult.Get(ctx, &result); getErr != nil {
		t.Fatalf("indexer workflow failed: %v", getErr)
	}
	if result.ProcessedCount == 0 {
		t.Fatal("indexer did not process any workflows")
	}

	run, err := scriptIndexer.Store().GetWorkflowRun(
		tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID.String()),
		workflowRun.GetID(),
		workflowRun.GetRunID(),
	)
	if err != nil {
		t.Fatalf("GetWorkflowRun: %v", err)
	}
	if run.IndexingError != nil {
		t.Fatalf("indexing error = %q", *run.IndexingError)
	}
	if run.LastAnalyzedAt == nil {
		t.Fatal("workflow was not analyzed")
	}
}

func TestScriptIndexerBasicFlowWithFailure(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithScript("failure_test.star", `
def main_workflow():
  fail("oops")
  print("Basic workflow")

def my_failure_handler():
  print("my_failure_handler called")

register_workflow(main_workflow, on_failure=my_failure_handler)
`),
	)

	ctx := context.Background()

	// Execute workflow (should fail and trigger failure handler)
	workflowRun := env.RunWorkflow("failure_test.star", "main_workflow", nil)
	if workflowRun == nil {
		t.Fatal("Failed to start workflow")
	}

	err := workflowRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Workflow execution failed: %v", err)
	}

	// Setup script indexer
	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	// Run indexer workflow
	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start indexer: %v", err)
	}

	var indexRes indexer.IndexBatchResult
	err = indexResult.Get(ctx, &indexRes)
	if err != nil {
		t.Fatalf("Indexer failed: %v", err)
	}

	if indexRes.ProcessedCount == 0 {
		t.Error("Indexer should process at least one workflow")
	}

	// Validate the database has the workflow run
	store := scriptIndexer.Store()
	if store == nil {
		t.Fatal("Store should not be nil when indexer is enabled")
	}

	workflowRunDB, err := store.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get workflow run from DB: %v", err)
	}

	// Validate workflow run fields
	if workflowRunDB.ScriptName != "failure_test.star" {
		t.Errorf("Expected script_name failure_test.star, got %s", workflowRunDB.ScriptName)
	}
	if workflowRunDB.Status != "COMPLETED" {
		t.Errorf("Expected status COMPLETED (due to failure handler), got %s", workflowRunDB.Status)
	}

	// Validate workflow events include failure and handler
	events, err := store.GetWorkflowEvents(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get workflow events from DB: %v", err)
	}

	if len(events) == 0 {
		t.Error("Expected workflow events to be indexed")
	}

	// Check for expected events related to failure handling
	hasMainCall := false
	hasFailureEvent := false
	hasFailureHandlerCall := false
	for _, event := range events {
		switch event.EventType {
		case "FunctionCall":
			if event.FunctionName != nil {
				switch *event.FunctionName {
				case "main_workflow":
					hasMainCall = true
				case "my_failure_handler":
					hasFailureHandlerCall = true
				}
			}
		case "FunctionError", "ActivityFail":
			hasFailureEvent = true
		}
	}

	if !hasMainCall {
		t.Error("Expected to find a FunctionCall event for main_workflow")
	}
	if !hasFailureEvent {
		t.Log("Warning: Expected to find a FunctionError or ActivityFail event")
	}
	if !hasFailureHandlerCall {
		t.Error("Expected to find a FunctionCall event for my_failure_handler")
	}
}

func TestScriptIndexerRunningToCompletedStatusUpdate(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("featureflags", ``),
		WithScript("long_running_test.star", `
def long_running_workflow():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  print("Starting long running workflow")
  
  # Wait until the test disables the "block_workflow" flag
  featureflags.poll_until_flag_disabled("block_workflow")
  
  print("Block flag disabled, workflow completing")
  return "done"

register_workflow(long_running_workflow)
`),
	)

	ctx := context.Background()

	// First, enable the block flag from Go to block the workflow from completing
	// We'll use a simple helper workflow to set this
	err := env.AddScript("flag_helper.star", `
def set_block_flag():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  featureflags.set_flag("block_workflow", True)
  return "blocked"

def unblock_workflow():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  featureflags.set_flag("block_workflow", False)
  return "unblocked"

register_workflow(set_block_flag)
register_workflow(unblock_workflow)
`)
	if err != nil {
		t.Fatalf("failed to add flag helper script: %v", err)
	}

	// Set the initial block flag
	blockRun := env.RunWorkflow("flag_helper.star", "set_block_flag", nil)
	if blockRun == nil {
		t.Fatal("Failed to start block flag workflow")
	}
	err = blockRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Failed to set block flag: %v", err)
	}

	// Start the long-running workflow - it will run but block on the flag
	workflowRun := env.RunWorkflow("long_running_test.star", "long_running_workflow", nil)
	if workflowRun == nil {
		t.Fatal("Failed to start workflow")
	}

	// Give the workflow a moment to start and begin waiting on the flag
	time.Sleep(2 * time.Second)

	// Setup script indexer
	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	// Verify the workflow was discovered with RUNNING status
	store := scriptIndexer.Store()
	if store == nil {
		t.Fatal("Store should not be nil when indexer is enabled")
	}

	workflowRunDB, err := store.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get workflow run from DB after discovery: %v", err)
	}

	if workflowRunDB.Status != "RUNNING" {
		t.Errorf("Expected status RUNNING after discovery, got %s", workflowRunDB.Status)
	}

	// Now let the workflow complete by disabling the block flag
	unblockRun := env.RunWorkflow("flag_helper.star", "unblock_workflow", nil)
	if unblockRun == nil {
		t.Fatal("Failed to start unblock workflow")
	}

	err = unblockRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Failed to unblock workflow: %v", err)
	}

	// Wait for the original workflow to complete
	err = workflowRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Workflow execution failed: %v", err)
	}

	// Run indexer workflow to index the now-completed workflow
	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start indexer workflow: %v", err)
	}

	var indexRes indexer.IndexBatchResult
	err = indexResult.Get(ctx, &indexRes)
	if err != nil {
		t.Fatalf("Indexer workflow failed: %v", err)
	}

	if indexRes.ProcessedCount == 0 {
		t.Error("Indexer should process at least one workflow")
	}

	// Check the status after indexing - THIS IS THE BUG
	workflowRunAfterIndex, err := store.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get workflow run from DB after indexing: %v", err)
	}

	// This test should FAIL because the bug means status stays "RUNNING" even after completion
	if workflowRunAfterIndex.Status != "COMPLETED" {
		t.Errorf("BUG REPRODUCED: Expected status COMPLETED after indexing completed workflow, got %s", workflowRunAfterIndex.Status)
	}

	// Verify other fields were updated correctly during indexing
	if workflowRunAfterIndex.LastAnalyzedAt == nil {
		t.Error("Expected last_analyzed_at to be set after indexing")
	}
	if workflowRunAfterIndex.ScriptName == "pending-analysis" {
		t.Error("Expected script_name to be updated after analysis")
	}
}

func TestDiscoveryFindsMultipleWorkflows(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithScript("multi_workflow.star", `
def workflow_one():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  print("Workflow one executing")
  return "result_one"

def workflow_two():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  print("Workflow two executing")
  return "result_two"

def workflow_three():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  print("Workflow three executing")
  return "result_three"

register_workflow(workflow_one)
register_workflow(workflow_two)
register_workflow(workflow_three)
`),
	)

	ctx := context.Background()

	// Execute multiple workflows
	workflowRuns := make([]client.WorkflowRun, 0, 3)

	// Execute workflow_one
	run1 := env.RunWorkflow("multi_workflow.star", "workflow_one", nil)
	if run1 == nil {
		t.Fatal("Failed to start workflow_one")
	}
	workflowRuns = append(workflowRuns, run1)

	// Execute workflow_two
	run2 := env.RunWorkflow("multi_workflow.star", "workflow_two", nil)
	if run2 == nil {
		t.Fatal("Failed to start workflow_two")
	}
	workflowRuns = append(workflowRuns, run2)

	// Execute workflow_three
	run3 := env.RunWorkflow("multi_workflow.star", "workflow_three", nil)
	if run3 == nil {
		t.Fatal("Failed to start workflow_three")
	}
	workflowRuns = append(workflowRuns, run3)

	// Wait for all workflows to complete
	for i, run := range workflowRuns {
		err := run.Get(ctx, nil)
		if err != nil {
			t.Fatalf("Workflow %d failed: %v", i+1, err)
		}
	}

	// Setup script indexer
	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	// Run indexer workflow
	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start indexer: %v", err)
	}

	var indexRes indexer.IndexBatchResult
	err = indexResult.Get(ctx, &indexRes)
	if err != nil {
		t.Fatalf("Indexer failed: %v", err)
	}

	if indexRes.ProcessedCount < 3 {
		t.Errorf("Indexer should process at least 3 workflows, processed %d", indexRes.ProcessedCount)
	}

	// Validate all workflows are in the database
	indexerStore := scriptIndexer.Store()
	if indexerStore == nil {
		t.Fatal("Store should not be nil when indexer is enabled")
	}

	// Check each workflow run
	workflowNames := []string{"workflow_one", "workflow_two", "workflow_three"}
	for i, run := range workflowRuns {
		var workflowRunDB *store.WorkflowRun
		workflowRunDB, err = indexerStore.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), run.GetID(), run.GetRunID())
		if err != nil {
			t.Errorf("Failed to get workflow run %d from DB: %v", i+1, err)
			continue
		}

		// Validate workflow run fields
		if workflowRunDB.WorkflowID != run.GetID() {
			t.Errorf("Workflow %d: Expected workflow_id %s, got %s", i+1, run.GetID(), workflowRunDB.WorkflowID)
		}
		if workflowRunDB.RunID != run.GetRunID() {
			t.Errorf("Workflow %d: Expected run_id %s, got %s", i+1, run.GetRunID(), workflowRunDB.RunID)
		}
		if workflowRunDB.ScriptName != "multi_workflow.star" {
			t.Errorf("Workflow %d: Expected script_name multi_workflow.star, got %s", i+1, workflowRunDB.ScriptName)
		}
		if workflowRunDB.Status != "COMPLETED" {
			t.Errorf("Workflow %d: Expected status COMPLETED, got %s", i+1, workflowRunDB.Status)
		}
		if workflowRunDB.LastAnalyzedAt == nil {
			t.Errorf("Workflow %d: Expected last_analyzed_at to be set after indexing", i+1)
		}

		// Verify WorkflowName field is properly populated with the specific workflow function name
		expectedWorkflowName := workflowNames[i] // Should match the function name
		if workflowRunDB.WorkflowName == nil {
			t.Errorf("Workflow %d: Expected workflow_name to be set after indexing", i+1)
		} else if *workflowRunDB.WorkflowName != expectedWorkflowName {
			t.Errorf("Workflow %d: Expected workflow_name %s, got %s", i+1, expectedWorkflowName, *workflowRunDB.WorkflowName)
		}

		// Validate workflow events
		var events []*scriptindexer.WorkflowEvent
		events, err = indexerStore.GetWorkflowEvents(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), run.GetID(), run.GetRunID())
		if err != nil {
			t.Errorf("Failed to get workflow %d events from DB: %v", i+1, err)
			continue
		}

		if len(events) == 0 {
			t.Errorf("Expected workflow %d to have events indexed", i+1)
			continue
		}

		// Check for the specific workflow function call
		hasCorrectCall := false
		expectedFuncName := workflowNames[i]
		for _, event := range events {
			if event.EventType == "FunctionCall" && event.FunctionName != nil && *event.FunctionName == expectedFuncName {
				hasCorrectCall = true
				break
			}
		}

		if !hasCorrectCall {
			t.Errorf("Expected to find a FunctionCall event for %s", expectedFuncName)
		}
	}

	// Validate we can query recent runs
	recentRuns, err := indexerStore.GetRecentRuns(ctx, 10)
	if err != nil {
		t.Fatalf("Failed to get recent runs: %v", err)
	}

	if len(recentRuns) < 3 {
		t.Errorf("Expected at least 3 recent runs, got %d", len(recentRuns))
	}
}

func TestScriptIndexerTypesWithTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		moduleName string
		module     scriptrt.Module
		script     string
		scriptName string
		workflow   string
		validate   func(t *testing.T, store *scriptindexer.ScriptStore, workflowRun client.WorkflowRun)
	}{
		{
			name:       "receiver types",
			moduleName: "receivertest",
			module:     newReceiverTestModule(),
			scriptName: "receiver_test.star",
			script: `
def test_receiver_workflow():
  obj = receivertest.create_object("test")
  obj.process_data("input")
  obj.get_info()

register_workflow(test_receiver_workflow)
`,
			workflow: "test_receiver_workflow",
			validate: func(t *testing.T, store *scriptindexer.ScriptStore, workflowRun client.WorkflowRun) {
				// Verify receiver type method names are captured correctly
				events, err := store.GetWorkflowEvents(tenantcontext.WithTenantUUIDInContext(context.Background(), tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
				if err != nil {
					t.Fatalf("Failed to get workflow events: %v", err)
				}

				var functionNames []string
				for _, event := range events {
					if event.EventType == "FunctionCall" && event.FunctionName != nil {
						functionNames = append(functionNames, *event.FunctionName)
					}
				}

				// Verify exact receiver method names are captured
				// Based on fmt.Sprintf("(%s).%s", val.Type().String(), k) in starlight.go:404
				// Since we return &TestObject{}, val.Type().String() returns "*integration.TestObject"
				expectedReceiverMethods := []string{
					"(*integration.TestObject).process_data",
					"(*integration.TestObject).get_info",
				}

				for _, expected := range expectedReceiverMethods {
					found := false
					for _, actual := range functionNames {
						if actual == expected {
							found = true
							break
						}
					}
					if !found {
						t.Errorf("Expected receiver method %q not found in function names: %v", expected, functionNames)
					}
				}

				// Verify non-receiver methods don't have receiver-style names
				expectedNonReceiverMethods := []string{
					"test_receiver_workflow",
					"receivertest.create_object",
				}

				for _, expected := range expectedNonReceiverMethods {
					found := false
					for _, actual := range functionNames {
						if actual == expected {
							found = true
							// Ensure it doesn't look like a receiver method
							if strings.Contains(actual, "(*") && strings.Contains(actual, ").") {
								t.Errorf("Non-receiver method %q should not have receiver-style format", actual)
							}
							break
						}
					}
					if !found {
						t.Errorf("Expected non-receiver method %q not found in function names: %v", expected, functionNames)
					}
				}
			},
		},
		{
			name:       "result types",
			moduleName: "resulttest",
			module:     newResultTestModule(),
			scriptName: "result_test.star",
			script: `
def test_result_workflow():
  """Run the workflow.

  Returns:
      dict: workflow result.
  """
  ok_result = resulttest.success_operation("test_data", maestro={"use_result": True})
  err_result = resulttest.error_operation("bad_data", maestro={"use_result": True})
  normal_result = resulttest.success_operation("normal")
  return {"ok": ok_result, "err": err_result, "normal": normal_result}

register_workflow(test_result_workflow)
`,
			workflow: "test_result_workflow",
			validate: func(t *testing.T, store *scriptindexer.ScriptStore, workflowRun client.WorkflowRun) {
				// Verify Result type return values are captured correctly in events
				events, err := store.GetWorkflowEvents(tenantcontext.WithTenantUUIDInContext(context.Background(), tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
				if err != nil {
					t.Fatalf("Failed to get workflow events: %v", err)
				}

				var functionReturnEvents []*scriptindexer.WorkflowEvent
				for _, event := range events {
					if event.EventType == "FunctionReturn" && event.FunctionName != nil {
						functionReturnEvents = append(functionReturnEvents, event)
					}
				}

				if len(functionReturnEvents) == 0 {
					t.Fatal("Expected function return events to be indexed")
				}

				hasSuccessResult := false
				hasErrorResult := false
				hasNormalResult := false

				for _, event := range functionReturnEvents {
					if event.FunctionName != nil && strings.Contains(*event.FunctionName, "operation") {
						decodedEvent, err := scriptworkflow.UnmarshalEventJSON(event.EventData)
						if err != nil {
							t.Errorf("Failed to unmarshal event data for %s: %v", *event.FunctionName, err)
							continue
						}

						if returnEvent, ok := decodedEvent.(*scriptworkflow.FunctionReturnEvent); ok {
							functionName := returnEvent.Details.FunctionName
							result := returnEvent.Details.Result

							if len(result) > 0 {
								firstResult := result[0]

								if strings.Contains(functionName, "success_operation") {
									if resultMap, isMap := firstResult.(map[string]interface{}); isMap {
										if resultType, hasType := resultMap["type"]; hasType && resultType == "Ok" {
											if _, hasValue := resultMap["value"]; hasValue {
												hasSuccessResult = true
											} else {
												t.Errorf("Success Result missing 'value' field in JSON: %+v", resultMap)
											}
										} else if len(resultMap) == 0 {
											t.Errorf("Result type serializing as empty object for %s", functionName)
										} else {
											t.Errorf("Success Result has unexpected JSON structure: %+v", resultMap)
										}
									} else if resultStr, isStr := firstResult.(string); isStr && strings.Contains(resultStr, "processed:") {
										hasNormalResult = true
									}
								}

								if strings.Contains(functionName, "error_operation") {
									if resultMap, isMap := firstResult.(map[string]interface{}); isMap {
										if resultType, hasType := resultMap["type"]; hasType && resultType == "Err" {
											if _, hasError := resultMap["error"]; hasError {
												hasErrorResult = true
											} else {
												t.Errorf("Error Result missing 'error' field in JSON: %+v", resultMap)
											}
										} else if len(resultMap) == 0 {
											t.Errorf("Error Result type serializing as empty object for %s", functionName)
										} else {
											t.Errorf("Error Result has unexpected JSON structure: %+v", resultMap)
										}
									}
								}
							}
						}
					}
				}

				if !hasSuccessResult {
					t.Error("Expected to find properly serialized Success Result with use_result=true")
				}
				if !hasErrorResult {
					t.Error("Expected to find properly serialized Error Result with use_result=true")
				}
				if !hasNormalResult {
					t.Error("Expected to find normal operation result")
				}

				// Also verify function names are captured correctly
				var functionNames []string
				for _, event := range events {
					if event.EventType == "FunctionCall" && event.FunctionName != nil {
						functionNames = append(functionNames, *event.FunctionName)
					}
				}

				expectedFunctions := []string{
					"test_result_workflow",
					"resulttest.success_operation",
					"resulttest.error_operation",
				}

				for _, expected := range expectedFunctions {
					found := false
					for _, actual := range functionNames {
						if actual == expected {
							found = true
							break
						}
					}
					if !found {
						t.Errorf("Expected function %q not found in function names: %v", expected, functionNames)
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := NewTestEnvironment(t,
				WithModule(tt.moduleName, tt.module),
				WithScript(tt.scriptName, tt.script),
			)

			ctx := context.Background()

			// Execute workflow
			workflowRun := env.RunWorkflow(tt.scriptName, tt.workflow, nil)
			if workflowRun == nil {
				t.Fatal("Failed to start workflow")
			}
			err := workflowRun.Get(ctx, nil)
			if err != nil {
				t.Fatalf("Workflow execution failed: %v", err)
			}

			// Index the workflow
			scriptIndexer := scriptindexer.New(
				ctx,
				env.Store,
				env.Pool,
				env.TemporalService.GetClient(),
				env.Runtime,
				env.logger,
				scriptindexer.Config{
					BatchSize:       10,
					PollInterval:    time.Minute,
					EnableSchedules: false,
				},
				env.TemporalWorker,
				env.AuthMux,
				env.TenantWorkflowExecutor,
				env.runtimeBuilder,
			)

			indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
				ctx,
				client.StartWorkflowOptions{
					TaskQueue:          env.TemporalWorker.TaskQueue(),
					WorkflowRunTimeout: 30 * time.Second,
				},
				indexer.IndexerWorkflowName,
				indexer.IndexBatchArgs{},
			)
			if err != nil {
				t.Fatalf("Failed to start indexer: %v", err)
			}
			var indexRes indexer.IndexBatchResult
			err = indexResult.Get(ctx, &indexRes)
			if err != nil {
				t.Fatalf("Indexer failed: %v", err)
			}

			// Run test-specific validations
			store := scriptIndexer.Store()
			tt.validate(t, store, workflowRun)
		})
	}
}

// Test module for receiver types
type receiverTestModule struct{}

func newReceiverTestModule() *receiverTestModule {
	return &receiverTestModule{}
}

func (m *receiverTestModule) Doc() string {
	return "Test module for receiver types"
}

func (m *receiverTestModule) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("Test object with receiver methods", &TestObject{}),
	}
}

func (m *receiverTestModule) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"create_object": scriptrt.MakeStarFn(
			"Create a test object",
			[]scriptrt.Param{
				{Name: "name", Doc: "Object name"},
			},
			[]scriptrt.Return{
				{Name: "object", Doc: "Test object"},
			},
			func(t *starlark.Thread, name string) (*TestObject, error) {
				return &TestObject{Name: name}, nil
			},
		),
	}
}

// TestObject with receiver methods for testing
type TestObject struct {
	Name string
}

// Attrs implements scriptrt.HasAttrs for TestObject
func (o *TestObject) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"process_data": scriptrt.MakeStarFn(
			"Process data",
			[]scriptrt.Param{
				{Name: "input", Doc: "Input data"},
			},
			[]scriptrt.Return{},
			o.ProcessData,
		),
		"get_info": scriptrt.MakeStarFn(
			"Get info",
			[]scriptrt.Param{},
			[]scriptrt.Return{},
			o.GetInfo,
		),
	}
}

// ProcessData processes data for the TestObject.
func (o *TestObject) ProcessData(t *starlark.Thread, input string) error {
	return nil
}

// GetInfo returns information about the TestObject.
func (o *TestObject) GetInfo(t *starlark.Thread) error {
	return nil
}

func TestScriptIndexerModuleFunctionStats(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModule("testmodule", newTestStatsModule()),
		WithScript("stats_test.star", `
def success_workflow():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  testmodule.always_succeed("test1")
  testmodule.always_succeed("test2")
  testmodule.always_succeed("test3")
  testmodule.sometimes_fail("ok")
  return "success"

def failure_workflow():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  testmodule.always_succeed("test")
  testmodule.sometimes_fail("trigger_error_1")
  return "should not reach here"

def on_failure():
  print("failure handled")

register_workflow(success_workflow)
register_workflow(failure_workflow, on_failure=on_failure)
`),
	)

	ctx := context.Background()

	// Execute success workflow 5 times
	for i := 0; i < 5; i++ {
		workflowRun := env.RunWorkflow("stats_test.star", "success_workflow", nil)
		if workflowRun == nil {
			t.Fatal("Failed to start workflow")
		}
		err := workflowRun.Get(ctx, nil)
		if err != nil {
			t.Fatalf("Success workflow failed: %v", err)
		}
	}

	// Execute failure workflow 10 times (will generate FunctionError events)
	for i := 0; i < 10; i++ {
		workflowRun := env.RunWorkflow("stats_test.star", "failure_workflow", nil)
		if workflowRun == nil {
			t.Fatal("Failed to start workflow")
		}
		err := workflowRun.Get(ctx, nil)
		if err != nil {
			t.Fatalf("Failure workflow failed: %v", err)
		}
	}

	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 60 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start indexer: %v", err)
	}

	var indexRes indexer.IndexBatchResult
	err = indexResult.Get(ctx, &indexRes)
	if err != nil {
		t.Fatalf("Indexer failed: %v", err)
	}

	// Test GetModuleFunctionStats
	store := scriptIndexer.Store()
	stats, err := store.GetModuleFunctionStats(ctx, 24*time.Hour, "hour", "", "")
	if err != nil {
		t.Fatalf("Failed to get module function stats: %v", err)
	}

	// Verify we have stats for our test module functions
	var alwaysSucceedStats *scriptindexer.ModuleFunctionStats
	var sometimesFailStats *scriptindexer.ModuleFunctionStats

	for _, stat := range stats {
		switch stat.FunctionName {
		case "testmodule.always_succeed":
			alwaysSucceedStats = stat
		case "testmodule.sometimes_fail":
			sometimesFailStats = stat
		}
	}

	if alwaysSucceedStats == nil {
		t.Error("Expected to find stats for testmodule.always_succeed")
	} else {
		// 5 success workflows × 3 calls + 10 failure workflows × 1 call = 25 total
		if alwaysSucceedStats.TotalInvocations != 25 {
			t.Errorf("Expected 25 invocations for always_succeed, got %d", alwaysSucceedStats.TotalInvocations)
		}
		if alwaysSucceedStats.TotalSuccess != 25 {
			t.Errorf("Expected 25 successes for always_succeed, got %d", alwaysSucceedStats.TotalSuccess)
		}
		if alwaysSucceedStats.SuccessRate != 100.0 {
			t.Errorf("Expected 100%% success rate for always_succeed, got %.2f", alwaysSucceedStats.SuccessRate)
		}
	}

	if sometimesFailStats == nil {
		t.Error("Expected to find stats for testmodule.sometimes_fail")
	} else {
		// 5 success workflows × 1 call + 10 failure workflows × 1 call = 15 total
		// 5 successes + 10 failures
		if sometimesFailStats.TotalInvocations != 15 {
			t.Errorf("Expected 15 invocations for sometimes_fail, got %d", sometimesFailStats.TotalInvocations)
		}
		if sometimesFailStats.TotalError != 10 {
			t.Errorf("Expected 10 errors for sometimes_fail, got %d", sometimesFailStats.TotalError)
		}
		if sometimesFailStats.TotalSuccess != 5 {
			t.Errorf("Expected 5 successes for sometimes_fail, got %d", sometimesFailStats.TotalSuccess)
		}
	}

	// Test GetFunctionErrors
	errors, err := store.GetFunctionErrors(ctx, "testmodule.sometimes_fail", 24*time.Hour, "hour", "", "")
	if err != nil {
		t.Fatalf("Failed to get function errors: %v", err)
	}

	if len(errors) == 0 {
		t.Error("Expected to find error details for sometimes_fail")
	} else {
		// Should have at least one unique error message
		totalOccurrences := int64(0)
		for _, e := range errors {
			totalOccurrences += e.OccurrenceCount
			if e.ErrorMessage == "" {
				t.Error("Error message should not be empty")
			}
			if e.SampleWorkflowID == "" {
				t.Error("Sample workflow ID should not be empty")
			}
		}
		if totalOccurrences != 10 {
			t.Errorf("Expected total 10 error occurrences, got %d", totalOccurrences)
		}
	}

	t.Run("HTTP API function_stats", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_stats", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("Expected 200 OK, got %d: %s", resp.StatusCode, string(body))
		}

		var httpStats []*scriptindexer.ModuleFunctionStats
		if err := json.NewDecoder(resp.Body).Decode(&httpStats); err != nil {
			t.Fatalf("Failed to decode response: %v", err)
		}

		if len(httpStats) < 2 {
			t.Errorf("Expected at least 2 function stats via HTTP, got %d", len(httpStats))
		}

		foundAlwaysSucceed := false
		foundSometimesFail := false
		for _, stat := range httpStats {
			if stat.FunctionName == "testmodule.always_succeed" {
				foundAlwaysSucceed = true
				if stat.TotalInvocations != 25 {
					t.Errorf("HTTP: Expected 25 invocations for always_succeed, got %d", stat.TotalInvocations)
				}
			}
			if stat.FunctionName == "testmodule.sometimes_fail" {
				foundSometimesFail = true
				if stat.TotalInvocations != 15 {
					t.Errorf("HTTP: Expected 15 invocations for sometimes_fail, got %d", stat.TotalInvocations)
				}
			}
		}

		if !foundAlwaysSucceed {
			t.Error("HTTP: Expected to find testmodule.always_succeed in stats")
		}
		if !foundSometimesFail {
			t.Error("HTTP: Expected to find testmodule.sometimes_fail in stats")
		}
	})

	t.Run("HTTP API function_stats with explicit time_window", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_stats?time_window=168h&bucket_size=hour", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("Expected 200 OK with valid time_window, got %d: %s", resp.StatusCode, string(body))
		}

		var httpStats []*scriptindexer.ModuleFunctionStats
		if err := json.NewDecoder(resp.Body).Decode(&httpStats); err != nil {
			t.Fatalf("Failed to decode response: %v", err)
		}

		if len(httpStats) < 2 {
			t.Errorf("Expected at least 2 function stats, got %d", len(httpStats))
		}
	})

	t.Run("HTTP API function_stats with invalid time_window", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_stats?time_window=7+days", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusBadRequest {
			body, _ := io.ReadAll(resp.Body)
			t.Errorf("Expected 400 Bad Request for invalid time_window, got %d: %s", resp.StatusCode, string(body))
		}

		body, _ := io.ReadAll(resp.Body)
		if !strings.Contains(string(body), "Invalid time_window format") {
			t.Errorf("Expected error message about invalid time_window format, got: %s", string(body))
		}
	})

	t.Run("HTTP API function_errors", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_errors?function_name=testmodule.sometimes_fail", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("Expected 200 OK, got %d: %s", resp.StatusCode, string(body))
		}

		var httpErrors []*scriptindexer.FunctionError
		if err := json.NewDecoder(resp.Body).Decode(&httpErrors); err != nil {
			t.Fatalf("Failed to decode response: %v", err)
		}

		if len(httpErrors) == 0 {
			t.Error("Expected to find error details via HTTP")
		} else {
			totalOccurrences := int64(0)
			for _, e := range httpErrors {
				totalOccurrences += e.OccurrenceCount
				if e.ErrorMessage == "" {
					t.Error("HTTP: Error message should not be empty")
				}
				if e.SampleWorkflowID == "" {
					t.Error("HTTP: Sample workflow ID should not be empty")
				}
			}
			if totalOccurrences != 10 {
				t.Errorf("HTTP: Expected total 10 error occurrences, got %d", totalOccurrences)
			}
		}
	})

	t.Run("HTTP API function_errors with invalid time_window", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_errors?function_name=testmodule.sometimes_fail&time_window=invalid", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusBadRequest {
			body, _ := io.ReadAll(resp.Body)
			t.Errorf("Expected 400 Bad Request for invalid time_window, got %d: %s", resp.StatusCode, string(body))
		}
	})

	t.Run("HTTP API function_errors missing function_name", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_errors", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusBadRequest {
			body, _ := io.ReadAll(resp.Body)
			t.Errorf("Expected 400 Bad Request when function_name is missing, got %d: %s", resp.StatusCode, string(body))
		}

		body, _ := io.ReadAll(resp.Body)
		if !strings.Contains(string(body), "function_name") {
			t.Errorf("Expected error message about missing function_name, got: %s", string(body))
		}
	})

	t.Run("HTTP API function_stats with script_name filter", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_stats?script_name=stats_test.star", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("Expected 200 OK with script_name filter, got %d: %s", resp.StatusCode, string(body))
		}

		var httpStats []*scriptindexer.ModuleFunctionStats
		if err := json.NewDecoder(resp.Body).Decode(&httpStats); err != nil {
			t.Fatalf("Failed to decode response: %v", err)
		}

		// Should have the same stats as before (all workflows are from stats_test.star)
		if len(httpStats) < 2 {
			t.Errorf("Expected at least 2 function stats with script filter, got %d", len(httpStats))
		}
	})

	t.Run("HTTP API function_stats with workflow_name filter", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_stats?workflow_name=success_workflow", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("Expected 200 OK with workflow_name filter, got %d: %s", resp.StatusCode, string(body))
		}

		var httpStats []*scriptindexer.ModuleFunctionStats
		if err := json.NewDecoder(resp.Body).Decode(&httpStats); err != nil {
			t.Fatalf("Failed to decode response: %v", err)
		}

		// success_workflow runs always_succeed 3 times per execution, sometimes_fail 1 time
		// With 5 executions: always_succeed = 15 calls, sometimes_fail = 5 calls
		var alwaysSucceedStats *scriptindexer.ModuleFunctionStats
		var sometimesFailStats *scriptindexer.ModuleFunctionStats

		for _, stat := range httpStats {
			if stat.FunctionName == "testmodule.always_succeed" {
				alwaysSucceedStats = stat
			}
			if stat.FunctionName == "testmodule.sometimes_fail" {
				sometimesFailStats = stat
			}
		}

		if alwaysSucceedStats == nil {
			t.Error("Expected to find always_succeed with workflow filter")
		} else if alwaysSucceedStats.TotalInvocations != 15 {
			t.Errorf("Expected 15 invocations for always_succeed in success_workflow, got %d", alwaysSucceedStats.TotalInvocations)
		}

		if sometimesFailStats == nil {
			t.Error("Expected to find sometimes_fail with workflow filter")
		} else if sometimesFailStats.TotalInvocations != 5 {
			t.Errorf("Expected 5 invocations for sometimes_fail in success_workflow, got %d", sometimesFailStats.TotalInvocations)
		}
	})

	t.Run("HTTP API function_errors with script_name filter", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_errors?function_name=testmodule.sometimes_fail&script_name=stats_test.star", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("Expected 200 OK with script_name filter, got %d: %s", resp.StatusCode, string(body))
		}

		var httpErrors []*scriptindexer.FunctionError
		if err := json.NewDecoder(resp.Body).Decode(&httpErrors); err != nil {
			t.Fatalf("Failed to decode response: %v", err)
		}

		// Should find the same 10 errors (all from stats_test.star)
		if len(httpErrors) == 0 {
			t.Error("Expected to find errors with script filter")
		} else {
			totalOccurrences := int64(0)
			for _, e := range httpErrors {
				totalOccurrences += e.OccurrenceCount
			}
			if totalOccurrences != 10 {
				t.Errorf("Expected 10 error occurrences with script filter, got %d", totalOccurrences)
			}
		}
	})

	t.Run("HTTP API function_errors with workflow_name filter", func(t *testing.T) {
		url := fmt.Sprintf("%s/api/v1/indexer/function_errors?function_name=testmodule.sometimes_fail&workflow_name=failure_workflow", env.ServerURL)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("Failed to create request: %v", err)
		}

		resp, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("Failed to execute request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("Expected 200 OK with workflow_name filter, got %d: %s", resp.StatusCode, string(body))
		}

		var httpErrors []*scriptindexer.FunctionError
		if err := json.NewDecoder(resp.Body).Decode(&httpErrors); err != nil {
			t.Fatalf("Failed to decode response: %v", err)
		}

		// failure_workflow has 10 executions, each calling sometimes_fail with error
		if len(httpErrors) == 0 {
			t.Error("Expected to find errors with workflow filter")
		} else {
			totalOccurrences := int64(0)
			for _, e := range httpErrors {
				totalOccurrences += e.OccurrenceCount
			}
			if totalOccurrences != 10 {
				t.Errorf("Expected 10 error occurrences in failure_workflow, got %d", totalOccurrences)
			}
		}
	})
}

// Test module for function stats testing
type testStatsModule struct{}

func newTestStatsModule() *testStatsModule {
	return &testStatsModule{}
}

func (m *testStatsModule) Doc() string {
	return "Test module for function stats"
}

func (m *testStatsModule) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{}
}

func (m *testStatsModule) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"always_succeed": scriptrt.MakeStarFn(
			"Always succeeds",
			[]scriptrt.Param{
				{Name: "input", Doc: "Input data"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Success result"},
			},
			func(t *starlark.Thread, input string) (string, error) {
				return "success: " + input, nil
			},
		),
		"sometimes_fail": scriptrt.MakeStarFn(
			"Sometimes fails based on input",
			[]scriptrt.Param{
				{Name: "input", Doc: "Input data"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Result or error"},
			},
			func(t *starlark.Thread, input string) (string, error) {
				if strings.HasPrefix(input, "trigger_error") {
					return "", fmt.Errorf("triggered error: %s", input)
				}
				return "success: " + input, nil
			},
		),
	}
}

// Test module for Result types
type resultTestModule struct{}

func newResultTestModule() *resultTestModule {
	return &resultTestModule{}
}

func (m *resultTestModule) Doc() string {
	return "Test module for Result types"
}

func (m *resultTestModule) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{}
}

func (m *resultTestModule) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"success_operation": scriptrt.MakeStarFn(
			"Performs a successful operation",
			[]scriptrt.Param{
				{Name: "data", Doc: "Input data"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Operation result"},
			},
			func(t *starlark.Thread, data string) (string, error) {
				return "processed: " + data, nil
			},
		),
		"error_operation": scriptrt.MakeStarFn(
			"Performs an operation that fails",
			[]scriptrt.Param{
				{Name: "data", Doc: "Input data"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Operation result"},
			},
			func(t *starlark.Thread, data string) (string, error) {
				return "", fmt.Errorf("operation failed with data: %s", data)
			},
		),
	}
}

// TestScriptIndexerWorkflowNotFoundInTemporal tests the scenario where a workflow
// is indexed in the database but doesn't actually exist in Temporal.
func TestScriptIndexerWorkflowNotFoundInTemporal(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithScript("phantom_test.star", `
def phantom_workflow():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  print("This workflow will be inserted in DB but not run in Temporal")
  return "phantom"

register_workflow(phantom_workflow)
`),
	)

	ctx := context.Background()

	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	indexerStore := scriptIndexer.Store()
	if indexerStore == nil {
		t.Fatal("Store should not be nil when indexer is enabled")
	}

	// Manually insert a workflow run in DB that was never started in Temporal
	now := time.Now()
	phantomRun := &store.WorkflowRun{
		WorkflowID:        "phantom-workflow-id-12345",
		RunID:             "phantom-run-id-67890",
		ScriptName:        "phantom_test.star",
		Status:            "RUNNING", // Claims to be running
		StartedAt:         now.Add(-30 * time.Minute),
		CompletedAt:       nil,
		LastAnalyzedAt:    nil, // Never analyzed
		IndexedByVersion:  indexer.IndexerVersion,
		ExecutionMetadata: []byte(`{}`),
	}

	phantomRunID, err := env.Store.InsertWorkflowRun(ctx, phantomRun.WorkflowID, phantomRun.RunID, phantomRun.ScriptName, phantomRun.ExecutionMetadata, phantomRun.StartedAt, nil, false)
	if err != nil {
		t.Fatalf("Failed to insert phantom workflow run: %v", err)
	}
	phantomRun.ID = phantomRunID

	phantomInDB, err := indexerStore.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), phantomRun.WorkflowID, phantomRun.RunID)
	if err != nil {
		t.Fatalf("Failed to get phantom workflow from DB: %v", err)
	}
	if phantomInDB.Status != "RUNNING" {
		t.Errorf("Expected phantom workflow status RUNNING, got %s", phantomInDB.Status)
	}

	// Run indexer workflow - it should try to index the phantom workflow
	// and discover it doesn't exist in Temporal
	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start indexer workflow: %v", err)
	}

	var indexRes indexer.IndexBatchResult
	err = indexResult.Get(ctx, &indexRes)
	if err != nil {
		t.Fatalf("Indexer workflow failed: %v", err)
	}

	if indexRes.ProcessedCount != 1 {
		t.Errorf("Expected ProcessedCount to be 1 (we now count failed indexing as processed), got %d", indexRes.ProcessedCount)
	}

	phantomAfterIndex, err := indexerStore.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), phantomRun.WorkflowID, phantomRun.RunID)
	if err != nil {
		t.Fatalf("Failed to get phantom workflow after indexing: %v", err)
	}

	if phantomAfterIndex.IndexingError == nil {
		t.Error("Expected indexing error for phantom workflow, but got nil.")
	} else {
		indexingErr := fmt.Errorf("%s", *phantomAfterIndex.IndexingError)
		if !scriptIndexer.IsWorkflowNotFoundError(indexingErr) {
			t.Errorf("Expected 'workflow not found' error type, got: %s", *phantomAfterIndex.IndexingError)
		}
	}

	// When indexer detects "workflow not found" error, it immediately marks as EXPIRED
	if phantomAfterIndex.Status != "EXPIRED" {
		t.Errorf("Expected phantom workflow to be marked EXPIRED when not found in Temporal, got Status=%s", phantomAfterIndex.Status)
	}

	// Verify retry count is set to max (indexer sets retries=max immediately for "not found" errors)
	if phantomAfterIndex.IndexingRetries != 3 { // maxRetryAttempts = 3
		t.Errorf("Expected IndexingRetries to be 3 (max) for phantom workflow, got %d", phantomAfterIndex.IndexingRetries)
	}
}

// TestScriptIndexerWorkflowNotFoundStopsRetrying verifies that workflows with "not found" errors
// are NOT repeatedly re-analyzed on subsequent indexer runs. This tests the fix where
// LastAnalyzedAt is updated on error, preventing the workflow from being picked up again.
func TestScriptIndexerWorkflowNotFoundStopsRetrying(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithScript("retry_test.star", `
def retry_workflow():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  print("This workflow will be inserted in DB but not run in Temporal")
  return "retry"

register_workflow(retry_workflow)
`),
	)

	ctx := context.Background()

	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	indexerStore := scriptIndexer.Store()
	if indexerStore == nil {
		t.Fatal("Store should not be nil when indexer is enabled")
	}

	// Manually insert a workflow run in DB that was never started in Temporal
	now := time.Now()
	phantomRun := &store.WorkflowRun{
		WorkflowID:        "phantom-retry-test-workflow-id",
		RunID:             "phantom-retry-test-run-id",
		ScriptName:        "retry_test.star",
		Status:            "RUNNING", // Claims to be running but doesn't exist in Temporal
		StartedAt:         now.Add(-30 * time.Minute),
		CompletedAt:       nil,
		LastAnalyzedAt:    nil, // Never analyzed
		IndexedByVersion:  indexer.IndexerVersion,
		ExecutionMetadata: []byte(`{}`),
	}

	_, err := env.Store.InsertWorkflowRun(ctx, phantomRun.WorkflowID, phantomRun.RunID, phantomRun.ScriptName, phantomRun.ExecutionMetadata, phantomRun.StartedAt, nil, false)
	if err != nil {
		t.Fatalf("Failed to insert phantom workflow run: %v", err)
	}

	// First indexer run - should pick up the phantom workflow and mark it EXPIRED
	indexResult1, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start first indexer workflow: %v", err)
	}

	var indexRes1 indexer.IndexBatchResult
	err = indexResult1.Get(ctx, &indexRes1)
	if err != nil {
		t.Fatalf("First indexer workflow failed: %v", err)
	}

	if indexRes1.ProcessedCount != 1 {
		t.Errorf("Expected first indexer run to process 1 workflow, got %d", indexRes1.ProcessedCount)
	}

	// Verify state after first indexer run
	phantomAfterFirst, err := indexerStore.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), phantomRun.WorkflowID, phantomRun.RunID)
	if err != nil {
		t.Fatalf("Failed to get phantom workflow after first indexing: %v", err)
	}

	// Key assertions after first run
	if phantomAfterFirst.Status != "EXPIRED" {
		t.Errorf("Expected status EXPIRED after first indexer run, got %s", phantomAfterFirst.Status)
	}

	if phantomAfterFirst.IndexingRetries != 3 {
		t.Errorf("Expected IndexingRetries to be 3 (max) after first run, got %d", phantomAfterFirst.IndexingRetries)
	}

	if phantomAfterFirst.LastAnalyzedAt == nil {
		t.Error("Expected LastAnalyzedAt to be set after first indexer run (this is the key fix)")
	}

	if phantomAfterFirst.IndexingError == nil {
		t.Error("Expected IndexingError to be set after first indexer run")
	} else if !scriptIndexer.IsWorkflowNotFoundError(fmt.Errorf("%s", *phantomAfterFirst.IndexingError)) {
		t.Errorf("Expected 'not found' error, got: %s", *phantomAfterFirst.IndexingError)
	}

	// Save the LastAnalyzedAt value to verify it doesn't change
	firstLastAnalyzedAt := phantomAfterFirst.LastAnalyzedAt

	// Second indexer run - should NOT pick up the phantom workflow again
	indexResult2, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start second indexer workflow: %v", err)
	}

	var indexRes2 indexer.IndexBatchResult
	err = indexResult2.Get(ctx, &indexRes2)
	if err != nil {
		t.Fatalf("Second indexer workflow failed: %v", err)
	}

	// Key assertion: phantom workflow should NOT be picked up again
	if indexRes2.ProcessedCount != 0 {
		t.Errorf("Expected second indexer run to process 0 workflows (phantom should not be retried), got %d", indexRes2.ProcessedCount)
	}

	// Verify phantom workflow state is unchanged after second run
	phantomAfterSecond, err := indexerStore.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), phantomRun.WorkflowID, phantomRun.RunID)
	if err != nil {
		t.Fatalf("Failed to get phantom workflow after second indexing: %v", err)
	}

	if phantomAfterSecond.Status != "EXPIRED" {
		t.Errorf("Expected status to remain EXPIRED after second run, got %s", phantomAfterSecond.Status)
	}

	if phantomAfterSecond.IndexingRetries != 3 {
		t.Errorf("Expected IndexingRetries to remain 3 after second run, got %d", phantomAfterSecond.IndexingRetries)
	}

	// LastAnalyzedAt should not have changed (workflow was not re-processed)
	if phantomAfterSecond.LastAnalyzedAt == nil {
		t.Error("Expected LastAnalyzedAt to still be set after second run")
	} else if !phantomAfterSecond.LastAnalyzedAt.Equal(*firstLastAnalyzedAt) {
		t.Errorf("Expected LastAnalyzedAt to remain unchanged after second run, but it changed from %v to %v",
			*firstLastAnalyzedAt, *phantomAfterSecond.LastAnalyzedAt)
	}
}

// TestScriptIndexerRetentionWorkflow tests the full retention lifecycle:
// 1. Index workflows normally
// 2. Insert skipped workflows and backdate them
// 3. Backdate events from normal workflows
// 4. Run retention workflow
// 5. Verify correct data was deleted
func TestScriptIndexerRetentionWorkflow(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithScript("retention_test.star", `
def normal_workflow():
  """Run the workflow.

  Returns:
      string: workflow result.
  """
  print("Normal workflow that should be retained")
  return "normal"

register_workflow(normal_workflow)
`),
	)

	ctx := context.Background()

	// Step 1: Run a normal workflow and index it
	workflowRun := env.RunWorkflow("retention_test.star", "normal_workflow", nil)
	if workflowRun == nil {
		t.Fatal("Failed to start workflow")
	}
	err := workflowRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Workflow execution failed: %v", err)
	}

	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	indexerStore := scriptIndexer.Store()

	// Index the workflow
	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start indexer workflow: %v", err)
	}
	var indexRes indexer.IndexBatchResult
	err = indexResult.Get(ctx, &indexRes)
	if err != nil {
		t.Fatalf("Indexer workflow failed: %v", err)
	}

	// Verify events exist for normal workflow
	normalEvents, err := indexerStore.GetWorkflowEvents(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get events: %v", err)
	}
	if len(normalEvents) == 0 {
		t.Fatal("Expected events for normal workflow")
	}
	initialEventCount := len(normalEvents)

	// Step 2: Insert skipped workflow runs and backdate them
	now := time.Now()
	oldTime := now.Add(-10 * 24 * time.Hour) // 10 days ago (beyond 7-day retention)

	skippedRuns := []struct {
		workflowID string
		runID      string
	}{
		{"skip-old-1", "run-1"},
		{"skip-old-2", "run-2"},
	}

	for _, sr := range skippedRuns {
		// Use production path: env.Store.InsertWorkflowRun with skipIndexing=true
		_, err = env.Store.InsertWorkflowRun(ctx, sr.workflowID, sr.runID, "retention_test.star",
			json.RawMessage(`{}`), oldTime.Add(-time.Hour), nil, true)
		if err != nil {
			t.Fatalf("Failed to insert skipped run %s: %v", sr.workflowID, err)
		}
		// Backdate completed_at to make it eligible for retention cleanup
		_, err = env.Pool.Exec(ctx,
			"UPDATE script_workflow_runs SET completed_at = $1, status = 'COMPLETED' WHERE workflow_id = $2 AND run_id = $3",
			oldTime, sr.workflowID, sr.runID)
		if err != nil {
			t.Fatalf("Failed to backdate skipped run %s: %v", sr.workflowID, err)
		}
	}

	// Step 3: Backdate some events from the normal workflow (beyond 90-day retention)
	veryOldTime := now.Add(-100 * 24 * time.Hour)
	normalRun, err := indexerStore.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get normal run: %v", err)
	}

	// Backdate half of the events
	eventsToBackdate := initialEventCount / 2
	if eventsToBackdate == 0 {
		eventsToBackdate = 1
	}

	_, err = env.Pool.Exec(ctx,
		`UPDATE script_workflow_events
		 SET created_at = $1
		 WHERE workflow_run_id = $2
		 AND id IN (
			SELECT id FROM script_workflow_events
			WHERE workflow_run_id = $2
			ORDER BY id
			LIMIT $3
		 )`,
		veryOldTime, normalRun.ID, eventsToBackdate)
	if err != nil {
		t.Fatalf("Failed to backdate events: %v", err)
	}

	// Step 4: Run retention workflow
	retentionResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 60 * time.Second,
		},
		indexer.RetentionWorkflowName,
	)
	if err != nil {
		t.Fatalf("Failed to start retention workflow: %v", err)
	}

	var retentionRes indexer.RetentionWorkflowResult
	err = retentionResult.Get(ctx, &retentionRes)
	if err != nil {
		t.Fatalf("Retention workflow failed: %v", err)
	}

	// Step 5: Verify results
	if retentionRes.SkippedRunsDeleted != 2 {
		t.Errorf("Expected 2 skipped runs deleted, got %d", retentionRes.SkippedRunsDeleted)
	}

	if retentionRes.OldEventsDeleted < int64(eventsToBackdate) {
		t.Errorf("Expected at least %d old events deleted, got %d", eventsToBackdate, retentionRes.OldEventsDeleted)
	}

	// Verify skipped runs are gone
	for _, sr := range skippedRuns {
		_, getErr := indexerStore.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), sr.workflowID, sr.runID)
		if getErr == nil {
			t.Errorf("Skipped run %s should have been deleted", sr.workflowID)
		}
	}

	// Verify normal workflow run still exists
	normalRunAfter, err := indexerStore.GetWorkflowRun(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Normal workflow run should still exist: %v", err)
	}
	if normalRunAfter.Status != "COMPLETED" {
		t.Errorf("Normal workflow status should be COMPLETED, got %s", normalRunAfter.Status)
	}

	// Verify remaining events are recent ones
	remainingEvents, err := indexerStore.GetWorkflowEvents(tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("Failed to get remaining events: %v", err)
	}

	expectedRemaining := initialEventCount - eventsToBackdate
	if len(remainingEvents) != expectedRemaining {
		t.Errorf("Expected %d remaining events, got %d", expectedRemaining, len(remainingEvents))
	}

	t.Logf("Retention workflow completed: deleted %d skipped runs and %d old events in %v",
		retentionRes.SkippedRunsDeleted, retentionRes.OldEventsDeleted, retentionRes.Duration)
}

func TestScriptIndexerCreatedByFromSearchAttribute(t *testing.T) {
	t.Parallel()

	scriptName := "created_by_test.star"
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithScript(scriptName, `
def main():
	"""Run the workflow.

	Returns:
	    string: workflow result.
	"""
	return "ok"

register_workflow(main)
`),
	)

	ctx := context.Background()

	workflowRun, err := env.Maestro.ExecuteWorkflow(ctx, core.WorkflowExecutionRequest{
		TaskQueue:    core.ScriptWorkflowName,
		ScriptName:   scriptName,
		WorkflowName: "main",
		WorkflowID:   "created-by-indexer-test",
		Args:         map[string]any{},
		Options: []core.ExecuteWorkflowOption{
			core.WithCreatedBy("testuser@nvidia.com"),
		},
	})
	if err != nil {
		t.Fatalf("Failed to execute workflow: %v", err)
	}
	err = workflowRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}

	scriptIndexer := scriptindexer.New(
		ctx,
		env.Store,
		env.Pool,
		env.TemporalService.GetClient(),
		env.Runtime,
		env.logger,
		scriptindexer.Config{
			BatchSize:       10,
			PollInterval:    time.Minute,
			EnableSchedules: false,
		},
		env.TemporalWorker,
		env.AuthMux,
		env.TenantWorkflowExecutor,
		env.runtimeBuilder,
	)

	indexResult, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:          env.TemporalWorker.TaskQueue(),
			WorkflowRunTimeout: 30 * time.Second,
		},
		indexer.IndexerWorkflowName,
		indexer.IndexBatchArgs{},
	)
	if err != nil {
		t.Fatalf("Failed to start indexer workflow: %v", err)
	}

	var indexRes indexer.IndexBatchResult
	err = indexResult.Get(ctx, &indexRes)
	if err != nil {
		t.Fatalf("Indexer workflow failed: %v", err)
	}
	if indexRes.ProcessedCount == 0 {
		t.Fatal("Indexer should process at least one workflow")
	}

	store := scriptIndexer.Store()
	workflowRunDB, err := store.GetWorkflowRun(
		tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String()),
		workflowRun.GetID(), workflowRun.GetRunID(),
	)
	if err != nil {
		t.Fatalf("Failed to get workflow run from DB: %v", err)
	}

	if workflowRunDB.CreatedBy == nil {
		t.Fatal("Expected created_by to be set after indexing")
	}
	if *workflowRunDB.CreatedBy != "testuser@nvidia.com" {
		t.Errorf("Expected created_by testuser@nvidia.com, got %s", *workflowRunDB.CreatedBy)
	}
}
