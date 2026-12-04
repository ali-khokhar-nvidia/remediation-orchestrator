// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestNodeRegistryBasicOperations(t *testing.T) {
	t.Parallel()

	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`

	testScript := `
def test_basic_operations():
	"""Test basic node registry operations."""
	
	# Test dangerously_insert_node
	noderegistry.dangerously_insert_node("test-node-1", "host1.example.com", {
		"slurm": "slurm-node-1",
		"bcm": "bcm-node-1"
	})
	
	# Test get_node
	node = noderegistry.get_node("test-node-1")
	testing.assert(node.datacenter_node_id, "test-node-1")
	testing.assert(node.hostname, "host1.example.com")
	testing.assert(len(node.identifiers), 2)
	testing.assert(node.identifiers["slurm"].system_node_id, "slurm-node-1")
	testing.assert(node.identifiers["bcm"].system_node_id, "bcm-node-1")
	
	# Test get_node_by_hostname
	node_by_hostname = noderegistry.get_node_by_hostname("host1.example.com")
	testing.assert(node_by_hostname.datacenter_node_id, "test-node-1")
	
	# Test get_node_by_system_node_id
	node_by_system_id = noderegistry.get_node_by_system_node_id("slurm", "slurm-node-1")
	testing.assert(node_by_system_id.datacenter_node_id, "test-node-1")
	
	print("All basic operations passed!")

wf = register_workflow(test_basic_operations)
`

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("ssh", sshConfig),
		WithScript("test_basic_operations.star", testScript),
	)
	// Run the workflow
	wfRun := env.RunWorkflow("test_basic_operations.star", "test_basic_operations", nil)
	wfErr := wfRun.Get(context.Background(), nil)
	if wfErr != nil {
		t.Fatalf("workflow failed: %v", wfErr)
	}

	// Verify workflow completed successfully
	execution, getErr := env.TemporalService.GetClient().DescribeWorkflowExecution(context.Background(), wfRun.GetID(), wfRun.GetRunID())
	if getErr != nil {
		t.Fatalf("failed to describe workflow execution: %v", getErr)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("workflow did not complete successfully (status: %s)", execution.WorkflowExecutionInfo.Status)
	}
}

func TestNodeRegistryListNodes(t *testing.T) {
	t.Parallel()

	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`

	testScript := `
def test_list_nodes():
	"""Test listing nodes with various filters."""
	
	# Test list_nodes without filters
	all_nodes = list(noderegistry.list_nodes())
	testing.assert(len(all_nodes), 3)
	
	# Test filtering by cluster_id
	cluster1_nodes = list(noderegistry.list_nodes(cluster_id="cluster1"))
	testing.assert(len(cluster1_nodes), 2)
	for node in cluster1_nodes:
		testing.assert(node.cluster_id, "cluster1")
	
	# Test filtering by hostname
	host1_nodes = list(noderegistry.list_nodes(hostname="host1"))
	testing.assert(len(host1_nodes), 1)
	testing.assert(host1_nodes[0].hostname, "host1.example.com")
	
	# Test filtering by datacenter_node_id
	node1_list = list(noderegistry.list_nodes(datacenter_node_id="test-node-1"))
	testing.assert(len(node1_list), 1)
	testing.assert(node1_list[0].datacenter_node_id, "test-node-1")
	
	print("All list_nodes tests passed!")

wf = register_workflow(test_list_nodes)
`

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("ssh", sshConfig),
		WithScript("test_list_nodes.star", testScript),
	)

	// Insert test data directly into DB
	_, err := env.Pool.Exec(context.Background(), `
		INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version) 
		VALUES ('test-node-1', 'cluster1', 'host1.example.com', 0);
		INSERT INTO datacenter_node_identifiers (datacenter_node_id, system_name, system_node_id)
		VALUES ('test-node-1', 'slurm', 'slurm-node-1'),
			   ('test-node-1', 'bcm', 'bcm-node-1');

		INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version)
		VALUES ('test-node-2', 'cluster1', 'host2.example.com', 0);
		INSERT INTO datacenter_node_identifiers (datacenter_node_id, system_name, system_node_id)
		VALUES ('test-node-2', 'slurm', 'slurm-node-2');

		INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version)
		VALUES ('test-node-3', 'cluster2', 'host3.example.com', 0);
		INSERT INTO datacenter_node_identifiers (datacenter_node_id, system_name, system_node_id)
		VALUES ('test-node-3', 'bcm', 'bcm-node-3');
	`)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// Run the workflow
	wfRun := env.RunWorkflow("test_list_nodes.star", "test_list_nodes", nil)
	wfErr := wfRun.Get(context.Background(), nil)
	if wfErr != nil {
		t.Fatalf("workflow failed: %v", wfErr)
	}

	// Verify workflow completed successfully
	execution, getErr := env.TemporalService.GetClient().DescribeWorkflowExecution(context.Background(), wfRun.GetID(), wfRun.GetRunID())
	if getErr != nil {
		t.Fatalf("failed to describe workflow execution: %v", getErr)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("workflow did not complete successfully (status: %s)", execution.WorkflowExecutionInfo.Status)
	}
}

func TestNodeRegistryVersioning(t *testing.T) {
	t.Parallel()

	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`

	testScript := `
def test_versioning():
	"""Test node registry versioning behavior."""
	
	# Get the node and check initial version
	node = noderegistry.get_node("test-node-1")
	initial_version = node.version
	testing.assert(initial_version, 0)
	
	# Update the node with a different hostname (should create new version)
	noderegistry.dangerously_insert_node("test-node-1", "host1-updated.example.com", {
		"slurm": "slurm-node-1"
	})

	# Get the node again and check version increased
	updated_node = noderegistry.get_node("test-node-1")
	testing.assert(updated_node.version, initial_version + 1)
	testing.assert(updated_node.hostname, "host1-updated.example.com")

	# Update with same hostname (should not create new version)
	noderegistry.dangerously_insert_node("test-node-1", "host1-updated.example.com", {
		"slurm": "slurm-node-1",
		"bcm": "bcm-node-1"  # Adding new identifier
	})
	
	# Get the node again and check version didn't change
	final_node = noderegistry.get_node("test-node-1")
	testing.assert(final_node.version, updated_node.version)
	testing.assert(len(final_node.identifiers), 2)  # Should have both slurm and bcm
	
	print("All versioning tests passed!")

wf = register_workflow(test_versioning)
`

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("ssh", sshConfig),
		WithScript("test_versioning.star", testScript),
	)

	// Insert initial test data directly into DB
	_, err := env.Pool.Exec(context.Background(), `
		INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version)
		VALUES ('test-node-1', 'cluster1', 'host1.example.com', 0);
		INSERT INTO datacenter_node_identifiers (datacenter_node_id, system_name, system_node_id)
		VALUES ('test-node-1', 'slurm', 'slurm-node-1');
	`)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// Run the workflow
	wfRun := env.RunWorkflow("test_versioning.star", "test_versioning", nil)
	wfErr := wfRun.Get(context.Background(), nil)
	if wfErr != nil {
		t.Fatalf("workflow failed: %v", wfErr)
	}

	// Verify workflow completed successfully
	execution, getErr := env.TemporalService.GetClient().DescribeWorkflowExecution(context.Background(), wfRun.GetID(), wfRun.GetRunID())
	if getErr != nil {
		t.Fatalf("failed to describe workflow execution: %v", getErr)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("workflow did not complete successfully (status: %s)", execution.WorkflowExecutionInfo.Status)
	}
}

func TestNodeRegistryNotFoundScenarios(t *testing.T) {
	t.Parallel()

	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`

	testScript := `
def test_not_found_scenarios():
	"""Test behavior when nodes are not found."""
	
	# Test get_node with non-existent node
	node = noderegistry.get_node("non-existent-node")
	testing.assert(node, None)
	
	# Test get_node_by_hostname with non-existent hostname
	node = noderegistry.get_node_by_hostname("non-existent-host")
	testing.assert(node, None)

	# Test get_node_by_system_node_id with non-existent system node ID
	node = noderegistry.get_node_by_system_node_id("slurm", "non-existent-slurm-id")
	testing.assert(node, None)
	
	print("All not found scenarios handled correctly!")

wf = register_workflow(test_not_found_scenarios)
`

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("ssh", sshConfig),
		WithScript("test_not_found_scenarios.star", testScript),
	)

	// Run the workflow
	wfRun := env.RunWorkflow("test_not_found_scenarios.star", "test_not_found_scenarios", nil)
	wfErr := wfRun.Get(context.Background(), nil)
	if wfErr != nil {
		t.Fatalf("workflow failed: %v", wfErr)
	}

	// Verify workflow completed successfully
	execution, getErr := env.TemporalService.GetClient().DescribeWorkflowExecution(context.Background(), wfRun.GetID(), wfRun.GetRunID())
	if getErr != nil {
		t.Fatalf("failed to describe workflow execution: %v", getErr)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("workflow did not complete successfully (status: %s)", execution.WorkflowExecutionInfo.Status)
	}
}

func TestNodeRegistryDangerouslyInsertNodeRejectsInvalidHostname(t *testing.T) {
	t.Parallel()

	testScript := `
def test_insert_invalid_hostname():
	noderegistry.dangerously_insert_node("test-node-1", "host1;reboot", {})

wf = register_workflow(test_insert_invalid_hostname)
`

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithScript("test_insert_invalid_hostname.star", testScript),
	)

	wfRun := env.RunWorkflow("test_insert_invalid_hostname.star", "test_insert_invalid_hostname", nil)
	wfErr := wfRun.Get(context.Background(), nil)
	if wfErr == nil || !strings.Contains(wfErr.Error(), `hostname "host1;reboot"`) {
		t.Fatalf("workflow error = %v, want the invalid hostname", wfErr)
	}

	var count int
	if err := env.Pool.QueryRow(context.Background(), `SELECT count(*) FROM datacenter_nodes`).Scan(&count); err != nil {
		t.Fatalf("count nodes: %v", err)
	}
	if count != 0 {
		t.Fatalf("datacenter_nodes has %d rows, want 0", count)
	}
}

// TestWaitForNodeRegistryUpdate verifies that wait_for_noderegistry_update completes after a new populate_node_registry run finishes.
func TestWaitForNodeRegistryUpdate(t *testing.T) {
	t.Parallel()

	testScript := `
def test_wait_for_update():
	noderegistry.wait_for_noderegistry_update()

wf = register_workflow(test_wait_for_update)
`

	env := NewTestEnvironment(t,
		WithModuleConfig("noderegistry", ``),
		WithScript("test_wait_for_update.star", testScript),
	)

	// Register a no-op workflow that simulates populate_node_registry
	env.Maestro.Worker.RegisterWorkflow("populate_node_registry", func(ctx workflow.Context) error {
		return nil
	})

	tc := env.TemporalService.GetClient()
	ctx := context.Background()

	// Create the schedule that WaitForNodeRegistryUpdate will describe
	_, err := tc.ScheduleClient().Create(ctx, client.ScheduleOptions{
		ID: noderegistry.PopulateNodeRegistryScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: 24 * time.Hour}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        noderegistry.PopulateNodeRegistryScheduleID,
			Workflow:  "populate_node_registry",
			TaskQueue: env.Maestro.Worker.TaskQueue(),
		},
		Paused: true,
	})
	if err != nil {
		t.Fatalf("failed to create schedule: %v", err)
	}

	// Trigger the schedule once and wait for completion to establish a baseline CloseTime
	firstRun := temporaltest.TriggerScheduledWorkflowRun(t, ctx, tc, noderegistry.PopulateNodeRegistryScheduleID)
	if err := firstRun.Get(ctx, nil); err != nil {
		t.Fatalf("first populate run failed: %v", err)
	}

	// Start the starlark workflow that calls wait_for_noderegistry_update.
	// It will record the baseline CloseTime then start polling for a newer one.
	wfRun := env.RunWorkflow("test_wait_for_update.star", "test_wait_for_update", nil)

	// Wait for the polling activity to start retrying (means it's actively waiting for a new sync)
	if err := temporaltest.WaitForAnyActivityRetry(ctx, tc, wfRun); err != nil {
		t.Fatalf("failed waiting for polling to start: %v", err)
	}

	// Trigger another populate run - this creates a new completed workflow with CloseTime > baseline
	secondRun := temporaltest.TriggerScheduledWorkflowRun(t, ctx, tc, noderegistry.PopulateNodeRegistryScheduleID)
	if err := secondRun.Get(ctx, nil); err != nil {
		t.Fatalf("second populate run failed: %v", err)
	}

	// The starlark workflow should now detect the new CloseTime and complete
	if err := wfRun.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	// Verify workflow completed successfully
	execution, getErr := tc.DescribeWorkflowExecution(ctx, wfRun.GetID(), wfRun.GetRunID())
	if getErr != nil {
		t.Fatalf("failed to describe workflow execution: %v", getErr)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("workflow did not complete successfully (status: %s)", execution.WorkflowExecutionInfo.Status)
	}
}

func TestWaitForNodeRegistryUpdateTenantScoped(t *testing.T) {
	t.Parallel()

	const tenantID = "noderegistry-wait-test"
	const scriptName = "test_wait_for_update.star"

	testScript := `
def test_wait_for_update():
	noderegistry.wait_for_noderegistry_update()

wf = register_workflow(test_wait_for_update)
`

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("noderegistry", ``),
	)

	tenantUUID := env.CreateTestTenant(tenantID)
	if err := env.AddScriptWithTenant(scriptName, testScript, tenantUUID.String()); err != nil {
		t.Fatalf("failed to add tenant script: %v", err)
	}

	env.Maestro.Worker.RegisterWorkflow("populate_node_registry", func(ctx workflow.Context) error {
		return nil
	})

	tc := env.TemporalService.GetClient()
	ctx := context.Background()
	tenantCtx := tenantcontext.WithTenantIDInContext(ctx, tenantID)
	tenantCtx = tenantcontext.WithTenantUUIDInContext(tenantCtx, tenantUUID.String())
	scheduleID, err := env.TenantWorkflowExecutor.ResolveID(tenantCtx, workflowexec.LogicalID(noderegistry.PopulateNodeRegistryScheduleID))
	if err != nil {
		t.Fatalf("failed to resolve tenant schedule ID: %v", err)
	}
	if scheduleID == noderegistry.PopulateNodeRegistryScheduleID {
		t.Fatal("tenant schedule ID was not scoped")
	}

	_, err = tc.ScheduleClient().Create(ctx, client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: 24 * time.Hour}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        scheduleID,
			Workflow:  "populate_node_registry",
			TaskQueue: env.Maestro.Worker.TaskQueue(),
		},
		Paused: true,
	})
	if err != nil {
		t.Fatalf("failed to create tenant schedule: %v", err)
	}

	firstRun := temporaltest.TriggerScheduledWorkflowRun(t, ctx, tc, scheduleID)
	if err := firstRun.Get(ctx, nil); err != nil {
		t.Fatalf("first populate run failed: %v", err)
	}

	wfRun := env.RunWorkflow(scriptName, "test_wait_for_update", nil, WithTenantUUID(tenantUUID.String()))
	if err := temporaltest.WaitForAnyActivityRetry(ctx, tc, wfRun); err != nil {
		t.Fatalf("failed waiting for polling to start: %v", err)
	}

	secondRun := temporaltest.TriggerScheduledWorkflowRun(t, ctx, tc, scheduleID)
	if err := secondRun.Get(ctx, nil); err != nil {
		t.Fatalf("second populate run failed: %v", err)
	}
	if err := wfRun.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// TestSyncHistoryEndpoint verifies that GET /api/v0/noderegistry/sync/history returns zero runs before
// triggering the populate_node_registry schedule, then one run after it completes.
func TestSyncHistoryEndpoint(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("noderegistry", ``),
	)

	env.Maestro.Worker.RegisterWorkflow("populate_node_registry", func(ctx workflow.Context) error {
		return nil
	})

	tc := env.TemporalService.GetClient()
	ctx := context.Background()

	_, err := tc.ScheduleClient().Create(ctx, client.ScheduleOptions{
		ID: noderegistry.PopulateNodeRegistryScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: 24 * time.Hour}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        noderegistry.PopulateNodeRegistryScheduleID,
			Workflow:  noderegistry.PopulateNodeRegistryWorkflowType,
			TaskQueue: env.Maestro.Worker.TaskQueue(),
		},
		Paused: true,
	})
	if err != nil {
		t.Fatalf("failed to create schedule: %v", err)
	}

	getRuns := func() []interface{} {
		url := fmt.Sprintf("%s/api/v0/noderegistry/sync/history", env.ServerURL)
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if reqErr != nil {
			t.Fatalf("failed to create request: %v", reqErr)
		}
		resp, doErr := http.DefaultClient.Do(req)
		if doErr != nil {
			t.Fatalf("request failed: %v", doErr)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200, got %d", resp.StatusCode)
		}
		body, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			t.Fatalf("failed to read body: %v", readErr)
		}
		var parsed map[string]interface{}
		if jsonErr := json.Unmarshal(body, &parsed); jsonErr != nil {
			t.Fatalf("failed to parse response: %v", jsonErr)
		}
		runs, _ := parsed["runs"].([]interface{})
		return runs
	}

	if runs := getRuns(); len(runs) != 0 {
		t.Fatalf("expected 0 runs before triggering schedule, got %d", len(runs))
	}

	run := temporaltest.TriggerScheduledWorkflowRun(t, ctx, tc, noderegistry.PopulateNodeRegistryScheduleID)
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("populate run failed: %v", err)
	}

	// Temporal visibility is eventually consistent: the workflow is complete but ListWorkflow
	// may not reflect it yet. Poll until the endpoint returns the run.
	var runs []interface{}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		runs = getRuns()
		if len(runs) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(runs) != 1 {
		t.Fatalf("expected 1 run after schedule trigger, got %d", len(runs))
	}
	runData, ok := runs[0].(map[string]interface{})
	if !ok {
		t.Fatal("run entry is not a JSON object")
	}
	if status, _ := runData["status"].(string); status != "WORKFLOW_EXECUTION_STATUS_COMPLETED" {
		t.Errorf("expected COMPLETED status, got %q", status)
	}
}

// TestWaitForNodeRegistryUpdateScheduleNotFound verifies that wait_for_noderegistry_update fails fast when the populate schedule does not exist.
func TestWaitForNodeRegistryUpdateScheduleNotFound(t *testing.T) {
	t.Parallel()

	testScript := `
def test_wait_no_schedule():
	noderegistry.wait_for_noderegistry_update()

wf = register_workflow(test_wait_no_schedule)
`

	env := NewTestEnvironment(t,
		WithModuleConfig("noderegistry", ``),
		WithScript("test_wait_no_schedule.star", testScript),
	)

	// Do NOT create the schedule - this simulates an environment where schedule_populate_node_registry is not created.

	wfRun := env.RunWorkflow("test_wait_no_schedule.star", "test_wait_no_schedule", nil)
	wfErr := wfRun.Get(context.Background(), nil)
	if wfErr == nil {
		t.Fatal("expected workflow to fail when schedule does not exist, but it succeeded")
	}
	if !strings.Contains(wfErr.Error(), "ScheduleNotFound") {
		t.Fatalf("expected ScheduleNotFound error, got: %v", wfErr)
	}

	// Verify workflow failed (not retrying indefinitely)
	execution, getErr := env.TemporalService.GetClient().DescribeWorkflowExecution(context.Background(), wfRun.GetID(), wfRun.GetRunID())
	if getErr != nil {
		t.Fatalf("failed to describe workflow execution: %v", getErr)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_FAILED {
		t.Fatalf("expected workflow to fail, got status: %s", execution.WorkflowExecutionInfo.Status)
	}
}
