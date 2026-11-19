// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
)

func TestSlurmUIRendering(t *testing.T) {
	t.Parallel()

	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5`),
		WithModuleConfig("ssh", sshConfig),
	)

	// Insert test data
	_, err := env.Pool.Exec(context.Background(), `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at)
		VALUES ('cluster1', 'test-node-1', ARRAY['ALLOCATED'], 'None', false, now()),
		       ('cluster1', 'test-node-2', ARRAY['IDLE'], 'None', false, now());

		INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, flags, updated_at)
		VALUES ('cluster1', 'test-resv-1', now(), now() + interval '1 hour', ARRAY['test'], now()),
		       ('cluster1', 'test-resv-2', now(), now() + interval '1 hour', ARRAY['test'], now());

		INSERT INTO slurm_partitions (cluster_id, name, updated_at)
		VALUES ('cluster1', 'test-part-1', now()),
		       ('cluster1', 'test-part-2', now());

		INSERT INTO slurm_nodes_reservations (cluster_id, node_id, reservation_name, updated_at)
		VALUES ('cluster1', 'test-node-1', 'test-resv-1', now()),
		       ('cluster1', 'test-node-2', 'test-resv-2', now());

		INSERT INTO slurm_nodes_partitions (cluster_id, node_id, partition_name, updated_at)
		VALUES ('cluster1', 'test-node-1', 'test-part-1', now()),
		       ('cluster1', 'test-node-2', 'test-part-2', now());
	`)
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	// Make request to UI endpoint
	resp, err := http.Get(fmt.Sprintf("%s/slurm/nodes", env.ServerURL))
	if err != nil {
		t.Fatalf("failed to make HTTP request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status code %d, got %d", http.StatusOK, resp.StatusCode)
	}

	// Read and verify response body
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read response body: %v", err)
	}
	bodyStr := string(body)

	// Verify page contains expected elements based on current slurm_overview.html template
	expectedElements := []string{
		// Page title
		"Slurm Overview",

		"cluster1",

		// Node IDs
		"test-node-1",
		"test-node-2",

		// Node states with styling
		"ALLOCATED",
		"IDLE",

		// Reservations
		"test-resv-1",
		"test-resv-2",

		// Partitions
		"test-part-1",
		"test-part-2",

		// Last updated timestamp format
		"Last updated:",
	}

	for _, expected := range expectedElements {
		if !strings.Contains(bodyStr, expected) {
			t.Fatalf("response body does not contain expected element: %s", expected)
		}
	}
}

func TestWaitForNodeState(t *testing.T) {
	t.Parallel()

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`

	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	// Define a test script that uses wait_for_node_state
	testScript := `
def wait_for_idle():
    """Wait for test-node-1 to become IDLE."""
    slurm.wait_for_node_state("test-node-1", ["IDLE", "ALLOCATED"], ["DOWN"])
    node = slurm.get_node_by_key("test-node-1", wait_for_sync=False)
    testing.assert(node.scontrol_state[0], "IDLE")

register_workflow(wait_for_idle)
`

	env := NewTestEnvironment(t,
		WithScript("wait_for_idle.star", testScript),
		WithModuleConfig("history", ``),
		WithModuleConfig("testing", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5`),
		WithModuleConfig("ssh", sshConfig),
	)

	// Insert initial node state (not IDLE)
	_, err := env.Pool.Exec(context.Background(), `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at)
		VALUES ('cluster1', 'test-node-1', ARRAY['DOWN'], 'testing', false, now());
	`)
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	// Start the workflow and wait for completion
	workflowRun := env.RunWorkflow("wait_for_idle.star", "wait_for_idle", nil)

	// Update node state to IDLE after a short delay
	time.Sleep(2 * time.Second)
	_, err = env.Pool.Exec(context.Background(), `
		UPDATE slurm_nodes
		SET scontrol_state = ARRAY['IDLE']
		WHERE cluster_id = 'cluster1' AND node_id = 'test-node-1';
	`)
	if err != nil {
		t.Fatalf("failed to update node state: %v", err)
	}

	// Wait for workflow to complete
	err = workflowRun.Get(context.Background(), nil)
	if err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	// Verify workflow completed successfully
	execution, err := env.TemporalService.GetClient().DescribeWorkflowExecution(context.Background(), workflowRun.GetID(), workflowRun.GetRunID())
	if err != nil {
		t.Fatalf("failed to describe workflow execution: %v", err)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("workflow did not complete successfully (status: %s)", execution.WorkflowExecutionInfo.Status)
	}
}

func TestGetNodeByKey_NodeNotFound(t *testing.T) {
	t.Parallel()

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`
	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`
	slurmConfig := `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5`

	// use_result: script should receive is_err() = true and the workflow completes normally.
	t.Run("use_result captures not-found as error", func(t *testing.T) {
		t.Parallel()

		env := NewTestEnvironment(t,
			WithModuleConfig("testing", ``),
			WithModuleConfig("history", ``),
			WithModuleConfig("noderegistry", ``),
			WithModuleConfig("command", commandConfig),
			WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
			WithModuleConfig("slurm", slurmConfig),
			WithModuleConfig("ssh", sshConfig),
			WithScript("test_not_found_use_result.star", `
def test_node_not_found():
    result = slurm.get_node_by_key("nonexistent-node", wait_for_sync = False, maestro = {"use_result": True})
    testing.assert(True, result.is_err())
register_workflow(test_node_not_found)
`),
		)

		wfRun := env.RunWorkflow("test_not_found_use_result.star", "test_node_not_found", nil)
		if err := wfRun.Get(context.Background(), nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
	})

	// Without use_result: the workflow should fail immediately with a non-retryable error
	// rather than entering a retry loop (the original bug caused multi-hour runtimes).
	t.Run("fails immediately without retrying", func(t *testing.T) {
		t.Parallel()

		env := NewTestEnvironment(t,
			WithModuleConfig("testing", ``),
			WithModuleConfig("history", ``),
			WithModuleConfig("noderegistry", ``),
			WithModuleConfig("command", commandConfig),
			WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
			WithModuleConfig("slurm", slurmConfig),
			WithModuleConfig("ssh", sshConfig),
			WithScript("test_not_found_no_result.star", `
def test_node_not_found():
    node = slurm.get_node_by_key("nonexistent-node", wait_for_sync = False)
register_workflow(test_node_not_found)
`),
		)

		wfRun := env.RunWorkflow("test_not_found_no_result.star", "test_node_not_found", nil)
		wfErr := wfRun.Get(context.Background(), nil)
		if wfErr == nil {
			t.Fatal("expected workflow to fail for non-existent node")
		}
		if !strings.Contains(wfErr.Error(), "node not found in slurm") {
			t.Errorf("expected 'node not found in slurm' in error, got: %v", wfErr)
		}

		execution, err := env.TemporalService.GetClient().DescribeWorkflowExecution(context.Background(), wfRun.GetID(), wfRun.GetRunID())
		if err != nil {
			t.Fatalf("failed to describe workflow: %v", err)
		}
		if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_FAILED {
			t.Errorf("expected FAILED status, got: %s", execution.WorkflowExecutionInfo.Status)
		}
	})
}

func TestGetNodes(t *testing.T) {
	t.Parallel()

	script := `
def test_get_nodes():
	node_ids = []
	for node in slurm.get_nodes(wait_for_sync=False):
		node_ids.append(node.node_id)

	testing.assert(node_ids, ["test-node-1", "test-node-2", "test-node-3", "test-node-4", "test-node-5"])

wf = register_workflow(test_get_nodes)
`

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`

	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	env := NewTestEnvironment(t,
		WithScript("test_get_nodes.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5
`),
		WithModuleConfig("ssh", sshConfig),
	)

	// Insert test data
	_, err := env.Pool.Exec(context.Background(), `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at, reason_changed_at)
		VALUES ('cluster1', 'test-node-1', ARRAY['DOWN'], 'gpu', false, now(), now()),
		       ('cluster1', 'test-node-2', ARRAY['DOWN'], 'gpu', false, now(), now()),
		       ('cluster1', 'test-node-3', ARRAY['DOWN'], 'gpu', false, now(), now()),
		       ('cluster1', 'test-node-4', ARRAY['DOWN'], 'gpu', false, now(), now()),
		       ('cluster1', 'test-node-5', ARRAY['DOWN'], 'gpu', false, now(), now());
	`)
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	wfRun := env.RunWorkflow("test_get_nodes.star", "test_get_nodes", nil)
	if err := wfRun.Get(context.Background(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}
