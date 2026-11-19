// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// These tests mirror integration_slurm_test.go but exercise the dynamic
// module loading path. Each test creates its own tenant so that module
// instances don't collide. The UI rendering test is intentionally omitted —
// the dynamic loader does not register HTTP routes for dynamic-loaded tenants.

func newSlurmDynamicHandlerTestEnvironment(t *testing.T, tenantID string) (*TestEnvironment, string) {
	t.Helper()
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("metrics", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("featureflags", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`),
		WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5
disable_rate_limiter = true
skip_real_sync = true
`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`),
	)
	return env, env.CreateTestTenant(tenantID).String()
}

func TestSlurmDynamic_OnFailureUsesTenantRuntime(t *testing.T) {
	t.Parallel()

	env, tenantUUID := newSlurmDynamicHandlerTestEnvironment(t, "slurm-dynamic-on-failure")
	if err := env.AddScriptWithTenant("on_failure.star", `
def main_workflow(node):
    """Fail the workflow.

    Args:
        node: slurm.Node, the target node.
    """
    fail("main workflow failure")

def failure_handler(node, error=None, errors=None):
    """Handle a workflow failure.

    Args:
        node: slurm.Node, the target node.
        error: string, the most recent workflow error.
        errors: list[string], the workflow error history.
    """
    if errors == None or len(errors) == 0 or "main workflow failure" not in errors[0]:
        fail("failure handler did not receive the original error history")
    if len(errors) == 1 and (error == None or "main workflow failure" not in error):
        fail("failure handler did not receive the original error")
    fail("failure handler error")

register_workflow(main_workflow, on_failure=failure_handler)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("on_failure.star", "main_workflow", map[string]any{
		"node": map[string]any{
			"node_id": "test-node",
		},
	}, WithTenantUUID(tenantUUID))
	wfErr := run.Get(t.Context(), nil)
	if wfErr == nil {
		t.Fatal("expected workflow to fail")
	}

	for _, want := range []string{"failure handler error", "original error", "main workflow failure"} {
		if !strings.Contains(wfErr.Error(), want) {
			t.Errorf("workflow error %q does not contain %q", wfErr, want)
		}
	}
	if strings.Contains(wfErr.Error(), "unknown or unregistered type: slurm.Node") {
		t.Errorf("workflow error used the global runtime to parse the failure handler: %v", wfErr)
	}
}

func TestSlurmDynamic_OnCancelUsesTenantRuntime(t *testing.T) {
	t.Parallel()

	env, tenantUUID := newSlurmDynamicHandlerTestEnvironment(t, "slurm-dynamic-on-cancel")
	if err := env.AddScriptWithTenant("on_cancel.star", `
def main_workflow(node):
    """Wait for cancellation.

    Args:
        node: slurm.Node, the target node.
    """
    sleep("1h")

def cancel_handler(node):
    """Handle workflow cancellation.

    Args:
        node: slurm.Node, the target node.

    Returns:
        string: the target node ID.
    """
    return node.node_id

register_workflow(main_workflow, on_cancel=cancel_handler)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow("on_cancel.star", "main_workflow", map[string]any{
		"node": map[string]any{
			"node_id": "test-node",
		},
	}, WithTenantUUID(tenantUUID))
	if err := temporaltest.WaitForTimerStarted(t.Context(), env.TemporalService.GetClient(), run); err != nil {
		t.Fatalf("workflow did not start waiting for cancellation: %v", err)
	}
	if err := env.TemporalService.GetClient().CancelWorkflow(t.Context(), run.GetID(), run.GetRunID()); err != nil {
		t.Fatalf("failed to cancel workflow: %v", err)
	}
	if err := run.Get(t.Context(), nil); !temporal.IsCanceledError(err) {
		t.Fatalf("workflow error = %v, want cancellation", err)
	}

	encoded, err := env.TemporalService.GetClient().QueryWorkflow(
		t.Context(),
		run.GetID(),
		run.GetRunID(),
		"cancel_handler:"+scriptrt.WorkFlowQueryName,
		nil,
	)
	if err != nil {
		t.Fatalf("failed to query on_cancel result: %v", err)
	}
	var nodeID string
	if err := encoded.Get(&nodeID); err != nil {
		t.Fatalf("failed to decode on_cancel result: %v", err)
	}
	if nodeID != "test-node" {
		t.Errorf("on_cancel result = %q, want %q", nodeID, "test-node")
	}
}

func TestSlurmDynamic_WaitForNodeState(t *testing.T) {
	t.Parallel()

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`

	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	testScript := `
def retry_wait(node_id):
    """Continue waiting after verifying the callback receives the node ID."""
    testing.assert(node_id, "test-node-1")
    return True

def wait_for_idle():
    """Wait for test-node-1 to become IDLE."""
    slurm.wait_for_node_state(
        "test-node-1",
        ["IDLE", "ALLOCATED"],
        ["DOWN"],
        timeout = "250ms",
        retry_timeout_fn = retry_wait,
    )
    node = slurm.get_node_by_key("test-node-1", wait_for_sync=False)
    testing.assert(node.scontrol_state[0], "IDLE")

register_workflow(wait_for_idle)
`

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("metrics", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("featureflags", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5
disable_rate_limiter = true
skip_real_sync = true
`),
		WithModuleConfig("ssh", sshConfig),
	)

	tu := env.CreateTestTenant("slurm-dynamic-wait").String()
	if err := env.AddScriptWithTenant("wait_for_idle.star", testScript, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	_, err := env.Pool.Exec(context.Background(), `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, reason, stale, updated_at)
		VALUES (@tenant_uuid, 'cluster1', 'test-node-1', ARRAY['DOWN'], 'testing', false, now());
	`, pgx.NamedArgs{"tenant_uuid": tu})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	workflowRun := env.RunWorkflow("wait_for_idle.star", "wait_for_idle", nil, WithTenantUUID(tu))

	time.Sleep(2 * time.Second)
	_, err = env.Pool.Exec(context.Background(), `
		UPDATE slurm_nodes
		SET scontrol_state = ARRAY['IDLE']
		WHERE tenant_uuid = @tenant_uuid AND cluster_id = 'cluster1' AND node_id = 'test-node-1';
	`, pgx.NamedArgs{"tenant_uuid": tu})
	if err != nil {
		t.Fatalf("failed to update node state: %v", err)
	}

	if err := workflowRun.Get(context.Background(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	execution, descErr := env.TemporalService.GetClient().DescribeWorkflowExecution(context.Background(), workflowRun.GetID(), workflowRun.GetRunID())
	if descErr != nil {
		t.Fatalf("failed to describe workflow execution: %v", descErr)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("workflow did not complete successfully (status: %s)", execution.WorkflowExecutionInfo.Status)
	}
}

func TestSlurmDynamic_GetNodeByKey_NodeNotFound(t *testing.T) {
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
breakfix_batch_size = 5
disable_rate_limiter = true
skip_real_sync = true
`

	t.Run("use_result captures not-found as error", func(t *testing.T) {
		t.Parallel()

		env := NewTestEnvironment(t,
			WithDynamicModuleLoading(),
			WithModuleConfig("testing", ``),
			WithModuleConfig("metrics", ``),
			WithModuleConfig("noderegistry", ``),
			WithModuleConfig("featureflags", ``),
			WithModuleConfig("history", ``),
			WithModuleConfig("command", commandConfig),
			WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
			WithModuleConfig("slurm", slurmConfig),
			WithModuleConfig("ssh", sshConfig),
		)

		tu := env.CreateTestTenant("slurm-dynamic-not-found-use-result").String()
		if err := env.AddScriptWithTenant("test_not_found_use_result.star", `
def test_node_not_found():
    result = slurm.get_node_by_key("nonexistent-node", wait_for_sync = False, maestro = {"use_result": True})
    testing.assert(True, result.is_err())
register_workflow(test_node_not_found)
`, tu); err != nil {
			t.Fatalf("failed to add script: %v", err)
		}

		wfRun := env.RunWorkflow("test_not_found_use_result.star", "test_node_not_found", nil, WithTenantUUID(tu))
		if err := wfRun.Get(context.Background(), nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
	})

	t.Run("fails immediately without retrying", func(t *testing.T) {
		t.Parallel()

		env := NewTestEnvironment(t,
			WithDynamicModuleLoading(),
			WithModuleConfig("testing", ``),
			WithModuleConfig("metrics", ``),
			WithModuleConfig("noderegistry", ``),
			WithModuleConfig("featureflags", ``),
			WithModuleConfig("history", ``),
			WithModuleConfig("command", commandConfig),
			WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
			WithModuleConfig("slurm", slurmConfig),
			WithModuleConfig("ssh", sshConfig),
		)

		tu := env.CreateTestTenant("slurm-dynamic-not-found-no-result").String()
		if err := env.AddScriptWithTenant("test_not_found_no_result.star", `
def test_node_not_found():
    node = slurm.get_node_by_key("nonexistent-node", wait_for_sync = False)
register_workflow(test_node_not_found)
`, tu); err != nil {
			t.Fatalf("failed to add script: %v", err)
		}

		wfRun := env.RunWorkflow("test_not_found_no_result.star", "test_node_not_found", nil, WithTenantUUID(tu))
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

func TestSlurmDynamic_GetNodes(t *testing.T) {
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
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("metrics", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("featureflags", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5
disable_rate_limiter = true
skip_real_sync = true
`),
		WithModuleConfig("ssh", sshConfig),
	)

	tu := env.CreateTestTenant("slurm-dynamic-get-nodes").String()
	if err := env.AddScriptWithTenant("test_get_nodes.star", script, tu); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	_, err := env.Pool.Exec(context.Background(), `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, reason, stale, updated_at, reason_changed_at)
		VALUES (@tenant_uuid, 'cluster1', 'test-node-1', ARRAY['DOWN'], 'gpu', false, now(), now()),
		       (@tenant_uuid, 'cluster1', 'test-node-2', ARRAY['DOWN'], 'gpu', false, now(), now()),
		       (@tenant_uuid, 'cluster1', 'test-node-3', ARRAY['DOWN'], 'gpu', false, now(), now()),
		       (@tenant_uuid, 'cluster1', 'test-node-4', ARRAY['DOWN'], 'gpu', false, now(), now()),
		       (@tenant_uuid, 'cluster1', 'test-node-5', ARRAY['DOWN'], 'gpu', false, now(), now());
	`, pgx.NamedArgs{"tenant_uuid": tu})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	wfRun := env.RunWorkflow("test_get_nodes.star", "test_get_nodes", nil, WithTenantUUID(tu))
	if err := wfRun.Get(context.Background(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestSlurmDynamic_WriteTopologyToDBActivityUsesDynamicDispatcher(t *testing.T) {
	t.Parallel()

	const workflowName = "test_slurm_write_topology_dynamic_dispatcher"

	sshConfig := `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`
	commandConfig := `execution_method = "ssh"
default_timeout = "1m"`

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("metrics", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("featureflags", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("command", commandConfig),
		WithModuleConfig("artifacts", `remote_binary_dir = "/tmp/maestro_test/binaries"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5
disable_rate_limiter = true
skip_real_sync = true
`),
		WithModuleConfig("ssh", sshConfig),
		WithSetupEnvBeforeWorkerStartHook(func(env *TestEnvironment) error {
			env.TemporalWorker.RegisterWorkflow(workflowName, func(ctx workflow.Context, top topology.Topology) error {
				activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
					StartToCloseTimeout: 30 * time.Second,
					RetryPolicy: &temporal.RetryPolicy{
						MaximumAttempts: 1,
					},
				})
				return workflow.ExecuteActivity(activityCtx, "slurm/write_topology_to_db", top).Get(activityCtx, nil)
			})
			return nil
		}),
	)

	const tenantID = "slurm-dynamic-write-topology"
	tu := env.CreateTestTenant(tenantID).String()
	block := topology.NewBlock(0, "block001", "nvl72011-T[01-02]", []string{"nvl72011-T01", "nvl72011-T02"})
	top := topology.Topology{Blocks: []*topology.Block{block}}

	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tu)
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenantID)
	workflowRun, err := env.TenantWorkflowExecutor.Execute(
		ctx,
		env.TemporalService.GetClient(),
		workflowexec.TenantStartRequest{
			ID: workflowexec.LogicalID("test-slurm-write-topology-dynamic-" + tu),
			Options: client.StartWorkflowOptions{
				TaskQueue:          env.TemporalWorker.TaskQueue(),
				WorkflowRunTimeout: 30 * time.Second,
				RetryPolicy: &temporal.RetryPolicy{
					MaximumAttempts: 1,
				},
			},
		},
		workflowName,
		top,
	)
	if err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}
	if err := workflowRun.Get(context.Background(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	var blockCount int
	if err := env.Pool.QueryRow(context.Background(), `
		SELECT COUNT(*)
		FROM slurm_topology_blocks
		WHERE tenant_uuid = @tenant_uuid
			AND cluster_id = @cluster_id
			AND name = @name
			AND pattern = @pattern`,
		pgx.NamedArgs{
			"tenant_uuid": tu,
			"cluster_id":  "cluster1",
			"name":        "block001",
			"pattern":     "nvl72011-T[01-02]",
		},
	).Scan(&blockCount); err != nil {
		t.Fatalf("failed to count topology blocks: %v", err)
	}
	if blockCount != 1 {
		t.Fatalf("topology block count = %d, want 1", blockCount)
	}
}
