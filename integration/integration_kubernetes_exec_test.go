// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/k3s"
)

func TestKubernetesExec(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()

	script := `
def test_run_pod(cluster_name, node_name):
    """Exercises core run_pod functionality: echo, exit codes, multiline, env vars, and timeout-not-triggered.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    # Basic echo with args
    result = kubernetes.run_pod(
        cluster_name, "default", node_name,
        "echo", args=["hello", "from", "maestro"],
    )
    if result.exit_code != 0:
        fail("echo: expected exit code 0, got " + str(result.exit_code))
    if "hello from maestro" not in result.logs:
        fail("echo: expected 'hello from maestro' in logs, got: " + result.logs)

    # Non-zero exit code
    result = kubernetes.run_pod(
        cluster_name, "default", node_name, "exit 42",
    )
    if result.exit_code != 42:
        fail("exit code: expected 42, got " + str(result.exit_code))

    # Multiline output
    result = kubernetes.run_pod(
        cluster_name, "default", node_name,
        "echo line1; echo line2; echo line3",
    )
    if result.exit_code != 0:
        fail("multiline: expected exit code 0, got " + str(result.exit_code))
    for line in ["line1", "line2", "line3"]:
        if line not in result.logs:
            fail("multiline: expected '" + line + "' in logs")

    # Environment variables
    result = kubernetes.run_pod(
        cluster_name, "default", node_name,
        "echo $MY_VAR $ANOTHER_VAR",
        env={"MY_VAR": "hello", "ANOTHER_VAR": "world"},
    )
    if result.exit_code != 0:
        fail("env: expected exit code 0, got " + str(result.exit_code))
    if "hello" not in result.logs or "world" not in result.logs:
        fail("env: expected 'hello world' in logs, got: " + result.logs)

def test_timeout(cluster_name, node_name):
    """Verifies that command timeout produces the correct error.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    kubernetes.run_pod(
        cluster_name, "default", node_name,
        "sleep 30", timeout="2s",
    )

def test_session_pod(cluster_name, node_name):
    """Tests session pod lifecycle: create, exec, describe, list, and delete.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    pod = kubernetes.create_pod(
        "session", cluster_name, "default", node_name,
        env={"MY_VAR": "hello", "ANOTHER_VAR": "world"},
    )
    if "maestro-session-session-" not in pod.pod_name:
        fail("expected pod_name to contain 'maestro-session-session-', got: " + pod.pod_name)

    # Basic echo
    result = kubernetes.exec_in_pod(pod, "echo hello")
    if result.exit_code != 0:
        fail("echo: expected exit code 0, got " + str(result.exit_code))
    if "hello" not in result.stdout:
        fail("echo: expected 'hello' in stdout, got: " + result.stdout)

    # Non-zero exit code
    result = kubernetes.exec_in_pod(pod, "exit 42")
    if result.exit_code != 42:
        fail("exit code: expected 42, got " + str(result.exit_code))

    # Multiline output
    result = kubernetes.exec_in_pod(pod, "echo line1; echo line2; echo line3")
    for line in ["line1", "line2", "line3"]:
        if line not in result.stdout:
            fail("multiline: expected '" + line + "' in stdout")

    # Stderr
    result = kubernetes.exec_in_pod(pod, "echo oops >&2")
    if "oops" not in result.stderr:
        fail("stderr: expected 'oops', got: " + result.stderr)

    # Environment variables from create_pod
    result = kubernetes.exec_in_pod(pod, "echo $MY_VAR $ANOTHER_VAR")
    if "hello" not in result.stdout or "world" not in result.stdout:
        fail("env: expected 'hello world' in stdout, got: " + result.stdout)

    # Shared filesystem state across execs
    kubernetes.exec_in_pod(pod, "echo 'persistent' > /tmp/testfile")
    result = kubernetes.exec_in_pod(pod, "cat /tmp/testfile")
    if "persistent" not in result.stdout:
        fail("shared state: expected 'persistent', got: " + result.stdout)

    # describe_pod
    details = kubernetes.describe_pod(pod)
    if details.phase != "Running":
        fail("describe: expected phase Running, got " + details.phase)
    if details.node_name != node_name:
        fail("describe: expected node " + node_name + ", got " + details.node_name)

    # list_node_pods
    pods = kubernetes.list_node_pods(cluster_name, "default", node_name)
    found = False
    for p in pods.pods:
        if p.name == pod.pod_name:
            found = True
    if not found:
        fail("list_node_pods: created pod not found in listing")

    # list_pods: create_pod labels its pod with the session name
    pods = kubernetes.list_pods("default", label_selector="maestro.nvidia.com/session=session")
    found = False
    for p in pods.pods:
        if p.name == pod.pod_name:
            found = True
            if p.labels["maestro.nvidia.com/session"] != "session":
                fail("list_pods: expected session label on pod, got " + str(p.labels))
    if not found:
        fail("list_pods: created pod not found in listing")

    pods = kubernetes.list_pods("default", label_selector="maestro.nvidia.com/session=no-such-session")
    if len(pods.pods) != 0:
        fail("list_pods: expected no pods for unmatched selector, got " + str(len(pods.pods)))

    # Optional node filter
    pods = kubernetes.list_pods("default", label_selector="maestro.nvidia.com/session=session", node=node_name)
    found = False
    for p in pods.pods:
        if p.name == pod.pod_name:
            found = True
    if not found:
        fail("list_pods: created pod not found with node filter")

    pods = kubernetes.list_pods("default", label_selector="maestro.nvidia.com/session=session", node="no-such-node")
    if len(pods.pods) != 0:
        fail("list_pods: expected no pods for unmatched node, got " + str(len(pods.pods)))

    # Node filter alone, no label
    pods = kubernetes.list_pods("default", node=node_name)
    found = False
    for p in pods.pods:
        if p.name == pod.pod_name:
            found = True
    if not found:
        fail("list_pods: created pod not found with node-only filter")

    # Limit caps the result
    pods = kubernetes.list_pods("default", label_selector="maestro.nvidia.com/session=session", limit=1)
    if len(pods.pods) != 1:
        fail("list_pods: expected exactly one pod with limit=1, got " + str(len(pods.pods)))

    # No filters lists the whole namespace
    pods = kubernetes.list_pods("default")
    found = False
    for p in pods.pods:
        if p.name == pod.pod_name:
            found = True
    if not found:
        fail("list_pods: created pod not found with no filters")

    # Delete and verify idempotent delete
    kubernetes.delete_pod(pod)
    kubernetes.delete_pod(pod)

def test_exec_exceeds_pod_lifetime(cluster_name, node_name):
    """Exec timeout exceeding pod's remaining lifetime should fail immediately.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    pod = kubernetes.create_pod("ttl-test", cluster_name, "default", node_name, ttl="3s")
    kubernetes.exec_in_pod(pod, "sleep 30", timeout="30s")

def test_node_conditions(cluster_name, node_name):
    """Verifies get_node and list_nodes expose NodeConditions.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    node = kubernetes.get_node(cluster_name, node_name)
    if node.name != node_name:
        fail("get_node: expected name " + node_name + ", got " + node.name)
    if len(node.conditions) == 0:
        fail("get_node: expected at least one condition")

    found_ready = False
    for cond in node.conditions:
        if cond.type == "Ready":
            found_ready = True
    if not found_ready:
        fail("get_node: expected Ready condition")

    nodes = kubernetes.list_nodes(cluster_name)
    found_node = False
    for n in nodes.nodes:
        if n.name == node_name:
            found_node = True
            if len(n.conditions) == 0:
                fail("list_nodes: expected conditions on node " + node_name)
    if not found_node:
        fail("list_nodes: node " + node_name + " not found")

def test_idle_blocker_pod(cluster_name, node_name):
    """Tests idle-blocker pod lifecycle: create, list, and delete.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    pod = kubernetes.create_idle_blocker_pod(cluster_name, node_name)
    if "maestro-idle-blocker-" not in pod.pod_name:
        fail("expected pod_name to contain 'maestro-idle-blocker-', got: " + pod.pod_name)

    pods = kubernetes.list_idle_blocker_pods(cluster_name, node_name)
    found = False
    for p in pods.pods:
        if p.name == pod.pod_name:
            found = True
            if p.phase != "Running":
                fail("expected idle-blocker pod phase Running, got " + p.phase)
    if not found:
        fail("list_idle_blocker_pods: created pod not found")

    # Idempotent create returns the same pod
    pod2 = kubernetes.create_idle_blocker_pod(cluster_name, node_name)
    if pod2.pod_name != pod.pod_name:
        fail("idempotent create: expected same pod name, got " + pod2.pod_name)

    kubernetes.delete_idle_blocker_pod(cluster_name, node_name)
    kubernetes.delete_idle_blocker_pod(cluster_name, node_name)

test_run_pod_wf = register_workflow(test_run_pod)
test_timeout_wf = register_workflow(test_timeout)
test_session_pod_wf = register_workflow(test_session_pod)
test_exec_exceeds_pod_lifetime_wf = register_workflow(test_exec_exceeds_pod_lifetime)
test_node_conditions_wf = register_workflow(test_node_conditions)
test_idle_blocker_pod_wf = register_workflow(test_idle_blocker_pod)
`
	scriptName := "kubernetes_exec_test.star"
	k3sSim, err := k3s.NewK3s(ctx, t)
	if err != nil {
		t.Fatalf("couldn't create k3s cluster: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("k3s", k3sSim),
	)

	t.Run("RunPod", func(t *testing.T) {
		run := env.RunWorkflow(scriptName, "test_run_pod", map[string]string{
			"cluster_name": k3sSim.ClusterName(),
			"node_name":    k3sSim.NodeName(),
		})

		if err := run.Get(ctx, nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
	})

	t.Run("Timeout", func(t *testing.T) {
		run := env.RunWorkflow(scriptName, "test_timeout", map[string]string{
			"cluster_name": k3sSim.ClusterName(),
			"node_name":    k3sSim.NodeName(),
		})

		err := run.Get(ctx, nil)
		if err == nil {
			t.Fatal("expected timeout error, but workflow succeeded")
		}

		if !strings.Contains(err.Error(), "timeout") {
			t.Fatalf("expected error to contain 'timeout', got: %v", err)
		}

		if !strings.Contains(err.Error(), "2s") {
			t.Fatalf("expected error to contain timeout duration '2s', got: %v", err)
		}

		if !strings.Contains(err.Error(), "KubernetesUserTimeoutError") {
			t.Fatalf("expected error type 'KubernetesUserTimeoutError', got: %v", err)
		}

		t.Logf("Got expected timeout error: %v", err)
	})

	t.Run("SessionPod", func(t *testing.T) {
		run := env.RunWorkflow(scriptName, "test_session_pod", map[string]string{
			"cluster_name": k3sSim.ClusterName(),
			"node_name":    k3sSim.NodeName(),
		})

		if err := run.Get(ctx, nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
	})

	t.Run("ExecExceedsPodLifetime", func(t *testing.T) {
		run := env.RunWorkflow(scriptName, "test_exec_exceeds_pod_lifetime", map[string]string{
			"cluster_name": k3sSim.ClusterName(),
			"node_name":    k3sSim.NodeName(),
		})

		err := run.Get(ctx, nil)
		if err == nil {
			t.Fatal("expected error, but workflow succeeded")
		}

		if !strings.Contains(err.Error(), "KubernetesExecTimeoutExceedsPodLifetime") {
			t.Fatalf("expected KubernetesExecTimeoutExceedsPodLifetime error, got: %v", err)
		}
	})

	t.Run("NodeConditions", func(t *testing.T) {
		run := env.RunWorkflow(scriptName, "test_node_conditions", map[string]string{
			"cluster_name": k3sSim.ClusterName(),
			"node_name":    k3sSim.NodeName(),
		})

		if err := run.Get(ctx, nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
	})

	t.Run("IdleBlockerPod", func(t *testing.T) {
		run := env.RunWorkflow(scriptName, "test_idle_blocker_pod", map[string]string{
			"cluster_name": k3sSim.ClusterName(),
			"node_name":    k3sSim.NodeName(),
		})

		if err := run.Get(ctx, nil); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
	})
}
