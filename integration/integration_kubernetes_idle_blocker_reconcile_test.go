// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/k3s"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/kubernetes"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func TestIdleBlockerReconcileViaSync(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()

	script := `
def release_idle_blocker(cluster_name, node_name):
    """Releases the idle-blocker pod on a node via delete_idle_blocker_pod.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    kubernetes.delete_idle_blocker_pod(cluster_name, node_name)

release_idle_blocker_wf = register_workflow(release_idle_blocker)
`

	k3sSim, err := k3s.NewK3s(ctx, t)
	if err != nil {
		t.Fatalf("couldn't create k3s cluster: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript("idle_blocker_reconcile_test.star", script),
		WithSimulator("k3s", k3sSim),
	)
	triggerIdleBlockerSync(t, ctx, env)

	acts := kubernetes.NewActivities(k3sSim.KubeConfigPath)
	clientset, err := acts.ClientsetForContext(k3sSim.ClusterName())
	if err != nil {
		t.Fatalf("couldn't get clientset: %v", err)
	}

	podList, err := clientset.CoreV1().Pods("default").List(ctx, metaV1.ListOptions{
		LabelSelector: "maestro.nvidia.com/idle-blocker=true",
	})
	if err != nil {
		t.Fatalf("couldn't list idle-blocker pods: %v", err)
	}
	if len(podList.Items) == 0 {
		t.Fatal("expected idle-blocker pod after sync reconcile, found none")
	}
	podName := podList.Items[0].Name

	if deleteErr := clientset.CoreV1().Pods("default").Delete(ctx, podName, metaV1.DeleteOptions{}); deleteErr != nil {
		t.Fatalf("couldn't delete idle-blocker pod out-of-band: %v", deleteErr)
	}

	triggerIdleBlockerSync(t, ctx, env)

	podList, err = clientset.CoreV1().Pods("default").List(ctx, metaV1.ListOptions{
		LabelSelector: "maestro.nvidia.com/idle-blocker=true",
	})
	if err != nil {
		t.Fatalf("couldn't list idle-blocker pods after recreate sync: %v", err)
	}
	if len(podList.Items) == 0 {
		t.Fatal("expected idle-blocker pod to be recreated by reconcile, found none")
	}

	run := env.RunWorkflow("idle_blocker_reconcile_test.star", "release_idle_blocker", map[string]string{
		"cluster_name": k3sSim.ClusterName(),
		"node_name":    k3sSim.NodeName(),
	})
	if getErr := run.Get(ctx, nil); getErr != nil {
		t.Fatalf("release idle-blocker workflow failed: %v", getErr)
	}

	triggerIdleBlockerSync(t, ctx, env)

	podList, err = clientset.CoreV1().Pods("default").List(ctx, metaV1.ListOptions{
		LabelSelector: "maestro.nvidia.com/idle-blocker=true",
	})
	if err != nil {
		t.Fatalf("couldn't list idle-blocker pods after release sync: %v", err)
	}
	if len(podList.Items) != 0 {
		names := make([]string, 0, len(podList.Items))
		for _, pod := range podList.Items {
			names = append(names, pod.Name)
		}
		t.Fatalf("expected no idle-blocker pods after release, found: %s", strings.Join(names, ", "))
	}
}

func triggerIdleBlockerSync(t *testing.T, ctx context.Context, env *TestEnvironment) {
	t.Helper()

	scheduledWorkflow := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), kubernetes.SyncNodesScheduleID)
	if err := scheduledWorkflow.Get(ctx, nil); err != nil {
		t.Fatalf("couldn't run scheduled sync workflow %s: %v", kubernetes.SyncNodesScheduleID, err)
	}
}
