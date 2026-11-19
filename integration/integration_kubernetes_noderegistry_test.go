// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sclient "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/kwok"
	k8smod "github.com/dsx-ai-factory/remediation-orchestrator/modules/kubernetes"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func TestKubernetesPopulateNodeRegistry(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	kwokCluster, err := kwok.NewKwokSingleCluster(t)
	if err != nil {
		t.Fatalf("couldn't create kwok clusters: %v", err)
	}

	env := NewTestEnvironment(t,
		WithSimulator("kwok", kwokCluster),
		WithModuleConfig("noderegistry", ""),
		WithModuleConfig("syncnoderegistry", `
sync_interval = "5m"
populator = "kubernetes"
`),
	)

	clusterName := "kwok-cluster-0"
	expectedNodes, err := listKwokNodeUIDs(kwokCluster.KubeConfigPath, clusterName)
	if err != nil {
		t.Fatalf("couldn't list kwok nodes: %v", err)
	}
	if len(expectedNodes) == 0 {
		t.Fatal("expected kwok nodes in cluster")
	}

	// Sync cluster-0 before populate so kubernetes activities have listed nodes from a
	// ready cluster. Multi-cluster KWOK simulators use identical hostnames per cluster;
	// this test uses a single cluster to avoid cross-cluster ambiguity.
	k8sSync, err := env.TemporalService.GetClient().ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			ID:        "test-k8s-sync-noderegistry-" + uuid.NewString(),
			TaskQueue: env.TemporalWorker.TaskQueue(),
		},
		k8smod.SyncNodesAndTriggerWorkflowsName,
		k8smod.SyncNodesAndTriggerArgs{ClusterName: clusterName},
	)
	if err != nil {
		t.Fatalf("failed to start kubernetes sync workflow: %v", err)
	}
	var k8sResult k8smod.SyncNodesAndTriggerResult
	if syncErr := k8sSync.Get(ctx, &k8sResult); syncErr != nil {
		t.Fatalf("kubernetes sync failed: %v", syncErr)
	}
	if k8sResult.NumNodes != len(expectedNodes) {
		t.Fatalf("kubernetes sync got %d nodes, want %d", k8sResult.NumNodes, len(expectedNodes))
	}

	populateWorkflow := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), noderegistry.PopulateNodeRegistryScheduleID)
	if populateErr := populateWorkflow.Get(ctx, nil); populateErr != nil {
		t.Fatalf("populate_node_registry failed: %v", populateErr)
	}

	rows, err := env.Pool.Query(ctx, `
		SELECT
			dn.datacenter_node_id,
			dn.hostname,
			dn.cluster_id,
			dn.sync_status,
			COALESCE(dni.system_node_id, '') AS kubernetes_node_id
		FROM datacenter_nodes dn
		LEFT JOIN datacenter_node_identifiers dni
			ON dn.datacenter_node_id = dni.datacenter_node_id
			AND dni.system_name = 'kubernetes'
		WHERE dn.cluster_id = $1
		ORDER BY dn.hostname
	`, clusterName)
	if err != nil {
		t.Fatalf("failed to query datacenter_nodes: %v", err)
	}
	defer rows.Close()

	type actualNode struct {
		datacenterNodeID string
		hostname         string
		clusterID        string
		syncStatus       string
		kubernetesNodeID string
	}

	actualByHostname := map[string]actualNode{}
	for rows.Next() {
		var node actualNode
		if scanErr := rows.Scan(&node.datacenterNodeID, &node.hostname, &node.clusterID, &node.syncStatus, &node.kubernetesNodeID); scanErr != nil {
			t.Fatalf("failed to scan datacenter_nodes row: %v", scanErr)
		}
		actualByHostname[node.hostname] = node
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("error iterating datacenter_nodes rows: %v", err)
	}

	if len(actualByHostname) != len(expectedNodes) {
		t.Fatalf("got %d noderegistry nodes, want %d", len(actualByHostname), len(expectedNodes))
	}

	for hostname, uid := range expectedNodes {
		actual, ok := actualByHostname[hostname]
		if !ok {
			t.Fatalf("expected node %q in noderegistry", hostname)
		}
		if actual.datacenterNodeID != uid {
			t.Fatalf("node %q datacenter_node_id = %q, want %q", hostname, actual.datacenterNodeID, uid)
		}
		if actual.kubernetesNodeID != hostname {
			t.Fatalf("node %q kubernetes identifier = %q, want %q", hostname, actual.kubernetesNodeID, hostname)
		}
		if actual.syncStatus != "current" {
			t.Fatalf("node %q sync_status = %q, want current", hostname, actual.syncStatus)
		}
	}
}

func listKwokNodeUIDs(kubeConfigPath, clusterName string) (map[string]string, error) {
	restConfig, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		&clientcmd.ClientConfigLoadingRules{ExplicitPath: kubeConfigPath},
		&clientcmd.ConfigOverrides{CurrentContext: clusterName},
	).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("couldn't load kubeconfig: %w", err)
	}

	clientSet, err := k8sclient.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("couldn't create clientset: %w", err)
	}

	rawNodes, err := clientSet.CoreV1().Nodes().List(context.Background(), metaV1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("couldn't list nodes: %w", err)
	}

	nodes := make(map[string]string, len(rawNodes.Items))
	for _, node := range rawNodes.Items {
		nodes[node.Name] = string(node.UID)
	}
	return nodes, nil
}
