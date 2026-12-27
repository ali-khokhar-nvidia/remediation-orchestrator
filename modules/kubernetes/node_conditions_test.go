// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"testing"
	"time"

	coreV1 "k8s.io/api/core/v1"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

func TestNodeFromK8sNode_IncludesConditionsAndBootID(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	node := coreV1.Node{
		ObjectMeta: metaV1.ObjectMeta{
			Name: "test-node",
			UID:  "uid-123",
		},
		Spec: coreV1.NodeSpec{
			ProviderID: "ocid1.instance.test",
		},
		Status: coreV1.NodeStatus{
			NodeInfo: coreV1.NodeSystemInfo{
				BootID: "boot-before",
			},
			Conditions: []coreV1.NodeCondition{
				{
					Type:               coreV1.NodeReady,
					Status:             coreV1.ConditionTrue,
					Reason:             "KubeletReady",
					Message:            "kubelet is posting ready status",
					LastHeartbeatTime:  metaV1.NewTime(now),
					LastTransitionTime: metaV1.NewTime(now),
				},
				{
					Type:               coreV1.NodeConditionType("Unhealthy"),
					Status:             coreV1.ConditionTrue,
					Reason:             "HardwareFailure",
					Message:            "GPU error detected",
					LastHeartbeatTime:  metaV1.NewTime(now),
					LastTransitionTime: metaV1.NewTime(now),
				},
			},
			Addresses: []coreV1.NodeAddress{
				{Type: coreV1.NodeInternalIP, Address: "10.0.0.1"},
			},
		},
	}

	a := &Activities{}
	got := a.nodeFromK8sNode("test-cluster", node)

	if got.Name != "test-node" {
		t.Fatalf("Name = %q, want test-node", got.Name)
	}
	if got.ProviderID != "ocid1.instance.test" {
		t.Fatalf("ProviderID = %q, want ocid1.instance.test", got.ProviderID)
	}
	if got.BootID != "boot-before" {
		t.Fatalf("BootID = %q, want boot-before", got.BootID)
	}
	if got.ReadyStatus != string(coreV1.ConditionTrue) {
		t.Fatalf("ReadyStatus = %q, want True", got.ReadyStatus)
	}
	if len(got.Conditions) != 2 {
		t.Fatalf("len(Conditions) = %d, want 2", len(got.Conditions))
	}
	if got.Conditions[0].Type != coreV1.NodeReady {
		t.Fatalf("Conditions[0].Type = %q, want Ready", got.Conditions[0].Type)
	}
	if got.Conditions[1].Type != coreV1.NodeConditionType("Unhealthy") {
		t.Fatalf("Conditions[1].Type = %q, want Unhealthy", got.Conditions[1].Type)
	}
	if !got.InternalIP.IsValid() || got.InternalIP.String() != "10.0.0.1" {
		t.Fatalf("InternalIP = %v, want 10.0.0.1", got.InternalIP)
	}
}

func TestGetNode_ReturnsConditions(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	k8sNode := &coreV1.Node{
		ObjectMeta: metaV1.ObjectMeta{
			Name: "worker-1",
			UID:  "uid-worker-1",
		},
		Status: coreV1.NodeStatus{
			Conditions: []coreV1.NodeCondition{
				{
					Type:               coreV1.NodeReady,
					Status:             coreV1.ConditionTrue,
					LastHeartbeatTime:  metaV1.NewTime(now),
					LastTransitionTime: metaV1.NewTime(now),
				},
			},
		},
	}

	clientset := fake.NewSimpleClientset(k8sNode)
	a := &Activities{
		clientsetFactory: func(_ string) (kubernetes.Interface, error) {
			return clientset, nil
		},
	}

	result, err := a.getNode(context.Background(), getNodeArgs{
		ClusterName: "test-cluster",
		NodeName:    "worker-1",
	})
	if err != nil {
		t.Fatalf("getNode() error = %v", err)
	}
	if len(result.Node.Conditions) != 1 {
		t.Fatalf("len(Conditions) = %d, want 1", len(result.Node.Conditions))
	}
	if result.Node.Conditions[0].Type != coreV1.NodeReady {
		t.Fatalf("Conditions[0].Type = %q, want Ready", result.Node.Conditions[0].Type)
	}
}

func TestListNodes_ReturnsConditions(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	k8sNode := &coreV1.Node{
		ObjectMeta: metaV1.ObjectMeta{
			Name: "worker-2",
			UID:  "uid-worker-2",
		},
		Status: coreV1.NodeStatus{
			Conditions: []coreV1.NodeCondition{
				{
					Type:               coreV1.NodeReady,
					Status:             coreV1.ConditionFalse,
					LastHeartbeatTime:  metaV1.NewTime(now),
					LastTransitionTime: metaV1.NewTime(now),
				},
			},
		},
	}

	clientset := fake.NewSimpleClientset(k8sNode)
	a := &Activities{
		clientsetFactory: func(_ string) (kubernetes.Interface, error) {
			return clientset, nil
		},
	}

	result, err := a.listNodes(context.Background(), listNodesArgs{ClusterName: "test-cluster"})
	if err != nil {
		t.Fatalf("listNodes() error = %v", err)
	}
	if len(result.Nodes) != 1 {
		t.Fatalf("len(Nodes) = %d, want 1", len(result.Nodes))
	}
	if len(result.Nodes[0].Conditions) != 1 {
		t.Fatalf("len(Conditions) = %d, want 1", len(result.Nodes[0].Conditions))
	}
	if result.Nodes[0].Conditions[0].Status != coreV1.ConditionFalse {
		t.Fatalf("Conditions[0].Status = %q, want False", result.Nodes[0].Conditions[0].Status)
	}
	if result.Nodes[0].ReadyStatus != string(coreV1.ConditionFalse) {
		t.Fatalf("ReadyStatus = %q, want False", result.Nodes[0].ReadyStatus)
	}
}

func TestNodeInfoFromNode_ExposesConditionsAndBootID(t *testing.T) {
	t.Parallel()

	info := nodeInfoFromNode(&Node{
		Name:       "node-a",
		Cluster:    "cluster-a",
		ProviderID: "ocid1.instance.test",
		BootID:     "boot-after",
		Conditions: []coreV1.NodeCondition{
			{Type: coreV1.NodeReady, Status: coreV1.ConditionTrue},
		},
	})

	if len(info.Conditions) != 1 {
		t.Fatalf("len(Conditions) = %d, want 1", len(info.Conditions))
	}
	if info.Conditions[0].Type != string(coreV1.NodeReady) {
		t.Fatalf("Conditions[0].Type = %q, want Ready", info.Conditions[0].Type)
	}
	if info.ProviderID != "ocid1.instance.test" {
		t.Fatalf("ProviderID = %q, want ocid1.instance.test", info.ProviderID)
	}
	if info.BootID != "boot-after" {
		t.Fatalf("BootID = %q, want boot-after", info.BootID)
	}
	bootIDAttr, ok := info.Attrs()["boot_id"]
	if !ok {
		t.Fatal("NodeInfo.Attrs() is missing boot_id")
	}
	bootID, err := scriptrt.ToStarValue(nil, bootIDAttr, "boot_id")
	if err != nil {
		t.Fatalf("boot_id ToStarValue() error = %v", err)
	}
	if got, ok := starvalue.AsString(bootID); !ok || got != "boot-after" {
		t.Fatalf("boot_id = %v, want boot-after", bootID)
	}
}
