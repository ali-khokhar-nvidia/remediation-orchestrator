// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

// mustParseAddr is a test helper that parses an IP address string to netip.Addr
// It panics on invalid input, making it suitable for test constants
func mustParseAddr(s string) netip.Addr {
	if s == "" {
		return netip.Addr{} // Return zero value for empty strings
	}
	addr, err := netip.ParseAddr(s)
	if err != nil {
		panic("mustParseAddr: invalid IP address: " + s)
	}
	return addr
}

func TestIsInvalidIP(t *testing.T) {
	tests := []struct {
		name string
		ip   netip.Addr
		want bool
	}{
		{"loopback IPv4", mustParseAddr("127.0.0.1"), true},
		{"loopback IPv6", mustParseAddr("::1"), true},
		{"link-local IPv4", mustParseAddr("169.254.1.1"), true},
		{"link-local IPv6", mustParseAddr("fe80::1"), true},
		{"unspecified IPv4", mustParseAddr("0.0.0.0"), true},
		{"unspecified IPv6", mustParseAddr("::"), true},
		{"multicast IPv4", mustParseAddr("224.0.0.1"), true},
		{"multicast IPv6", mustParseAddr("ff02::1"), true},
		{"valid private IPv4", mustParseAddr("10.0.1.1"), false},
		{"valid private 172", mustParseAddr("172.16.0.1"), false},
		{"valid private 192", mustParseAddr("192.168.1.1"), false},
		{"valid public IPv4", mustParseAddr("8.8.8.8"), false},
		{"valid IPv6", mustParseAddr("2001:db8::1"), false},
		{"broadcast IPv4", mustParseAddr("255.255.255.255"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isInvalidIP(tt.ip)
			if got != tt.want {
				t.Errorf("isInvalidIP(%s) = %v, want %v", tt.ip, got, tt.want)
			}
		})
	}
}

func TestMockNodeRegistry(t *testing.T) {
	nodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node1",
			ClusterID:        "cluster1",
			Hostname:         "host1.example.com",
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node1",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-1",
				},
			},
		},
		{
			DatacenterNodeID: "node2",
			ClusterID:        "cluster1",
			Hostname:         "host2.example.com",
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node2",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-2",
				},
			},
		},
		{
			DatacenterNodeID: "node3",
			ClusterID:        "cluster2",
			Hostname:         "host3.example.com",
			Identifiers:      map[string]*SystemNodeIdentifier{},
		},
	}

	registry := &MockNodeRegistry{Nodes: nodes}
	testSuite := &testsuite.WorkflowTestSuite{}

	// Helper function to check node properties
	checkNodeProperties := func(t *testing.T, node *DatacenterNode, expectedID, expectedClusterID, expectedHostname string, expectedIdentifiers map[string]*SystemNodeIdentifier) {
		assert.Equal(t, expectedID, node.DatacenterNodeID)
		assert.Equal(t, expectedClusterID, node.ClusterID)
		assert.Equal(t, expectedHostname, node.Hostname)
		assert.Equal(t, expectedIdentifiers, node.Identifiers)
	}

	t.Run("GetNode", func(t *testing.T) {
		env := testSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			node, err := registry.GetNode(ctx, "node1")
			assert.NoError(t, err)
			checkNodeProperties(t, node, "node1", "cluster1", "host1.example.com", map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node1",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-1",
				},
			})

			node, err = registry.GetNode(ctx, "invalid")
			if !errors.Is(err, ErrNodeNotFound) {
				t.Errorf("GetNode(invalid) error = %v, want ErrNodeNotFound", err)
			}
			if err == nil || err.Error() != "node not found in noderegistry for datacenter node ID invalid" {
				t.Errorf("GetNode(invalid) error = %v, want node-not-found message", err)
			}
			assert.Nil(t, node)
			return nil
		})
	})

	t.Run("ListNodes", func(t *testing.T) {
		env := testSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			nodes, err := registry.ListNodes(ctx, 1, 10)
			assert.NoError(t, err)
			assert.Len(t, nodes, 3)

			// Check first node
			checkNodeProperties(t, nodes[0], "node1", "cluster1", "host1.example.com", map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node1",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-1",
				},
			})

			// Check second node
			checkNodeProperties(t, nodes[1], "node2", "cluster1", "host2.example.com", map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node2",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-2",
				},
			})

			// Check third node
			checkNodeProperties(t, nodes[2], "node3", "cluster2", "host3.example.com", map[string]*SystemNodeIdentifier{})
			return nil
		})
	})

	t.Run("GetNodeBySystemNodeID", func(t *testing.T) {
		env := testSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			// Check first node
			node, err := registry.GetNodeBySystemNodeID(ctx, "cluster1", "slurm", "slurm-id-1")
			assert.NoError(t, err)
			checkNodeProperties(t, node, "node1", "cluster1", "host1.example.com", map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node1",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-1",
				},
			})

			// Check second node
			node, err = registry.GetNodeBySystemNodeID(ctx, "cluster1", "slurm", "slurm-id-2")
			assert.NoError(t, err)
			checkNodeProperties(t, node, "node2", "cluster1", "host2.example.com", map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node2",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-2",
				},
			})

			// Check invalid node
			node, err = registry.GetNodeBySystemNodeID(ctx, "cluster1", "invalid", "invalid")
			assert.Equal(t, err, fmt.Errorf("node not found in noderegistry for system node ID invalid in system invalid"))
			assert.Nil(t, node)
			return nil
		})
	})

	t.Run("GetNodeByHostname", func(t *testing.T) {
		env := testSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			// Check first node
			node, err := registry.GetNodeByHostname(ctx, "cluster1", "host1.example.com")
			assert.NoError(t, err)
			checkNodeProperties(t, node, "node1", "cluster1", "host1.example.com", map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node1",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-1",
				},
			})

			// Check second node
			node, err = registry.GetNodeByHostname(ctx, "cluster1", "host2.example.com")
			assert.NoError(t, err)
			checkNodeProperties(t, node, "node2", "cluster1", "host2.example.com", map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node2",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-id-2",
				},
			})

			// Check invalid node
			node, err = registry.GetNodeByHostname(ctx, "invalid", "invalid")
			assert.Equal(t, err, fmt.Errorf("node not found in noderegistry for hostname invalid with cluster ID invalid"))
			assert.Nil(t, node)
			return nil
		})
	})
}

func TestValidateDatacenterNode(t *testing.T) {
	testCases := []struct {
		name    string
		node    *DatacenterNode
		wantErr error
	}{
		{
			name: "valid node",
			node: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Identifiers:      map[string]*SystemNodeIdentifier{},
			},
			wantErr: nil,
		},
		{
			name: "missing datacenter node id",
			node: &DatacenterNode{
				ClusterID: "cluster1",
				Hostname:  "host1.example.com",
			},
			wantErr: fmt.Errorf("DatacenterNodeID cannot be empty"),
		},
		{
			name: "missing cluster id",
			node: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
			},
			wantErr: fmt.Errorf("ClusterID cannot be empty"),
		},
		{
			name: "missing hostname",
			node: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
			},
			wantErr: fmt.Errorf("Hostname cannot be empty"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.node.Validate()
			if tc.wantErr == nil {
				assert.NoError(t, err)
			} else {
				assert.Equal(t, tc.wantErr, err)
			}
		})
	}
}

func TestDatacenterNodeEqual(t *testing.T) {
	testCases := []struct {
		name     string
		node1    *DatacenterNode
		node2    *DatacenterNode
		expected bool
	}{
		{
			name: "identical nodes",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			expected: true,
		},
		{
			name: "different cluster IDs",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster2",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			expected: false,
		},
		{
			name: "different hostnames",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host2.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			expected: false,
		},
		{
			name: "same tags different order",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2", "tag3"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag3", "tag1", "tag2"},
			},
			expected: true,
		},
		{
			name: "different tags",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag3"},
			},
			expected: false,
		},
		{
			name: "different tag counts",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2", "tag3"},
			},
			expected: false,
		},
		{
			name: "nil vs empty tags",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             nil,
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{},
			},
			expected: true,
		},
		{
			name: "both nil tags",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             nil,
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             nil,
			},
			expected: true,
		},
		{
			name: "both empty tags",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{},
			},
			expected: true,
		},
		{
			name: "nil vs non-empty tags",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             nil,
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1"},
			},
			expected: false,
		},
		{
			name: "compare with nil node",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1"},
			},
			node2:    nil,
			expected: false,
		},
		{
			name: "duplicate tags in same array",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag1", "tag2"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			expected: false,
		},
		{
			name: "complex tag reordering",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"alpha", "beta", "gamma", "delta"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"delta", "alpha", "gamma", "beta"},
			},
			expected: true,
		},
		{
			name: "datacenter node ID difference should affect equality",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node2", // Different DatacenterNodeID
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"tag1", "tag2"},
			},
			expected: false, // Equal method now compares DatacenterNodeID too
		},
		{
			name: "identical nodes with IP",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				IP:               mustParseAddr("192.168.1.10"),
				Tags:             []string{"tag1"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				IP:               mustParseAddr("192.168.1.10"),
				Tags:             []string{"tag1"},
			},
			expected: true,
		},
		{
			name: "different IP addresses",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				IP:               mustParseAddr("192.168.1.10"),
				Tags:             []string{"tag1"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				IP:               mustParseAddr("192.168.1.11"),
				Tags:             []string{"tag1"},
			},
			expected: false,
		},
		{
			name: "empty vs filled IP",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				IP:               mustParseAddr(""),
				Tags:             []string{"tag1"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				IP:               mustParseAddr("192.168.1.10"),
				Tags:             []string{"tag1"},
			},
			expected: false,
		},
		{
			name: "both empty IP",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				IP:               mustParseAddr(""),
				Tags:             []string{"tag1"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				IP:               mustParseAddr(""),
				Tags:             []string{"tag1"},
			},
			expected: true,
		},
		{
			name: "same categories",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       []string{"login"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       []string{"login"},
			},
			expected: true,
		},
		{
			name: "same categories different order",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       []string{"login", "head-node"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       []string{"head-node", "login"},
			},
			expected: true,
		},
		{
			name: "different categories",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       []string{"login"},
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       []string{"fact"},
			},
			expected: false,
		},
		{
			name: "nil vs empty category",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       nil,
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       []string{},
			},
			expected: true,
		},
		{
			name: "nil vs non-empty category",
			node1: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       nil,
			},
			node2: &DatacenterNode{
				DatacenterNodeID: "node1",
				Hostname:         "host1.example.com",
				Categories:       []string{"login"},
			},
			expected: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := tc.node1.Equal(tc.node2)
			assert.Equal(t, tc.expected, result,
				"Expected Equal(%v, %v) = %v, got %v",
				tc.node1, tc.node2, tc.expected, result)
		})
	}
}

func TestSetNodeIdentifiersRefusesWhenEveryNodeIsInvalid(t *testing.T) {
	tests := []struct {
		name           string
		nodes          []*DatacenterNode
		wantErr        string
		wantStaleCalls int
	}{
		{
			name:           "every node invalid",
			nodes:          []*DatacenterNode{{DatacenterNodeID: "a b", Hostname: "h1"}, {DatacenterNodeID: "b", Hostname: "h;2"}},
			wantErr:        `all 2 nodes have a datacenter node ID or hostname outside the allowed characters, so nothing would be written; the first is datacenter_node_id "a b"`,
			wantStaleCalls: 0,
		},
		{
			name:           "every node invalid, the first by its hostname",
			nodes:          []*DatacenterNode{{DatacenterNodeID: "n1", Hostname: "h;x"}},
			wantErr:        `all 1 nodes have a datacenter node ID or hostname outside the allowed characters, so nothing would be written; the first is hostname "h;x" of node "n1"`,
			wantStaleCalls: 0,
		},
		{
			name:           "one node valid",
			nodes:          []*DatacenterNode{{DatacenterNodeID: "a b", Hostname: "h1"}, {DatacenterNodeID: "b", Hostname: "h2"}},
			wantStaleCalls: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &Module{
				markAllCurrentNodesStale: temporalutil.NewExecuteActivityFunc[markAllCurrentNodesStaleArgs, markAllCurrentNodesStaleResult](
					"noderegistry", "mark_all_current_nodes_stale", nil, temporalutil.DefaultFastTimeout),
				setNodeIdentifiersFn: temporalutil.NewExecuteActivityFunc[SetNodeIdentifiersArgs, SetNodeIdentifiersResult](
					"noderegistry", "set_node_identifiers", nil, temporalutil.DefaultFastTimeout),
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			staleCalls := 0
			env.RegisterActivityWithOptions(
				func(context.Context, markAllCurrentNodesStaleArgs) (*markAllCurrentNodesStaleResult, error) {
					staleCalls++
					return &markAllCurrentNodesStaleResult{}, nil
				},
				activity.RegisterOptions{Name: "noderegistry/mark_all_current_nodes_stale"},
			)
			env.RegisterActivityWithOptions(
				func(context.Context, SetNodeIdentifiersArgs) (*SetNodeIdentifiersResult, error) {
					return &SetNodeIdentifiersResult{}, nil
				},
				activity.RegisterOptions{Name: "noderegistry/set_node_identifiers"},
			)

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				return m.SetNodeIdentifiers(ctx, SetNodeIdentifiersModuleArgs{Nodes: tt.nodes, SyncSource: SyncSourceNodeRegistry})
			})

			err := env.GetWorkflowError()
			if tt.wantErr == "" && err != nil {
				t.Fatalf("SetNodeIdentifiers error = %v, want nil", err)
			}
			if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("SetNodeIdentifiers error = %v, want it to contain %q", err, tt.wantErr)
			}
			if staleCalls != tt.wantStaleCalls {
				t.Errorf("mark_all_current_nodes_stale calls = %d, want %d", staleCalls, tt.wantStaleCalls)
			}
		})
	}
}
