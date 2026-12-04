// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package noderegistry

import (
	"context"
	"fmt"
	"log/slog"
	"net/netip"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestGetNodesInEmptyStore(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)

	// Test getting node by ID - should return error when not found
	node, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "non-existent"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no rows in result set")
	require.Nil(t, node)

	// Test getting node by ID with empty string - should return error
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: ""})
	require.Error(t, err)
	require.Nil(t, node)

	// Test listing nodes with pagination
	nodes, err := store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{Page: 1, PageSize: 10})
	require.NoError(t, err)
	require.NotNil(t, nodes)
	require.Empty(t, nodes.Nodes)
	require.Equal(t, 0, nodes.Total)

	// Test getting node by system node ID - should return error when not found
	node2, err := store.getNodeBySystemNodeID(ctx, getNodeBySystemNodeIDArgs{
		ClusterID:    "test-cluster",
		SystemName:   "test-system",
		SystemNodeID: "test-id",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no rows in result set")
	require.Nil(t, node2)

	// Test getting node by hostname - should return error when not found
	node3, err := store.getNodeByHostname(ctx, getNodeByHostnameArgs{
		ClusterID: "test-cluster",
		Hostname:  "test-host",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no rows in result set")
	require.Nil(t, node3)

	// Test getting conflicting nodes
	conflicts1, err := store.getConflictingNodesByDatacenterNodeID(ctx, getConflictingNodesByDatacenterNodeIDArgs{})
	require.NoError(t, err)
	require.Empty(t, conflicts1.ConflictingNodes)

	conflicts2, err := store.getConflictingNodesByClusterAndHostname(ctx, getConflictingNodesByClusterAndHostnameArgs{})
	require.NoError(t, err)
	require.Empty(t, conflicts2.ConflictingNodes)
}

func TestGetSetNodesInStore(t *testing.T) {
	tests := []struct {
		name  string
		nodes []*DatacenterNode
	}{
		{
			name:  "Empty nodes list",
			nodes: []*DatacenterNode{},
		},
		{
			name: "Single node with no identifiers",
			nodes: []*DatacenterNode{
				{
					DatacenterNodeID: "node1",
					Hostname:         "host1",
					ClusterID:        "test-cluster",
					Identifiers:      map[string]*SystemNodeIdentifier{},
					Tags:             []string{},
				},
			},
		},
		{
			name: "Single node with multiple identifiers",
			nodes: []*DatacenterNode{
				{
					DatacenterNodeID: "node1",
					Hostname:         "host1",
					ClusterID:        "test-cluster",
					Identifiers: map[string]*SystemNodeIdentifier{
						"slurm": {
							DatacenterNodeID: "node1",
							SystemName:       "slurm",
							SystemNodeID:     "slurm-node1",
						},
						"k8s": {
							DatacenterNodeID: "node1",
							SystemName:       "k8s",
							SystemNodeID:     "k8s-node1",
						},
					},
					Tags: []string{},
				},
			},
		},
		{
			name: "Multiple nodes with identifiers",
			nodes: []*DatacenterNode{
				{
					DatacenterNodeID: "node1",
					Hostname:         "host1",
					ClusterID:        "test-cluster",
					Identifiers: map[string]*SystemNodeIdentifier{
						"slurm": {
							DatacenterNodeID: "node1",
							SystemName:       "slurm",
							SystemNodeID:     "slurm-node1",
						},
					},
					Tags: []string{},
				},
				{
					DatacenterNodeID: "node2",
					Hostname:         "host2",
					ClusterID:        "test-cluster",
					Identifiers: map[string]*SystemNodeIdentifier{
						"k8s": {
							DatacenterNodeID: "node2",
							SystemName:       "k8s",
							SystemNodeID:     "k8s-node2",
						},
					},
					Tags: []string{},
				},
			},
		},
	}

	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				_, err := pool.Exec(ctx, "TRUNCATE datacenter_nodes, datacenter_node_identifiers")
				require.NoError(t, err)
			}()

			// Set up test data
			_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: tt.nodes})
			require.NoError(t, err)

			/*
				##########################
				#                        #
				#       listNodes       #
				#                        #
				##########################
			*/

			// Get nodes using listNodes to verify both retrieval methods
			listResult, err := store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{Page: 1, PageSize: 1000})
			require.NoError(t, err)
			require.NotNil(t, listResult)
			require.Equal(t, len(tt.nodes), len(listResult.Nodes))
			// Create map of expected nodes by datacenter node ID
			expectedNodesByID := make(map[string]*DatacenterNode)
			for _, node := range tt.nodes {
				expectedNodesByID[node.DatacenterNodeID] = node
			}

			for _, node := range listResult.Nodes {
				expectedNode := expectedNodesByID[node.DatacenterNodeID]
				node.UpdatedAt = expectedNode.UpdatedAt
				for systemName := range node.Identifiers {
					identifier := node.Identifiers[systemName]
					identifier.UpdatedAt = expectedNode.Identifiers[systemName].UpdatedAt
					node.Identifiers[systemName] = identifier
				}
				if !node.Equal(expectedNode) {
					t.Errorf("node not equal:\ngot:  %#v\nwant: %#v", node, expectedNode)
				}
			}

			/*
				##########################
				#                        #
				#       getNodeByID      #
				#                        #
				##########################
			*/
			// Get all nodes one by one
			storedNodes := make(map[string]*DatacenterNode)
			for _, inputNode := range tt.nodes {
				storedNode, getNodeErr := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: inputNode.DatacenterNodeID})
				require.NoError(t, getNodeErr)
				require.NotNil(t, storedNode)
				storedNodes[inputNode.DatacenterNodeID] = storedNode.DatacenterNode
			}

			// Compare all nodes
			require.Equal(t, len(tt.nodes), len(storedNodes))

			for _, inputNode := range tt.nodes {
				storedNode := storedNodes[inputNode.DatacenterNodeID]

				// Compare node fields except UpdatedAt
				inputNode.UpdatedAt = storedNode.UpdatedAt
				inputNode.Version = storedNode.Version
				for systemName := range inputNode.Identifiers {
					identifier := inputNode.Identifiers[systemName]
					identifier.UpdatedAt = storedNode.Identifiers[systemName].UpdatedAt
					inputNode.Identifiers[systemName] = identifier
				}
				if !inputNode.Equal(storedNode) {
					t.Errorf("node not equal:\ngot:  %#v\nwant: %#v", storedNode, inputNode)
				}
			}

			/*
				##########################
				#                        #
				# 	getNodeByHostname    #
				#                        #
				##########################
			*/
			storedNodes = make(map[string]*DatacenterNode)
			for _, inputNode := range tt.nodes {
				storedNode, getNodeErr := store.getNodeByHostname(ctx, getNodeByHostnameArgs{ClusterID: inputNode.ClusterID, Hostname: inputNode.Hostname})
				require.NoError(t, getNodeErr)
				require.NotNil(t, storedNode)
				storedNodes[inputNode.DatacenterNodeID] = storedNode.DatacenterNode
			}

			// Compare all nodes
			require.Equal(t, len(tt.nodes), len(storedNodes))

			for _, inputNode := range tt.nodes {
				storedNode := storedNodes[inputNode.DatacenterNodeID]

				// Compare node fields except UpdatedAt
				inputNode.UpdatedAt = storedNode.UpdatedAt
				inputNode.Version = storedNode.Version
				for systemName := range inputNode.Identifiers {
					identifier := inputNode.Identifiers[systemName]
					identifier.UpdatedAt = storedNode.Identifiers[systemName].UpdatedAt
					inputNode.Identifiers[systemName] = identifier
				}
				if !inputNode.Equal(storedNode) {
					t.Errorf("node not equal:\ngot:  %#v\nwant: %#v", storedNode, inputNode)
				}
			}

			/*
				###########################
				#                         #
				# 	getNodeBySystemNodeID #
				#                         #
				###########################
			*/
			for _, inputNode := range tt.nodes {
				if len(inputNode.Identifiers) > 0 {
					for systemName := range inputNode.Identifiers {
						storedNode, err := store.getNodeBySystemNodeID(ctx, getNodeBySystemNodeIDArgs{ClusterID: inputNode.ClusterID, SystemName: systemName, SystemNodeID: inputNode.Identifiers[systemName].SystemNodeID})
						require.NoError(t, err)
						require.NotNil(t, storedNode)
						inputNode.UpdatedAt = storedNode.DatacenterNode.UpdatedAt
						for systemName := range inputNode.Identifiers {
							identifier := inputNode.Identifiers[systemName]
							identifier.UpdatedAt = storedNode.DatacenterNode.Identifiers[systemName].UpdatedAt
							inputNode.Identifiers[systemName] = identifier
						}
						// Compare all nodes
						require.Equal(t, inputNode.DatacenterNodeID, storedNode.DatacenterNode.DatacenterNodeID)
						require.Equal(t, inputNode.ClusterID, storedNode.DatacenterNode.ClusterID)
						require.Equal(t, inputNode.Hostname, storedNode.DatacenterNode.Hostname)
						require.Equal(t, inputNode.Identifiers, storedNode.DatacenterNode.Identifiers)
					}
				}
			}
		})
	}
}

func TestUpdateNodesInStore(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	// First update
	firstNodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node1",
			Hostname:         "host1",
			ClusterID:        "test-cluster",
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node1",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-node1",
				},
			},
			Tags: []string{},
		},
		{
			DatacenterNodeID: "node2",
			Hostname:         "host2",
			ClusterID:        "test-cluster",
			Identifiers: map[string]*SystemNodeIdentifier{
				"k8s": {
					DatacenterNodeID: "node2",
					SystemName:       "k8s",
					SystemNodeID:     "k8s-node2",
				},
			},
			Tags: []string{},
		},
	}

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: firstNodes})
	require.NoError(t, err)

	// Second update with different nodes
	secondNodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node3",
			Hostname:         "host3",
			ClusterID:        "test-cluster",
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node3",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-node3",
				},
			},
			Tags: []string{},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: secondNodes})
	require.NoError(t, err)

	// Check that first nodes have version 0
	for _, node := range firstNodes {
		storedNodeRes, getNodeErr := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: node.DatacenterNodeID})
		require.NoError(t, getNodeErr)
		require.NotNil(t, storedNodeRes)
		require.Equal(t, 0, storedNodeRes.DatacenterNode.Version,
			"Version should be 0 for node %s", node.DatacenterNodeID)
	}

	// Check that second nodes are in the store with version 0
	for _, inputNode := range secondNodes {
		storedNodeRes, getNodeErr := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: inputNode.DatacenterNodeID})
		require.NoError(t, getNodeErr)
		require.NotNil(t, storedNodeRes)
		require.Equal(t, 0, storedNodeRes.DatacenterNode.Version,
			"New node %s should have version 0", inputNode.DatacenterNodeID)

		// Compare node fields except UpdatedAt and Version
		inputNode.UpdatedAt = storedNodeRes.DatacenterNode.UpdatedAt
		inputNode.Version = storedNodeRes.DatacenterNode.Version
		for systemName := range inputNode.Identifiers {
			identifier := inputNode.Identifiers[systemName]
			identifier.UpdatedAt = storedNodeRes.DatacenterNode.Identifiers[systemName].UpdatedAt
			identifier.Version = storedNodeRes.DatacenterNode.Identifiers[systemName].Version
			inputNode.Identifiers[systemName] = identifier
		}

		if !inputNode.Equal(storedNodeRes.DatacenterNode) {
			t.Errorf("node not equal:\ngot:  %#v\nwant: %#v", storedNodeRes.DatacenterNode, inputNode)
		}
	}

	// Third update with nodes from first update
	thirdNodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node1",
			Hostname:         "host1-changed",
			ClusterID:        "test-cluster",
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node1",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-node1",
				},
			},
			Tags: []string{},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: thirdNodes})
	require.NoError(t, err)

	// Check that third nodes are in the store with version 1
	for _, inputNode := range thirdNodes {
		storedNodeRes, getNodeErr := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: inputNode.DatacenterNodeID})
		require.NoError(t, getNodeErr)
		require.NotNil(t, storedNodeRes)
		require.Equal(t, 1, storedNodeRes.DatacenterNode.Version,
			"New node %s should have version 1", inputNode.DatacenterNodeID)

		// Compare node fields except UpdatedAt and Version
		inputNode.UpdatedAt = storedNodeRes.DatacenterNode.UpdatedAt
		inputNode.Version = storedNodeRes.DatacenterNode.Version
		for systemName := range inputNode.Identifiers {
			identifier := inputNode.Identifiers[systemName]
			identifier.UpdatedAt = storedNodeRes.DatacenterNode.Identifiers[systemName].UpdatedAt
			identifier.Version = storedNodeRes.DatacenterNode.Identifiers[systemName].Version
			inputNode.Identifiers[systemName] = identifier
		}

		if !inputNode.Equal(storedNodeRes.DatacenterNode) {
			t.Errorf("node not equal:\ngot:  %#v\nwant: %#v", storedNodeRes.DatacenterNode, inputNode)
		}
	}
}

// TestEmptyDatacenterNodeIDConstraint verifies that the CHECK constraint
// prevents inserting nodes with empty datacenter_node_id
func TestEmptyDatacenterNodeIDConstraint(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	// Try to insert a node with empty datacenter_node_id directly via SQL
	// This should fail due to the CHECK constraint
	_, err := pool.Exec(ctx, `
		INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version)
		VALUES ('', 'test-cluster', 'test-host', 0)
	`)

	// Verify the insertion was rejected
	require.Error(t, err)
	require.Contains(t, err.Error(), "datacenter_node_id_not_empty")
}

func TestListNodesWithPagination(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	// Create more nodes to test pagination edge cases
	nodes := make([]*DatacenterNode, 10)
	for i := 0; i < 10; i++ {
		nodes[i] = &DatacenterNode{
			DatacenterNodeID: fmt.Sprintf("node%d", i+1),
			Hostname:         fmt.Sprintf("host%d", i+1),
			ClusterID:        "test-cluster",
			Identifiers:      map[string]*SystemNodeIdentifier{},
			Tags:             []string{},
		}
	}

	// Add one node with system identifier for testing system node ID filter
	nodes[0].Identifiers = map[string]*SystemNodeIdentifier{
		"slurm": {
			DatacenterNodeID: "node1",
			SystemName:       "slurm",
			SystemNodeID:     "slurm-node1",
		},
	}

	// Add one node with different cluster for testing cluster filter
	nodes[2].ClusterID = "test-cluster-2"

	// Add some tags to a few nodes for partial tag filtering tests
	nodes[0].Tags = []string{"gpu", "production"}
	nodes[1].Tags = []string{"cpu", "development"}
	nodes[2].Tags = []string{"gpu", "staging"}

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: nodes})
	require.NoError(t, err)

	type expectedResult struct {
		total int
		nodes []*DatacenterNode // For cases where we need to check specific nodes
	}

	tests := []struct {
		name     string
		args     listNodesWithPaginationArgs
		expected expectedResult
	}{
		{
			name: "No filters",
			args: listNodesWithPaginationArgs{
				Page:     1,
				PageSize: 20, // Large page size to get all nodes
			},
			expected: expectedResult{total: 10},
		},
		{
			name: "Filter by cluster ID",
			args: listNodesWithPaginationArgs{
				Page:                   1,
				PageSize:               10,
				PartialClusterIDFilter: "test-cluster-2",
			},
			expected: expectedResult{total: 1, nodes: []*DatacenterNode{nodes[2]}},
		},
		{
			name: "Filter by hostname (partial)",
			args: listNodesWithPaginationArgs{
				Page:                  1,
				PageSize:              10,
				PartialHostnameFilter: "host1",
			},
			expected: expectedResult{total: 2}, // Should match host1 and host10
		},
		{
			name: "Filter by node ID",
			args: listNodesWithPaginationArgs{
				Page:                          1,
				PageSize:                      10,
				PartialDatacenterNodeIDFilter: "node1",
			},
			expected: expectedResult{total: 2}, // Should match node1 and node10
		},
		{
			name: "Filter by system name and ID",
			args: listNodesWithPaginationArgs{
				Page:                      1,
				PageSize:                  10,
				PartialSystemNodeIDFilter: "slurm-node1",
			},
			expected: expectedResult{total: 1, nodes: []*DatacenterNode{nodes[0]}},
		},
		{
			name: "Basic pagination - page 1",
			args: listNodesWithPaginationArgs{
				Page:     1,
				PageSize: 2,
			},
			expected: expectedResult{total: 10},
		},
		{
			name: "Basic pagination - page 2",
			args: listNodesWithPaginationArgs{
				Page:     2,
				PageSize: 2,
			},
			expected: expectedResult{total: 10},
		},
		// Additional pagination edge cases from TestListNodesWithPaginationPagination
		{
			name: "Page 1 of 3 nodes per page",
			args: listNodesWithPaginationArgs{
				Page:     1,
				PageSize: 3,
			},
			expected: expectedResult{total: 10},
		},
		{
			name: "Page 2 of 3 nodes per page",
			args: listNodesWithPaginationArgs{
				Page:     2,
				PageSize: 3,
			},
			expected: expectedResult{total: 10},
		},
		{
			name: "Page 4 of 3 nodes per page (last page)",
			args: listNodesWithPaginationArgs{
				Page:     4,
				PageSize: 3,
			},
			expected: expectedResult{total: 10},
		},
		{
			name: "Page beyond available data",
			args: listNodesWithPaginationArgs{
				Page:     10,
				PageSize: 3,
			},
			expected: expectedResult{total: 10},
		},
		{
			name: "Large page size exceeding total items",
			args: listNodesWithPaginationArgs{
				Page:     1,
				PageSize: 20,
			},
			expected: expectedResult{total: 10},
		},
		{
			name: "Randomize enabled - should not break query",
			args: listNodesWithPaginationArgs{
				Page:      1,
				PageSize:  10,
				Randomize: true,
			},
			expected: expectedResult{total: 10}, // Should still return all 10 nodes
		},
		{
			name: "Exact datacenter node IDs filter",
			args: listNodesWithPaginationArgs{
				Page:                         1,
				PageSize:                     10,
				ExactDatacenterNodeIDsFilter: []string{"node1", "node2"},
			},
			expected: expectedResult{total: 2, nodes: []*DatacenterNode{nodes[0], nodes[1]}},
		},
		{
			name: "Exact cluster IDs filter",
			args: listNodesWithPaginationArgs{
				Page:            1,
				PageSize:        10,
				ExactClusterIDs: []string{"test-cluster-2"},
			},
			expected: expectedResult{total: 1, nodes: []*DatacenterNode{nodes[2]}},
		},
		{
			name: "Exact hostnames filter",
			args: listNodesWithPaginationArgs{
				Page:                 1,
				PageSize:             10,
				ExactHostnamesFilter: []string{"host5", "host6"},
			},
			expected: expectedResult{total: 2, nodes: []*DatacenterNode{nodes[4], nodes[5]}},
		},
		{
			name: "Exact cluster IDs and exact hostnames filter",
			args: listNodesWithPaginationArgs{
				Page:                 1,
				PageSize:             10,
				ExactClusterIDs:      []string{"test-cluster-2"},
				ExactHostnamesFilter: []string{"host3"},
			},
			expected: expectedResult{total: 1, nodes: []*DatacenterNode{nodes[2]}},
		},
		// Partial tags filter test cases (new functionality)
		{
			name: "Partial tags filter - 'gpu'",
			args: listNodesWithPaginationArgs{
				Page:              1,
				PageSize:          10,
				PartialTagsFilter: "gpu",
			},
			expected: expectedResult{total: 2}, // Should match node1 and node3 with "gpu" tag
		},
		{
			name: "Partial tags filter - 'production'",
			args: listNodesWithPaginationArgs{
				Page:              1,
				PageSize:          10,
				PartialTagsFilter: "produc",
			},
			expected: expectedResult{total: 1}, // Should match node1 with "production" tag
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := store.listNodesWithPagination(ctx, tt.args)
			require.NoError(t, err)
			require.NotNil(t, result)
			require.NotNil(t, result.Nodes)
			require.Equal(t, tt.expected.total, result.Total)

			// If specific nodes are expected, compare them
			if tt.expected.nodes != nil {
				require.Equal(t, len(tt.expected.nodes), len(result.Nodes))

				// Compare node fields except UpdatedAt
				for i := range result.Nodes {
					resultNode := result.Nodes[i]
					expectedNode := tt.expected.nodes[i]

					for systemName := range resultNode.Identifiers {
						identifier := resultNode.Identifiers[systemName]
						identifier.UpdatedAt = expectedNode.Identifiers[systemName].UpdatedAt
						resultNode.Identifiers[systemName] = identifier
					}
					resultNode.UpdatedAt = expectedNode.UpdatedAt
					if !resultNode.Equal(expectedNode) {
						t.Errorf("node not equal:\ngot:  %#v\nwant: %#v", resultNode, expectedNode)
					}
				}
			}
		})
	}
}

func TestGetConflictingNodesByDatacenterNodeID(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	// Nodes with conflicting datacenter_node_id (same ID, different cluster/hostname)
	nodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node1",
			Hostname:         "host1",
			ClusterID:        "cluster1",
		},
		{
			DatacenterNodeID: "node1", // Same ID, different cluster
			Hostname:         "host1",
			ClusterID:        "cluster2",
			Version:          1,
		},
		{
			DatacenterNodeID: "node1", // Same ID, different hostname
			Hostname:         "host2",
			ClusterID:        "cluster1",
			Version:          2,
		},
		{
			DatacenterNodeID: "node2", // Good node - different ID
			Hostname:         "host3",
			ClusterID:        "cluster3",
		},
	}

	// Insert nodes directly into DB
	for _, node := range nodes {
		_, err := pool.Exec(ctx, `
			INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version)
			VALUES ($1, $2, $3, $4)
		`, node.DatacenterNodeID, node.ClusterID, node.Hostname, node.Version)
		require.NoError(t, err)
	}

	// Get conflicting nodes
	result, err := store.getConflictingNodesByDatacenterNodeID(ctx, getConflictingNodesByDatacenterNodeIDArgs{})
	require.NoError(t, err)
	require.NotNil(t, result)
	require.NotNil(t, result.ConflictingNodes)

	// Should find all three nodes with datacenter_node_id "node1"
	require.Equal(t, 3, len(result.ConflictingNodes))

	// Verify all nodes have the same datacenter_node_id but different cluster_id or hostname
	nodeIDs := make(map[string]bool)
	clusterHostnamePairs := make(map[string]bool)
	for _, node := range result.ConflictingNodes {
		nodeIDs[node.DatacenterNodeID] = true
		clusterHostnamePairs[node.ClusterID+"-"+node.Hostname] = true
	}

	require.Equal(t, 1, len(nodeIDs))              // All nodes should have same ID
	require.Equal(t, 3, len(clusterHostnamePairs)) // Should have 3 different cluster/hostname pairs
}

func TestGetConflictingNodesByClusterAndHostname(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	// Nodes with conflicting cluster_id and hostname (same cluster/hostname, different IDs)
	nodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node1",
			Hostname:         "host1",
			ClusterID:        "cluster1",
		},
		{
			DatacenterNodeID: "node2", // Different ID, same cluster/hostname
			Hostname:         "host1",
			ClusterID:        "cluster1",
			Version:          1,
		},
		{
			DatacenterNodeID: "node3", // Good node - unique cluster/hostname pair
			Hostname:         "host2",
			ClusterID:        "cluster2",
		},
	}

	// Insert nodes directly into DB
	for _, node := range nodes {
		_, err := pool.Exec(ctx, `
			INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version)
			VALUES ($1, $2, $3, $4)
		`, node.DatacenterNodeID, node.ClusterID, node.Hostname, node.Version)
		require.NoError(t, err)
	}

	// Get conflicting nodes
	result, err := store.getConflictingNodesByClusterAndHostname(ctx, getConflictingNodesByClusterAndHostnameArgs{})
	require.NoError(t, err)
	require.NotNil(t, result)
	require.NotNil(t, result.ConflictingNodes)

	// Should find both nodes with same cluster_id and hostname
	require.Equal(t, 2, len(result.ConflictingNodes))

	// Verify all nodes have different datacenter_node_ids but same cluster_id and hostname
	nodeIDs := make(map[string]bool)
	clusterHostnamePairs := make(map[string]bool)
	for _, node := range result.ConflictingNodes {
		nodeIDs[node.DatacenterNodeID] = true
		clusterHostnamePairs[node.ClusterID+"-"+node.Hostname] = true
	}

	require.Equal(t, 2, len(nodeIDs))              // Should have 2 different node IDs
	require.Equal(t, 1, len(clusterHostnamePairs)) // Should have same cluster/hostname pair
}

func TestVersionConflictResolution(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)

	// First, create a node with a specific datacenter_node_id
	initialNode := &DatacenterNode{
		DatacenterNodeID: "conflict-node",
		Hostname:         "host1",
		ClusterID:        "cluster1",
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "conflict-node",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-1",
			},
		},
	}

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{initialNode}})
	require.NoError(t, err)

	// Verify initial node version
	node, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "conflict-node"})
	require.NoError(t, err)
	require.Equal(t, 0, node.DatacenterNode.Version) // Initial node starts at version 0

	// Case 1: Same cluster/hostname but different datacenter_node_id
	conflictingNode := &DatacenterNode{
		DatacenterNodeID: "different-node",
		Hostname:         "host1",    // Same hostname
		ClusterID:        "cluster1", // Same cluster
		Identifiers: map[string]*SystemNodeIdentifier{
			"k8s": {
				DatacenterNodeID: "different-node",
				SystemName:       "k8s",
				SystemNodeID:     "k8s-1",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{conflictingNode}})
	require.NoError(t, err)

	// Verify version after conflicting node
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "different-node"})
	require.NoError(t, err)
	require.Equal(t, 1, node.DatacenterNode.Version) // Bumped due to cluster/hostname conflict

	// Case 2: Same datacenter_node_id but different cluster/hostname
	sameIDDifferentClusterNode := &DatacenterNode{
		DatacenterNodeID: "conflict-node", // Same ID
		Hostname:         "host2",         // Different hostname
		ClusterID:        "cluster2",      // Different cluster
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "conflict-node",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-2",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{sameIDDifferentClusterNode}})
	require.NoError(t, err)

	// Verify version after same ID different cluster node
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "conflict-node"})
	require.NoError(t, err)
	require.Equal(t, 1, node.DatacenterNode.Version) // Bumped due to cluster/hostname change

	// Case 3: Completely new node
	newNode := &DatacenterNode{
		DatacenterNodeID: "new-node",
		Hostname:         "host3",
		ClusterID:        "cluster3",
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "new-node",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-3",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{newNode}})
	require.NoError(t, err)

	// Verify version after new node
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "new-node"})
	require.NoError(t, err)
	require.Equal(t, 0, node.DatacenterNode.Version) // New node starts at version 0

	// Case 4: Node exists with exact same values
	exactSameNode := &DatacenterNode{
		DatacenterNodeID: "new-node", // Same as newNode
		Hostname:         "host3",    // Same as newNode
		ClusterID:        "cluster3", // Same as newNode
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "new-node",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-3",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{exactSameNode}})
	require.NoError(t, err)

	// Verify version after exact same node
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "new-node"})
	require.NoError(t, err)
	require.Equal(t, 0, node.DatacenterNode.Version) // Version unchanged for identical node
}

func TestSetNodeTags(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	tests := []struct {
		name                string
		datacenterNodeID    string
		tags                []string
		expectedError       bool
		expectedErrorString string
	}{
		{
			name:             "Set single tag",
			datacenterNodeID: "test-node-1",
			tags:             []string{"production"},
		},
		{
			name:             "Set multiple tags",
			datacenterNodeID: "test-node-2",
			tags:             []string{"production", "gpu", "high-memory"},
		},
		{
			name:             "Set empty tags",
			datacenterNodeID: "test-node-3",
			tags:             []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create or update node with tags using SetNodeIdentifiers
			node := &DatacenterNode{
				DatacenterNodeID: tt.datacenterNodeID,
				Hostname:         "test-host",
				ClusterID:        "test-cluster",
				Identifiers:      map[string]*SystemNodeIdentifier{},
				Tags:             tt.tags,
			}

			_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{node}})

			if tt.expectedError {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectedErrorString)
			} else {
				require.NoError(t, err)

				// Verify tags were set correctly by getting the node
				storedNode, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: tt.datacenterNodeID})
				require.NoError(t, err)
				require.NotNil(t, storedNode)

				// Sort both slices for comparison since order doesn't matter
				expectedTags := make([]string, len(tt.tags))
				copy(expectedTags, tt.tags)
				actualTags := make([]string, len(storedNode.DatacenterNode.Tags))
				copy(actualTags, storedNode.DatacenterNode.Tags)

				// Sort both slices
				sort.Strings(expectedTags)
				sort.Strings(actualTags)

				require.Equal(t, expectedTags, actualTags)
			}
		})
	}
}

func TestTagsWithNodeOperations(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	// Test that tags are preserved across node operations
	node := &DatacenterNode{
		DatacenterNodeID: "test-node",
		Hostname:         "test-host",
		ClusterID:        "test-cluster",
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "test-node",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-1",
			},
		},
		Tags: []string{},
	}

	// Set tags using SetNodeIdentifiers
	nodeWithTags := &DatacenterNode{
		DatacenterNodeID: "test-node",
		Hostname:         "test-host",
		ClusterID:        "test-cluster",
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "test-node",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-1",
			},
		},
		Tags: []string{"production", "gpu"},
	}

	// Create nodes
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{node, nodeWithTags}})
	require.NoError(t, err)

	// Test that tags are returned by getNodeByID
	storedNode, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "test-node"})
	require.NoError(t, err)
	require.NotNil(t, storedNode)

	expectedTags := []string{"production", "gpu"}
	sort.Strings(expectedTags)
	actualTags := make([]string, len(storedNode.DatacenterNode.Tags))
	copy(actualTags, storedNode.DatacenterNode.Tags)
	sort.Strings(actualTags)
	require.Equal(t, expectedTags, actualTags)

	// Test that tags are returned by getNodeByHostname
	storedNodeByHostname, err := store.getNodeByHostname(ctx, getNodeByHostnameArgs{
		ClusterID: "test-cluster",
		Hostname:  "test-host",
	})
	require.NoError(t, err)
	require.NotNil(t, storedNodeByHostname)

	actualTagsByHostname := make([]string, len(storedNodeByHostname.DatacenterNode.Tags))
	copy(actualTagsByHostname, storedNodeByHostname.DatacenterNode.Tags)
	sort.Strings(actualTagsByHostname)
	require.Equal(t, expectedTags, actualTagsByHostname)

	// Test that tags are returned by getNodeBySystemNodeID
	storedNodeBySystemID, err := store.getNodeBySystemNodeID(ctx, getNodeBySystemNodeIDArgs{
		ClusterID:    "test-cluster",
		SystemName:   "slurm",
		SystemNodeID: "slurm-1",
	})
	require.NoError(t, err)
	require.NotNil(t, storedNodeBySystemID)

	actualTagsBySystemID := make([]string, len(storedNodeBySystemID.DatacenterNode.Tags))
	copy(actualTagsBySystemID, storedNodeBySystemID.DatacenterNode.Tags)
	sort.Strings(actualTagsBySystemID)
	require.Equal(t, expectedTags, actualTagsBySystemID)

	// Test that tags are returned by listNodesWithPagination
	listResult, err := store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{
		Page:     1,
		PageSize: 10,
	})
	require.NoError(t, err)
	require.NotNil(t, listResult)
	require.Equal(t, 1, len(listResult.Nodes))

	actualTagsByList := make([]string, len(listResult.Nodes[0].Tags))
	copy(actualTagsByList, listResult.Nodes[0].Tags)
	sort.Strings(actualTagsByList)
	require.Equal(t, expectedTags, actualTagsByList)
}

func TestTagsEdgeCases(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	// Test with duplicate tags
	node := &DatacenterNode{
		DatacenterNodeID: "test-node",
		Hostname:         "test-host",
		ClusterID:        "test-cluster",
		Identifiers:      map[string]*SystemNodeIdentifier{},
		Tags:             []string{},
	}

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{node}})
	require.NoError(t, err)

	// Try to set duplicate tags (this should fail)
	nodeWithDuplicateTags := &DatacenterNode{
		DatacenterNodeID: "test-node",
		Hostname:         "test-host",
		ClusterID:        "test-cluster",
		Identifiers:      map[string]*SystemNodeIdentifier{},
		Tags:             []string{"production", "production", "gpu"},
	}
	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{nodeWithDuplicateTags}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "duplicate key value violates unique constraint")

	// Verify no tags were set
	storedNode, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "test-node"})
	require.NoError(t, err)
	require.NotNil(t, storedNode)
	require.Empty(t, storedNode.DatacenterNode.Tags)

	// Test with empty string tag
	nodeWithEmptyTag := &DatacenterNode{
		DatacenterNodeID: "test-node",
		Hostname:         "test-host",
		ClusterID:        "test-cluster",
		Identifiers:      map[string]*SystemNodeIdentifier{},
		Tags:             []string{"", "valid-tag"},
	}
	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{nodeWithEmptyTag}})
	require.NoError(t, err)

	// Test with very long tag name
	longTag := strings.Repeat("a", 1000)
	nodeWithLongTag := &DatacenterNode{
		DatacenterNodeID: "test-node",
		Hostname:         "test-host",
		ClusterID:        "test-cluster",
		Identifiers:      map[string]*SystemNodeIdentifier{},
		Tags:             []string{longTag},
	}
	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{nodeWithLongTag}})
	require.NoError(t, err)

	// Verify the long tag was stored correctly
	storedNode, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "test-node"})
	require.NoError(t, err)
	require.NotNil(t, storedNode)
	require.Contains(t, storedNode.DatacenterNode.Tags, longTag)
}

func TestVersionConflictExistingNodeNewHostname(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)

	// Test the specific scenario: existing datacenter_node_id gets new hostname that conflicts
	// This tests the fix for the issue where serial-2 gets new hostname-for-serial-1
	// but hostname-for-serial-1 already exists with serial-1 at version=1

	// First, create a node with the hostname that will cause conflict later
	conflictHostnameNode := &DatacenterNode{
		DatacenterNodeID: "serial-1",
		Hostname:         "hostname-for-serial-1",
		ClusterID:        "test-cluster",
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "serial-1",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-serial-1",
			},
		},
	}

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{conflictHostnameNode}})
	require.NoError(t, err)

	// Verify this node starts at version 0
	node, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "serial-1"})
	require.NoError(t, err)
	require.Equal(t, 0, node.DatacenterNode.Version)

	// Create the original node with different datacenter_node_id and hostname
	originalNode := &DatacenterNode{
		DatacenterNodeID: "serial-2",
		Hostname:         "hostname-for-serial-2",
		ClusterID:        "test-cluster",
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "serial-2",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-serial-2",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{originalNode}})
	require.NoError(t, err)

	// Verify original node starts at version 0
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "serial-2"})
	require.NoError(t, err)
	require.Equal(t, 0, node.DatacenterNode.Version)

	// Update the conflicting hostname node to create version 1
	updatedConflictNode := &DatacenterNode{
		DatacenterNodeID: "serial-1",
		Hostname:         "hostname-for-serial-1",
		ClusterID:        "test-cluster",
		Tags:             []string{"updated"}, // Add tag to force version bump
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "serial-1",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-serial-1",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{updatedConflictNode}})
	require.NoError(t, err)

	// Verify this node is now at version 1
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "serial-1"})
	require.NoError(t, err)
	require.Equal(t, 1, node.DatacenterNode.Version)

	// Now the critical test: update the existing node (serial-2) to use the hostname that already exists (hostname-for-serial-1)
	// This is the scenario described: datacenter_node_id=serial-2 gets new hostname=hostname-for-serial-1
	// but hostname=hostname-for-serial-1 already exists with datacenter_node_id=serial-1 at version=1
	updatedNode := &DatacenterNode{
		DatacenterNodeID: "serial-2",              // Same datacenter_node_id
		Hostname:         "hostname-for-serial-1", // New hostname that conflicts
		ClusterID:        "test-cluster",          // Same cluster
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "serial-2",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-serial-2",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{updatedNode}})
	require.NoError(t, err)

	// Verify the updated node gets version = max(datacenter_node_id_version, hostname_cluster_version) + 1
	// datacenter_node_id_version = 0 (from original serial-2 node)
	// hostname_cluster_version = 1 (from serial-1 node)
	// So new version should be max(0, 1) + 1 = 2
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "serial-2"})
	require.NoError(t, err)
	require.Equal(t, 2, node.DatacenterNode.Version) // Should be version 2 due to conflict resolution
}

func TestVersionConflictExistingNodeNewIP(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)

	// Test the specific scenario: existing datacenter_node_id gets new IP that conflicts
	// This tests the fix for the issue where serial-2 gets new IP=192.168.1.100
	// but IP=192.168.1.100 already exists with serial-1 at version=1

	// First, create a node with the IP that will cause conflict later
	conflictIPNode := &DatacenterNode{
		DatacenterNodeID: "serial-1",
		Hostname:         "hostname-for-serial-1",
		ClusterID:        "test-cluster",
		IP:               netip.MustParseAddr("192.168.1.100"), // IP that will conflict
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "serial-1",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-serial-1",
			},
		},
	}

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{conflictIPNode}})
	require.NoError(t, err)

	// Verify this node starts at version 0
	node, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "serial-1"})
	require.NoError(t, err)
	require.Equal(t, 0, node.DatacenterNode.Version)

	// Create the original node with different datacenter_node_id and IP
	originalNode := &DatacenterNode{
		DatacenterNodeID: "serial-2",
		Hostname:         "hostname-for-serial-2",
		ClusterID:        "test-cluster",
		IP:               netip.MustParseAddr("192.168.1.200"), // Different IP
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "serial-2",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-serial-2",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{originalNode}})
	require.NoError(t, err)

	// Verify original node starts at version 0
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "serial-2"})
	require.NoError(t, err)
	require.Equal(t, 0, node.DatacenterNode.Version)

	// Update the conflicting IP node to create version 1
	updatedConflictNode := &DatacenterNode{
		DatacenterNodeID: "serial-1",
		Hostname:         "hostname-for-serial-1",
		ClusterID:        "test-cluster",
		IP:               netip.MustParseAddr("192.168.1.100"), // Same IP
		Tags:             []string{"updated"},                  // Add tag to force version bump
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "serial-1",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-serial-1",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{updatedConflictNode}})
	require.NoError(t, err)

	// Verify this node is now at version 1
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "serial-1"})
	require.NoError(t, err)
	require.Equal(t, 1, node.DatacenterNode.Version)

	// Now the critical test: update the existing node (serial-2) to use the IP that already exists (192.168.1.100)
	// This is the scenario described: datacenter_node_id=serial-2 gets new IP=192.168.1.100
	// but IP=192.168.1.100 already exists with datacenter_node_id=serial-1 at version=1
	updatedNode := &DatacenterNode{
		DatacenterNodeID: "serial-2",                           // Same datacenter_node_id
		Hostname:         "hostname-for-serial-2",              // Same hostname
		ClusterID:        "test-cluster",                       // Same cluster
		IP:               netip.MustParseAddr("192.168.1.100"), // New IP that conflicts
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "serial-2",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-serial-2",
			},
		},
	}

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{updatedNode}})
	require.NoError(t, err)

	// Verify the updated node gets version = max(datacenter_node_id_version, ip_cluster_version) + 1
	// datacenter_node_id_version = 0 (from original serial-2 node)
	// ip_cluster_version = 1 (from serial-1 node)
	// So new version should be max(0, 1) + 1 = 2
	node, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "serial-2"})
	require.NoError(t, err)
	require.Equal(t, 2, node.DatacenterNode.Version) // Should be version 2 due to IP conflict resolution
}

// TestSyncStatus tests the sync status functionality
func TestSyncStatus(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)

	// Create test nodes
	node1 := &DatacenterNode{
		DatacenterNodeID: "node-001",
		ClusterID:        "cluster01",
		Hostname:         "gpu-001",
		IP:               netip.MustParseAddr("10.0.0.1"),
		Tags:             []string{"gpu", "test"},
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "node-001",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-001",
			},
		},
	}

	node2 := &DatacenterNode{
		DatacenterNodeID: "node-002",
		ClusterID:        "cluster01",
		Hostname:         "gpu-002",
		IP:               netip.MustParseAddr("10.0.0.2"),
		Tags:             []string{"gpu", "test"},
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "node-002",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-002",
			},
		},
	}

	node3 := &DatacenterNode{
		DatacenterNodeID: "node-003",
		ClusterID:        "cluster02",
		Hostname:         "gpu-003",
		IP:               netip.MustParseAddr("10.0.0.3"),
		Tags:             []string{"gpu", "test"},
		Identifiers: map[string]*SystemNodeIdentifier{
			"slurm": {
				DatacenterNodeID: "node-003",
				SystemName:       "slurm",
				SystemNodeID:     "slurm-003",
			},
		},
	}

	t.Run("SyncSourceNodeRegistry marks others as stale", func(t *testing.T) {
		// First, insert all nodes with dangerous_insert (should not affect others)
		_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{node1, node2, node3},
			SyncSource: SyncSourceDangerousInsert,
		})
		require.NoError(t, err)

		// Verify all nodes are current
		result1, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-001"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result1.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceDangerousInsert, result1.DatacenterNode.Sync.SyncedBy)

		result2, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-002"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result2.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceDangerousInsert, result2.DatacenterNode.Sync.SyncedBy) // Should keep original sync source since data didn't change

		result3, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-003"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result3.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceDangerousInsert, result3.DatacenterNode.Sync.SyncedBy) // Should keep original sync source since data didn't change

		// Mark ALL nodes stale first, then sync only the ones we want
		_, err = store.markAllCurrentNodesStale(ctx, markAllCurrentNodesStaleArgs{})
		require.NoError(t, err)

		// Now sync only node1 and node2 with syncnoderegistry source
		_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{node1, node2},
			SyncSource: SyncSourceNodeRegistry,
		})
		require.NoError(t, err)

		// Verify node1 and node2 are still current
		result1, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-001"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result1.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceNodeRegistry, result1.DatacenterNode.Sync.SyncedBy) // Should be updated to current sync source

		result2, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-002"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result2.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceNodeRegistry, result2.DatacenterNode.Sync.SyncedBy) // Should be updated to current sync source

		// Verify node3 is now stale (but keeps its original sync source)
		result3, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-003"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusStale, result3.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceDangerousInsert, result3.DatacenterNode.Sync.SyncedBy) // Should keep original sync source
	})

	t.Run("SyncSourceDangerousInsert does not affect others", func(t *testing.T) {
		// Use a fresh database to ensure test isolation
		pool2 := dbtest.NewMaestroTestDB(t)
		defer pool2.Close()
		store2 := NewNodeRegistryStore(pool2, nil)

		// Clean slate: Start fresh with all nodes synced via syncnoderegistry
		_, err := store2.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{node1, node2, node3},
			SyncSource: SyncSourceNodeRegistry,
		})
		require.NoError(t, err)

		// Verify all are current
		result1, err := store2.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-001"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result1.DatacenterNode.Sync.Status)

		result2, err := store2.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-002"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result2.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceNodeRegistry, result2.DatacenterNode.Sync.SyncedBy)

		result3, err := store2.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-003"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result3.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceNodeRegistry, result3.DatacenterNode.Sync.SyncedBy)

		// Now update only node1 with dangerous_insert
		node1Updated := *node1
		node1Updated.Tags = []string{"gpu", "test", "updated"}
		_, err = store2.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{&node1Updated},
			SyncSource: SyncSourceDangerousInsert,
		})
		require.NoError(t, err)

		// Verify node1 is current with new sync source
		result1, err = store2.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-001"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result1.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceDangerousInsert, result1.DatacenterNode.Sync.SyncedBy)
		require.Contains(t, result1.DatacenterNode.Tags, "updated")

		// Verify node2 and node3 are still current (unchanged)
		result2, err = store2.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-002"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result2.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceNodeRegistry, result2.DatacenterNode.Sync.SyncedBy)

		result3, err = store2.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-003"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result3.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceNodeRegistry, result3.DatacenterNode.Sync.SyncedBy)
	})

	t.Run("markAllCurrentNodesStale marks all as stale", func(t *testing.T) {
		// First ensure we have some current nodes
		_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{node1, node2, node3},
			SyncSource: SyncSourceNodeRegistry,
		})
		require.NoError(t, err)

		// Verify all are current
		result1, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-001"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, result1.DatacenterNode.Sync.Status)

		_, err = store.markAllCurrentNodesStale(ctx, markAllCurrentNodesStaleArgs{})
		require.NoError(t, err)

		// Verify all nodes are now stale
		result1, err = store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-001"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusStale, result1.DatacenterNode.Sync.Status)

		result2, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-002"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusStale, result2.DatacenterNode.Sync.Status)

		result3, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "node-003"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusStale, result3.DatacenterNode.Sync.Status)
	})

	t.Run("DangerousInsert marks old versions of same node as stale", func(t *testing.T) {
		// Use a fresh database to ensure test isolation
		pool3 := dbtest.NewMaestroTestDB(t)
		defer pool3.Close()
		store3 := NewNodeRegistryStore(pool3, nil)

		// Create initial node with dangerous_insert
		initialNode := &DatacenterNode{
			DatacenterNodeID: "test-node",
			ClusterID:        "cluster01",
			Hostname:         "original-hostname",
			IP:               netip.MustParseAddr("10.0.0.1"),
			Tags:             []string{"initial"},
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "test-node",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-001",
				},
			},
		}

		// Create another unrelated node to verify it's not affected
		unrelatedNode := &DatacenterNode{
			DatacenterNodeID: "unrelated-node",
			ClusterID:        "cluster01",
			Hostname:         "unrelated-hostname",
			IP:               netip.MustParseAddr("10.0.0.2"),
			Tags:             []string{"unrelated"},
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "unrelated-node",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-002",
				},
			},
		}

		// Insert both nodes with dangerous_insert
		_, err := store3.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{initialNode, unrelatedNode},
			SyncSource: SyncSourceDangerousInsert,
		})
		require.NoError(t, err)

		// Verify both nodes are at version 0 and current
		result1, err := store3.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "test-node"})
		require.NoError(t, err)
		require.Equal(t, 0, result1.DatacenterNode.Version)
		require.Equal(t, SyncStatusCurrent, result1.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceDangerousInsert, result1.DatacenterNode.Sync.SyncedBy)

		resultUnrelated, err := store3.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "unrelated-node"})
		require.NoError(t, err)
		require.Equal(t, 0, resultUnrelated.DatacenterNode.Version)
		require.Equal(t, SyncStatusCurrent, resultUnrelated.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceDangerousInsert, resultUnrelated.DatacenterNode.Sync.SyncedBy)

		// Update the test-node with dangerous_insert (change hostname to force version bump)
		updatedNode := &DatacenterNode{
			DatacenterNodeID: "test-node",
			ClusterID:        "cluster01",
			Hostname:         "updated-hostname", // Changed hostname
			IP:               netip.MustParseAddr("10.0.0.1"),
			Tags:             []string{"updated"}, // Changed tags
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "test-node",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-001",
				},
			},
		}

		_, err = store3.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{updatedNode},
			SyncSource: SyncSourceDangerousInsert,
		})
		require.NoError(t, err)

		// SetNodeIdentifiers now marks old versions of the same node as stale within the transaction

		// Verify the updated node is at version 1 and current
		result1Updated, err := store3.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "test-node"})
		require.NoError(t, err)
		require.Equal(t, 1, result1Updated.DatacenterNode.Version)
		require.Equal(t, SyncStatusCurrent, result1Updated.DatacenterNode.Sync.Status)
		require.Equal(t, SyncSourceDangerousInsert, result1Updated.DatacenterNode.Sync.SyncedBy)
		require.Equal(t, "updated-hostname", result1Updated.DatacenterNode.Hostname)
		require.Contains(t, result1Updated.DatacenterNode.Tags, "updated")

		// Verify the old version (version 0) of test-node is now stale
		rows, err := pool3.Query(ctx, `
			SELECT version, sync_status, hostname, tags
			FROM datacenter_nodes 
			WHERE datacenter_node_id = $1 
			ORDER BY version`, "test-node")
		require.NoError(t, err)
		defer rows.Close()

		versions := []struct {
			version    int
			syncStatus string
			hostname   string
			tags       []string
		}{}

		for rows.Next() {
			var version int
			var syncStatus string
			var hostname string
			var tags []string
			scanErr := rows.Scan(&version, &syncStatus, &hostname, &tags)
			require.NoError(t, scanErr)
			versions = append(versions, struct {
				version    int
				syncStatus string
				hostname   string
				tags       []string
			}{version, syncStatus, hostname, tags})
		}

		require.Len(t, versions, 2) // Should have 2 versions (0 and 1)

		// Version 0 should be stale
		require.Equal(t, 0, versions[0].version)
		require.Equal(t, "stale", versions[0].syncStatus)
		require.Equal(t, "original-hostname", versions[0].hostname)
		require.Contains(t, versions[0].tags, "initial")

		// Version 1 should be current
		require.Equal(t, 1, versions[1].version)
		require.Equal(t, "current", versions[1].syncStatus)
		require.Equal(t, "updated-hostname", versions[1].hostname)
		require.Contains(t, versions[1].tags, "updated")

		// Verify the unrelated node is still current and unchanged
		resultUnrelatedAfter, err := store3.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "unrelated-node"})
		require.NoError(t, err)
		require.Equal(t, 0, resultUnrelatedAfter.DatacenterNode.Version)                     // Still version 0
		require.Equal(t, SyncStatusCurrent, resultUnrelatedAfter.DatacenterNode.Sync.Status) // Still current
		require.Equal(t, SyncSourceDangerousInsert, resultUnrelatedAfter.DatacenterNode.Sync.SyncedBy)
		require.Equal(t, "unrelated-hostname", resultUnrelatedAfter.DatacenterNode.Hostname)
		require.Contains(t, resultUnrelatedAfter.DatacenterNode.Tags, "unrelated")
	})

	t.Run("Older versions are marked stale", func(t *testing.T) {
		// Create initial version of node
		_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{node1},
			SyncSource: SyncSourceNodeRegistry,
		})
		require.NoError(t, err)

		// Update the node to create version 1 (old version marked stale automatically)
		node1Updated := *node1
		node1Updated.Tags = []string{"gpu", "test", "version1"}
		_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{&node1Updated},
			SyncSource: SyncSourceNodeRegistry,
		})
		require.NoError(t, err)

		// Update again to create version 2 (old versions marked stale automatically)
		node1Updated2 := *node1
		node1Updated2.Tags = []string{"gpu", "test", "version2"}
		_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
			Nodes:      []*DatacenterNode{&node1Updated2},
			SyncSource: SyncSourceNodeRegistry,
		})
		require.NoError(t, err)

		// Verify only the latest version is current
		rows, err := pool.Query(ctx, `
			SELECT version, sync_status 
			FROM datacenter_nodes 
			WHERE datacenter_node_id = $1 
			ORDER BY version`, "node-001")
		require.NoError(t, err)
		defer rows.Close()

		versions := []struct {
			version    int
			syncStatus string
		}{}

		for rows.Next() {
			var version int
			var syncStatus string
			err := rows.Scan(&version, &syncStatus)
			require.NoError(t, err)
			versions = append(versions, struct {
				version    int
				syncStatus string
			}{version, syncStatus})
		}

		require.Len(t, versions, 3)                         // Should have 3 versions (0, 1, 2)
		require.Equal(t, "stale", versions[0].syncStatus)   // version 0
		require.Equal(t, "stale", versions[1].syncStatus)   // version 1
		require.Equal(t, "current", versions[2].syncStatus) // version 2 (latest)
	})
}

// TestSyncStatusHelperMethods tests the helper methods on DatacenterNode
func TestSyncStatusHelperMethods(t *testing.T) {
	node := &DatacenterNode{
		DatacenterNodeID: "test-node",
		Sync: SyncInfo{
			Status: SyncStatusCurrent,
		},
	}

	t.Run("IsSyncCurrent", func(t *testing.T) {
		require.True(t, node.IsSyncCurrent())
		require.False(t, node.IsSyncStale())

		node.Sync.Status = SyncStatusStale
		require.False(t, node.IsSyncCurrent())
		require.True(t, node.IsSyncStale())

		node.Sync.Status = SyncStatusUnknown
		require.False(t, node.IsSyncCurrent())
		require.False(t, node.IsSyncStale())
	})
}

// TestSyncStatusValidation tests the SyncStatus validation
func TestSyncStatusValidation(t *testing.T) {
	testCases := []struct {
		status SyncStatus
		valid  bool
	}{
		{SyncStatusCurrent, true},
		{SyncStatusStale, true},
		{SyncStatusUnknown, true},
		{SyncStatus("invalid"), false},
		{SyncStatus(""), false},
	}

	for _, tc := range testCases {
		t.Run(string(tc.status), func(t *testing.T) {
			require.Equal(t, tc.valid, tc.status.IsValid())
		})
	}
}

func TestGetNodesPagination(t *testing.T) {
	// This test has been removed since GetNodes functionality has been consolidated
	// into the enhanced listNodesWithPagination function
}

func TestListNodesWithPaginationDefaultSortCurrentFirst(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	nodes := []*DatacenterNode{
		{
			DatacenterNodeID: "a-historical-node",
			Hostname:         "a-historical-host",
			ClusterID:        "test-cluster",
			Identifiers:      map[string]*SystemNodeIdentifier{},
		},
		{
			DatacenterNodeID: "z-current-node",
			Hostname:         "z-current-host",
			ClusterID:        "test-cluster",
			Identifiers:      map[string]*SystemNodeIdentifier{},
		},
	}
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: nodes})
	if err != nil {
		t.Fatalf("failed to set node identifiers: %v", err)
	}

	_, err = pool.Exec(ctx, `
		UPDATE datacenter_nodes
		SET sync_status = @sync_status
		WHERE datacenter_node_id = @datacenter_node_id
	`, pgx.NamedArgs{
		"sync_status":        SyncStatusStale.String(),
		"datacenter_node_id": "a-historical-node",
	})
	if err != nil {
		t.Fatalf("failed to mark historical node as stale: %v", err)
	}

	result, err := store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{Page: 1, PageSize: 1})
	if err != nil {
		t.Fatalf("failed to list nodes with pagination: %v", err)
	}
	if result.Total != 2 {
		t.Fatalf("expected total 2, got %d", result.Total)
	}
	if len(result.Nodes) != 1 {
		t.Fatalf("expected 1 node on page, got %d", len(result.Nodes))
	}
	if result.Nodes[0].DatacenterNodeID != "z-current-node" {
		t.Errorf("expected z-current-node first, got %s", result.Nodes[0].DatacenterNodeID)
	}
	if result.Nodes[0].Sync.Status != SyncStatusCurrent {
		t.Errorf("expected sync status current, got %s", result.Nodes[0].Sync.Status)
	}
}

// the id listing answers the rows the full listing does under the same
// filters, as hostname and datacenter node ID alone
func TestListNodeIDsMatchesTheFullListing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	nodes := make([]*DatacenterNode, 0, 5)
	for i := 1; i <= 5; i++ {
		nodes = append(nodes, &DatacenterNode{
			DatacenterNodeID: fmt.Sprintf("node%d", i),
			Hostname:         fmt.Sprintf("host%d", i),
			ClusterID:        "test-cluster",
			Identifiers:      map[string]*SystemNodeIdentifier{"slurm": {DatacenterNodeID: fmt.Sprintf("node%d", i), SystemName: "slurm", SystemNodeID: fmt.Sprintf("s%d", i)}},
		})
	}
	if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: nodes}); err != nil {
		t.Fatalf("set node identifiers: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE datacenter_nodes SET sync_status = @status WHERE datacenter_node_id = 'node2'`, pgx.NamedArgs{"status": SyncStatusStale.String()}); err != nil {
		t.Fatalf("mark node stale: %v", err)
	}

	for _, args := range []listNodesWithPaginationArgs{
		{Page: 1, PageSize: 10, ExactHostnamesFilter: []string{"host1", "host2", "host4", "absent"}, SyncStatus: SyncStatusCurrent},
		{Page: 1, PageSize: 10, ExactHostnamesFilter: []string{"host1", "host2"}},
		{Page: 2, PageSize: 2, SyncStatus: SyncStatusCurrent},
	} {
		full, err := store.listNodesWithPagination(ctx, args)
		if err != nil {
			t.Fatalf("listNodesWithPagination: %v", err)
		}
		got, err := store.listNodeIDs(ctx, args)
		if err != nil {
			t.Fatalf("listNodeIDs: %v", err)
		}
		want := make([]HostnameNodeID, 0, len(full.Nodes))
		for _, node := range full.Nodes {
			want = append(want, HostnameNodeID{Hostname: node.Hostname, DatacenterNodeID: node.DatacenterNodeID})
		}
		slices.SortFunc(want, func(a, b HostnameNodeID) int { return strings.Compare(a.DatacenterNodeID, b.DatacenterNodeID) })
		if !reflect.DeepEqual(got.Nodes, want) {
			t.Errorf("listNodeIDs(%+v) = %v, want %v", args, got.Nodes, want)
		}
	}
	if _, err := store.listNodeIDs(ctx, listNodesWithPaginationArgs{Page: 0, PageSize: 1}); err == nil {
		t.Error("page 0 was accepted")
	}
}

func TestListNodesWithPaginationExplicitFiltering(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	// Create test nodes with various properties for filtering
	// Note: Sync status will be set through SetNodeIdentifiers calls, not in the struct
	nodes := []*DatacenterNode{
		{
			DatacenterNodeID: "node1",
			Hostname:         "host1",
			ClusterID:        "cluster1",
			Tags:             []string{"gpu", "production"},
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node1",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-node1",
				},
			},
		},
		{
			DatacenterNodeID: "node2",
			Hostname:         "host2",
			ClusterID:        "cluster1",
			Tags:             []string{"gpu", "development"},
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node2",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-node2",
				},
			},
		},
		{
			DatacenterNodeID: "node3",
			Hostname:         "host3",
			ClusterID:        "cluster2",
			Tags:             []string{"cpu", "production"},
			Identifiers: map[string]*SystemNodeIdentifier{
				"k8s": {
					DatacenterNodeID: "node3",
					SystemName:       "k8s",
					SystemNodeID:     "k8s-node3",
				},
			},
		},
		{
			DatacenterNodeID: "node4",
			Hostname:         "host4",
			ClusterID:        "cluster2",
			Tags:             []string{"gpu", "production"},
			Identifiers: map[string]*SystemNodeIdentifier{
				"slurm": {
					DatacenterNodeID: "node4",
					SystemName:       "slurm",
					SystemNodeID:     "slurm-node4",
				},
				"k8s": {
					DatacenterNodeID: "node4",
					SystemName:       "k8s",
					SystemNodeID:     "k8s-node4",
				},
			},
		},
	}

	// Set up nodes with different sync statuses:
	// 1. First insert all nodes with NodeRegistry source (all will be current)
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      nodes,
		SyncSource: SyncSourceNodeRegistry,
	})
	require.NoError(t, err)

	// 2. Insert node4 with DangerousInsert to give it a different sync source
	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      []*DatacenterNode{nodes[3]}, // node4
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	// 3. Mark ALL nodes stale first, then sync only node1 and node3
	_, err = store.markAllCurrentNodesStale(ctx, markAllCurrentNodesStaleArgs{})
	require.NoError(t, err)

	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      []*DatacenterNode{nodes[0], nodes[2]}, // node1, node3
		SyncSource: SyncSourceNodeRegistry,
	})
	require.NoError(t, err)

	// Now we should have:
	// - node1: current (SyncSourceNodeRegistry)
	// - node2: stale (SyncSourceNodeRegistry)
	// - node3: current (SyncSourceNodeRegistry)
	// - node4: stale (was marked stale by markAllCurrentNodesStale) - but we need it to be unknown

	// 4. To get node4 as unknown, we need to manually update it in the database
	// since there's no sync source that creates "unknown" status automatically
	_, err = pool.Exec(ctx, `
		UPDATE datacenter_nodes 
		SET sync_status = 'unknown'
		WHERE datacenter_node_id = 'node4'
		AND version = (SELECT MAX(version) FROM datacenter_nodes WHERE datacenter_node_id = 'node4')
	`)
	require.NoError(t, err)

	type expectedResult struct {
		nodes []*DatacenterNode
	}

	tests := []struct {
		name     string
		args     listNodesWithPaginationArgs
		expected expectedResult
	}{
		{
			name: "No filters - get all nodes",
			args: listNodesWithPaginationArgs{},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[0], nodes[1], nodes[2], nodes[3]},
			},
		},
		{
			name: "Filter by single tag",
			args: listNodesWithPaginationArgs{
				ExactTags: []string{"gpu"},
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[0], nodes[1], nodes[3]},
			},
		},
		{
			name: "Filter by multiple tags (AND logic)",
			args: listNodesWithPaginationArgs{
				ExactTags: []string{"gpu", "production"},
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[0], nodes[3]},
			},
		},
		{
			name: "Filter by sync status - current",
			args: listNodesWithPaginationArgs{
				SyncStatus: SyncStatusCurrent,
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[0], nodes[2]},
			},
		},
		{
			name: "Filter by sync status - stale",
			args: listNodesWithPaginationArgs{
				SyncStatus: SyncStatusStale,
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[1]},
			},
		},
		{
			name: "Filter by sync status - unknown",
			args: listNodesWithPaginationArgs{
				SyncStatus: SyncStatusUnknown,
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[3]},
			},
		},
		{
			name: "Filter by single cluster ID",
			args: listNodesWithPaginationArgs{
				ExactClusterIDs: []string{"cluster1"},
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[0], nodes[1]},
			},
		},
		{
			name: "Filter by multiple cluster IDs",
			args: listNodesWithPaginationArgs{
				ExactClusterIDs: []string{"cluster1", "cluster2"},
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[0], nodes[1], nodes[2], nodes[3]},
			},
		},
		{
			name: "Combined filters - tags and sync status",
			args: listNodesWithPaginationArgs{
				ExactTags:  []string{"production"},
				SyncStatus: SyncStatusCurrent,
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[0], nodes[2]},
			},
		},
		{
			name: "Combined filters - tags, sync status, and cluster",
			args: listNodesWithPaginationArgs{
				ExactTags:       []string{"gpu"},
				SyncStatus:      SyncStatusCurrent,
				ExactClusterIDs: []string{"cluster1"},
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{nodes[0]},
			},
		},
		{
			name: "No matching results",
			args: listNodesWithPaginationArgs{
				ExactTags: []string{"nonexistent"},
			},
			expected: expectedResult{
				nodes: []*DatacenterNode{},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Set pagination parameters to get all results
			tt.args.Page = 1
			tt.args.PageSize = 1000

			result, err := store.listNodesWithPagination(ctx, tt.args)
			require.NoError(t, err)
			require.NotNil(t, result)
			require.NotNil(t, result.Nodes)

			// Check that we got the expected number of nodes
			require.Equal(t, len(tt.expected.nodes), len(result.Nodes))

			// Create a map of expected nodes by ID for easier comparison
			expectedNodesByID := make(map[string]*DatacenterNode)
			for _, node := range tt.expected.nodes {
				expectedNodesByID[node.DatacenterNodeID] = node
			}

			// Compare each result node with its expected counterpart
			for _, resultNode := range result.Nodes {
				expectedNode, exists := expectedNodesByID[resultNode.DatacenterNodeID]
				require.True(t, exists, "Unexpected node ID: %s", resultNode.DatacenterNodeID)

				// Update timestamps to match for comparison
				expectedNode.UpdatedAt = resultNode.UpdatedAt
				for systemName := range expectedNode.Identifiers {
					if resultIdentifier, ok := resultNode.Identifiers[systemName]; ok {
						expectedIdentifier := expectedNode.Identifiers[systemName]
						expectedIdentifier.UpdatedAt = resultIdentifier.UpdatedAt
						expectedIdentifier.Version = resultIdentifier.Version
						expectedNode.Identifiers[systemName] = expectedIdentifier
					}
				}
				expectedNode.Version = resultNode.Version

				if !expectedNode.Equal(resultNode) {
					t.Errorf("node not equal:\ngot:  %#v\nwant: %#v", resultNode, expectedNode)
				}
			}
		})
	}
}

// TestMarkAllCurrentNodesStale verifies that markAllCurrentNodesStale correctly marks all current nodes as stale,
// and that subsequent SetNodeIdentifiers calls mark the synced nodes as current
func TestMarkAllCurrentNodesStale(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	store := NewNodeRegistryStore(pool, nil)

	// Create nodes
	node1 := &DatacenterNode{
		DatacenterNodeID: "stale-test-node-1",
		ClusterID:        "test-cluster",
		Hostname:         "stale-host-1.example.com",
	}
	node2 := &DatacenterNode{
		DatacenterNodeID: "stale-test-node-2",
		ClusterID:        "test-cluster",
		Hostname:         "stale-host-2.example.com",
	}
	node3 := &DatacenterNode{
		DatacenterNodeID: "stale-test-node-3",
		ClusterID:        "test-cluster",
		Hostname:         "stale-host-3.example.com",
	}

	// Insert all nodes
	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      []*DatacenterNode{node1, node2, node3},
		SyncSource: SyncSourceNodeRegistry,
	})
	require.NoError(t, err)

	// All nodes should be "current" initially
	for _, nodeID := range []string{"stale-test-node-1", "stale-test-node-2", "stale-test-node-3"} {
		result, getErr := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: nodeID})
		require.NoError(t, getErr)
		require.Equal(t, SyncStatusCurrent, result.DatacenterNode.Sync.Status)
	}

	// Mark ALL nodes stale first
	_, err = store.markAllCurrentNodesStale(ctx, markAllCurrentNodesStaleArgs{})
	require.NoError(t, err)

	// Now sync only node1 and node2 (they become current)
	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes:      []*DatacenterNode{node1, node2},
		SyncSource: SyncSourceNodeRegistry,
	})
	require.NoError(t, err)

	// node1 and node2 should be "current"
	result1, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "stale-test-node-1"})
	require.NoError(t, err)
	require.Equal(t, SyncStatusCurrent, result1.DatacenterNode.Sync.Status, "node1 should be current")

	result2, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "stale-test-node-2"})
	require.NoError(t, err)
	require.Equal(t, SyncStatusCurrent, result2.DatacenterNode.Sync.Status, "node2 should be current")

	// node3 should remain "stale" (was marked stale, never re-synced)
	result3, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "stale-test-node-3"})
	require.NoError(t, err)
	require.Equal(t, SyncStatusStale, result3.DatacenterNode.Sync.Status, "node3 should be marked stale")
}

// TestListNodesWithPaginationMultiplePages verifies that the pagination loop pattern
// correctly fetches all nodes across multiple pages. This validates the fix for a bug
// where the loop condition exited prematurely, missing nodes beyond the first few pages.
//
// The same pagination pattern is used by the list_nodes Starlark function iterator.
func TestListNodesWithPaginationMultiplePages(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	// Create 100 nodes to ensure multiple pages are needed
	nodeCount := 100
	nodes := make([]*DatacenterNode, nodeCount)
	for i := 0; i < nodeCount; i++ {
		nodes[i] = &DatacenterNode{
			DatacenterNodeID: fmt.Sprintf("node%03d", i+1),
			Hostname:         fmt.Sprintf("host%03d", i+1),
			ClusterID:        "test-cluster",
			Identifiers:      map[string]*SystemNodeIdentifier{},
			Tags:             []string{},
		}
	}

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: nodes})
	require.NoError(t, err)

	// Fetch nodes with a small page size to force multiple pages
	pageSize := 25
	var allNodes []*DatacenterNode

	for page := 1; ; page++ {
		result, err := store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{
			Page:     page,
			PageSize: pageSize,
		})
		require.NoError(t, err)

		allNodes = append(allNodes, result.Nodes...)

		// Break if we've fetched all nodes, or if no more results are returned
		if len(allNodes) >= result.Total || len(result.Nodes) == 0 {
			break
		}
	}

	// Verify we got all nodes
	require.Equal(t, nodeCount, len(allNodes), "Should fetch all %d nodes across multiple pages", nodeCount)
}

func TestBufferAndCommitNodes(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	nodes := []*DatacenterNode{
		{DatacenterNodeID: "n1", ClusterID: "c1", Hostname: "h1", Identifiers: map[string]*SystemNodeIdentifier{}},
		{DatacenterNodeID: "n2", ClusterID: "c1", Hostname: "h2", Identifiers: map[string]*SystemNodeIdentifier{}},
		{DatacenterNodeID: "n3", ClusterID: "c1", Hostname: "h3", Identifiers: map[string]*SystemNodeIdentifier{}},
	}

	t.Run("buffer then commit inserts all nodes atomically", func(t *testing.T) {
		runID := "run-1"
		_, err := store.BufferNodes(ctx, BufferNodesArgs{SyncRunID: runID, BatchIndex: 0, Nodes: nodes[:2]})
		require.NoError(t, err)
		_, err = store.BufferNodes(ctx, BufferNodesArgs{SyncRunID: runID, BatchIndex: 1, Nodes: nodes[2:]})
		require.NoError(t, err)

		_, err = store.CommitBufferedNodes(ctx, CommitBufferedNodesArgs{SyncRunID: runID, SyncSource: SyncSourceNodeRegistry})
		require.NoError(t, err)

		for _, n := range nodes {
			result, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: n.DatacenterNodeID})
			require.NoError(t, err)
			require.Equal(t, SyncStatusCurrent, result.DatacenterNode.Sync.Status)
			require.Equal(t, SyncSourceNodeRegistry, result.DatacenterNode.Sync.SyncedBy)
		}
	})

	t.Run("commit marks nodes not in batch as stale for NodeRegistry source", func(t *testing.T) {
		runID := "run-2"
		_, err := store.BufferNodes(ctx, BufferNodesArgs{SyncRunID: runID, BatchIndex: 0, Nodes: nodes[:1]})
		require.NoError(t, err)

		_, err = store.CommitBufferedNodes(ctx, CommitBufferedNodesArgs{SyncRunID: runID, SyncSource: SyncSourceNodeRegistry})
		require.NoError(t, err)

		r1, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "n1"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, r1.DatacenterNode.Sync.Status)

		r2, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "n2"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusStale, r2.DatacenterNode.Sync.Status)
	})

	t.Run("batch index retry replaces rather than duplicates", func(t *testing.T) {
		runID := "run-3"
		_, err := store.BufferNodes(ctx, BufferNodesArgs{SyncRunID: runID, BatchIndex: 0, Nodes: nodes[:1]})
		require.NoError(t, err)
		// Retry with different data at same index
		_, err = store.BufferNodes(ctx, BufferNodesArgs{SyncRunID: runID, BatchIndex: 0, Nodes: nodes[1:2]})
		require.NoError(t, err)

		_, err = store.CommitBufferedNodes(ctx, CommitBufferedNodesArgs{SyncRunID: runID, SyncSource: SyncSourceDangerousInsert})
		require.NoError(t, err)

		// n2 should be committed (the retry), not n1 (the first attempt)
		r, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: "n2"})
		require.NoError(t, err)
		require.Equal(t, SyncStatusCurrent, r.DatacenterNode.Sync.Status)
	})

	t.Run("commit with missing buffer returns non-retryable error", func(t *testing.T) {
		_, err := store.CommitBufferedNodes(ctx, CommitBufferedNodesArgs{SyncRunID: "nonexistent", SyncSource: SyncSourceNodeRegistry})
		require.Error(t, err)
		require.Contains(t, err.Error(), "no buffered nodes found")
	})

	t.Run("buffer cleans up after successful commit", func(t *testing.T) {
		runID := "run-4"
		_, err := store.BufferNodes(ctx, BufferNodesArgs{SyncRunID: runID, BatchIndex: 0, Nodes: nodes[:1]})
		require.NoError(t, err)
		_, err = store.CommitBufferedNodes(ctx, CommitBufferedNodesArgs{SyncRunID: runID, SyncSource: SyncSourceDangerousInsert})
		require.NoError(t, err)

		// Second commit on same runID should fail — buffer was deleted
		_, err = store.CommitBufferedNodes(ctx, CommitBufferedNodesArgs{SyncRunID: runID, SyncSource: SyncSourceDangerousInsert})
		require.Error(t, err)
		require.Contains(t, err.Error(), "no buffered nodes found")
	})
}

func tenantIsolationNode(dcnid, clusterID, hostname, ip, systemNodeID string, categories ...string) *DatacenterNode {
	return &DatacenterNode{
		DatacenterNodeID: dcnid,
		ClusterID:        clusterID,
		Hostname:         hostname,
		IP:               netip.MustParseAddr(ip),
		Categories:       categories,
		Identifiers: map[string]*SystemNodeIdentifier{
			"sysA": {
				DatacenterNodeID: dcnid,
				SystemName:       "sysA",
				SystemNodeID:     systemNodeID,
			},
		},
	}
}

func TestTenantIsolation_SetAndGetNodeByID(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	tenantA := uuid.New()
	tenantB := uuid.New()

	_, err := store.SetNodeIdentifiers(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()),
		SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{tenantIsolationNode("shared-id", "cl", "host-a", "192.0.2.10", "tenant-a-sys-id")}, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)

	// Same datacenter_node_id under tenant B. New unique constraint makes this legal.
	_, err = store.SetNodeIdentifiers(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()),
		SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{tenantIsolationNode("shared-id", "cl", "host-b", "192.0.2.11", "tenant-b-sys-id")}, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)

	a, err := store.getNodeByID(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()), getNodeByIDArgs{DatacenterNodeID: "shared-id"})
	require.NoError(t, err)
	require.Equal(t, "host-a", a.DatacenterNode.Hostname)
	require.Equal(t, tenantA, a.DatacenterNode.TenantUUID)

	b, err := store.getNodeByID(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()), getNodeByIDArgs{DatacenterNodeID: "shared-id"})
	require.NoError(t, err)
	require.Equal(t, "host-b", b.DatacenterNode.Hostname)
	require.Equal(t, tenantB, b.DatacenterNode.TenantUUID)

	_, err = store.getNodeByID(context.Background(), getNodeByIDArgs{DatacenterNodeID: "shared-id"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no rows in result set")
}

func TestTenantIsolation_GetNodeByHostname(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	tenantA := uuid.New()
	tenantB := uuid.New()

	_, err := store.SetNodeIdentifiers(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()),
		SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{tenantIsolationNode("node-a", "cluster-x", "shared-host", "192.0.2.20", "tenant-a-host-sys-id")}, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)
	_, err = store.SetNodeIdentifiers(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()),
		SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{tenantIsolationNode("node-b", "cluster-x", "shared-host", "192.0.2.21", "tenant-b-host-sys-id")}, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)

	a, err := store.getNodeByHostname(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()), getNodeByHostnameArgs{ClusterID: "cluster-x", Hostname: "shared-host"})
	require.NoError(t, err)
	require.Equal(t, "node-a", a.DatacenterNode.DatacenterNodeID)

	b, err := store.getNodeByHostname(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()), getNodeByHostnameArgs{ClusterID: "cluster-x", Hostname: "shared-host"})
	require.NoError(t, err)
	require.Equal(t, "node-b", b.DatacenterNode.DatacenterNodeID)
}

func TestTenantIsolation_GetNodeBySystemNodeID(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String())

	_, err := store.SetNodeIdentifiers(ctxA,
		SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{tenantIsolationNode("system-node-a", "cluster-x", "host-a", "192.0.2.30", "shared-system-node-id")}, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)
	_, err = store.SetNodeIdentifiers(ctxB,
		SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{tenantIsolationNode("system-node-b", "cluster-x", "host-b", "192.0.2.31", "shared-system-node-id")}, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)

	a, err := store.getNodeBySystemNodeID(ctxA, getNodeBySystemNodeIDArgs{ClusterID: "cluster-x", SystemName: "sysA", SystemNodeID: "shared-system-node-id"})
	require.NoError(t, err)
	require.Equal(t, "system-node-a", a.DatacenterNode.DatacenterNodeID)
	require.Equal(t, tenantA, a.DatacenterNode.TenantUUID)

	b, err := store.getNodeBySystemNodeID(ctxB, getNodeBySystemNodeIDArgs{ClusterID: "cluster-x", SystemName: "sysA", SystemNodeID: "shared-system-node-id"})
	require.NoError(t, err)
	require.Equal(t, "system-node-b", b.DatacenterNode.DatacenterNodeID)
	require.Equal(t, tenantB, b.DatacenterNode.TenantUUID)

	_, err = store.getNodeBySystemNodeID(context.Background(), getNodeBySystemNodeIDArgs{ClusterID: "cluster-x", SystemName: "sysA", SystemNodeID: "shared-system-node-id"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no rows in result set")
}

func TestTenantIsolation_ListAndClusters(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	tenantA := uuid.New()
	tenantB := uuid.New()

	_, err := store.SetNodeIdentifiers(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()), SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{
		tenantIsolationNode("a1", "cluster-a", "a1-host", "192.0.2.40", "a1-sys-id"),
		tenantIsolationNode("a2", "cluster-a", "a2-host", "192.0.2.41", "a2-sys-id"),
	}, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)

	_, err = store.SetNodeIdentifiers(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()), SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{
		tenantIsolationNode("b1", "cluster-b", "b1-host", "192.0.2.42", "b1-sys-id"),
	}, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)

	resA, err := store.listNodesWithPagination(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()), listNodesWithPaginationArgs{Page: 1, PageSize: 10})
	require.NoError(t, err)
	require.Equal(t, 2, resA.Total)
	for _, n := range resA.Nodes {
		require.Equal(t, tenantA, n.TenantUUID)
	}

	resB, err := store.listNodesWithPagination(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()), listNodesWithPaginationArgs{Page: 1, PageSize: 10})
	require.NoError(t, err)
	require.Equal(t, 1, resB.Total)
	require.Equal(t, tenantB, resB.Nodes[0].TenantUUID)

	clustersA, err := store.getClusterIDs(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()))
	require.NoError(t, err)
	require.Equal(t, []string{"cluster-a"}, clustersA)

	clustersB, err := store.getClusterIDs(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()))
	require.NoError(t, err)
	require.Equal(t, []string{"cluster-b"}, clustersB)
}

func TestTenantIsolation_ListLatestVersionPerTenant(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), uuid.NewString())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), uuid.NewString())

	// Both tenants hold the same node ID, and only tenant B moves it to newer node and identifier versions.
	writes := []struct {
		ctx  context.Context
		node *DatacenterNode
	}{
		{ctxA, tenantIsolationNode("shared-id", "cl", "host-a", "192.0.2.70", "a-sys-id")},
		{ctxB, tenantIsolationNode("shared-id", "cl", "host-b", "192.0.2.71", "b-sys-id")},
		{ctxB, tenantIsolationNode("shared-id", "cl", "host-b2", "192.0.2.71", "b-sys-id-2")},
	}
	for _, w := range writes {
		if _, err := store.SetNodeIdentifiers(w.ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{w.node}, SyncSource: SyncSourceDangerousInsert}); err != nil {
			t.Fatalf("SetNodeIdentifiers(%s): %v", w.node.Hostname, err)
		}
	}

	res, err := store.listNodesWithPagination(ctxA, listNodesWithPaginationArgs{Page: 1, PageSize: 10})
	if err != nil {
		t.Fatalf("listNodesWithPagination: %v", err)
	}
	if res.Total != 1 || len(res.Nodes) != 1 {
		t.Fatalf("total = %d with %d nodes, want 1 node", res.Total, len(res.Nodes))
	}
	if got := res.Nodes[0].Hostname; got != "host-a" {
		t.Fatalf("hostname = %q, want host-a", got)
	}
	if got := res.Nodes[0].Identifiers["sysA"]; got == nil || got.SystemNodeID != "a-sys-id" {
		t.Fatalf("sysA identifier = %+v, want a-sys-id", got)
	}
}

func TestTenantIsolation_StaleMarkingScope(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	tenantA := uuid.New()
	tenantB := uuid.New()

	_, err := store.SetNodeIdentifiers(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()),
		SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{tenantIsolationNode("a1", "cluster-a", "a1-host", "192.0.2.50", "a1-sys-id")}, SyncSource: SyncSourceNodeRegistry})
	require.NoError(t, err)
	_, err = store.SetNodeIdentifiers(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()),
		SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{tenantIsolationNode("b1", "cluster-b", "b1-host", "192.0.2.51", "b1-sys-id")}, SyncSource: SyncSourceNodeRegistry})
	require.NoError(t, err)

	// Tenant A runs the bulk-stale helper; tenant B's node must stay current.
	_, err = store.markAllCurrentNodesStale(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()), markAllCurrentNodesStaleArgs{})
	require.NoError(t, err)

	aNode, err := store.getNodeByID(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String()), getNodeByIDArgs{DatacenterNodeID: "a1"})
	require.NoError(t, err)
	require.Equal(t, SyncStatusStale, aNode.DatacenterNode.Sync.Status)

	bNode, err := store.getNodeByID(tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String()), getNodeByIDArgs{DatacenterNodeID: "b1"})
	require.NoError(t, err)
	require.Equal(t, SyncStatusCurrent, bNode.DatacenterNode.Sync.Status, "tenant B's node should not be marked stale by tenant A's sync")
}

func TestTenantIsolation_CommitBufferedNodes(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String())
	const sharedRunID = "shared-run"

	_, err := store.BufferNodes(ctxA, BufferNodesArgs{
		SyncRunID:  sharedRunID,
		BatchIndex: 0,
		Nodes:      []*DatacenterNode{tenantIsolationNode("a1", "cluster-a", "a1-host", "192.0.2.60", "a1-sys-id")},
	})
	require.NoError(t, err)
	_, err = store.BufferNodes(ctxB, BufferNodesArgs{
		SyncRunID:  sharedRunID,
		BatchIndex: 0,
		Nodes:      []*DatacenterNode{tenantIsolationNode("b1", "cluster-b", "b1-host", "192.0.2.61", "b1-sys-id")},
	})
	require.NoError(t, err)

	_, err = store.CommitBufferedNodes(ctxA, CommitBufferedNodesArgs{SyncRunID: sharedRunID, SyncSource: SyncSourceNodeRegistry})
	require.NoError(t, err)
	_, err = store.CommitBufferedNodes(ctxB, CommitBufferedNodesArgs{SyncRunID: sharedRunID, SyncSource: SyncSourceNodeRegistry})
	require.NoError(t, err)

	aNode, err := store.getNodeByID(ctxA, getNodeByIDArgs{DatacenterNodeID: "a1"})
	require.NoError(t, err)
	require.Equal(t, SyncStatusCurrent, aNode.DatacenterNode.Sync.Status)

	bNode, err := store.getNodeByID(ctxB, getNodeByIDArgs{DatacenterNodeID: "b1"})
	require.NoError(t, err)
	require.Equal(t, SyncStatusCurrent, bNode.DatacenterNode.Sync.Status)
}

func TestGetCategoryNames(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	// Empty store returns nil (no categories).
	names, err := store.getCategoryNames(ctx)
	require.NoError(t, err)
	require.Nil(t, names)

	// Seed nodes with overlapping categories.
	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes: []*DatacenterNode{
			tenantIsolationNode("cat-node-1", "c1", "host1", "192.0.2.1", "cat-1-sys", "gpu", "storage"),
			tenantIsolationNode("cat-node-2", "c1", "host2", "192.0.2.2", "cat-2-sys", "gpu"),
		},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	names, err = store.getCategoryNames(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"gpu", "storage"}, names)

	// Tenant isolation: a second tenant's categories must not appear.
	tenantB := uuid.New()
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantB.String())
	_, err = store.SetNodeIdentifiers(ctxB, SetNodeIdentifiersArgs{
		Nodes: []*DatacenterNode{
			tenantIsolationNode("b-node-1", "b1", "b-host1", "192.0.2.1", "b-sys-1", "compute"),
		},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	names, err = store.getCategoryNames(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"gpu", "storage"}, names, "tenant B categories must not appear in tenant A's results")

	namesB, err := store.getCategoryNames(ctxB)
	require.NoError(t, err)
	require.Equal(t, []string{"compute"}, namesB)
}

func TestGetCategoryNamesIgnoresOldVersions(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes: []*DatacenterNode{
			tenantIsolationNode("cat-node-1", "c1", "host1", "192.0.2.1", "cat-1-sys", "gpu", "storage"),
			tenantIsolationNode("cat-node-2", "c1", "host2", "192.0.2.2", "cat-2-sys", "gpu"),
		},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	// Bump cat-node-1 to a new version with different categories.
	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes: []*DatacenterNode{
			tenantIsolationNode("cat-node-1", "c1", "host1", "192.0.2.1", "cat-1-sys", "compute"),
		},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	names, err := store.getCategoryNames(ctx)
	require.NoError(t, err)
	// cat-node-1 v1=["compute"], cat-node-2 v0=["gpu"]; "storage" must not appear.
	require.Equal(t, []string{"compute", "gpu"}, names)
}

func TestListNodesWithPaginationCategoryFilter(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	nodes := []*DatacenterNode{
		tenantIsolationNode("cnode-1", "cc1", "chost1", "192.0.2.1", "cnode-1-sys", "gpu"),
		tenantIsolationNode("cnode-2", "cc1", "chost2", "192.0.2.2", "cnode-2-sys", "storage"),
		tenantIsolationNode("cnode-3", "cc1", "chost3", "192.0.2.3", "cnode-3-sys", "gpu", "storage"),
	}

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: nodes, SyncSource: SyncSourceDangerousInsert})
	require.NoError(t, err)

	tests := []struct {
		name          string
		categories    []string
		expectedCount int
		expectedIDs   []string
	}{
		{
			name:          "no filter returns all",
			categories:    nil,
			expectedCount: 3,
		},
		{
			name:          "single category matches two nodes",
			categories:    []string{"gpu"},
			expectedCount: 2,
			expectedIDs:   []string{"cnode-1", "cnode-3"},
		},
		{
			name:          "OR logic: either category matches all nodes",
			categories:    []string{"gpu", "storage"},
			expectedCount: 3,
		},
		{
			name:          "category with no matches returns empty",
			categories:    []string{"compute"},
			expectedCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{
				Page:            1,
				PageSize:        10,
				ExactCategories: tt.categories,
			})
			require.NoError(t, err)
			require.Equal(t, tt.expectedCount, res.Total)
			if tt.expectedIDs != nil {
				actualIDs := make([]string, len(res.Nodes))
				for i, n := range res.Nodes {
					actualIDs[i] = n.DatacenterNodeID
				}
				sort.Strings(actualIDs)
				sort.Strings(tt.expectedIDs)
				require.Equal(t, tt.expectedIDs, actualIDs)
			}
		})
	}
}

func TestListNodesWithPaginationCategoryFilterIgnoresOldVersions(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()
	store := NewNodeRegistryStore(pool, nil)

	_, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes: []*DatacenterNode{
			tenantIsolationNode("cnode-1", "cc1", "chost1", "192.0.2.1", "cnode-1-sys", "gpu"),
			tenantIsolationNode("cnode-2", "cc1", "chost2", "192.0.2.2", "cnode-2-sys", "storage"),
			tenantIsolationNode("cnode-3", "cc1", "chost3", "192.0.2.3", "cnode-3-sys", "gpu", "storage"),
		},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	// Bump cnode-1 to a new version without "gpu".
	_, err = store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{
		Nodes: []*DatacenterNode{
			tenantIsolationNode("cnode-1", "cc1", "chost1", "192.0.2.1", "cnode-1-sys", "storage"),
		},
		SyncSource: SyncSourceDangerousInsert,
	})
	require.NoError(t, err)

	// cnode-1 v1=["storage"], cnode-2 v0=["storage"], cnode-3 v0=["gpu","storage"]
	// filter ["gpu"] must return only cnode-3; the stale v0 row for cnode-1 must not match.
	res, err := store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{
		Page:            1,
		PageSize:        10,
		ExactCategories: []string{"gpu"},
	})
	require.NoError(t, err)
	require.Equal(t, 1, res.Total)
	require.Equal(t, "cnode-3", res.Nodes[0].DatacenterNodeID)
}

func TestListNodesWithPaginationLatestIdentifiers(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)
	node := func(sysAID string) *DatacenterNode {
		return &DatacenterNode{
			DatacenterNodeID: "node-1",
			ClusterID:        "c1",
			Hostname:         "host1",
			Identifiers: map[string]*SystemNodeIdentifier{
				"sysA": {DatacenterNodeID: "node-1", SystemName: "sysA", SystemNodeID: sysAID},
				"sysB": {DatacenterNodeID: "node-1", SystemName: "sysB", SystemNodeID: "b-0"},
			},
		}
	}

	// sysA moves to a newer identifier version while sysB keeps its first one.
	for _, sysAID := range []string{"a-0", "a-1"} {
		if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{node(sysAID)}, SyncSource: SyncSourceDangerousInsert}); err != nil {
			t.Fatalf("SetNodeIdentifiers(%s): %v", sysAID, err)
		}
	}

	res, err := store.listNodesWithPagination(ctx, listNodesWithPaginationArgs{Page: 1, PageSize: 10})
	if err != nil {
		t.Fatalf("listNodesWithPagination: %v", err)
	}
	if len(res.Nodes) != 1 {
		t.Fatalf("nodes = %d, want 1", len(res.Nodes))
	}
	got := map[string]string{}
	for name, identifier := range res.Nodes[0].Identifiers {
		got[name] = identifier.SystemNodeID
	}
	if want := map[string]string{"sysA": "a-1", "sysB": "b-0"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("identifiers = %v, want %v", got, want)
	}
}

func TestSetNodeIdentifiersSeesEarlierNodesInTheSameCall(t *testing.T) {
	type nodeRow struct {
		ID       string
		Version  int
		Hostname string
		IP       string
		Status   string
		SyncedBy string
		Synced   bool
	}
	type identifierRow struct {
		ID           string
		SystemNodeID string
		Version      int
	}
	node := func(id, hostname, ip, slurmID string) *DatacenterNode {
		n := &DatacenterNode{DatacenterNodeID: id, ClusterID: "c1", Hostname: hostname, Identifiers: map[string]*SystemNodeIdentifier{}}
		if ip != "" {
			n.IP = netip.MustParseAddr(ip)
		}
		if slurmID != "" {
			n.Identifiers["slurm"] = &SystemNodeIdentifier{DatacenterNodeID: id, SystemName: "slurm", SystemNodeID: slurmID}
		}
		return n
	}

	tests := []struct {
		name            string
		seed            []*DatacenterNode
		call            []*DatacenterNode
		wantNodes       []nodeRow
		wantIdentifiers []identifierRow
	}{
		{
			name: "hostname taken by an earlier node",
			seed: []*DatacenterNode{node("a", "h1", "", "")},
			call: []*DatacenterNode{node("a", "h3", "", ""), node("c", "h3", "", "")},
			wantNodes: []nodeRow{
				{ID: "a", Version: 0, Hostname: "h1", Status: "stale", SyncedBy: "seed"},
				{ID: "a", Version: 1, Hostname: "h3", Status: "current", SyncedBy: SyncSourceNodeRegistry, Synced: true},
				{ID: "c", Version: 2, Hostname: "h3", Status: "current", SyncedBy: SyncSourceNodeRegistry, Synced: true},
			},
		},
		{
			name: "ip taken by an earlier node",
			seed: []*DatacenterNode{node("a", "h1", "10.0.0.1", "")},
			call: []*DatacenterNode{node("a", "h1", "10.0.0.3", ""), node("c", "h3", "10.0.0.3", "")},
			wantNodes: []nodeRow{
				{ID: "a", Version: 0, Hostname: "h1", IP: "10.0.0.1", Status: "stale", SyncedBy: "seed"},
				{ID: "a", Version: 1, Hostname: "h1", IP: "10.0.0.3", Status: "current", SyncedBy: SyncSourceNodeRegistry, Synced: true},
				{ID: "c", Version: 2, Hostname: "h3", IP: "10.0.0.3", Status: "current", SyncedBy: SyncSourceNodeRegistry, Synced: true},
			},
		},
		{
			name: "same node changed twice",
			seed: []*DatacenterNode{node("a", "h1", "", "")},
			call: []*DatacenterNode{node("a", "h2", "", ""), node("a", "h3", "", "")},
			wantNodes: []nodeRow{
				{ID: "a", Version: 0, Hostname: "h1", Status: "stale", SyncedBy: "seed"},
				{ID: "a", Version: 1, Hostname: "h2", Status: "stale", SyncedBy: SyncSourceNodeRegistry, Synced: true},
				{ID: "a", Version: 2, Hostname: "h3", Status: "current", SyncedBy: SyncSourceNodeRegistry, Synced: true},
			},
		},
		{
			name: "same node unchanged then changed",
			seed: []*DatacenterNode{node("a", "h1", "", "")},
			call: []*DatacenterNode{node("a", "h1", "", ""), node("a", "h2", "", "")},
			wantNodes: []nodeRow{
				{ID: "a", Version: 0, Hostname: "h1", Status: "stale", SyncedBy: SyncSourceNodeRegistry, Synced: true},
				{ID: "a", Version: 1, Hostname: "h2", Status: "current", SyncedBy: SyncSourceNodeRegistry, Synced: true},
			},
		},
		{
			name: "same identifier changed twice",
			seed: []*DatacenterNode{node("a", "h1", "", "s0")},
			call: []*DatacenterNode{node("a", "h1", "", "s1"), node("a", "h1", "", "s2")},
			wantNodes: []nodeRow{
				{ID: "a", Version: 0, Hostname: "h1", Status: "current", SyncedBy: SyncSourceNodeRegistry, Synced: true},
			},
			wantIdentifiers: []identifierRow{
				{ID: "a", SystemNodeID: "s0", Version: 0},
				{ID: "a", SystemNodeID: "s1", Version: 1},
				{ID: "a", SystemNodeID: "s2", Version: 2},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			pool := dbtest.NewMaestroTestDB(t)
			store := NewNodeRegistryStore(pool, nil)

			if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: tt.seed, SyncSource: "seed"}); err != nil {
				t.Fatalf("seed: %v", err)
			}
			var seededAt time.Time
			if err := pool.QueryRow(ctx, "SELECT now()").Scan(&seededAt); err != nil {
				t.Fatalf("read seed time: %v", err)
			}
			if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: tt.call}); err != nil {
				t.Fatalf("SetNodeIdentifiers: %v", err)
			}

			rows, err := pool.Query(ctx, `
				SELECT datacenter_node_id, version, hostname, COALESCE(host(ip), ''), sync_status::text, synced_by, last_synced_at > @seeded_at
				FROM datacenter_nodes ORDER BY datacenter_node_id, version`,
				pgx.NamedArgs{"seeded_at": seededAt})
			if err != nil {
				t.Fatalf("query nodes: %v", err)
			}
			gotNodes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[nodeRow])
			if err != nil {
				t.Fatalf("collect nodes: %v", err)
			}
			if !slices.Equal(gotNodes, tt.wantNodes) {
				t.Fatalf("nodes = %+v, want %+v", gotNodes, tt.wantNodes)
			}

			rows, err = pool.Query(ctx, `
				SELECT datacenter_node_id, system_node_id, version
				FROM datacenter_node_identifiers ORDER BY datacenter_node_id, system_name, version`)
			if err != nil {
				t.Fatalf("query identifiers: %v", err)
			}
			gotIdentifiers, err := pgx.CollectRows(rows, pgx.RowToStructByPos[identifierRow])
			if err != nil {
				t.Fatalf("collect identifiers: %v", err)
			}
			if !slices.Equal(gotIdentifiers, tt.wantIdentifiers) {
				t.Fatalf("identifiers = %+v, want %+v", gotIdentifiers, tt.wantIdentifiers)
			}
		})
	}
}

func TestNodeValuePatterns(t *testing.T) {
	valid := func(field, value string) bool {
		switch field {
		case "hostname":
			invalidField, _ := invalidNodeName("node-1", value)
			return invalidField == ""
		case "datacenter_node_id":
			invalidField, _ := invalidNodeName(value, "host-1")
			return invalidField == ""
		default:
			return systemNodeIDPattern.MatchString(value)
		}
	}

	tests := []struct {
		field string
		value string
		want  bool
	}{
		{"hostname", "gpu-001.example.com", true},
		{"hostname", "nvl72043-T17", true},
		{"hostname", "a_b", true},
		{"hostname", "", true},
		{"hostname", "-rf", false},
		{"hostname", "a b", false},
		{"hostname", "a;reboot", false},
		{"hostname", "$(id)", false},
		{"hostname", "a`id`", false},
		{"hostname", "a'b", false},
		{"hostname", `a"b`, false},
		{"hostname", "a\nb", false},
		{"hostname", "a|b", false},
		{"hostname", "a/b", false},
		{"hostname", "a:b", false},
		{"hostname", ".a", false},
		{"hostname", "_a", false},
		{"datacenter_node_id", "S889914X3830445", true},
		{"datacenter_node_id", "0b9d1c5e-1d2c-4e3f-9a8b-7c6d5e4f3a2b", true},
		{"datacenter_node_id", "", false},
		{"datacenter_node_id", " ", false},
		{"datacenter_node_id", "Default string", false},
		{"datacenter_node_id", "-x", false},
		{"datacenter_node_id", "a&b", false},
		{"system_node_id", "slurm-node-1", true},
		{"system_node_id", "linode://123", true},
		{"system_node_id", "/abc/def/ghi", true},
		{"system_node_id", "0b9d1c5e-1d2c-4e3f-9a8b-7c6d5e4f3a2b/0b9d1c5e-1d2c-4e3f-9a8b-7c6d5e4f3a2b-000001", true},
		{"system_node_id", "-x", false},
		{"system_node_id", "a b", false},
		{"system_node_id", "a>b", false},
		{"system_node_id", "$(id)", false},
		{"system_node_id", "*", false},
		{"system_node_id", "~root", false},
		{"system_node_id", ".a", false},
		{"system_node_id", "_a", false},
		{"system_node_id", ":a", false},
	}
	for _, tt := range tests {
		if got := valid(tt.field, tt.value); got != tt.want {
			t.Errorf("%s %q valid = %v, want %v", tt.field, tt.value, got, tt.want)
		}
	}
}

func TestInvalidNodeNameMessage(t *testing.T) {
	tests := []struct {
		datacenterNodeID, hostname string
		wantField, wantMessage     string
	}{
		{"a b", "h1", "datacenter_node_id", `datacenter_node_id "a b"`},
		{"n1", "h;x", "hostname", `hostname "h;x" of node "n1"`},
		{"n1", "", "", ""},
	}
	for _, tt := range tests {
		field, message := invalidNodeName(tt.datacenterNodeID, tt.hostname)
		if field != tt.wantField || message != tt.wantMessage {
			t.Errorf("invalidNodeName(%q, %q) = %q, %q, want %q, %q", tt.datacenterNodeID, tt.hostname, field, message, tt.wantField, tt.wantMessage)
		}
	}
}

func TestSetNodeIdentifiersSkipsInvalidValues(t *testing.T) {
	type nodeRow struct {
		ID       string
		Version  int
		Hostname string
	}
	type identifierRow struct {
		ID           string
		SystemName   string
		SystemNodeID string
	}
	node := func(id, hostname string, identifiers map[string]string) *DatacenterNode {
		n := &DatacenterNode{DatacenterNodeID: id, ClusterID: "c1", Hostname: hostname, Identifiers: map[string]*SystemNodeIdentifier{}}
		for systemName, systemNodeID := range identifiers {
			n.Identifiers[systemName] = &SystemNodeIdentifier{DatacenterNodeID: id, SystemName: systemName, SystemNodeID: systemNodeID}
		}
		return n
	}

	tests := []struct {
		name            string
		seed            []*DatacenterNode
		call            []*DatacenterNode
		wantNodes       []nodeRow
		wantIdentifiers []identifierRow
		wantSkips       map[string]int64
	}{
		{
			name:      "hostname with shell syntax",
			call:      []*DatacenterNode{node("a", "h1", nil), node("b", "h2;reboot", map[string]string{"slurm": "s2"})},
			wantNodes: []nodeRow{{ID: "a", Version: 0, Hostname: "h1"}},
			wantSkips: map[string]int64{"hostname": 1},
		},
		{
			name:      "datacenter node ID with shell syntax",
			call:      []*DatacenterNode{node("a", "h1", nil), node("b$(id)", "h2", nil)},
			wantNodes: []nodeRow{{ID: "a", Version: 0, Hostname: "h1"}},
			wantSkips: map[string]int64{"datacenter_node_id": 1},
		},
		{
			name:      "empty datacenter node ID",
			call:      []*DatacenterNode{node("a", "h1", nil), node("", "h2", nil)},
			wantNodes: []nodeRow{{ID: "a", Version: 0, Hostname: "h1"}},
			wantSkips: map[string]int64{"datacenter_node_id": 1},
		},
		{
			name:      "system node ID with shell syntax",
			call:      []*DatacenterNode{node("a", "h1", map[string]string{"bcm": "b1", "slurm": "s`id`"})},
			wantNodes: []nodeRow{{ID: "a", Version: 0, Hostname: "h1"}},
			wantIdentifiers: []identifierRow{
				{ID: "a", SystemName: "bcm", SystemNodeID: "b1"},
			},
			wantSkips: map[string]int64{"system_node_id": 1},
		},
		{
			name:      "NUL in a datacenter node ID and a hostname",
			call:      []*DatacenterNode{node("a", "h1", nil), node("b\x00", "h2", nil), node("c", "h3\x00", nil)},
			wantNodes: []nodeRow{{ID: "a", Version: 0, Hostname: "h1"}},
			wantSkips: map[string]int64{"datacenter_node_id": 1, "hostname": 1},
		},
		{
			name:      "stored identifier stays latest when the new one fails",
			seed:      []*DatacenterNode{node("a", "h1", map[string]string{"slurm": "s1"})},
			call:      []*DatacenterNode{node("a", "h1", map[string]string{"slurm": "s 2"})},
			wantNodes: []nodeRow{{ID: "a", Version: 0, Hostname: "h1"}},
			wantIdentifiers: []identifierRow{
				{ID: "a", SystemName: "slurm", SystemNodeID: "s1"},
			},
			wantSkips: map[string]int64{"system_node_id": 1},
		},
		{
			name:      "skipped node keeps its existing row",
			seed:      []*DatacenterNode{node("a", "h1", nil)},
			call:      []*DatacenterNode{node("a", "h1 h2", nil)},
			wantNodes: []nodeRow{{ID: "a", Version: 0, Hostname: "h1"}},
			wantSkips: map[string]int64{"hostname": 1},
		},
		{
			name:      "empty hostname and live system node ID shapes",
			call:      []*DatacenterNode{node("a", "", map[string]string{"kubernetes_provider_id": "linode://123", "gcp-physical-host": "/x/y/z"})},
			wantNodes: []nodeRow{{ID: "a", Version: 0, Hostname: ""}},
			wantIdentifiers: []identifierRow{
				{ID: "a", SystemName: "gcp-physical-host", SystemNodeID: "/x/y/z"},
				{ID: "a", SystemName: "kubernetes_provider_id", SystemNodeID: "linode://123"},
			},
			wantSkips: map[string]int64{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			pool := dbtest.NewMaestroTestDB(t)
			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() {
				if err := provider.Shutdown(context.Background()); err != nil {
					t.Error(err)
				}
			})
			metricsModule := metrics.NewModule(worker.NewMockWorker(), provider, "test", slog.Default())
			if err := metricsModule.DefineIntCounter(MetricNodeRegistryInvalidValueTotal, "test"); err != nil {
				t.Fatal(err)
			}
			store := NewNodeRegistryStore(pool, metricsModule)

			if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: tt.seed, SyncSource: "seed"}); err != nil {
				t.Fatalf("seed: %v", err)
			}
			if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: tt.call}); err != nil {
				t.Fatalf("SetNodeIdentifiers: %v", err)
			}

			rows, err := pool.Query(ctx, `
				SELECT datacenter_node_id, version, hostname
				FROM datacenter_nodes ORDER BY datacenter_node_id, version`)
			if err != nil {
				t.Fatalf("query nodes: %v", err)
			}
			gotNodes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[nodeRow])
			if err != nil {
				t.Fatalf("collect nodes: %v", err)
			}
			if !slices.Equal(gotNodes, tt.wantNodes) {
				t.Errorf("nodes = %+v, want %+v", gotNodes, tt.wantNodes)
			}

			rows, err = pool.Query(ctx, `
				SELECT datacenter_node_id, system_name, system_node_id
				FROM datacenter_node_identifiers ORDER BY datacenter_node_id, system_name, version`)
			if err != nil {
				t.Fatalf("query identifiers: %v", err)
			}
			gotIdentifiers, err := pgx.CollectRows(rows, pgx.RowToStructByPos[identifierRow])
			if err != nil {
				t.Fatalf("collect identifiers: %v", err)
			}
			if !slices.Equal(gotIdentifiers, tt.wantIdentifiers) {
				t.Errorf("identifiers = %+v, want %+v", gotIdentifiers, tt.wantIdentifiers)
			}

			var collected metricdata.ResourceMetrics
			if err := reader.Collect(ctx, &collected); err != nil {
				t.Fatal(err)
			}
			gotSkips := map[string]int64{}
			for _, scope := range collected.ScopeMetrics {
				for _, m := range scope.Metrics {
					if m.Name != MetricNodeRegistryInvalidValueTotal {
						continue
					}
					sum, ok := m.Data.(metricdata.Sum[int64])
					if !ok {
						t.Fatalf("expected Sum[int64] for %s, got %T", m.Name, m.Data)
					}
					for _, point := range sum.DataPoints {
						field, _ := point.Attributes.Value("field")
						gotSkips[field.AsString()] += point.Value
					}
				}
			}
			if !reflect.DeepEqual(gotSkips, tt.wantSkips) {
				t.Errorf("skips = %v, want %v", gotSkips, tt.wantSkips)
			}
		})
	}
}

func TestCommitBufferedNodesLeavesSkippedNodeStale(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	store := NewNodeRegistryStore(pool, nil)

	node := func(id, hostname string) *DatacenterNode {
		return &DatacenterNode{DatacenterNodeID: id, ClusterID: "c1", Hostname: hostname, Identifiers: map[string]*SystemNodeIdentifier{}}
	}
	if _, err := store.SetNodeIdentifiers(ctx, SetNodeIdentifiersArgs{Nodes: []*DatacenterNode{node("a", "h1"), node("b", "h2")}}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	const runID = "run-skip"
	if _, err := store.BufferNodes(ctx, BufferNodesArgs{SyncRunID: runID, Nodes: []*DatacenterNode{node("a", "h1"), node("b", "h2;reboot")}}); err != nil {
		t.Fatalf("BufferNodes: %v", err)
	}
	if _, err := store.CommitBufferedNodes(ctx, CommitBufferedNodesArgs{SyncRunID: runID, SyncSource: SyncSourceNodeRegistry}); err != nil {
		t.Fatalf("CommitBufferedNodes: %v", err)
	}

	for id, want := range map[string]SyncStatus{"a": SyncStatusCurrent, "b": SyncStatusStale} {
		result, err := store.getNodeByID(ctx, getNodeByIDArgs{DatacenterNodeID: id})
		if err != nil {
			t.Fatalf("getNodeByID(%s): %v", id, err)
		}
		if got := result.DatacenterNode.Sync.Status; got != want {
			t.Errorf("node %s sync status = %v, want %v", id, got, want)
		}
		if id == "b" && result.DatacenterNode.Hostname != "h2" {
			t.Errorf("node b hostname = %q, want the stored h2", result.DatacenterNode.Hostname)
		}
	}
}
