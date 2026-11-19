// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"
)

// DCA-8900: large-node-count registry seeding for scale tests. Bugs like the
// list_nodes pagination blob-limit panic only appear at large node counts,
// which the 1-node onboarding tests never reach. This seeds an N-node registry
// in one statement and drives noderegistry.list_nodes through the real
// paginated Temporal activity path.

// seedDatacenterNodes bulk-inserts n synthetic nodes. list_nodes is unscoped,
// so the test never filters on cluster_id -- it seeds the (non-null) column
// with a fixed value only to satisfy the schema. A single
// INSERT..generate_series keeps seeding fast enough for tens of thousands of
// rows, per the DCA-8900 acceptance.
func seedDatacenterNodes(t *testing.T, env *TestEnvironment, n int) {
	t.Helper()
	_, err := env.Pool.Exec(context.Background(), `
		INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version)
		SELECT 'scale-serial-'||i, 'scale-cluster', 'scale-node-'||i, 0
		FROM generate_series(1, $1::int) AS i;
	`, n)
	if err != nil {
		t.Fatalf("seeding %d datacenter_nodes: %v", n, err)
	}
}

const nodeCountScript = `
def count_nodes():
    """Count all registry nodes via the paginated list path.

    Returns:
        int: number of nodes returned by noderegistry.list_nodes
    """
    return len(list(noderegistry.list_nodes()))
`

// TestNodeRegistryListNodesAtScale seeds 10k nodes (~20 pages at the current
// 512 page size) and asserts the full set survives the paginated round trip --
// the activity-result payload path that panicked in prod at page size 4096.
func TestNodeRegistryListNodesAtScale(t *testing.T) {
	const nodeCount = 10_000

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithScript("scale.star", nodeCountScript),
	)

	seedDatacenterNodes(t, env, nodeCount)

	got, err := ExecuteStarlarkFunction[int64](t, env, "scale.star", "count_nodes", map[string]any{})
	if err != nil {
		t.Fatalf("count_nodes failed: %v", err)
	}
	if got != nodeCount {
		t.Errorf("list_nodes returned %d nodes, want %d", got, nodeCount)
	}
}
