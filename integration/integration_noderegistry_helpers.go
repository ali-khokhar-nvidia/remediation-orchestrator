// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// SeedRegistryNodes seeds node registry rows (one node per hostname, datacenter
// node ID == hostname), which explicit-node screentest selection resolves
// through.
//
// Nodes are owned by the default tenant (the store resolves the tenant from the
// ambient context, and t.Context() carries none). Multi-tenant tests that need
// per-tenant registry rows must use SeedRegistryNodesForTenant instead.
func SeedRegistryNodes(t *testing.T, env *TestEnvironment, hostnames ...string) {
	t.Helper()
	seedRegistryNodes(t, t.Context(), env, hostnames...)
}

// SeedRegistryNodesForTenant seeds the same registry rows as SeedRegistryNodes
// but owned by tenantUUID. The store resolves the tenant from the ambient
// context, so the tenant must be injected there for explicit-node selection
// under that tenant to resolve.
func SeedRegistryNodesForTenant(t *testing.T, env *TestEnvironment, tenantUUID uuid.UUID, hostnames ...string) {
	t.Helper()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	seedRegistryNodes(t, ctx, env, hostnames...)
}

func seedRegistryNodes(t *testing.T, ctx context.Context, env *TestEnvironment, hostnames ...string) {
	t.Helper()
	hostnameToDatacenterNodeID := make(map[string]string, len(hostnames))
	for _, h := range hostnames {
		hostnameToDatacenterNodeID[h] = h
	}
	seedRegistryNodeIDs(t, ctx, env, hostnameToDatacenterNodeID)
}

func seedRegistryNodeIDs(t *testing.T, ctx context.Context, env *TestEnvironment, hostnameToDatacenterNodeID map[string]string) {
	t.Helper()
	nodes := make([]*noderegistry.DatacenterNode, 0, len(hostnameToDatacenterNodeID))
	for hostname, datacenterNodeID := range hostnameToDatacenterNodeID {
		nodes = append(nodes, &noderegistry.DatacenterNode{
			DatacenterNodeID: datacenterNodeID,
			Hostname:         hostname,
		})
	}
	nrStore := noderegistry.NewNodeRegistryStore(env.Pool, nil)
	if _, err := nrStore.SetNodeIdentifiers(ctx, noderegistry.SetNodeIdentifiersArgs{
		Nodes:      nodes,
		SyncSource: "integration-test-seed",
	}); err != nil {
		t.Fatalf("Failed to seed node registry: %v", err)
	}
}
