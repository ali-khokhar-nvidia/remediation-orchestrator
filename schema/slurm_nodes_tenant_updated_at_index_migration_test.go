// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package schema_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema/schematest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
)

const slurmNodesTenantUpdatedAtIndex = "idx_slurm_nodes_tenant_updated_at"

func TestMigrateTo279_AddsSlurmNodesTenantUpdatedAtIndex(t *testing.T) {
	pool := dbtest.NewMaestroTestDBNoMigrate(t)

	schematest.MigrateTo(t, pool, 278)
	assertIndexMissing(t, pool, slurmNodesTenantUpdatedAtIndex)

	schematest.MigrateTo(t, pool, 279)
	assertScreentestIndexColumns(t, pool, slurmNodesTenantUpdatedAtIndex, "tenant_uuid, updated_at")

	tenantA := uuid.New()
	tenantB := uuid.New()
	for i := range 200 {
		tenantID := tenantA
		if i%2 == 1 {
			tenantID = tenantB
		}
		if _, err := pool.Exec(t.Context(), `
			INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, updated_at)
			VALUES ($1, 'cluster-1', $2, ARRAY['IDLE'], now() - ($3 * interval '1 second'))
		`, tenantID, fmt.Sprintf("node-%04d", i), i); err != nil {
			t.Fatalf("seed slurm_nodes row %d: %v", i, err)
		}
	}
	if _, err := pool.Exec(t.Context(), "ANALYZE slurm_nodes"); err != nil {
		t.Fatalf("analyze slurm_nodes: %v", err)
	}

	rows, err := pool.Query(t.Context(), `
		EXPLAIN
		SELECT COALESCE(MAX(updated_at), '0001-01-01 00:00:00+00'::timestamptz), now()
		FROM slurm_nodes
		WHERE tenant_uuid = $1
	`, tenantA)
	if err != nil {
		t.Fatalf("explain max updated_at query: %v", err)
	}
	defer rows.Close()

	var planLines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan explain line: %v", err)
		}
		planLines = append(planLines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate explain rows: %v", err)
	}
	plan := strings.Join(planLines, "\n")
	if !strings.Contains(plan, slurmNodesTenantUpdatedAtIndex) {
		t.Fatalf("query plan did not use %s:\n%s", slurmNodesTenantUpdatedAtIndex, plan)
	}

	schematest.MigrateTo(t, pool, 278)
	assertIndexMissing(t, pool, slurmNodesTenantUpdatedAtIndex)
}
