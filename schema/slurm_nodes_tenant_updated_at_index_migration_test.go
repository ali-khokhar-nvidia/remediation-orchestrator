// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package schema_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema/schematest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
)

const (
	slurmNodesTenantUpdatedAtIndex           = "idx_slurm_nodes_tenant_updated_at"
	slurmNodesTenantUpdatedAtIndexDefinition = "CREATE INDEX idx_slurm_nodes_tenant_updated_at ON public.slurm_nodes USING btree (tenant_uuid, updated_at)"
)

func TestMigrateTo279_AddsSlurmNodesTenantUpdatedAtIndex(t *testing.T) {
	pool := dbtest.NewMaestroTestDBNoMigrate(t)

	schematest.MigrateTo(t, pool, 278)
	assertIndexMissing(t, pool, slurmNodesTenantUpdatedAtIndex)

	schematest.MigrateTo(t, pool, 279)
	assertMigrationVersion(t, pool, 279)
	assertSlurmNodesTenantUpdatedAtIndex(t, pool)

	// Production syncs stamp every row for a tenant with the same updated_at.
	tenantA := uuid.New()
	tenantB := uuid.New()
	for i := range 200 {
		tenantID := tenantA
		offsetSeconds := 0
		if i%2 == 1 {
			tenantID = tenantB
			offsetSeconds = 60
		}
		if _, err := pool.Exec(t.Context(), `
			INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, updated_at)
			VALUES ($1, 'cluster-1', $2, ARRAY['IDLE'], now() - ($3 * interval '1 second'))
		`, tenantID, fmt.Sprintf("node-%04d", i), offsetSeconds); err != nil {
			t.Fatalf("seed slurm_nodes row %d: %v", i, err)
		}
	}
	if _, err := pool.Exec(t.Context(), "ANALYZE slurm_nodes"); err != nil {
		t.Fatalf("analyze slurm_nodes: %v", err)
	}

	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatalf("begin explain tx: %v", err)
	}
	defer tx.Rollback(t.Context())
	if _, err := tx.Exec(t.Context(), "SET LOCAL enable_seqscan = off"); err != nil {
		t.Fatalf("disable seqscan: %v", err)
	}

	rows, err := tx.Query(t.Context(), `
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
	rows.Close()
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatalf("rollback explain tx: %v", err)
	}

	plan := strings.Join(planLines, "\n")
	if !strings.Contains(plan, slurmNodesTenantUpdatedAtIndex) ||
		!strings.Contains(plan, "Backward") ||
		!strings.Contains(plan, "Limit") {
		t.Fatalf("query plan did not use backward-limit lookup on %s:\n%s", slurmNodesTenantUpdatedAtIndex, plan)
	}

	schematest.MigrateTo(t, pool, 278)
	assertMigrationVersion(t, pool, 278)
	assertIndexMissing(t, pool, slurmNodesTenantUpdatedAtIndex)
}

func TestMigrateTo279_RebuildsExistingSlurmNodesTenantUpdatedAtIndex(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(t *testing.T, pool *pgxpool.Pool)
	}{
		{
			name: "valid",
			prepare: func(t *testing.T, pool *pgxpool.Pool) {
				t.Helper()
				if _, err := pool.Exec(t.Context(), `
					CREATE INDEX CONCURRENTLY idx_slurm_nodes_tenant_updated_at
					ON slurm_nodes (updated_at)
				`); err != nil {
					t.Fatalf("create valid same-name slurm_nodes index: %v", err)
				}
			},
		},
		{
			name: "invalid",
			prepare: func(t *testing.T, pool *pgxpool.Pool) {
				t.Helper()
				if _, err := pool.Exec(t.Context(), `
					INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state)
					VALUES ($1, 'cluster-1', 'node-1', ARRAY['IDLE'])
				`, uuid.New()); err != nil {
					t.Fatalf("insert slurm_nodes row: %v", err)
				}

				if _, err := pool.Exec(t.Context(), `
					CREATE INDEX CONCURRENTLY idx_slurm_nodes_tenant_updated_at
					ON slurm_nodes ((1 / (length(node_id) - length(node_id))))
				`); err == nil {
					t.Fatal("created invalid same-name slurm_nodes index, want division-by-zero failure")
				}

				var valid bool
				if err := pool.QueryRow(t.Context(), `
					SELECT i.indisvalid
					FROM pg_index i
					WHERE i.indexrelid = @index_name::regclass
				`, pgx.NamedArgs{"index_name": "public." + slurmNodesTenantUpdatedAtIndex}).Scan(&valid); err != nil {
					t.Fatalf("query invalid same-name slurm_nodes index: %v", err)
				}
				if valid {
					t.Fatal("invalid same-name slurm_nodes index indisvalid = true, want false")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := dbtest.NewMaestroTestDBNoMigrate(t)
			schematest.MigrateTo(t, pool, 278)
			tt.prepare(t, pool)

			schematest.MigrateTo(t, pool, 279)

			assertMigrationVersion(t, pool, 279)
			assertSlurmNodesTenantUpdatedAtIndex(t, pool)
		})
	}
}

func assertSlurmNodesTenantUpdatedAtIndex(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	var valid bool
	var ready bool
	var unique bool
	var definition string
	if err := pool.QueryRow(t.Context(), `
		SELECT
			i.indisvalid,
			i.indisready,
			i.indisunique,
			pg_get_indexdef(i.indexrelid, 0, false)
		FROM pg_index i
		WHERE i.indexrelid = @index_name::regclass
	`, pgx.NamedArgs{"index_name": "public." + slurmNodesTenantUpdatedAtIndex}).Scan(&valid, &ready, &unique, &definition); err != nil {
		t.Fatalf("query slurm_nodes tenant updated_at index: %v", err)
	}
	if !valid {
		t.Fatalf("%s indisvalid = false, want true", slurmNodesTenantUpdatedAtIndex)
	}
	if !ready {
		t.Fatalf("%s indisready = false, want true", slurmNodesTenantUpdatedAtIndex)
	}
	if unique {
		t.Fatalf("%s indisunique = true, want false", slurmNodesTenantUpdatedAtIndex)
	}
	if definition != slurmNodesTenantUpdatedAtIndexDefinition {
		t.Fatalf("%s definition = %q, want %q", slurmNodesTenantUpdatedAtIndex, definition, slurmNodesTenantUpdatedAtIndexDefinition)
	}
}
