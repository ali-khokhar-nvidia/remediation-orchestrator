// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package schema_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema/schematest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
)

const migration271TagIndex = "uq_screentest_pipelines_run_selection_tag"

// a pipeline's name is its tag, so 271 leaves only the name's index
func TestMigrateTo271_DropsTheRunSelectionTag(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDBNoMigrate(t)

	schematest.MigrateTo(t, pool, 270)
	assertScreentestIndexExists(t, pool, migration271TagIndex)

	schematest.MigrateTo(t, pool, 271)
	assertIndexMissing(t, pool, migration271TagIndex)
	if screentestPipelinesHasTagColumn(t, pool) {
		t.Error("screentest_pipelines.run_selection_tag still exists after migration 271, want dropped")
	}
	assertScreentestIndexExists(t, pool, "uq_screentest_pipelines_name")
}

// rows registered after 271 carry no tag, so the rollback derives each from
// the name it equals
func TestMigrateTo271_DownRestoresTheTagFromTheName(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDBNoMigrate(t)

	schematest.MigrateTo(t, pool, 271)
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO screentest_pipelines (tenant_uuid, script_name, entrypoint_name, name)
		VALUES ('00000000-0000-0000-0000-000000000001', 'a.star', 'run', 'nightly')`); err != nil {
		t.Fatalf("insert pipeline at 271: %v", err)
	}

	schematest.MigrateTo(t, pool, 270)
	assertScreentestIndexExists(t, pool, migration271TagIndex)
	var tag string
	if err := pool.QueryRow(t.Context(), `
		SELECT run_selection_tag FROM screentest_pipelines WHERE script_name = 'a.star'
	`).Scan(&tag); err != nil {
		t.Fatalf("read restored tag: %v", err)
	}
	if tag != "nightly" {
		t.Errorf("run_selection_tag = %q, want the name %q", tag, "nightly")
	}
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO screentest_pipelines (tenant_uuid, script_name, entrypoint_name, name)
		VALUES ('00000000-0000-0000-0000-000000000001', 'b.star', 'run', 'daily')`); err == nil {
		t.Error("insert without run_selection_tag succeeded at 270, want the restored NOT NULL to refuse it")
	}
}

func screentestPipelinesHasTagColumn(t *testing.T, pool *pgxpool.Pool) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(t.Context(), `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_name = 'screentest_pipelines' AND column_name = @column_name
		)
	`, pgx.NamedArgs{"column_name": "run_selection_tag"}).Scan(&exists); err != nil {
		t.Fatalf("query run_selection_tag column: %v", err)
	}
	return exists
}
