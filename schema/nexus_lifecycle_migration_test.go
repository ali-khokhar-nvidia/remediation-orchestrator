// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package schema_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema/schematest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
)

func TestNexusLifecycleMigrationRoundTrip(t *testing.T) {
	pool := dbtest.NewMaestroTestDBNoMigrate(t)
	schematest.MigrateTo(t, pool, 272)
	schematest.MigrateTo(t, pool, 273)
	rows, err := pool.Query(t.Context(), "SELECT revision FROM nexus_catalogs WHERE singleton")
	if err != nil {
		t.Fatal(err)
	}
	revision, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
	if err != nil || revision != 0 {
		t.Fatalf("initial revision=%d err=%v", revision, err)
	}
	rows, err = pool.Query(t.Context(), `INSERT INTO nexus_service_generations(endpoint,service,introduced_revision) VALUES('endpoint','service',1) RETURNING id`)
	if err != nil {
		t.Fatal(err)
	}
	generationID, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(t.Context(), `INSERT INTO nexus_dependencies(generation_id,tenant_uuid,namespace,workflow_id,run_id) VALUES(@generation_id,'11111111-1111-4111-8111-111111111111','namespace','workflow','run')`, pgx.NamedArgs{"generation_id": generationID}); err != nil {
		t.Fatal(err)
	}
	type metadata struct {
		TableName string
		ID        uuid.UUID
		CreatedAt time.Time
		UpdatedAt time.Time
	}
	rows, err = pool.Query(t.Context(), `
		SELECT 'nexus_catalogs' AS table_name,id,created_at,updated_at FROM nexus_catalogs
		UNION ALL SELECT 'nexus_service_generations',id,created_at,updated_at FROM nexus_service_generations
		UNION ALL SELECT 'nexus_dependencies',id,created_at,updated_at FROM nexus_dependencies`)
	if err != nil {
		t.Fatal(err)
	}
	records, err := pgx.CollectRows(rows, pgx.RowToStructByName[metadata])
	if err != nil || len(records) != 3 {
		t.Fatalf("metadata=%+v err=%v", records, err)
	}
	seen := map[uuid.UUID]bool{}
	for _, record := range records {
		if record.ID == uuid.Nil || seen[record.ID] {
			t.Fatalf("%s lacks a generated unique UUID: %+v", record.TableName, record)
		}
		seen[record.ID] = true
		if record.CreatedAt.IsZero() || !record.CreatedAt.Equal(record.UpdatedAt) {
			t.Fatalf("%s timestamps were not initialized together: %+v", record.TableName, record)
		}
	}

	// UUID primary keys must preserve the singleton and admission identities.
	_, err = pool.Exec(t.Context(), "INSERT INTO nexus_catalogs(singleton,revision,catalog) VALUES(TRUE,1,'{}')")
	nexusConstraintError(t, err, "23505")
	_, err = pool.Exec(t.Context(), "INSERT INTO nexus_catalogs(singleton,revision,catalog) VALUES(FALSE,1,'{}')")
	nexusConstraintError(t, err, "23514")
	_, err = pool.Exec(t.Context(), `INSERT INTO nexus_dependencies(generation_id,tenant_uuid,namespace,workflow_id,run_id) VALUES(@generation_id,'11111111-1111-4111-8111-111111111111','namespace','workflow','run')`, pgx.NamedArgs{"generation_id": generationID})
	nexusConstraintError(t, err, "23505")
	_, err = pool.Exec(t.Context(), `INSERT INTO nexus_dependencies(generation_id,tenant_uuid,namespace,workflow_id,run_id) VALUES(@generation_id,'11111111-1111-4111-8111-111111111111','namespace','workflow','missing')`, pgx.NamedArgs{"generation_id": uuid.New()})
	nexusConstraintError(t, err, "23503")
	if _, err = pool.Exec(t.Context(), `INSERT INTO nexus_dependencies(generation_id,tenant_uuid,namespace,workflow_id,run_id) VALUES(@generation_id,'11111111-1111-4111-8111-111111111111','namespace','workflow','new-run')`, pgx.NamedArgs{"generation_id": generationID}); err != nil {
		t.Fatalf("new run of the same workflow was rejected: %v", err)
	}

	schematest.MigrateTo(t, pool, 272)
	for _, name := range []string{"nexus_catalogs", "nexus_service_generations", "nexus_dependencies"} {
		rows, err = pool.Query(t.Context(), "SELECT to_regclass(@table_name)::text", pgx.NamedArgs{"table_name": name})
		if err != nil {
			t.Fatal(err)
		}
		table, lookupErr := pgx.CollectExactlyOneRow(rows, pgx.RowTo[*string])
		if lookupErr != nil || table != nil {
			t.Fatalf("%s remained after rollback: %v %v", name, table, lookupErr)
		}
	}
	schematest.MigrateTo(t, pool, 273)
}

func nexusConstraintError(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("constraint error=%v, want PostgreSQL code %s", err, code)
	}
}
