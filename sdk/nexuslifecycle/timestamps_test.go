// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexuslifecycle

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type lifecycleStamp struct {
	ID        uuid.UUID
	CreatedAt time.Time
	UpdatedAt time.Time
}

func (s lifecycleStamp) equal(other lifecycleStamp) bool {
	return s.ID == other.ID && s.CreatedAt.Equal(other.CreatedAt) && s.UpdatedAt.Equal(other.UpdatedAt)
}

func readLifecycleStamp(t *testing.T, store Store, query string, args pgx.NamedArgs) lifecycleStamp {
	t.Helper()
	rows, err := store.Pool.Query(t.Context(), query, args)
	if err != nil {
		t.Fatal(err)
	}
	stamp, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[lifecycleStamp])
	if err != nil {
		t.Fatal(err)
	}
	return stamp
}

func TestLifecycleTimestampsTrackChangesAndPreserveRetentionAge(t *testing.T) {
	store := newStore(t)
	catalog := initialCatalog()
	apply(t, store, catalog)
	past := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	for _, query := range []string{
		"UPDATE nexus_catalogs SET created_at=@past,updated_at=@past",
		"UPDATE nexus_service_generations SET created_at=@past,updated_at=@past",
	} {
		if _, err := store.Pool.Exec(t.Context(), query, pgx.NamedArgs{"past": past}); err != nil {
			t.Fatal(err)
		}
	}
	catalogBefore := readLifecycleStamp(t, store, "SELECT id,created_at,updated_at FROM nexus_catalogs WHERE singleton", nil)
	acquire(t, store, tenantA, svc, "retention")
	dependencySQL := "SELECT id,created_at,updated_at FROM nexus_dependencies WHERE namespace=@namespace AND workflow_id=@workflow_id AND run_id=@run_id"
	args := pgx.NamedArgs{"namespace": "test", "workflow_id": "retention", "run_id": "retention-run"}
	inserted := readLifecycleStamp(t, store, dependencySQL, args)
	acquire(t, store, tenantA, svc, "retention")
	duplicate := readLifecycleStamp(t, store, dependencySQL, args)
	if !duplicate.equal(inserted) {
		t.Fatalf("duplicate admission changed identity or timestamps: before=%+v after=%+v", inserted, duplicate)
	}
	pending, err := store.pending(t.Context(), "test", tenantA, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("dependencies=%+v err=%v", pending, err)
	}
	dependency := pending[0]
	generationSQL := "SELECT id,created_at,updated_at FROM nexus_service_generations WHERE id=@generation_id"
	generationArgs := pgx.NamedArgs{"generation_id": dependency.GenerationID}
	generationBefore := readLifecycleStamp(t, store, generationSQL, generationArgs)
	if _, err = store.Pool.Exec(t.Context(), "UPDATE nexus_dependencies SET created_at=@past,updated_at=@past", pgx.NamedArgs{"past": past}); err != nil {
		t.Fatal(err)
	}
	if err = store.checked(t.Context(), dependency); err != nil {
		t.Fatal(err)
	}
	checked := readLifecycleStamp(t, store, dependencySQL, args)
	if checked.ID != inserted.ID || !checked.CreatedAt.Equal(past) || !checked.UpdatedAt.After(past) {
		t.Fatalf("check did not preserve identity/creation and advance update time: %+v", checked)
	}
	if _, err = store.Pool.Exec(t.Context(), "UPDATE nexus_dependencies SET updated_at=@past", pgx.NamedArgs{"past": past}); err != nil {
		t.Fatal(err)
	}
	if err = store.Settle(t.Context(), dependency); err != nil {
		t.Fatal(err)
	}
	settled := readLifecycleStamp(t, store, dependencySQL, args)
	if settled.ID != inserted.ID || !settled.CreatedAt.Equal(past) || !settled.UpdatedAt.After(past) {
		t.Fatalf("settlement did not preserve identity/creation and advance update time: %+v", settled)
	}
	// Retried settlement and stale check results must not reset retention age.
	if err = store.Settle(t.Context(), dependency); err != nil {
		t.Fatal(err)
	}
	if err = store.checked(t.Context(), dependency); err != nil {
		t.Fatal(err)
	}
	if retried := readLifecycleStamp(t, store, dependencySQL, args); !retried.equal(settled) {
		t.Fatalf("settled retention age changed on retry: before=%+v after=%+v", settled, retried)
	}
	catalog.Revision = 2
	catalog.Description = "retire with timestamps"
	catalog.Services = nil
	apply(t, store, catalog)
	generationAfter := readLifecycleStamp(t, store, generationSQL, generationArgs)
	catalogAfter := readLifecycleStamp(t, store, "SELECT id,created_at,updated_at FROM nexus_catalogs WHERE singleton", nil)
	for _, pair := range [][2]lifecycleStamp{{generationBefore, generationAfter}, {catalogBefore, catalogAfter}} {
		before, after := pair[0], pair[1]
		if after.ID != before.ID || !after.CreatedAt.Equal(before.CreatedAt) || !after.UpdatedAt.After(before.UpdatedAt) {
			t.Fatalf("retirement did not preserve identity/creation and advance update time: before=%+v after=%+v", before, after)
		}
	}
	// Reapplying the same catalog also preserves its last actual change time.
	apply(t, store, catalog)
	if repeated := readLifecycleStamp(t, store, "SELECT id,created_at,updated_at FROM nexus_catalogs WHERE singleton", nil); !repeated.equal(catalogAfter) {
		t.Fatalf("idempotent apply changed catalog timestamps: before=%+v after=%+v", catalogAfter, repeated)
	}
}
