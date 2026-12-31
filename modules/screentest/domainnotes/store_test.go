// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package domainnotes

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func mustUpsert(t *testing.T, ctx context.Context, pool *pgxpool.Pool, domain, note, by string) {
	t.Helper()
	if err := Upsert(ctx, pool, domain, note, by); err != nil {
		t.Fatalf("Upsert %q: %v", domain, err)
	}
}

func mustGet(t *testing.T, ctx context.Context, pool *pgxpool.Pool, domain string) *DomainNote {
	t.Helper()
	notes, err := GetForDomains(ctx, pool, []string{domain})
	if err != nil {
		t.Fatalf("GetForDomains %q: %v", domain, err)
	}
	return notes[domain]
}

func TestUpsertOverwritesInPlace(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()

	if got := mustGet(t, ctx, pool, "domain-a"); got != nil {
		t.Fatalf("expected no note, got %+v", got)
	}

	mustUpsert(t, ctx, pool, "domain-a", "first note", "alice@fixture.example.com")
	got := mustGet(t, ctx, pool, "domain-a")
	if got == nil || got.Note != "first note" || got.UpdatedBy != "alice@fixture.example.com" {
		t.Fatalf("unexpected note after insert: %+v", got)
	}

	// A second write for the same domain overwrites text and author rather than
	// creating a second row.
	mustUpsert(t, ctx, pool, "domain-a", "second note", "bob@fixture.example.com")
	got = mustGet(t, ctx, pool, "domain-a")
	if got.Note != "second note" || got.UpdatedBy != "bob@fixture.example.com" {
		t.Fatalf("expected overwrite, got %+v", got)
	}
}

func TestGetForDomains(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()

	mustUpsert(t, ctx, pool, "d1", "note1", "u1")
	mustUpsert(t, ctx, pool, "d2", "note2", "u2")

	byDomain, err := GetForDomains(ctx, pool, []string{"d1", "d2", "d3"})
	if err != nil {
		t.Fatalf("GetForDomains: %v", err)
	}
	if len(byDomain) != 2 {
		t.Fatalf("expected 2 notes, got %d", len(byDomain))
	}
	if byDomain["d1"].Note != "note1" || byDomain["d2"].Note != "note2" {
		t.Fatalf("unexpected notes: %+v", byDomain)
	}
	if _, ok := byDomain["d3"]; ok {
		t.Fatal("d3 has no note and must be absent from the map")
	}

	empty, err := GetForDomains(ctx, pool, nil)
	if err != nil {
		t.Fatalf("GetForDomains(nil): %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("expected empty map for no domains, got %d", len(empty))
	}
}

func TestDeleteRemovesNote(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()

	mustUpsert(t, ctx, pool, "d1", "note1", "u1")
	if err := Delete(ctx, pool, "d1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := mustGet(t, ctx, pool, "d1"); got != nil {
		t.Fatalf("expected note deleted, got %+v", got)
	}

	// Deleting a domain that has no note is a no-op, not an error.
	if err := Delete(ctx, pool, "never-existed"); err != nil {
		t.Fatalf("Delete no-op: %v", err)
	}
}

func TestNotesAreTenantScoped(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctxA := tenantcontext.WithTenantUUIDInContext(context.Background(), uuid.New().String())
	ctxB := tenantcontext.WithTenantUUIDInContext(context.Background(), uuid.New().String())

	mustUpsert(t, ctxA, pool, "shared-domain", "tenant A note", "a")

	if got := mustGet(t, ctxB, pool, "shared-domain"); got != nil {
		t.Fatalf("tenant B must not see tenant A's note, got %+v", got)
	}

	// The same domain name carries an independent note per tenant.
	mustUpsert(t, ctxB, pool, "shared-domain", "tenant B note", "b")
	gotA := mustGet(t, ctxA, pool, "shared-domain")
	gotB := mustGet(t, ctxB, pool, "shared-domain")
	if gotA.Note != "tenant A note" || gotB.Note != "tenant B note" {
		t.Fatalf("tenant isolation broken: A=%+v B=%+v", gotA, gotB)
	}
}
