// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"fmt"
	"log/slog"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema"
)

// cachedDBPath is populated by Bazel x_defs to point to the pre-migrated database
var cachedDBPath string

// NewMaestroTestDB creates a test database with all migrations already applied.
// This uses a pre-migrated database template cached by Bazel for optimal performance.
// The database is automatically cleaned up when the test completes.
func NewMaestroTestDB(t *testing.T) *pgxpool.Pool {
	ctx := t.Context()

	pg := NewTestPostgres(t)
	t.Cleanup(func() {
		pg.Close()
	})

	pool, err := pgxpool.New(ctx, pg.ConnectionURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	return pool
}

// NewMaestroTestDBNoMigrate creates a test database without any migrations applied.
// This is useful for testing migration logic itself.
func NewMaestroTestDBNoMigrate(t *testing.T) *pgxpool.Pool {
	ctx := t.Context()

	pg := newTestPostgresEmpty(t)
	t.Cleanup(func() {
		pg.Close()
	})

	pool, err := pgxpool.New(ctx, pg.ConnectionURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	return pool
}

// NewMaestroTestDBWithBadMigrationVersion creates a migrated test DB whose
// recorded schema version is ahead of the embedded migration files.
func NewMaestroTestDBWithBadMigrationVersion(t *testing.T, migratedVersion, badVersion int32) *pgxpool.Pool {
	t.Helper()
	pool := NewMaestroTestDBNoMigrate(t)

	if err := schema.MigrateTo(t.Context(), slogt.New(t), pool.Config().ConnString(), migratedVersion); err != nil {
		t.Fatalf("migrate to version %d: %v", migratedVersion, err)
	}
	if _, err := pool.Exec(t.Context(), "UPDATE db_version SET version = @version", pgx.NamedArgs{"version": badVersion}); err != nil {
		t.Fatalf("set bad migration version: %v", err)
	}
	return pool
}

// AssertDBVersionMatchesFullyMigrated compares a test DB against the cached fully migrated schema.
func AssertDBVersionMatchesFullyMigrated(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	var version int32
	if err := pool.QueryRow(t.Context(), "SELECT version FROM db_version").Scan(&version); err != nil {
		t.Fatalf("query db version: %v", err)
	}
	var wantVersion int32
	if err := NewMaestroTestDB(t).QueryRow(t.Context(), "SELECT version FROM db_version").Scan(&wantVersion); err != nil {
		t.Fatalf("query fully migrated db version: %v", err)
	}
	if version != wantVersion {
		t.Fatalf("db version = %d, want fully migrated version %d", version, wantVersion)
	}
}

// NewMaestroLocalDB sets up a database connection against a locally running instance of Postgres.
// To avoid name conflict, it generates a random name for the database and deletes it upon exit.
// It expects the admin user to be "maestro" with password "maestro" and for Postgres to run on the default port 5432.
// Use this database on a temporary basis in lieu of NewMaestroTestDB, for local development only.
func NewMaestroLocalDB(t *testing.T) *pgxpool.Pool {
	ctx := t.Context()
	var topPool *pgxpool.Pool
	var pool *pgxpool.Pool
	var err error

	dbName := fmt.Sprintf("maestro_%d_%06d", time.Now().UnixMilli(), rand.Intn(1000000))
	t.Cleanup(func() {
		if pool != nil {
			pool.Close()
		}
		if topPool != nil {
			_, cleanupErr := topPool.Exec(ctx, "DROP DATABASE "+dbName+";")
			if cleanupErr != nil {
				fmt.Println(cleanupErr)
			}
			topPool.Close()
		}
	})

	// Delete databases older than 1hr
	connStr := "user=maestro password=maestro host=127.0.0.1 port=5432"
	topPool, err = pgxpool.New(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}

	rows, err := topPool.Query(ctx, `SELECT datname FROM pg_catalog.pg_database`)
	if err != nil {
		t.Fatal(err)
	}

	defer rows.Close()
	for rows.Next() {
		var name string
		err = rows.Scan(&name)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(name, "maestro_") {
			continue
		}
		parts := strings.Split(name, "_")
		millis, _ := strconv.ParseInt(parts[1], 10, 64)
		if millis > 1740000000000 && millis < time.Now().UnixMilli()-60*60*1000 {
			topPool.Exec(ctx, "DROP DATABASE "+name+";")
		}
	}

	// Create a randomly named database
	_, err = topPool.Exec(ctx, "CREATE DATABASE "+dbName+";")
	if err != nil {
		t.Fatal(err)
	}

	// Migrate the schema of the random database
	connStr += " dbname=" + dbName
	if err = schema.Migrate(ctx, slog.New(slog.DiscardHandler), connStr); err != nil {
		t.Fatal(err)
	}

	// Connect to the random database
	pool, err = pgxpool.New(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}

	fmt.Println("Using local random database", dbName)
	return pool
}
