// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"context"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema"
)

func TestMain(m *testing.M) {
	code := m.Run()
	if err := CleanupTestProcess(); err != nil {
		log.Printf("dbtest cleanup failed: %v", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

func TestEmbeddedPG(t *testing.T) {
	// Test the underlying TestPG functionality with empty database
	pg := newTestPostgresEmpty(t)
	defer pg.Close()

	conn, err := pgx.Connect(context.Background(), pg.ConnectionURL)
	if err != nil {
		t.Fatalf("failed to connect to postgres: %v", err)
	}
	defer conn.Close(context.Background())

	err = conn.Ping(context.Background())
	if err != nil {
		t.Fatalf("failed to ping postgres: %v", err)
	}

	// Run migrations on empty database
	err = schema.Migrate(context.Background(), slog.New(slog.DiscardHandler), pg.ConnectionURL)
	if err != nil {
		t.Fatalf("failed to migrate postgres: %v", err)
	}
}

func TestNewMaestroTestDB(t *testing.T) {
	// Test the cached database functionality (default)
	pool := NewMaestroTestDB(t)

	// Test that we can query the database
	ctx := context.Background()

	// Check if migrations are already applied by looking for tables
	var tableCount int
	err := pool.QueryRow(ctx, `
		SELECT COUNT(*) 
		FROM information_schema.tables 
		WHERE table_schema = 'public' 
		AND table_type = 'BASE TABLE'
	`).Scan(&tableCount)
	if err != nil {
		t.Fatalf("failed to query tables: %v", err)
	}

	if tableCount == 0 {
		t.Fatal("expected tables to exist in cached database")
	}

	// Try a query on one of the migrated tables
	var scriptCount int
	err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM scripts").Scan(&scriptCount)
	if err != nil {
		t.Fatalf("failed to query scripts table: %v", err)
	}
}

func TestNewMaestroTestDBIsOwnCopy(t *testing.T) {
	first, second := NewMaestroTestDB(t), NewMaestroTestDB(t)
	if _, err := first.Exec(t.Context(), "CREATE TABLE only_in_first (id int)"); err != nil {
		t.Fatal(err)
	}
	for name, pool := range map[string]*pgxpool.Pool{"running": second, "new": NewMaestroTestDB(t)} {
		var exists bool
		if err := pool.QueryRow(t.Context(), "SELECT to_regclass('only_in_first') IS NOT NULL").Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if exists {
			t.Errorf("the %s database has the first database's table", name)
		}
	}
}

func TestNewMaestroTestDBReusesDirectory(t *testing.T) {
	var directories [2]string
	for i := range directories {
		// The subtest closes its database before the next one starts.
		t.Run("", func(t *testing.T) {
			pool := NewMaestroTestDB(t)
			if err := pool.QueryRow(t.Context(), "SHOW data_directory").Scan(&directories[i]); err != nil {
				t.Fatal(err)
			}
			var settings int
			if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_file_settings WHERE sourcefile LIKE '%auto.conf'").Scan(&settings); err != nil {
				t.Fatal(err)
			}
			if settings != 0 {
				t.Errorf("found %d settings from an earlier database", settings)
			}
			// These fail if an earlier database's changes are still there.
			for _, statement := range []string{
				"CREATE TABLE leftover AS SELECT repeat('x', 500) FROM generate_series(1, 20000)",
				"CREATE ROLE leftover",
				"CREATE DATABASE leftover",
				"ALTER SYSTEM SET work_mem = '1MB'",
				"DROP TABLE scripts CASCADE",
			} {
				if _, err := pool.Exec(t.Context(), statement); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}
		})
	}
	if directories[0] != directories[1] {
		t.Errorf("the second database got %s, want the first one's %s", directories[1], directories[0])
	}
}

// Bazel stops a test's process group when the test ends in any way, so a server
// in that group can't outlive a test that crashed or timed out.
func TestNewMaestroTestDBServerEndsWithTestProcess(t *testing.T) {
	var directory string
	if err := NewMaestroTestDB(t).QueryRow(t.Context(), "SHOW data_directory").Scan(&directory); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join(directory, "postmaster.pid"))
	if err != nil {
		t.Fatal(err)
	}
	line, _, _ := strings.Cut(string(content), "\n")
	pid, err := strconv.Atoi(line)
	if err != nil {
		t.Fatal(err)
	}
	group, err := syscall.Getpgid(pid)
	if err != nil {
		t.Fatal(err)
	}
	if group != syscall.Getpgrp() {
		t.Errorf("the server is in process group %d, want the test's group %d", group, syscall.Getpgrp())
	}
}

func TestNewMaestroTestDBNoMigrateReusesDirectory(t *testing.T) {
	var directories [2]string
	for i := range directories {
		// The subtest closes its database before the next one starts.
		t.Run("", func(t *testing.T) {
			pool := NewMaestroTestDBNoMigrate(t)
			if err := pool.QueryRow(t.Context(), "SHOW data_directory").Scan(&directories[i]); err != nil {
				t.Fatal(err)
			}
			// This fails if an earlier database's migrations are still there.
			if err := schema.MigrateTo(t.Context(), slog.New(slog.DiscardHandler), pool.Config().ConnString(), 1); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(t.Context(), "CREATE TABLE leftover (id int)"); err != nil {
				t.Fatal(err)
			}
		})
	}
	if directories[0] != directories[1] {
		t.Errorf("the second database got %s, want the first one's %s", directories[1], directories[0])
	}
}

func TestNewMaestroTestDBWithMigrations(t *testing.T) {
	// Test creating database with fresh migrations
	pool := NewMaestroTestDBWithMigrations(t)
	// pool.Close() is handled by t.Cleanup()

	// Test that we can query the database
	ctx := context.Background()
	var count int
	err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM db_version").Scan(&count)
	if err != nil {
		t.Fatalf("failed to query db_version: %v", err)
	}

	if count == 0 {
		t.Fatal("expected migrations to be applied")
	}
}

func TestNewMaestroTestDBNoMigrate(t *testing.T) {
	// Test creating database without migrations
	pool := NewMaestroTestDBNoMigrate(t)
	// pool.Close() is handled by t.Cleanup()

	// Verify no tables exist (except system tables)
	ctx := context.Background()
	var tableCount int
	err := pool.QueryRow(ctx, `
		SELECT COUNT(*) 
		FROM information_schema.tables 
		WHERE table_schema = 'public' 
		AND table_type = 'BASE TABLE'
	`).Scan(&tableCount)
	if err != nil {
		t.Fatalf("failed to query tables: %v", err)
	}

	if tableCount != 0 {
		t.Fatalf("expected no tables in unmigrated database, found %d", tableCount)
	}
}
