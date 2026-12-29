// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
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
	if err := schema.CheckVersion(t.Context(), pg.ConnectionURL); err != nil {
		t.Fatalf("check migrated schema version: %v", err)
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

	// This fails if the cached database lacks one of its empty directories.
	if _, err := pool.Exec(ctx, "CHECKPOINT"); err != nil {
		t.Errorf("failed to write a checkpoint: %v", err)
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

// A server that is killed together with its test leaves its shared memory
// behind, and macOS has room for only 32 such segments.
func TestNewMaestroTestDBServerEndsWithTestProcess(t *testing.T) {
	const helper = "DBTEST_KILLED_PROCESS"
	if os.Getenv(helper) != "" {
		var directory string
		if err := NewMaestroTestDB(t).QueryRow(t.Context(), "SHOW data_directory").Scan(&directory); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(os.NewFile(4, "running"), directory)
		_, _ = io.Copy(io.Discard, os.Stdin) // ends with the parent test
		return
	}
	ended, running, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer ended.Close()
	command := exec.Command(os.Args[0], "-test.run=^TestNewMaestroTestDBServerEndsWithTestProcess$")
	command.Env = append(os.Environ(), helper+"=1")
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	// Every process that the helper starts inherits descriptor 4, so reading ends
	// when the last one has exited. The server's own pipe replaces descriptor 3.
	command.ExtraFiles = []*os.File{nil, running}
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	input, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	if err = errors.Join(command.Start(), running.Close()); err != nil {
		t.Fatal(err)
	}
	if err = ended.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	output := bufio.NewReader(ended)
	directory, err := output.ReadString('\n')
	if err != nil {
		t.Fatalf("the helper did not start a database: %v", err)
	}
	if err = syscall.Kill(-command.Process.Pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = command.Wait() // reports the kill
	if _, err = io.Copy(io.Discard, output); err != nil {
		t.Fatalf("the server still runs: %v", err)
	}
	// PostgreSQL removes this file only after its shared memory.
	if _, err = os.Stat(filepath.Join(strings.TrimSpace(directory), "postmaster.pid")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the server did not shut down cleanly: %v", err)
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

func TestStoppedDatabaseIsTemplate(t *testing.T) {
	stopped := newTestPostgresEmpty(t)
	conn, err := pgx.Connect(t.Context(), stopped.ConnectionURL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(t.Context(), "CREATE TABLE last_change (id int)"); err != nil {
		t.Fatal(err)
	}
	if err = conn.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg, err := PostgresConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TemplatePath, err = stopped.Stop(); err != nil {
		t.Fatal(err)
	}
	started, err := postgres.Start(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := started.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	if conn, err = pgx.Connect(t.Context(), started.ConnectionURL); err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())
	if _, err = conn.Exec(t.Context(), "SELECT FROM last_change"); err != nil {
		t.Errorf("the copy lacks the last change before Stop: %v", err)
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
