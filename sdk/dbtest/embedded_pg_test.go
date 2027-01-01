// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"context"
	"crypto/sha256"
	"errors"
	"io/fs"
	"log"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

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

// changes fail if an earlier database's changes are still there.
var changes = []string{
	"CREATE TABLE leftover AS SELECT repeat('x', 500) FROM generate_series(1, 20000)",
	"CREATE ROLE leftover",
	"CREATE DATABASE leftover",
	"ALTER SYSTEM SET work_mem = '1MB'",
	"DROP TABLE scripts CASCADE",
}

func TestSandboxed(t *testing.T) {
	for directory, want := range map[string]bool{
		"": false,
		"/home/me/.cache/bazel/1f/sandbox/processwrapper-sandbox/7/execroot/_main/_tmp/2e": true,
		"/Users/me/.cache/bazel/1f/sandbox/darwin-sandbox/7/execroot/_main/_tmp/2e":        true,
		"/dev/shm/bazel-sandbox.1f/linux-sandbox/7/execroot/_main/_tmp/2e":                 true,
		"/home/me/.cache/bazel/1f/execroot/_main/_tmp/2e":                                  false,
		"/home/me/test_tmpdir/_tmp/2e":                                                     false,
	} {
		if got := sandboxed.MatchString(directory); got != want {
			t.Errorf("sandboxed matches %q: %v", directory, got)
		}
	}
}

// Bazel keeps the files of a test that runs without a sandbox.
func TestDatabaseIsRemovedWithoutSandbox(t *testing.T) {
	directory := t.TempDir()
	t.Setenv("TEST_TMPDIR", directory)
	for name, start := range map[string]func(*testing.T) *TestPG{"migrated": NewTestPostgres, "empty": newTestPostgresEmpty} {
		t.Run(name, func(t *testing.T) {
			if data := dataDirectory(t, start(t)); !strings.HasPrefix(data, directory) {
				t.Errorf("the database is in %s", data)
			}
		})
	}
	left, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("the closed databases left %v", left)
	}
}

func skipWithoutReuse(t *testing.T) {
	t.Helper()
	if !sandboxed.MatchString(os.Getenv("TEST_TMPDIR")) {
		t.Skip("databases are only reused in Bazel's sandbox")
	}
}

func TestNewMaestroTestDBReusesDirectory(t *testing.T) {
	skipWithoutReuse(t)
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
			for _, statement := range changes {
				if _, err := pool.Exec(t.Context(), statement); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}
		})
	}
	if directories[0] != "" && directories[1] != "" && directories[0] != directories[1] {
		t.Errorf("the second database got %s, want the first one's %s", directories[1], directories[0])
	}
}

// Whatever makes the database and starts the server, tests must not be able to
// tell the difference.
func TestReusedDatabaseHasSameSettings(t *testing.T) {
	// As in Bazel's tests, also with "bazel run". Some settings depend on them.
	t.Setenv("TZ", "UTC")
	t.Setenv("LC_ALL", "C")
	for name, start := range map[string]func(*testing.T) *TestPG{"migrated": NewTestPostgres, "empty": newTestPostgresEmpty} {
		t.Run(name, func(t *testing.T) {
			cfg, err := PostgresConfig(name == "migrated")
			if err != nil {
				t.Fatal(err)
			}
			own, err := postgres.Start(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if closeErr := own.Close(); closeErr != nil {
					t.Error(closeErr)
				}
			})
			reused := start(t)
			want, got := settings(t, own), settings(t, reused)
			for name, value := range want {
				if got[name] != value {
					t.Errorf("%s = %q, want %q", name, got[name], value)
				}
			}
			// With localhost, which is two addresses, another program can have one.
			if address := want["listen_addresses"]; address != "127.0.0.1 from command line" {
				t.Errorf("the servers listen on %q, want only 127.0.0.1", address)
			}
			for _, pg := range []*TestPG{own, reused} {
				if !strings.Contains(pg.ConnectionURL, "@127.0.0.1:") {
					t.Errorf("clients connect to %s, want 127.0.0.1", pg.ConnectionURL)
				}
			}
			if len(got) != len(want) {
				t.Errorf("found %d settings, want %d", len(got), len(want))
			}
		})
	}
}

func settings(t *testing.T, pg *TestPG) map[string]string {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), pg.ConnectionURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())
	found := map[string]string{}
	rows, err := conn.Query(t.Context(), "SELECT name, setting, source FROM pg_settings WHERE name NOT IN ('port', 'data_directory', 'config_file', 'hba_file', 'ident_file')")
	if err != nil {
		t.Fatal(err)
	}
	var name, setting, source string
	if _, err = pgx.ForEachRow(rows, []any{&name, &setting, &source}, func() error {
		found[name] = setting + " from " + source
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

func TestClosedDatabaseEqualsTemplate(t *testing.T) {
	cfg, err := PostgresConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	cfg.TempDir = t.TempDir()
	recycler := postgres.NewRecycler(cfg)
	want := files(t, cfg.TemplatePath)
	// The second round starts from a restored directory instead of a copied one.
	for range 2 {
		got := files(t, useAndClose(t, recycler))
		for name, content := range want {
			if got[name] != content {
				t.Errorf("%s differs from the template", name)
			}
		}
		for name := range got {
			if _, ok := want[name]; !ok {
				t.Errorf("%s is not in the template", name)
			}
		}
	}
}

// useAndClose returns the data directory of a database that was closed while a
// client was still connected and some changes were only in memory.
func useAndClose(t *testing.T, recycler *postgres.Recycler) string {
	t.Helper()
	pg, err := recycler.Start(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.Close() }) // if the test fails before it closes
	directory := dataDirectory(t, pg)
	conn, err := pgx.Connect(t.Context(), pg.ConnectionURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())
	for _, statement := range slices.Concat(changes, []string{"CHECKPOINT", "VACUUM FULL", "UPDATE leftover SET repeat = 'y'"}) {
		if _, err = conn.Exec(t.Context(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if err = pg.Close(); err != nil {
		t.Fatal(err)
	}
	return directory
}

// files maps the files of a data directory to a checksum of their content.
func files(t *testing.T, root string) map[string][sha256.Size]byte {
	t.Helper()
	root, err := filepath.EvalSymlinks(root) // Bazel can link to the template
	if err != nil {
		t.Fatal(err)
	}
	found := map[string][sha256.Size]byte{}
	if err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || entry.Name() == ".keep" {
			return err
		}
		content, err := os.ReadFile(path)
		found[strings.TrimPrefix(path, root)] = sha256.Sum256(content)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

// A test must fail if its server died, and nothing may reuse what it left.
func TestCloseReportsServerThatDied(t *testing.T) {
	cfg, err := PostgresConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	cfg.TempDir = t.TempDir()
	recycler := postgres.NewRecycler(cfg)
	died, err := recycler.Start(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = died.Close() }) // if the test fails before it dies
	directory := dataDirectory(t, died)
	// SIGKILL would leave shared memory behind on macOS.
	kill := exec.Command(filepath.Join(cfg.BinariesPath, "bin", "pg_ctl"), "stop", "-w", "-m", "immediate", "-D", directory)
	if output, killErr := kill.CombinedOutput(); killErr != nil {
		t.Fatalf("%v: %s", killErr, output)
	}
	if err = died.Close(); err == nil {
		t.Error("Close succeeded")
	}
	next, err := recycler.Start(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := next.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	if dataDirectory(t, next) == directory {
		t.Error("the next database got the directory of the one that died")
	}
}

func TestCanceledStartLeavesNoServer(t *testing.T) {
	cfg, err := PostgresConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	cfg.TempDir = t.TempDir()
	recycler := postgres.NewRecycler(cfg)
	ctx := canceledByServer{t.Context(), os.DirFS(cfg.TempDir)}
	pg, err := recycler.Start(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Start error = %v, want %v", err, context.Canceled)
	}
	if left := ctx.servers(); len(left) != 0 {
		t.Errorf("Start left %v", left)
	}
	if pg != nil {
		if err = pg.Close(); err != nil {
			t.Error(err)
		}
	}
}

// canceledByServer is canceled while a server runs in one of the directories.
type canceledByServer struct {
	context.Context
	directories fs.FS
}

func (c canceledByServer) servers() []string {
	found, _ := fs.Glob(c.directories, "*/data/postmaster.pid")
	return found
}

func (c canceledByServer) Err() error {
	if len(c.servers()) != 0 {
		return context.Canceled
	}
	return c.Context.Err()
}

func dataDirectory(t *testing.T, pg *TestPG) string {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), pg.ConnectionURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())
	var directory string
	if err = conn.QueryRow(t.Context(), "SHOW data_directory").Scan(&directory); err != nil {
		t.Fatal(err)
	}
	return directory
}

func TestNewMaestroTestDBNoMigrateReusesDirectory(t *testing.T) {
	skipWithoutReuse(t)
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
	if directories[0] != "" && directories[1] != "" && directories[0] != directories[1] {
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
	// initdb sets this limit if it finds no shared memory to try higher ones.
	if err = os.WriteFile(filepath.Join(cfg.TemplatePath, "postgresql.auto.conf"), []byte("max_connections = 20\n"), 0o600); err != nil {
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
	if got, want := settings(t, started)["max_connections"], "100 from command line"; got != want {
		t.Errorf("max_connections = %s, want %s", got, want)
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
