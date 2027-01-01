// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"context"
	"os"
	"regexp"
	"sync"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"

	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
)

// postgresPath is populated by Bazel x_defs to point to the postgres binaries.
var postgresPath string

// emptyDBPath is populated by Bazel x_defs to point to a database without migrations.
var emptyDBPath string

type TestPG = postgres.Instance

// NewTestPostgres reuses the Bazel-cached, migrated database for Go tests.
func NewTestPostgres(t *testing.T) *TestPG {
	t.Helper()
	return newTestPostgresInternal(t, cachedDBPath)
}

func newTestPostgresEmpty(t *testing.T) *TestPG {
	t.Helper()
	return newTestPostgresInternal(t, emptyDBPath)
}

func newTestPostgresInternal(t *testing.T, template string) *TestPG {
	t.Helper()
	cfg, err := PostgresConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TemplatePath, err = runfiles.Rlocation(template); err != nil {
		t.Fatal(err)
	}
	pg, err := StartPostgres(t.Context(), cfg)
	if err != nil {
		t.Fatalf("start PostgreSQL: %v", err)
	}
	t.Cleanup(func() {
		if err := pg.Close(); err != nil {
			t.Errorf("close PostgreSQL: %v", err)
		}
	})
	return pg
}

// StartPostgres is postgres.Start, but reuses closed databases of the same Config
// where Bazel removes them after the test. The template must not change.
func StartPostgres(ctx context.Context, cfg postgres.Config) (*TestPG, error) {
	if cfg.TemplatePath == "" || !sandboxed.MatchString(cfg.TempDir) {
		return postgres.Start(ctx, cfg)
	}
	recycler, _ := recyclers.LoadOrStore(cfg, postgres.NewRecycler(cfg))
	return recycler.(*postgres.Recycler).Start(ctx)
}

// recyclers has a *postgres.Recycler for each postgres.Config.
var recyclers sync.Map

// sandboxed matches a TEST_TMPDIR in Bazel's sandbox, which Bazel removes after
// the test. Reused databases stay there until then. Without a sandbox, such as
// with bazel run, Bazel keeps the folder.
var sandboxed = regexp.MustCompile(`-sandbox/\d+/execroot/[^/]+/_tmp/[^/]+$`)

// PostgresConfig confines Bazel asset lookup to the Go-test adapter.
func PostgresConfig(useCached bool) (postgres.Config, error) {
	binaries, err := runfiles.Rlocation(postgresPath)
	if err != nil {
		return postgres.Config{}, err
	}
	cfg := postgres.Config{BinariesPath: binaries, TempDir: os.Getenv("TEST_TMPDIR")}
	if useCached && cachedDBPath != "" {
		cfg.TemplatePath, err = runfiles.Rlocation(cachedDBPath)
		if err != nil {
			return postgres.Config{}, err
		}
	}
	return cfg, nil
}
