// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"context"
	"errors"
	"os"
	"regexp"
	"sync"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"

	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
)

// postgresPath is populated by Bazel x_defs to point to the postgres binaries.
var postgresPath string

type TestPG = postgres.Instance

// NewTestPostgres reuses the Bazel-cached, migrated database for Go tests.
func NewTestPostgres(t *testing.T) *TestPG {
	t.Helper()
	return newTestPostgresInternal(t, true)
}

func newTestPostgresEmpty(t *testing.T) *TestPG {
	t.Helper()
	return newTestPostgresInternal(t, false)
}

func newTestPostgresInternal(t *testing.T, useCached bool) *TestPG {
	t.Helper()
	cfg, err := PostgresConfig(useCached)
	if err != nil {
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
// where Bazel removes them after the test.
func StartPostgres(ctx context.Context, cfg postgres.Config) (*TestPG, error) {
	if !sandboxed.MatchString(cfg.TempDir) {
		return postgres.Start(ctx, cfg)
	}
	create, _ := recyclers.LoadOrStore(cfg, sync.OnceValues(func() (*postgres.Recycler, error) { return newRecycler(cfg) }))
	recycler, err := create.(func() (*postgres.Recycler, error))()
	if err != nil {
		return nil, err
	}
	return recycler.Start(ctx)
}

// recyclers has a function for each postgres.Config that returns its Recycler.
var recyclers sync.Map

func newRecycler(cfg postgres.Config) (*postgres.Recycler, error) {
	if cfg.TemplatePath != "" {
		return postgres.NewRecycler(cfg), nil
	}
	// Creating a new database takes longer than copying one.
	instance, err := postgres.Start(context.Background(), cfg)
	if err != nil {
		return nil, err
	}
	if cfg.TemplatePath, err = instance.Stop(); err != nil {
		return nil, errors.Join(err, instance.Close())
	}
	return postgres.NewRecycler(cfg), nil
}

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
