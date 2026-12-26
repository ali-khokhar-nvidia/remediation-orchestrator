// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"

	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
)

// postgresPath is populated by Bazel x_defs to point to the postgres binaries.
var postgresPath string

type TestPG = postgres.Instance

// recycler serves every migrated database of the test process.
var recycler = sync.OnceValues(func() (*postgres.Recycler, error) {
	cfg, err := PostgresConfig(true)
	return postgres.NewRecycler(cfg), err
})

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
	start := func(ctx context.Context) (*TestPG, error) { return postgres.Start(ctx, cfg) }
	// Bazel removes TEST_TMPDIR, so without it nothing would remove the directories.
	if cfg.TemplatePath != "" && cfg.TempDir != "" {
		migrated, recyclerErr := recycler()
		if recyclerErr != nil {
			t.Fatal(recyclerErr)
		}
		start = migrated.Start
	}
	pg, err := start(t.Context())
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
