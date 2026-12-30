// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"

	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
)

// postgresPath is populated by Bazel x_defs to point to the postgres binaries.
var postgresPath string

type TestPG = postgres.Instance

// migrated serves every migrated database of the test process.
var migrated = sync.OnceValues(func() (*postgres.Recycler, error) {
	cfg, err := PostgresConfig(true)
	return postgres.NewRecycler(cfg), err
})

// empty serves every unmigrated database of the test process. Its template is a
// new database, because creating one takes longer than copying it.
var empty = sync.OnceValues(func() (*postgres.Recycler, error) {
	cfg, err := PostgresConfig(false)
	if err != nil {
		return nil, err
	}
	instance, err := postgres.Start(context.Background(), cfg)
	if err != nil {
		return nil, err
	}
	if cfg.TemplatePath, err = instance.Stop(); err != nil {
		return nil, errors.Join(err, instance.Close())
	}
	return postgres.NewRecycler(cfg), nil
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
	if removedAfterTest(cfg.TempDir) {
		databases := empty
		if cfg.TemplatePath != "" {
			databases = migrated
		}
		recycler, recyclerErr := databases()
		if recyclerErr != nil {
			t.Fatal(recyclerErr)
		}
		start = recycler.Start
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

// removedAfterTest reports whether Bazel removes a test's TEST_TMPDIR, which is
// where reused databases stay. Without a sandbox, such as with bazel run, the
// folder is in Bazel's own execroot, which it keeps.
func removedAfterTest(directory string) bool {
	parent, _, local := strings.Cut(directory, "/execroot/")
	return directory != "" && (!local || strings.HasSuffix(filepath.Dir(parent), "-sandbox"))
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
