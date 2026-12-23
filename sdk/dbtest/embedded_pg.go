// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package dbtest

import (
	"os"
	"sync"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"

	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
)

// postgresPath is populated by Bazel x_defs to point to the postgres binaries.
var postgresPath string

type TestPG = postgres.Instance

// cachedTemplate prepares the Bazel-cached database once for the test process.
var cachedTemplate = sync.OnceValues(func() (string, error) {
	path, err := runfiles.Rlocation(cachedDBPath)
	// Bazel removes TEST_TMPDIR, so without it nothing would remove the copy.
	directory := os.Getenv("TEST_TMPDIR")
	if err != nil || directory == "" {
		return path, err
	}
	return postgres.CloneableTemplate(path, directory)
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
	pg, err := postgres.Start(t.Context(), cfg)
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
		cfg.TemplatePath, err = cachedTemplate()
		if err != nil {
			return postgres.Config{}, err
		}
	}
	return cfg, nil
}
