// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package postgres starts local test databases from already installed binaries.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/freeport"
)

// address is not localhost, because that is two addresses. PostgreSQL starts even
// if another program has the port on one of them, and clients can then reach that
// program.
const address = "127.0.0.1"

func connectionURL(port int) string {
	return fmt.Sprintf("postgresql://postgres:postgres@%s:%d/postgres", address, port)
}

// serverParameters suit databases that are discarded after the test.
var serverParameters = map[string]string{
	"listen_addresses": address,

	"shared_buffers":       "256MB",
	"work_mem":             "64MB",
	"maintenance_work_mem": "128MB",

	// initdb picks a lower limit if it finds no shared memory to try this one
	"max_connections": "100",

	// durability off
	"fsync":              "off",
	"synchronous_commit": "off",
	"full_page_writes":   "off",

	// WAL volume reduction: no archiving or replication in tests
	"wal_level":       "minimal",
	"max_wal_senders": "0",

	"autovacuum": "off",

	// Statistics (disable for performance)
	"track_activities":     "off",
	"track_counts":         "off",
	"track_io_timing":      "off",
	"track_wal_io_timing":  "off",
	"update_process_title": "off",

	// Logging (minimal)
	"log_checkpoints":    "off",
	"log_connections":    "off",
	"log_disconnections": "off",
	"log_duration":       "off",
	"log_statement":      "none",
}

// Config supplies native assets rather than relying on Bazel runfiles.
// TemplatePath is optional; an empty value creates a fresh, unmigrated database.
type Config struct {
	BinariesPath string
	TemplatePath string
	TempDir      string
}

// Instance owns one PostgreSQL server and its temporary directory.
type Instance struct {
	ConnectionURL string
	directory     string
	stop          func() error
	recycle       func() error // set by a Recycler, does all that Close must do
	mu            sync.Mutex
	stopped       bool
}

// Start uses installed binaries only. The caller owns Close, including after
// cancellation; it must close database clients before stopping the instance.
func Start(ctx context.Context, cfg Config) (_ *Instance, resultErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, name := range []string{"pg_ctl", "initdb", "postgres"} {
		path := filepath.Join(cfg.BinariesPath, "bin", name)
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("PostgreSQL executable %s: %w", path, err)
		}
		if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
			return nil, fmt.Errorf("PostgreSQL executable %s is not an executable file", path)
		}
	}
	directory, directoryErr := os.MkdirTemp(cfg.TempDir, "maestro-postgres-")
	if directoryErr != nil {
		return nil, fmt.Errorf("create PostgreSQL directory: %w", directoryErr)
	}
	instance := &Instance{directory: directory}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, instance.Close())
		}
	}()
	cachePath := filepath.Join(directory, "cache")
	runtimePath := filepath.Join(directory, "runtime")
	databasePath := filepath.Join(directory, "data")
	if cfg.TemplatePath != "" {
		if err := copyTemplate(cfg.TemplatePath, databasePath); err != nil {
			return nil, fmt.Errorf("copy PostgreSQL template: %w", err)
		}
	}
	cleanupFailed := false
	startErr := freeport.Find(func(port int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		c := embeddedpostgres.Config{}
		c = c.Version(embeddedpostgres.PostgresVersion("16.8.0"))
		c = c.CachePath(cachePath)
		c = c.RuntimePath(runtimePath)
		c = c.DataPath(databasePath)
		c = c.BinariesPath(cfg.BinariesPath)
		c = c.Port(uint32(port))
		c = c.Password("postgres")
		c = c.Database("postgres")
		c = c.Username("postgres")
		c = c.StartTimeout(10 * time.Second)
		c = c.StartParameters(serverParameters)
		pg := embeddedpostgres.NewDatabase(c)
		instance.stop = func() error {
			return stopDatabase(pg, cfg.BinariesPath, databasePath)
		}
		if err := pg.Start(); err != nil {
			// Do not retry while an earlier attempt might still own a live server.
			if stopErr := instance.stop(); stopErr != nil {
				cleanupFailed = true
				return errors.Join(err, stopErr)
			}
			instance.stop = nil
			return err
		}
		instance.ConnectionURL = connectionURL(port)
		return nil
	}, freeport.RetryIf(func(error) bool { return !cleanupFailed && ctx.Err() == nil }))
	if startErr != nil {
		return nil, fmt.Errorf("start PostgreSQL: %w", startErr)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return instance, nil
}

// Stop stops the server and keeps its data directory until Close. Until then, it
// can be another instance's TemplatePath.
func (instance *Instance) Stop() (string, error) {
	instance.mu.Lock()
	defer instance.mu.Unlock()
	if !instance.stopped && instance.stop != nil {
		if err := instance.stop(); err != nil {
			return "", fmt.Errorf("stop PostgreSQL in %s: %w", instance.directory, err)
		}
	}
	instance.stopped = true
	return filepath.Join(instance.directory, "data"), nil
}

// Close preserves data if shutdown fails, allowing the owner to retry safely.
func (instance *Instance) Close() error {
	instance.mu.Lock()
	defer instance.mu.Unlock()
	if instance.recycle != nil {
		if err := instance.recycle(); err != nil {
			return fmt.Errorf("recycle PostgreSQL in %s: %w", instance.directory, err)
		}
		// Another instance can own the directory from here on.
		instance.recycle = func() error { return nil }
		return nil
	}
	if !instance.stopped {
		if instance.stop != nil {
			if err := instance.stop(); err != nil {
				return fmt.Errorf("stop PostgreSQL in %s: %w", instance.directory, err)
			}
		}
		instance.stopped = true
	}
	if err := os.RemoveAll(instance.directory); err != nil {
		return fmt.Errorf("remove PostgreSQL directory: %w", err)
	}
	return nil
}

func stopDatabase(pg *embeddedpostgres.EmbeddedPostgres, binariesPath, databasePath string) error {
	err := pg.Stop()
	if !errors.Is(err, embeddedpostgres.ErrServerNotStarted) {
		return err
	}
	return stopAfterFailedStart(binariesPath, databasePath)
}

// A start can fail after pg_ctl launches the server. Cleanup needs its own
// deadline because the caller's context may already have expired.
func stopAfterFailedStart(binariesPath, databasePath string) error {
	if _, statErr := os.Stat(filepath.Join(databasePath, "postmaster.pid")); errors.Is(statErr, os.ErrNotExist) {
		return nil
	} else if statErr != nil {
		return statErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	output, stopErr := exec.CommandContext(ctx, filepath.Join(binariesPath, "bin", "pg_ctl"),
		"stop", "-w", "-t", "5", "-m", "immediate", "-D", databasePath).CombinedOutput()
	if stopErr != nil {
		return fmt.Errorf("stop partially started PostgreSQL: %w: %s", stopErr, output)
	}
	return nil
}

// copyTemplate creates database as a writable copy of template.
func copyTemplate(template, database string) error {
	if err := os.MkdirAll(database, 0o700); err != nil {
		return err
	}
	if err := copyDirContents(template, database); err != nil {
		return err
	}
	return removeMarkerFiles(database)
}

// copyDirContents copies the contents of src into dst (not src itself)
func copyDirContents(src string, dst string) error {
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		srcPath := filepath.Join(src, entry.Name())
		dstPath := filepath.Join(dst, entry.Name())

		if entry.IsDir() {
			if err := os.MkdirAll(dstPath, 0o700); err != nil {
				return err
			}
			if err := copyDirContents(srcPath, dstPath); err != nil {
				return err
			}
		} else {
			if err := copyFile(srcPath, dstPath); err != nil {
				return err
			}
			// Set file permissions to 0600 for PostgreSQL
			if err := os.Chmod(dstPath, 0o600); err != nil {
				return err
			}
		}
	}

	return nil
}

// copyFile copies a single file preserving permissions
func copyFile(src, dst string) error {
	si, err := os.Stat(src)
	if err != nil {
		return err
	}

	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, si.Mode())
	if err != nil {
		return err
	}

	_, err = io.Copy(out, in)
	return errors.Join(err, out.Close())
}

// removeMarkerFiles removes .keep files that were added for Bazel
func removeMarkerFiles(dir string) error {
	return filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.Name() == ".keep" {
			return os.Remove(path)
		}
		return nil
	})
}
