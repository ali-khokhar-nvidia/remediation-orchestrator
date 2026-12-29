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
	"syscall"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/freeport"
)

// serverParameters suit databases that are discarded after the test.
var serverParameters = map[string]string{
	"shared_buffers":       "256MB",
	"work_mem":             "64MB",
	"maintenance_work_mem": "128MB",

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
	stop          func(clean bool) error
	release       func() error // replaces removing directory
	mu            sync.Mutex
	stopped       bool
}

// Start uses installed binaries only. The caller owns Close, including after
// cancellation; it must close database clients before stopping the instance.
func Start(ctx context.Context, cfg Config) (_ *Instance, resultErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, name := range []string{"initdb", "postgres"} {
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
	databasePath := filepath.Join(directory, "data")
	if cfg.TemplatePath != "" {
		if err := copyTemplate(cfg.TemplatePath, databasePath); err != nil {
			return nil, fmt.Errorf("copy PostgreSQL template: %w", err)
		}
	} else if err := createDatabase(cfg.BinariesPath, databasePath); err != nil {
		return nil, err
	}
	if err := instance.start(ctx, cfg.BinariesPath, databasePath); err != nil {
		return nil, fmt.Errorf("start PostgreSQL: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return instance, nil
}

// Stop stops the server and keeps its data directory, which can be another
// instance's TemplatePath until Close.
func (instance *Instance) Stop() (string, error) {
	instance.mu.Lock()
	defer instance.mu.Unlock()
	if !instance.stopped && instance.stop != nil {
		if err := instance.stop(true); err != nil {
			return "", fmt.Errorf("stop PostgreSQL in %s: %w", instance.directory, err)
		}
	}
	instance.stopped = true
	return filepath.Join(instance.directory, "data"), nil
}

// Close preserves data if shutdown or release fails, allowing the owner to retry safely.
func (instance *Instance) Close() error {
	instance.mu.Lock()
	defer instance.mu.Unlock()
	if !instance.stopped {
		if instance.stop != nil {
			if err := instance.stop(false); err != nil {
				return fmt.Errorf("stop PostgreSQL in %s: %w", instance.directory, err)
			}
		}
		instance.stopped = true
	}
	if instance.release != nil {
		if err := instance.release(); err != nil {
			return err
		}
		instance.release = func() error { return nil }
		return nil
	}
	if err := os.RemoveAll(instance.directory); err != nil {
		return fmt.Errorf("remove PostgreSQL directory: %w", err)
	}
	return nil
}

// startTimeout only limits a server that hangs, because one that exits is
// noticed at once. A busy machine can need many seconds.
const startTimeout = time.Minute

// start runs the server on a free port. The limit covers all attempts, because a
// server that hangs would do so on any port.
func (instance *Instance) start(ctx context.Context, binaries, data string) error {
	ctx, cancel := context.WithTimeoutCause(ctx, startTimeout, fmt.Errorf("server is not ready after %v", startTimeout))
	defer cancel()
	return freeport.Find(func(port int) error {
		started, err := startServer(ctx, binaries, data, port)
		if err != nil {
			return err
		}
		instance.stop = started.stop
		instance.ConnectionURL = fmt.Sprintf("postgresql://postgres:postgres@localhost:%d/postgres", port)
		return nil
	}, freeport.RetryIf(func(error) bool { return ctx.Err() == nil }))
}

func createDatabase(binaries, data string) error {
	password := data + ".password"
	if err := os.WriteFile(password, []byte("postgres"), 0o600); err != nil {
		return err
	}
	command := exec.Command(filepath.Join(binaries, "bin", "initdb"), "-A", "password", "-U", "postgres", "-D", data, "--pwfile="+password)
	// Killed halfway, it would leave shared memory behind, so whatever kills this
	// process's group must not reach it. It ends by itself.
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("create PostgreSQL database: %w: %s", err, output)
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
