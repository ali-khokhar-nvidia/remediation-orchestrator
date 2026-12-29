// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"flag"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/freeport"
)

func main() {
	var (
		postgresPath = flag.String("postgres-path", "", "Path to postgres binaries")
		outputPath   = flag.String("output-path", "", "Path to output the migrated database")
	)
	flag.Parse()

	if *postgresPath == "" || *outputPath == "" {
		log.Fatal("both --postgres-path and --output-path are required")
	}

	// Check if postgres path exists
	if info, err := os.Stat(*postgresPath); err != nil {
		log.Fatalf("postgres path does not exist: %v", err)
	} else if !info.IsDir() {
		log.Fatalf("postgres path is not a directory: %s", *postgresPath)
	}

	// Check if we need to use a subdirectory
	possiblePaths := []string{
		*postgresPath,
		filepath.Join(*postgresPath, "extracted_txz"),
		filepath.Join(*postgresPath, "postgres"),
		filepath.Join(*postgresPath, "binaries"),
	}

	var actualPostgresPath string
	for _, path := range possiblePaths {
		// Check if this path contains postgres binaries
		binPath := filepath.Join(path, "bin", "postgres")
		if _, err := os.Stat(binPath); err == nil {
			actualPostgresPath = path
			break
		}
	}

	if actualPostgresPath == "" {
		log.Fatalf("Could not find postgres binaries in any expected location")
	}

	ctx := context.Background()

	// Create temporary directories
	tmpDir, err := os.MkdirTemp("", "premigrate-*")
	if err != nil {
		log.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cachePath := filepath.Join(tmpDir, "postgres_cache")
	runtimePath := filepath.Join(tmpDir, "postgres_runtime")
	databasePath := filepath.Join(tmpDir, "postgres_database")

	var pg *embeddedpostgres.EmbeddedPostgres
	var connStr string

	err = freeport.Find(func(port int) error {
		c := embeddedpostgres.Config{}
		c = c.Version(embeddedpostgres.PostgresVersion("16.8.0"))
		c = c.CachePath(cachePath)
		c = c.RuntimePath(runtimePath)
		c = c.DataPath(databasePath)
		c = c.BinariesPath(actualPostgresPath)
		c = c.Port(uint32(port))
		c = c.Password("postgres")
		c = c.Database("postgres")
		c = c.Username("postgres")
		c = c.StartTimeout(30 * time.Second)

		pg = embeddedpostgres.NewDatabase(c)
		connStr = c.GetConnectionURL()
		return pg.Start()
	})
	if err != nil {
		log.Fatalf("failed to start postgres: %v", err)
	}
	if err = schema.Migrate(ctx, slog.Default(), connStr); err != nil {
		pg.Stop()
		log.Fatalf("failed to run migrations: %v", err)
	}

	// Verify migrations succeeded
	conn, err := pgx.Connect(ctx, connStr)
	if err != nil {
		pg.Stop()
		log.Fatalf("failed to connect to verify migrations: %v", err)
	}

	var count int
	err = conn.QueryRow(ctx, "SELECT COUNT(*) FROM db_version").Scan(&count)
	conn.Close(ctx)
	if err != nil {
		pg.Stop()
		log.Fatalf("failed to verify migrations: %v", err)
	}

	// Stop postgres cleanly
	if err := pg.Stop(); err != nil {
		log.Fatalf("failed to stop postgres: %v", err)
	}

	// Copy the migrated database to output
	if err := os.RemoveAll(*outputPath); err != nil && !os.IsNotExist(err) {
		log.Fatalf("failed to remove existing output: %v", err)
	}

	if err := copyDirWithStructure(databasePath, *outputPath); err != nil {
		log.Fatalf("failed to copy database to output: %v", err)
	}

	// Ensure the output directory has correct permissions
	if err := os.Chmod(*outputPath, 0o700); err != nil {
		log.Fatalf("failed to set permissions on output directory: %v", err)
	}

	// PostgreSQL needs its empty directories, and Bazel only passes on files.
	if err := filepath.WalkDir(*outputPath, func(path string, entry os.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		content, err := os.ReadDir(path)
		if err != nil || len(content) > 0 {
			return err
		}
		return os.WriteFile(filepath.Join(path, ".keep"), nil, 0o600)
	}); err != nil {
		log.Fatalf("failed to mark empty directories: %v", err)
	}

	log.Print("Pre-migrated database created successfully")
}

// copyDirWithStructure ensures all directories and files are copied, including empty ones
func copyDirWithStructure(src, dst string) error {
	// First, create the destination directory
	srcInfo, err := os.Stat(src)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(dst, srcInfo.Mode()); err != nil {
		return err
	}

	// Walk through all files and directories
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		// Skip the source directory itself
		if path == src {
			return nil
		}

		// Calculate relative path
		relPath, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}

		dstPath := filepath.Join(dst, relPath)

		if info.IsDir() {
			// Create directory with same permissions
			return os.MkdirAll(dstPath, info.Mode())
		}

		// Copy file
		return copyFileWithPerms(path, dstPath, info.Mode())
	})
}

func copyFileWithPerms(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, in)
	return err
}
