// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/postgres"
)

func main() {
	var (
		postgresPath = flag.String("postgres-path", "", "Path to postgres binaries")
		outputPath   = flag.String("output-path", "", "Path to output the database")
		migrate      = flag.Bool("migrate", true, "Whether to apply all migrations")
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

	pg, err := postgres.Start(ctx, postgres.Config{BinariesPath: actualPostgresPath, TempDir: tmpDir})
	if err != nil {
		log.Fatalf("failed to start postgres: %v", err)
	}
	if *migrate {
		if err = migrateDatabase(ctx, pg.ConnectionURL); err != nil {
			pg.Close()
			log.Fatal(err)
		}
	}
	databasePath, err := pg.Stop()
	if err != nil {
		log.Fatalf("failed to stop postgres: %v", err)
	}

	// Copy the database to output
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

	log.Print("Database created successfully")
}

func migrateDatabase(ctx context.Context, url string) error {
	if err := schema.Migrate(ctx, slog.Default(), url); err != nil {
		return fmt.Errorf("failed to run migrations: %w", err)
	}

	// Verify migrations succeeded
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return fmt.Errorf("failed to connect to verify migrations: %w", err)
	}
	defer conn.Close(ctx)
	if _, err = conn.Exec(ctx, "SELECT FROM db_version"); err != nil {
		return fmt.Errorf("failed to verify migrations: %w", err)
	}
	return nil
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
