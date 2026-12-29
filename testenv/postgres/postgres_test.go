// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStartRejectsMissingBinariesWithoutCreatingState(t *testing.T) {
	root := t.TempDir()
	_, err := Start(t.Context(), Config{
		BinariesPath: filepath.Join(root, "missing"),
		TempDir:      root,
	})
	if err == nil || !strings.Contains(err.Error(), "PostgreSQL executable") {
		t.Fatalf("Start error = %v, want missing executable", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("failed startup created state: %v", entries)
	}
}

func TestStartRespectsAlreadyCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := Start(ctx, Config{BinariesPath: t.TempDir(), TempDir: t.TempDir()})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
}

func TestCloseDoesNotRemoveDataWhenStopFails(t *testing.T) {
	root := t.TempDir()
	owned := filepath.Join(root, "postgres")
	if err := os.Mkdir(owned, 0o700); err != nil {
		t.Fatal(err)
	}
	want := errors.New("stop failed")
	instance := &Instance{directory: owned, stop: func(bool) error { return want }}
	if err := instance.Close(); !errors.Is(err, want) {
		t.Fatalf("Close error = %v, want %v", err, want)
	}
	if _, err := os.Stat(owned); err != nil {
		t.Fatalf("data removed while server might still be running: %v", err)
	}
	instance.stop = func(bool) error { return nil }
	if err := instance.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(owned); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("owned directory remains after successful stop: %v", err)
	}
	if err := instance.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := os.Stat(root); err != nil {
		t.Fatalf("parent directory changed: %v", err)
	}
}

func TestCopyTemplate(t *testing.T) {
	for name, template := range templates(t) {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			first, second := filepath.Join(root, "first"), filepath.Join(root, "second")
			for _, database := range []string{first, second} {
				if err := copyTemplate(template, database); err != nil {
					t.Fatal(err)
				}
				for _, folder := range []string{".", "base", "base/1", "pg_wal"} {
					assertMode(t, filepath.Join(database, folder), os.ModeDir|0o700)
				}
				assertMode(t, filepath.Join(database, "PG_VERSION"), 0o600)
				assertMode(t, filepath.Join(database, "base/1/112"), 0o600)
				if _, err := os.Lstat(filepath.Join(database, "pg_wal/.keep")); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s has the .keep file: %v", database, err)
				}
			}
			if err := os.WriteFile(filepath.Join(first, "base/1/112"), []byte("changed"), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, database := range []string{template, second} {
				content, err := os.ReadFile(filepath.Join(database, "base/1/112"))
				if err != nil {
					t.Fatal(err)
				}
				if string(content) != "rows" {
					t.Errorf("writing to one database changed %s to %q", database, content)
				}
			}
		})
	}
}

// templates returns a data directory as PostgreSQL leaves it, as Bazel builds
// it (read-only, with .keep files in empty folders), and as Bazel's sandbox
// shows it (links to the files Bazel built).
func templates(t *testing.T) map[string]string {
	t.Helper()
	root := t.TempDir()
	forms := map[string]string{}
	for _, name := range []string{"PostgreSQL", "Bazel", "sandbox"} {
		forms[name] = filepath.Join(root, name)
		for _, folder := range []string{"base/1", "pg_wal"} {
			if err := os.MkdirAll(filepath.Join(forms[name], folder), 0o700); err != nil {
				t.Fatal(err)
			}
		}
	}
	files := map[string]string{"PG_VERSION": "16", "base/1/112": "rows", "pg_wal/.keep": ""}
	for file, content := range files {
		built := filepath.Join(forms["Bazel"], file)
		if err := os.WriteFile(built, []byte(content), 0o400); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(built, filepath.Join(forms["sandbox"], file)); err != nil {
			t.Fatal(err)
		}
		if file == "pg_wal/.keep" {
			continue
		}
		if err := os.WriteFile(filepath.Join(forms["PostgreSQL"], file), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, folder := range []string{"pg_wal", "base/1", "base", "."} {
		path := filepath.Join(forms["Bazel"], folder)
		if err := os.Chmod(path, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(path, 0o700) })
	}
	return forms
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode(); got != want {
		t.Errorf("%s has mode %v, want %v", path, got, want)
	}
}
