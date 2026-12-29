// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDataDirectoryRestore(t *testing.T) {
	changes := map[string]func(root string) error{
		"nothing": func(string) error { return nil },
		"file rewritten with the same size": func(root string) error {
			return os.WriteFile(filepath.Join(root, "base/1/112"), []byte("swor"), 0o600)
		},
		"file emptied": func(root string) error { return os.Truncate(filepath.Join(root, "base/1/112"), 0) },
		"file removed": func(root string) error { return os.Remove(filepath.Join(root, "base/1/112")) },
		"file replaced by another original": func(root string) error {
			return os.Rename(filepath.Join(root, "PG_VERSION"), filepath.Join(root, "base/1/112"))
		},
		"file replaced by a folder": func(root string) error {
			path := filepath.Join(root, "PG_VERSION")
			if err := os.Remove(path); err != nil {
				return err
			}
			return os.MkdirAll(filepath.Join(path, "nested"), 0o700)
		},
		"file added":         func(root string) error { return os.WriteFile(filepath.Join(root, "base/1/new"), nil, 0o600) },
		"folder added":       func(root string) error { return os.MkdirAll(filepath.Join(root, "base/2/new"), 0o700) },
		"file permissions":   func(root string) error { return os.Chmod(filepath.Join(root, "PG_VERSION"), 0o400) },
		"folder permissions": func(root string) error { return os.Chmod(root, 0o755) },
		"folder removed":     func(root string) error { return os.RemoveAll(filepath.Join(root, "base")) },
	}
	for form, template := range templates(t) {
		for change, apply := range changes {
			t.Run(form+"/"+change, func(t *testing.T) {
				root := t.TempDir()
				source, err := cloneableTemplate(template, root)
				if err != nil {
					t.Fatal(err)
				}
				data, err := newDataDirectory(source, filepath.Join(root, "data"), cloneTemplate)
				if err != nil {
					t.Fatal(err)
				}
				want := contents(t, data.path)
				// The second round starts from restored files instead of copied ones.
				for range 2 {
					if err := apply(data.path); err != nil {
						t.Fatal(err)
					}
					if err := data.restore(); err != nil {
						t.Fatal(err)
					}
					if got := contents(t, data.path); !maps.Equal(got, want) {
						t.Fatalf("restored to %v, want %v", got, want)
					}
				}
			})
		}
	}
}

func TestDataDirectoryRestoreKeepsUnchangedFiles(t *testing.T) {
	data, err := newDataDirectory(templates(t)["Bazel"], filepath.Join(t.TempDir(), "data"), copyTemplate)
	if err != nil {
		t.Fatal(err)
	}
	unchanged := filepath.Join(data.path, "PG_VERSION")
	before, err := os.Lstat(unchanged)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(data.path, "base/1/112"), []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = data.restore(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Lstat(unchanged)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) {
		t.Error("restoring one file also replaced a file that did not change")
	}
}

func TestCloseRetriesFailedRelease(t *testing.T) {
	failure := errors.New("disk full")
	calls := 0
	instance := &Instance{release: func() error {
		if calls++; calls == 1 {
			return failure
		}
		return nil
	}}
	for i, want := range []error{failure, nil, nil} {
		if err := instance.Close(); !errors.Is(err, want) {
			t.Errorf("Close %d returned %v, want %v", i+1, err, want)
		}
	}
	if calls != 2 {
		t.Errorf("released %d times, want 2", calls)
	}
}

func TestRecyclerStartStopsBeforeCopyingWhenCanceled(t *testing.T) {
	directory := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	recycler := NewRecycler(Config{TemplatePath: t.TempDir(), TempDir: directory})
	if _, err := recycler.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Start returned %v, want context.Canceled", err)
	}
	if recycler.idle != nil {
		t.Error("Start kept a directory")
	}
	if entries, err := os.ReadDir(directory); err != nil || len(entries) != 0 {
		t.Errorf("Start left %v (%v), want an empty directory", entries, err)
	}
}

func TestStartServerReportsExitWithoutWaiting(t *testing.T) {
	root := fakePostgres(t, "echo port is taken >&2; exit 1")
	start := time.Now()
	_, err := startServer(t.Context(), root, filepath.Join(root, "data"), 1)
	if err == nil || !strings.Contains(err.Error(), "port is taken") {
		t.Errorf("startServer error = %v, want the server's own message", err)
	}
	if took := time.Since(start); took > startTimeout/2 {
		t.Errorf("startServer took %v to notice that the server exited", took)
	}
}

func TestStopReportsServerThatExited(t *testing.T) {
	root := fakePostgres(t, `mkdir "$2"; echo out of memory >&2
printf '%s\n\n\n\n\n\n\nready\n' $$ > "$2/postmaster.pid"
exec sleep 60`)
	started, err := startServer(t.Context(), root, filepath.Join(root, "data"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = started.process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-started.exited
	for _, clean := range []bool{true, false} {
		if err = started.stop(clean); err == nil || !strings.Contains(err.Error(), "out of memory") {
			t.Errorf("stop(%v) error = %v, want the server's own message", clean, err)
		}
	}
}

// fakePostgres returns a folder of binaries whose server runs script.
func fakePostgres(t *testing.T, script string) string {
	t.Helper()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "bin/postgres"), []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return root
}

// contents maps each file and folder below root to its mode and content.
func contents(t *testing.T, root string) map[string]string {
	t.Helper()
	found := map[string]string{}
	if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		var content []byte
		if !entry.IsDir() {
			if content, err = os.ReadFile(path); err != nil {
				return err
			}
		}
		found[strings.TrimPrefix(path, root)] = info.Mode().String() + " " + string(content)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return found
}
