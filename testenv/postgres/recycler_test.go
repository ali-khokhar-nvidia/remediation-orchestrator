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
	// Linux can give a new file the inode number of a deleted one, unless that is open.
	open, err := os.Open(unchanged)
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	before, err := open.Stat()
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

func TestRecyclerRetriesFailedCopy(t *testing.T) {
	root := t.TempDir()
	cfg := Config{TemplatePath: filepath.Join(root, "template"), TempDir: filepath.Join(root, "databases")}
	if err := os.Mkdir(cfg.TempDir, 0o700); err != nil {
		t.Fatal(err)
	}
	recycler := NewRecycler(cfg)
	if _, err := recycler.take(); err == nil {
		t.Fatal("copied a missing template")
	}
	if left, err := os.ReadDir(cfg.TempDir); err != nil || len(left) != 0 {
		t.Errorf("the failed copy left %v, %v", left, err)
	}
	if err := os.CopyFS(cfg.TemplatePath, os.DirFS(templates(t)["Bazel"])); err != nil {
		t.Fatal(err)
	}
	if _, err := recycler.take(); err != nil {
		t.Errorf("the next copy also failed: %v", err)
	}
}

func TestCloseRetriesFailedRecycling(t *testing.T) {
	failure := errors.New("disk full")
	calls := 0
	instance := &Instance{directory: t.TempDir(), recycle: func() error {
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
	if _, err := os.Stat(instance.directory); err != nil {
		t.Errorf("Close removed a directory that another database can own: %v", err)
	}
	if calls != 2 {
		t.Errorf("recycled %d times, want 2", calls)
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
