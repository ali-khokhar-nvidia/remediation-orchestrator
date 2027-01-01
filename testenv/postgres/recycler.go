// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// Recycler starts databases from one template. Each gets the data directory of
// one that has closed, if there is any: putting back the few files a database
// changed takes far fewer file operations than copying and deleting a template.
//
// The directories stay in the configured TempDir, which the caller removes.
type Recycler struct {
	config Config

	copying  sync.Mutex
	template string // what new directories copy, empty until it exists

	mu   sync.Mutex
	idle []*dataDirectory

	memoryExhausted atomic.Bool
}

// NewRecycler requires a TemplatePath and a TempDir.
func NewRecycler(cfg Config) *Recycler { return &Recycler{config: cfg} }

// Start returns a database equal to the template. The caller owns Close and must
// close database clients first.
func (r *Recycler) Start(ctx context.Context) (*Instance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := r.take()
	if err != nil {
		return nil, fmt.Errorf("copy PostgreSQL template: %w", err)
	}
	directory := filepath.Dir(data.path)
	running := &server{binaries: r.config.BinariesPath, data: data.path}
	url, err := r.startServer(ctx, running)
	if err != nil {
		err = fmt.Errorf("start PostgreSQL: %w", err)
		if running.hasPIDFile() { // never remove the data of a live server
			return nil, err
		}
		return nil, errors.Join(err, os.RemoveAll(directory))
	}
	instance := &Instance{ConnectionURL: url, directory: directory}
	instance.stop = func() error { return running.stop("fast") }
	instance.recycle = func() error {
		if !instance.stopped {
			// restore undoes what a clean shutdown would still write.
			if err := running.stop("immediate"); err != nil {
				return err
			}
			instance.stopped = true
		}
		if err := data.restore(); err != nil {
			return err
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.idle = append(r.idle, data)
		return nil
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, instance.Close())
	}
	return instance, nil
}

func (r *Recycler) take() (*dataDirectory, error) {
	r.mu.Lock()
	if last := len(r.idle) - 1; last >= 0 {
		defer r.mu.Unlock()
		data := r.idle[last]
		r.idle = r.idle[:last]
		return data, nil
	}
	r.mu.Unlock()
	template, err := r.cloneableTemplate()
	if err != nil {
		return nil, err
	}
	directory, err := os.MkdirTemp(r.config.TempDir, "maestro-postgres-")
	if err != nil {
		return nil, err
	}
	data, err := newDataDirectory(template, filepath.Join(directory, "data"), cloneTemplate)
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(directory))
	}
	return data, nil
}

func (r *Recycler) cloneableTemplate() (string, error) {
	r.copying.Lock()
	defer r.copying.Unlock()
	var err error
	if r.template == "" {
		r.template, err = cloneableTemplate(r.config.TemplatePath, r.config.TempDir)
	}
	return r.template, err
}

// dataDirectory is a copy of a template that can be made equal to it again.
type dataDirectory struct {
	template string
	path     string
	entries  map[string]fs.FileInfo // files and folders as copied, by relative path
}

// unwritten is the modification time of files that PostgreSQL has not written
// to since they were copied. A current time would not show that: on a coarse
// clock, a write soon after the copy can leave the same one.
var unwritten = time.Unix(0, 0)

func newDataDirectory(template, path string, create func(template, path string) error) (*dataDirectory, error) {
	if err := create(template, path); err != nil {
		return nil, err
	}
	// pg_ctl stop would signal the process named by the template. The filesystem
	// may resolve postmaster.pid even if the directory entry has different case.
	if _, err := os.Lstat(filepath.Join(path, "postmaster.pid")); err == nil {
		return nil, errors.New("PostgreSQL template contains postmaster.pid")
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	data := &dataDirectory{template: template, path: path, entries: map[string]fs.FileInfo{}}
	return data, filepath.WalkDir(path, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(data.path, path)
		if err != nil {
			return err
		}
		return data.record(name)
	})
}

// cloneTemplate falls back to copying where the disk can't clone.
func cloneTemplate(template, path string) error {
	if cloned, err := clone(template, path); cloned || err != nil {
		return err
	}
	return copyTemplate(template, path)
}

// record remembers an entry that equals the template's.
func (d *dataDirectory) record(name string) error {
	path := filepath.Join(d.path, name)
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() && !info.ModTime().Equal(unwritten) {
		if err = os.Chtimes(path, unwritten, unwritten); err != nil {
			return err
		}
		if info, err = os.Lstat(path); err != nil {
			return err
		}
	}
	d.entries[name] = info
	return nil
}

func (d *dataDirectory) unchanged(name string, entry fs.DirEntry) (bool, error) {
	original, ok := d.entries[name]
	info, err := entry.Info()
	if err != nil || !ok || original.Mode() != info.Mode() {
		return false, err
	}
	return info.IsDir() || os.SameFile(original, info) && original.Size() == info.Size() && original.ModTime().Equal(info.ModTime()), nil
}

// restore replaces what changed since the copy. The server must have exited.
func (d *dataDirectory) restore() error {
	kept := map[string]bool{}
	if err := filepath.WalkDir(d.path, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(d.path, path)
		if err != nil {
			return err
		}
		if kept[name], err = d.unchanged(name, entry); err != nil || kept[name] {
			return err
		}
		if err := os.RemoveAll(path); err != nil {
			return err
		}
		if entry.IsDir() {
			return filepath.SkipDir
		}
		return nil
	}); err != nil {
		return err
	}
	for name, original := range d.entries {
		if original.IsDir() && !kept[name] {
			if err := os.MkdirAll(filepath.Join(d.path, name), 0o700); err != nil {
				return err
			}
		}
	}
	for name, original := range d.entries {
		if original.IsDir() || kept[name] {
			continue
		}
		source, path := filepath.Join(d.template, name), filepath.Join(d.path, name)
		cloned, err := clone(source, path)
		if err != nil {
			return err
		}
		if !cloned {
			if err := copyFile(source, path); err != nil {
				return err
			}
			if err := os.Chmod(path, 0o600); err != nil {
				return err
			}
		}
		if err := d.record(name); err != nil {
			return err
		}
	}
	return nil
}
