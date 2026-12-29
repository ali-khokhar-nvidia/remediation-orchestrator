// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/freeport"
)

// startTimeout only limits a server that hangs, because one that exits is
// noticed at once. A busy machine can need many seconds.
const startTimeout = time.Minute

// Recycler starts databases from one template. Each gets the data directory of
// one that has closed, if there is any: putting back the few files a database
// changed takes far fewer file operations than copying and deleting a template.
//
// The directories stay in the configured TempDir, which the caller removes.
type Recycler struct {
	config   Config
	template func() (string, error) // what new directories copy

	mu   sync.Mutex
	idle []*dataDirectory
}

// NewRecycler requires a TemplatePath and a TempDir.
func NewRecycler(cfg Config) *Recycler {
	return &Recycler{
		config: cfg,
		template: sync.OnceValues(func() (string, error) {
			return cloneableTemplate(cfg.TemplatePath, cfg.TempDir)
		}),
	}
}

// Start returns a database equal to the template. Its server also stops when the
// calling process ends in any way. The caller owns Close and must close database
// clients first.
func (r *Recycler) Start(ctx context.Context) (*Instance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := r.take()
	if err != nil {
		return nil, fmt.Errorf("copy PostgreSQL template: %w", err)
	}
	instance := &Instance{directory: filepath.Dir(data.path)}
	err = freeport.Find(func(port int) (startErr error) {
		instance.ConnectionURL = fmt.Sprintf("postgresql://postgres:postgres@localhost:%d/postgres", port)
		instance.stop, startErr = startServer(ctx, r.config.BinariesPath, data.path, port)
		return startErr
	}, freeport.RetryIf(func(error) bool { return ctx.Err() == nil }))
	if err != nil {
		return nil, errors.Join(fmt.Errorf("start PostgreSQL: %w", err), os.RemoveAll(instance.directory))
	}
	instance.release = func() error {
		if err := data.restore(); err != nil {
			return fmt.Errorf("restore PostgreSQL directory: %w", err)
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.idle = append(r.idle, data)
		return nil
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
	template, err := r.template()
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

// startServer runs PostgreSQL on an existing data directory. It does not use
// pg_ctl, which only checks every 100ms whether the server started or stopped,
// and whose server keeps running when this process is killed.
func startServer(ctx context.Context, binaries, data string, port int) (stop func() error, _ error) {
	arguments := []string{"-D", data, "-p", strconv.Itoa(port), "-c", "unix_socket_directories="}
	for name, value := range serverParameters {
		arguments = append(arguments, "-c", name+"="+value)
	}
	log, err := os.Create(data + ".log")
	if err != nil {
		return nil, err
	}
	defer log.Close()
	// The kernel closes alive when this process ends in any way. The shell then
	// tells the server to shut down at once, which discards its changes.
	watched, alive, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer watched.Close()
	command := []string{"-c", `(read -r _ <&3; kill -QUIT 0) & exec "$@" 3<&-`, "sh", filepath.Join(binaries, "bin", "postgres")}
	server := exec.Command("/bin/sh", append(command, arguments...)...)
	server.Stdout, server.Stderr = log, log
	server.ExtraFiles = []*os.File{watched}
	// A server that is killed leaves its shared memory behind, so whatever kills
	// this process's group must not reach it.
	server.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := server.Start(); err != nil {
		return nil, errors.Join(err, alive.Close())
	}
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = server.Wait()
	}()
	stop = func() error {
		if err := alive.Close(); err != nil {
			return err
		}
		<-exited
		return nil
	}
	timeout := time.After(startTimeout)
	for !serverReady(data, server.Process.Pid) {
		select {
		case <-exited:
			output, err := os.ReadFile(log.Name())
			return nil, errors.Join(fmt.Errorf("server exited: %s", output), err, stop())
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), stop())
		case <-timeout:
			return nil, errors.Join(fmt.Errorf("server is not ready after %v", startTimeout), stop())
		case <-time.After(5 * time.Millisecond):
		}
	}
	return stop, nil
}

// serverReady reads the file in which PostgreSQL publishes its state, as pg_ctl
// does: https://github.com/postgres/postgres/blob/REL_16_STABLE/src/include/utils/pidfile.h
func serverReady(data string, pid int) bool {
	content, err := os.ReadFile(filepath.Join(data, "postmaster.pid"))
	if err != nil {
		return false
	}
	lines := strings.Split(string(content), "\n")
	return len(lines) >= 8 && lines[0] == strconv.Itoa(pid) && strings.TrimSpace(lines[7]) == "ready"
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
