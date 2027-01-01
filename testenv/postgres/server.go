// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/freeport"
)

// server runs PostgreSQL on an existing data directory. It starts and stops it
// with pg_ctl, as embedded-postgres does, but doesn't wait for pg_ctl to notice.
type server struct {
	binaries string
	data     string
}

// startServer returns the URL of the database. If it fails, the server has stopped
// unless its PID file still exists.
func (r *Recycler) startServer(ctx context.Context, s *server) (string, error) {
	var url string
	err := r.findPort(ctx, func(port int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		url = fmt.Sprintf("postgresql://postgres:postgres@localhost:%d/postgres", port)
		err := s.startOn(port)
		if err == nil {
			// Another program can have the port on localhost's IPv6 address.
			err = ping(url)
		}
		if err != nil {
			return errors.Join(err, stopAfterFailedStart(s.binaries, s.data))
		}
		return nil
	}, func() bool {
		// An earlier attempt might still own a live server.
		return !s.hasPIDFile()
	})
	return url, err
}

// Each server needs a shared memory segment and macOS only has 32. After a
// full wait, repeating it for every test can exhaust the whole target's timeout.
// Use the usual port retries until a server starts and proves capacity is back.
func (r *Recycler) findPort(ctx context.Context, start func(port int) error, again func() bool) error {
	noSegment := func(err error) bool {
		return err != nil && strings.Contains(err.Error(), "could not create shared memory segment: No space left on device")
	}
	wait := !r.memoryExhausted.Load()
	retry := freeport.RetryIf(func(err error) bool {
		return ctx.Err() == nil && (!wait || !noSegment(err)) && again()
	})
	var shortage error
	for deadline := time.Now().Add(30 * time.Second); ; {
		err := freeport.Find(start, retry)
		if err == nil {
			r.memoryExhausted.Store(false)
			return nil
		}
		// A running pg_ctl can fail without seeing the caller's cancellation.
		if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
			return errors.Join(err, ctxErr, shortage)
		}
		// Cancellation can arrive between the retry check and the next start.
		if shortage != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return errors.Join(err, shortage)
		}
		if !wait || !noSegment(err) {
			return err
		}
		shortage = err
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
		if !again() {
			return err
		}
		if !time.Now().Before(deadline) {
			r.memoryExhausted.Store(true)
			return err
		}
	}
}

func (s *server) startOn(port int) error {
	// PostgreSQL also starts if it only gets localhost's IPv6 address. As in
	// embedded-postgres, this fails if another program has the IPv4 one.
	listener, err := net.Listen("tcp", net.JoinHostPort("localhost", strconv.Itoa(port)))
	if err != nil {
		return err
	}
	if err = listener.Close(); err != nil {
		return err
	}
	options := []string{"-p", strconv.Itoa(port)}
	for name, value := range serverParameters {
		options = append(options, "-c", name+"="+value)
	}
	// The last server can still write to its log after it removed its PID file.
	log := s.data + ".log"
	if err = os.Remove(log); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	output, err := os.OpenFile(log, os.O_CREATE|os.O_EXCL|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer output.Close()
	// Without -p, pg_ctl also runs postgres to compare versions.
	return s.control(output, s.ready, "start", "-w", "-p", filepath.Join(s.binaries, "bin", "postgres"), "-o", strings.Join(options, " "))
}

// stop fails if the server has already exited.
func (s *server) stop(mode string) error {
	output, err := os.OpenFile(s.data+".log", os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer output.Close()
	stopped := func() bool { return !s.hasPIDFile() }
	if stopped() {
		stopped = func() bool { return false } // pg_ctl reports this
	}
	return s.control(output, stopped, "stop", "-w", "-m", mode)
}

// control runs pg_ctl until it ends or the server has reached the state that
// pg_ctl waits for. pg_ctl only looks for it every 100ms, which can take longer
// than the server itself.
func (s *server) control(output *os.File, reached func() bool, arguments ...string) error {
	command := exec.Command(filepath.Join(s.binaries, "bin", "pg_ctl"), append(arguments, "-D", s.data)...)
	command.Stdout, command.Stderr = output, output
	if err := command.Start(); err != nil {
		return err
	}
	ended := make(chan error, 1)
	go func() { ended <- command.Wait() }()
	for {
		select {
		case err := <-ended:
			if err == nil {
				return nil
			}
			log, readErr := os.ReadFile(output.Name())
			return errors.Join(fmt.Errorf("pg_ctl %s: %w: %s", arguments[0], err, log), readErr)
		case <-time.After(2 * time.Millisecond):
			if reached() {
				_ = command.Process.Kill() // it only waits now, and the server has its own session
				<-ended
				return nil
			}
		}
	}
}

// ready reports whether the server accepts connections, as pg_ctl does:
// https://github.com/postgres/postgres/blob/REL_16_8/src/include/utils/pidfile.h
func (s *server) ready() bool {
	content, err := os.ReadFile(s.pidFile())
	if err != nil {
		return false
	}
	lines := strings.Split(string(content), "\n")
	return len(lines) >= 8 && strings.TrimSpace(lines[7]) == "ready"
}

// hasPIDFile reports whether the server might still run. PostgreSQL removes the
// file last, after its other processes and its shared memory are gone.
func (s *server) hasPIDFile() bool {
	_, err := os.Lstat(s.pidFile())
	return !errors.Is(err, os.ErrNotExist)
}

func (s *server) pidFile() string { return filepath.Join(s.data, "postmaster.pid") }

func ping(url string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	return conn.Close(ctx)
}
