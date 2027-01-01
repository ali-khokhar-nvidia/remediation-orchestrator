// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

const writeReadyFile = `printf '1\n\n\n\n\n\n\nready   \n' > "$DATA/postmaster.pid"`

func TestServerDoesNotWaitForPgCtl(t *testing.T) {
	s := fakeServer(t, `case $1 in start) `+writeReadyFile+`;; stop) rm "$DATA/postmaster.pid";; esac; exec sleep 60`)
	began := time.Now()
	if err := s.startOn(0); err != nil {
		t.Fatal(err)
	}
	if err := s.stop("immediate"); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > 30*time.Second {
		t.Errorf("starting and stopping took %v", took)
	}
}

func TestServerWaitsUntilReady(t *testing.T) {
	s := fakeServer(t, `printf '1\n\n\n\n\n\n\nstarting\n' > "$DATA/postmaster.pid"; sleep 0.3; echo no space left >&2; exit 1`)
	if err := s.startOn(0); err == nil || !strings.Contains(err.Error(), "no space left") {
		t.Errorf("startOn error = %v, want the server's own message", err)
	}
}

// PostgreSQL would start on the IPv6 address alone, and get connections that
// are meant for the other program.
func TestServerLeavesPortOfOtherProgramAlone(t *testing.T) {
	other, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	s := fakeServer(t, writeReadyFile)
	if err = s.startOn(other.Addr().(*net.TCPAddr).Port); err == nil {
		t.Error("startOn succeeded")
	}
	if s.hasPIDFile() {
		t.Error("the server started")
	}
}

func TestServerStopReportsWhatPgCtlReports(t *testing.T) {
	for name, prepare := range map[string]string{"server exited": "true", "server was killed": writeReadyFile} {
		t.Run(name, func(t *testing.T) {
			s := fakeServer(t, `case $1 in start) `+prepare+`;; stop) echo no such process >&2; exit 1;; esac`)
			if err := s.startOn(0); err != nil {
				t.Fatal(err)
			}
			if err := s.stop("immediate"); err == nil || !strings.Contains(err.Error(), "no such process") {
				t.Errorf("stop error = %v, want pg_ctl's own message", err)
			}
		})
	}
}

func TestServerLogKeepsServerAndPgCtlMessages(t *testing.T) {
	// The server keeps the log open that pg_ctl got when it started it.
	s := fakeServer(t, `case $1 in start) (while [ ! -e "$DATA/crash" ]; do sleep 0.01; done; echo out of memory; rm "$DATA/crash") & ;;
stop) echo stopping; touch "$DATA/crash"; while [ -e "$DATA/crash" ]; do sleep 0.01; done; echo no such process; exit 1;; esac`)
	if err := s.startOn(0); err != nil {
		t.Fatal(err)
	}
	err := s.stop("immediate")
	if err == nil {
		t.Fatal("stop succeeded")
	}
	for _, want := range []string{"stopping", "out of memory", "no such process"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("stop error = %v, want it to contain %q", err, want)
		}
	}
}

func TestRecyclerRejectsTemplateWithPIDFile(t *testing.T) {
	for _, name := range []string{"postmaster.pid", "POSTMASTER.PID"} {
		t.Run(name, func(t *testing.T) {
			s := fakeServer(t, `echo "$1" >> "$0.called"; exit 1`)
			template := templates(t)["PostgreSQL"]
			pid := filepath.Join(template, name)
			if err := os.WriteFile(pid, []byte("99999999\n\n1\n\n\n\n\nready\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(filepath.Join(template, "postmaster.pid")); errors.Is(err, os.ErrNotExist) {
				t.Skip("filesystem treats POSTMASTER.PID as a different file")
			} else if err != nil {
				t.Fatal(err)
			}
			cfg := Config{BinariesPath: s.binaries, TemplatePath: template, TempDir: t.TempDir()}
			if _, err := NewRecycler(cfg).Start(t.Context()); err == nil || !strings.Contains(err.Error(), "postmaster.pid") {
				t.Errorf("Start error = %v, want rejection of postmaster.pid", err)
			}
			if calls, err := os.ReadFile(filepath.Join(s.binaries, "bin", "pg_ctl.called")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("pg_ctl calls = %q (%v), want none", calls, err)
			}
		})
	}
}

func TestServerLimitsCleanupAfterFailedStart(t *testing.T) {
	s := fakeServer(t, `case "$1" in
start) echo 99999999 > "$DATA/postmaster.pid"; exit 1 ;;
stop) echo "$@" > "$DATA.stop"; exit 1 ;;
esac`)
	if _, err := new(Recycler).startServer(t.Context(), s); err == nil {
		t.Fatal("start succeeded")
	}
	args, err := os.ReadFile(s.data + ".stop")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(args), "-t 5 ") || !strings.Contains(string(args), "-m immediate ") {
		t.Errorf("pg_ctl %s, want immediate stop with a five-second timeout", args)
	}
}

func TestServerStartsOnOtherPortOnlyAfterItStopped(t *testing.T) {
	for name, test := range map[string]struct {
		script string
		again  bool
	}{
		"server exited":     {`echo x >> "$DATA.starts"; exit 1`, true},
		"server still runs": {`case $1 in start) echo x >> "$DATA.starts"; ` + writeReadyFile + `;; esac; exit 1`, false},
	} {
		t.Run(name, func(t *testing.T) {
			s := fakeServer(t, test.script)
			if _, err := new(Recycler).startServer(t.Context(), s); err == nil {
				t.Fatal("start succeeded")
			}
			starts, err := os.ReadFile(s.data + ".starts")
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Count(string(starts), "x"); got > 1 != test.again {
				t.Errorf("started %d times", got)
			}
		})
	}
}

func TestFindPortWaitsForSharedMemory(t *testing.T) {
	s := fakeServer(t, `echo x >> "$DATA.starts"
if [ "$(wc -l < "$DATA.starts")" -gt 7 ]; then `+writeReadyFile+`; exit; fi
echo 'FATAL:  could not create shared memory segment: No space left on device' >&2; exit 1`)
	if err := new(Recycler).findPort(t.Context(), s.startOn, func() bool { return true }); err != nil {
		t.Errorf("findPort gave up: %v", err)
	}
}

func TestFindPortCanceledDuringStart(t *testing.T) {
	shortage := errors.New("could not create shared memory segment: No space left on device")
	failed := errors.New("pg_ctl failed")
	for name, attempts := range map[string][]error{
		"during first attempt": {failed},
		"before retry":         {shortage, context.Canceled},
		"during retry":         {shortage, failed},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				started := 0
				err := new(Recycler).findPort(ctx, func(int) error {
					if ctx.Err() != nil {
						t.Fatal("retried after cancellation")
					}
					started++
					if started == len(attempts) {
						cancel()
					}
					return attempts[started-1]
				}, func() bool { return true })
				for _, want := range append(attempts, context.Canceled) {
					if !errors.Is(err, want) {
						t.Errorf("findPort = %v, want it to include %v", err, want)
					}
				}
			})
		})
	}
}

func TestFindPortStopsWaiting(t *testing.T) {
	shortage := errors.New("could not create shared memory segment: No space left on device")
	synctest.Test(t, func(t *testing.T) {
		var r Recycler
		checkWait := func(limit, want time.Duration) {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), limit)
			defer cancel()
			began := time.Now()
			err := r.findPort(ctx, func(int) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return shortage
			}, func() bool { return true })
			if ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
				t.Errorf("findPort = %v, want context error %v too", err, ctx.Err())
			}
			if waited := time.Since(began); !errors.Is(err, shortage) || waited != want {
				t.Errorf("findPort = %v after %v, want %v after %v", err, waited, shortage, want)
			}
		}
		// Only a full wait should affect the next test.
		checkWait(50*time.Millisecond, 50*time.Millisecond)
		checkWait(5*time.Second, 5*time.Second)
		checkWait(time.Hour, 30*time.Second)
		checkWait(time.Hour, 0)

		// The usual quick retries can still succeed and restore the wait.
		attempts := 0
		err := r.findPort(t.Context(), func(int) error {
			attempts++
			if attempts == 1 {
				return shortage
			}
			return nil
		}, func() bool { return true })
		if err != nil {
			t.Fatal(err)
		}
		checkWait(time.Hour, 30*time.Second)
	})
}

// fakeServer has a pg_ctl that runs script, which finds the data directory in DATA.
func fakeServer(t *testing.T, script string) *server {
	t.Helper()
	root := t.TempDir()
	s := &server{binaries: root, data: filepath.Join(root, "data")}
	for _, folder := range []string{"bin", "data"} {
		if err := os.Mkdir(filepath.Join(root, folder), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	content := "#!/bin/sh\nDATA=\"${0%/bin/*}/data\"\n" + script + "\n"
	if err := os.WriteFile(filepath.Join(root, "bin/pg_ctl"), []byte(content), 0o700); err != nil {
		t.Fatal(err)
	}
	return s
}
