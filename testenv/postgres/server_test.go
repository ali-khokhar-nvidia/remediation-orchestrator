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
			if _, err := s.start(t.Context()); err == nil {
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
	if err := findPort(s.startOn, func() bool { return true }); err != nil {
		t.Errorf("findPort gave up: %v", err)
	}
}

func TestFindPortStopsWaiting(t *testing.T) {
	attempts := 0
	err := findPort(func(int) error {
		attempts++
		return errors.New("could not create shared memory segment: No space left on device")
	}, func() bool { return attempts < 7 })
	if err == nil || attempts != 7 {
		t.Errorf("findPort = %v after %d attempts, want an error after 7", err, attempts)
	}
}

func TestFindPortWaitsInVainOnlyOnce(t *testing.T) {
	t.Cleanup(func() { gaveUp.Store(false) })
	shortage := errors.New("could not create shared memory segment: No space left on device")
	synctest.Test(t, func(t *testing.T) {
		for i, start := range []struct {
			result error
			wait   time.Duration
		}{{shortage, 10 * time.Second}, {shortage, time.Second}, {context.Canceled, 0}, {shortage, time.Second}, {nil, 0}, {shortage, 10 * time.Second}} {
			began := time.Now()
			err := findPort(func(int) error { return start.result }, func() bool { return !errors.Is(start.result, context.Canceled) })
			if waited := time.Since(began).Truncate(time.Second); !errors.Is(err, start.result) || waited != start.wait {
				t.Errorf("start %d: findPort = %v after %v, want %v after %v", i+1, err, waited, start.result, start.wait)
			}
		}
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
