// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"golang.org/x/crypto/ssh"
)

func newSlurmSSHClient(t *testing.T) *ssh.Client {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	config := &ssh.ServerConfig{NoClientAuth: true}
	config.AddHostKey(signer)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		server, channels, requests, serverErr := ssh.NewServerConn(conn, config)
		if serverErr != nil {
			t.Error(serverErr)
			return
		}
		defer server.Close()
		go ssh.DiscardRequests(requests)
		for incoming := range channels {
			channel, requests, channelErr := incoming.Accept()
			if channelErr != nil {
				return
			}
			for request := range requests {
				if request.Type != "exec" {
					request.Reply(false, nil)
					continue
				}
				var payload struct{ Command string }
				if decodeErr := ssh.Unmarshal(request.Payload, &payload); decodeErr != nil {
					t.Error(decodeErr)
					channel.Close()
					return
				}
				request.Reply(true, nil)
				cmd := exec.Command("bash", "-c", payload.Command)
				cmd.Stdout = channel
				cmd.Stderr = channel.Stderr()
				var status uint32
				if runErr := cmd.Run(); runErr != nil {
					status = 1
				}
				channel.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{status}))
				channel.Close()
				break
			}
		}
	}()
	client, err := ssh.Dial("tcp", listener.Addr().String(), &ssh.ClientConfig{
		User: "test", HostKeyCallback: ssh.FixedHostKey(signer.PublicKey()), Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func TestRunSSHCommandGzip(t *testing.T) {
	client := newSlurmSSHClient(t)
	t.Run("large output", func(t *testing.T) {
		output, err := runSSHCommand(slogt.New(t), client, "head -c 3000000 /dev/zero")
		if err != nil {
			t.Fatal(err)
		}
		if len(output) != 3000000 || strings.Trim(string(output), "\x00") != "" {
			t.Fatal("large output changed during compression and decompression")
		}
	})
	t.Run("quoted command", func(t *testing.T) {
		output, err := runSSHCommand(slogt.New(t), client, `printf '%s' 'node data'`)
		if err != nil || string(output) != "node data" {
			t.Fatalf("output = %q, error = %v", output, err)
		}
	})
	t.Run("command failure survives gzip", func(t *testing.T) {
		output, err := runSSHCommand(slogt.New(t), client, `bash -c 'echo failed >&2; exit 7'`)
		if err == nil || output != nil || !strings.Contains(err.Error(), "failed") {
			t.Fatalf("output = %q, error = %v", output, err)
		}
		if !strings.Contains(err.Error(), "bash -o pipefail -c") || !strings.Contains(err.Error(), "| gzip -c") {
			t.Fatalf("error omits the full SSH command: %v", err)
		}
	})
}

func TestInspectNodeWorkloadSSH(t *testing.T) {
	run := streamWorkloadCommand(newSlurmSSHClient(t))
	var n int64
	read := func(r io.Reader) error {
		var err error
		n, err = io.Copy(io.Discard, r)
		return err
	}
	if err := run(t.Context(), "head -c 3000000 /dev/zero", read); err != nil || n != 3000000 {
		t.Fatalf("streamed %d bytes: %v", n, err)
	}
	if err := run(t.Context(), "printf 'ok'; exit 7", read); err == nil || n != 2 {
		t.Fatalf("ignored remote failure after %d bytes: %v", n, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := run(ctx, "printf 'data'", func(r io.Reader) error {
		cancel()
		return read(r)
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

func TestInspectNodeWorkloadInventoryGzip(t *testing.T) {
	run := streamWorkloadCommand(newSlurmSSHClient(t))
	rows := make([]string, 1000)
	for i := range rows {
		rows[i] = fmt.Sprintf(`{"name":"other%d","hostname":"other%d"}`, i, i)
	}
	nodes := slurmList("nodes", append(rows, idleNode)...)
	t.Setenv("TEST_NODES", nodes)
	t.Setenv("TEST_JOBS", slurmList("jobs", jobRow(42, "RUNNING")))
	const prelude = `
squeue() { printf '%s' "$TEST_JOBS"; }
scontrol() { printf '%s' "$TEST_NODES"; return "$TEST_EXIT"; }
export -f squeue scontrol
`
	for _, exit := range []string{"0", "7"} {
		t.Run("scontrol exit "+exit, func(t *testing.T) {
			t.Setenv("TEST_EXIT", exit)
			var wire strings.Builder
			got := inspectScheduler(t.Context(), workloadTarget, func(ctx context.Context, cmd string, read func(io.Reader) error) error {
				if !strings.Contains(cmd, "show node") {
					return run(ctx, prelude+cmd, read)
				}
				return run(ctx, prelude+cmd, func(r io.Reader) error {
					if err := read(io.TeeReader(r, &wire)); err != nil {
						t.Fatalf("expected a complete inventory before command exit: %v", err)
					}
					return nil
				})
			})
			t.Logf("node inventory: %d bytes, %d bytes over SSH", len(nodes), wire.Len())
			if wire.Len() == 0 || wire.Len() >= len(nodes) {
				t.Error("expected compressed node inventory")
			}
			if exit == "0" {
				if got.Status != "BUSY" || len(got.Jobs) != 1 || got.Jobs[0].JobID != 42 {
					t.Fatalf("lost active job: %+v", got)
				}
			} else if got.Status != "UNKNOWN" || got.Reason != "node_read_failed" || len(got.Jobs) != 0 || got.AllocCPUs != nil {
				t.Fatalf("accepted failed scontrol output: %+v", got)
			}
		})
	}
}
