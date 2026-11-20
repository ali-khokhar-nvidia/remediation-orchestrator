// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestNexusFlushCommandUsesAuthenticatedAPI(t *testing.T) {
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer nexus-admin" {
			t.Error("missing deployment authentication")
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/nexus/discovery/flush" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		if r.ContentLength != 0 {
			t.Errorf("flush request should have no payload, got length %d", r.ContentLength)
		}
		posts.Add(1)
		w.WriteHeader(http.StatusAccepted)
		_, _ = fmt.Fprintln(w, "{}")
	}))
	defer server.Close()
	t.Setenv("MAESTRO_TOKEN", "nexus-admin")
	t.Setenv("MAESTRO_TOKEN_URL", "")
	t.Setenv("MAESTRO_NVPROXY_TOKEN", "")
	t.Setenv("MAESTRO_DB_CONNECTION_STRING", "must-not-be-used")
	path := filepath.Join(t.TempDir(), "deployment.yaml")
	if err := os.WriteFile(path, []byte(remoteDeployment("bearer", server.URL, "api://nexus/.default")), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		var stdout, stderr bytes.Buffer
		if err := run(t.Context(), []string{"nexus", "flush-discovery", "-deployment", path}, &stdout, &stderr); err != nil {
			t.Fatalf("command=%v stderr=%s", err, stderr.String())
		}
		if !strings.Contains(stdout.String(), "flush accepted") {
			t.Fatalf("output=%s", stdout.String())
		}
	}
	if got := posts.Load(); got != 2 {
		t.Fatalf("POST count=%d", got)
	}
}

func TestNexusFlushCommandReportsUnconfirmedFlush(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost-acknowledgment=%t", lost), func(t *testing.T) {
			var posts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				if lost {
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					_ = conn.Close()
					return
				}
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			}))
			defer server.Close()
			t.Setenv("MAESTRO_TOKEN", "nexus-admin")
			t.Setenv("MAESTRO_TOKEN_URL", "")
			t.Setenv("MAESTRO_NVPROXY_TOKEN", "")
			path := filepath.Join(t.TempDir(), "deployment.yaml")
			if err := os.WriteFile(path, []byte(remoteDeployment("bearer", server.URL, "api://nexus/.default")), 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			err := run(t.Context(), []string{"nexus", "flush-discovery", "-deployment", path}, &stdout, &stderr)
			gotPosts := posts.Load()
			if err == nil || !strings.Contains(err.Error(), "could not confirm") || (!lost && !strings.Contains(err.Error(), "503")) || stdout.Len() != 0 || gotPosts != 1 {
				t.Fatalf("error=%v output=%s POST count=%d", err, stdout.String(), gotPosts)
			}
		})
	}
}

func TestNexusFlushCommandValidatesArguments(t *testing.T) {
	for _, tc := range []struct {
		args      []string
		wantError string
	}{
		{[]string{"nexus", "flush-discovery"}, "requires -deployment"},
		{[]string{"nexus", "flush-discovery", "-deployment", "unused", "-timeout", "-1s"}, "nonnegative -timeout"},
	} {
		t.Run(fmt.Sprint(tc.args), func(t *testing.T) {
			var out, stderr bytes.Buffer
			err := run(t.Context(), tc.args, &out, &stderr)
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("error=%v; want %q", err, tc.wantError)
			}
		})
	}
}
