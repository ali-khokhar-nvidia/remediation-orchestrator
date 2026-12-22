// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestModuleFileSourceSpecs(t *testing.T) {
	var serverInfoCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rest/api/2/serverInfo" {
			serverInfoCalls.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"deploymentType":"Cloud"}`)
	}))
	defer server.Close()

	mod, err := New(nil, worker.NewMockWorker(), ModuleConfig{
		Connections: map[string]*ConnectionConfig{
			"example": {
				URL: server.URL,
				Authentication: atlassian.Authentication{
					Basic: &atlassian.BasicAuthentication{
						Username: "test@example.com",
						Password: "token",
					},
				},
			},
			"disabled": {},
		},
	}, nil, "", nil, nil)
	if err != nil {
		t.Fatalf("failed to create Jira module: %v", err)
	}
	if len(mod.fileSources) != 1 {
		t.Fatalf("Jira module stored %d file sources, want 1", len(mod.fileSources))
	}
	if mod.fileSources[0].name != "jira:example" {
		t.Fatalf("stored file source name = %q, want %q", mod.fileSources[0].name, "jira:example")
	}
	if calls := serverInfoCalls.Load(); calls != 0 {
		t.Fatalf("New called server info %d times, want 0", calls)
	}

	specs := mod.FileSourceSpecs()
	if len(specs) != 1 {
		t.Fatalf("got %d file source specs, want 1", len(specs))
	}
	if specs[0].Name != "jira:example" {
		t.Fatalf("file source spec name = %q, want %q", specs[0].Name, "jira:example")
	}
	if specs[0].Source != mod.fileSources[0].source {
		t.Fatal("file source spec source differed from stored source")
	}
}

func TestNewValidatesStaticConfigWithoutCreatingJiraClient(t *testing.T) {
	t.Run("invalid static config", func(t *testing.T) {
		_, err := New(nil, worker.NewMockWorker(), ModuleConfig{
			Connections: map[string]*ConnectionConfig{
				"example": {URL: "http://127.0.0.1:1"},
			},
		}, nil, "", nil, nil)
		if err == nil {
			t.Fatal("New succeeded with invalid static config")
		}
	})

	t.Run("unreachable runtime URL", func(t *testing.T) {
		_, err := New(nil, worker.NewMockWorker(), ModuleConfig{
			Connections: map[string]*ConnectionConfig{
				"example": basicJiraConnection("http://127.0.0.1:1"),
			},
		}, nil, "", nil, nil)
		if err != nil {
			t.Fatalf("New returned error for unreachable runtime URL: %v", err)
		}
	})
}
