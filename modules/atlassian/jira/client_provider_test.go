// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
)

func TestJiraClientProviderBuildsLazilyAndCachesSuccess(t *testing.T) {
	var serverInfoCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rest/api/2/serverInfo" {
			http.NotFound(w, r)
			return
		}
		serverInfoCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"deploymentType":"Cloud"}`)
	}))
	defer server.Close()

	provider := newJiraClientProvider(map[string]*ConnectionConfig{
		"example": basicJiraConnection(server.URL),
	})
	if calls := serverInfoCalls.Load(); calls != 0 {
		t.Fatalf("provider construction called server info %d times, want 0", calls)
	}

	first, err := provider.Client(context.Background(), "example")
	if err != nil {
		t.Fatalf("first Client call failed: %v", err)
	}
	second, err := provider.Client(context.Background(), "example")
	if err != nil {
		t.Fatalf("second Client call failed: %v", err)
	}
	if first != second {
		t.Fatal("Client returned a different cached client")
	}
	if calls := serverInfoCalls.Load(); calls != 1 {
		t.Fatalf("server info called %d times, want 1", calls)
	}
}

func TestJiraClientProviderRetriesAfterDetectionFailure(t *testing.T) {
	var serverInfoCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rest/api/2/serverInfo" {
			http.NotFound(w, r)
			return
		}
		call := serverInfoCalls.Add(1)
		if call == 1 {
			http.Error(w, "temporary failure", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"deploymentType":"Cloud"}`)
	}))
	defer server.Close()

	provider := newJiraClientProvider(map[string]*ConnectionConfig{
		"example": basicJiraConnection(server.URL),
	})
	if _, err := provider.Client(context.Background(), "example"); err == nil {
		t.Fatal("first Client call succeeded, want server-info failure")
	}
	if _, err := provider.Client(context.Background(), "example"); err != nil {
		t.Fatalf("second Client call failed: %v", err)
	}
	if calls := serverInfoCalls.Load(); calls != 2 {
		t.Fatalf("server info called %d times, want 2", calls)
	}
}

func TestJiraClientProviderUsesCallerContextAndDoesNotCacheCancellation(t *testing.T) {
	var serverInfoCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rest/api/2/serverInfo" {
			http.NotFound(w, r)
			return
		}
		serverInfoCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"deploymentType":"Cloud"}`)
	}))
	defer server.Close()

	provider := newJiraClientProvider(map[string]*ConnectionConfig{
		"example": basicJiraConnection(server.URL),
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := provider.Client(ctx, "example"); err == nil {
		t.Fatal("Client succeeded with canceled context")
	}
	if _, err := provider.Client(context.Background(), "example"); err != nil {
		t.Fatalf("Client did not retry after canceled context: %v", err)
	}
	if calls := serverInfoCalls.Load(); calls != 1 {
		t.Fatalf("server info called %d times, want 1 successful runtime detection", calls)
	}
}

func TestJiraClientProviderQueueHonorsCallerDeadline(t *testing.T) {
	detecting, answer := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(detecting)
		<-answer
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"deploymentType":"Cloud"}`)
	}))
	defer server.Close()
	provider := newJiraClientProvider(map[string]*ConnectionConfig{"example": basicJiraConnection(server.URL)})

	first := make(chan error, 1)
	go func() {
		_, err := provider.Client(t.Context(), "example")
		first <- err
	}()
	<-detecting
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	queued := make(chan error, 1)
	go func() {
		_, err := provider.Client(ctx, "example")
		queued <- err
	}()
	select {
	case err := <-queued:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("queued call returned %v, want its deadline", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("a queued call kept waiting for a hanging site after its own deadline")
	}
	close(answer)
	if err := <-first; err != nil {
		t.Errorf("the call that created the client failed: %v", err)
	}
}

func TestJiraFileSourceOpensLazily(t *testing.T) {
	var serverInfoCalls atomic.Int64
	var attachmentCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rest/api/2/serverInfo":
			serverInfoCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"deploymentType":"Cloud"}`)
		case "/download/attachment":
			attachmentCalls.Add(1)
			_, _ = io.WriteString(w, "attachment body")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	provider := newJiraClientProvider(map[string]*ConnectionConfig{
		"example": basicJiraConnection(server.URL),
	})
	source := jiraFileSource{
		clients:        provider,
		connectionName: "example",
	}
	if calls := serverInfoCalls.Load(); calls != 0 {
		t.Fatalf("file source construction called server info %d times, want 0", calls)
	}

	body, err := source.OpenFile(context.Background(), "attachment.txt", "/download/attachment")
	if err != nil {
		t.Fatalf("OpenFile failed: %v", err)
	}
	defer body.Close()
	got, err := io.ReadAll(body)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if string(got) != "attachment body" {
		t.Fatalf("OpenFile body = %q, want %q", string(got), "attachment body")
	}
	if calls := serverInfoCalls.Load(); calls != 1 {
		t.Fatalf("server info called %d times, want 1", calls)
	}
	if calls := attachmentCalls.Load(); calls != 1 {
		t.Fatalf("attachment called %d times, want 1", calls)
	}
}

func TestServerInfoActivityResolvesJiraClientAtRuntime(t *testing.T) {
	var v2ServerInfoCalls atomic.Int64
	var v3ServerInfoCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/rest/api/2/serverInfo":
			v2ServerInfoCalls.Add(1)
			_, _ = io.WriteString(w, `{"deploymentType":"Cloud"}`)
		case "/rest/api/3/serverInfo":
			v3ServerInfoCalls.Add(1)
			_, _ = io.WriteString(w, `{"deploymentType":"Cloud","serverTitle":"runtime server info"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	provider := newJiraClientProvider(map[string]*ConnectionConfig{
		"example": basicJiraConnection(server.URL),
	})
	worker := &recordingWorker{activities: map[string]any{}}
	registerActivities(worker, provider)
	if calls := v2ServerInfoCalls.Load() + v3ServerInfoCalls.Load(); calls != 0 {
		t.Fatalf("activity registration called server info %d times, want 0", calls)
	}

	activity, ok := worker.activities[ModuleName+"/"+ActivityServerInfo].(func(context.Context, serverInfoArgs) (*serverInfoResult, error))
	if !ok {
		t.Fatalf("server info activity was not registered with expected type")
	}
	result, err := activity(context.Background(), serverInfoArgs{
		Connection: &Connection{Name: "example"},
	})
	if err != nil {
		t.Fatalf("server info activity failed: %v", err)
	}
	if result.Info.ServerTitle != "runtime server info" {
		t.Fatalf("server title = %q, want %q", result.Info.ServerTitle, "runtime server info")
	}
	if calls := v2ServerInfoCalls.Load(); calls != 1 {
		t.Fatalf("v2 server info called %d times, want 1 detection call", calls)
	}
	if calls := v3ServerInfoCalls.Load(); calls != 1 {
		t.Fatalf("v3 server info called %d times, want 1 activity call", calls)
	}
}

func basicJiraConnection(url string) *ConnectionConfig {
	return &ConnectionConfig{
		URL: url,
		Authentication: atlassian.Authentication{
			Basic: &atlassian.BasicAuthentication{
				Username: "test@example.com",
				Password: "token",
			},
		},
	}
}

type recordingWorker struct {
	workflows  map[string]any
	activities map[string]any
}

func (w *recordingWorker) RegisterWorkflow(name string, workflow any) {
	if w.workflows == nil {
		w.workflows = map[string]any{}
	}
	w.workflows[name] = workflow
}

func (w *recordingWorker) RegisterActivity(name string, activity any) {
	w.activities[name] = activity
}

func (w *recordingWorker) RegisterDynamicActivity(any) {}

func (w *recordingWorker) RegisterDynamicWorkflow(any) {}

func (w *recordingWorker) Run(<-chan any) error {
	return nil
}

func (w *recordingWorker) Start() (func(), error) {
	return func() {}, nil
}

func (w *recordingWorker) Stop() {}

func (w *recordingWorker) TaskQueue() string {
	return "test-task-queue"
}
