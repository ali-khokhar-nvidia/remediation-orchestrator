// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// TestREPL_TenantIsolation_Integration verifies that two REPL sessions for two
// different tenants get module instances built from their own TOML config —
// proving (a) the per-tenant runtime mechanism works end-to-end through HTTP
// + workflow + Starlark execution, and (b) tenants are isolated from each
// other's module instances.
func TestREPL_TenantIsolation_Integration(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(tenantNameModuleSpec()),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	makeTenant := func(name string) string {
		tenantUUID := uuid.New()
		tenantID := fmt.Sprintf("test-tenant-%s-%s", name, tenantUUID.String()[:8])
		cfg := fmt.Sprintf(`
datacenter = "test-dc"
temporal_ui_base_url = "/"

[modules.tenantname]
name = %q
`, name)
		if err := env.TenantStore.UpsertDefaultTenant(ctx, tenantUUID, tenantID, cfg); err != nil {
			t.Fatalf("failed to upsert tenant %q: %v", name, err)
		}
		return tenantUUID.String()
	}

	tenantA := makeTenant("alpha")
	tenantB := makeTenant("beta")

	gotA := startREPLAndExec(ctx, t, env, tenantA, "tenantname.who()")
	if !strings.Contains(gotA, "alpha") {
		t.Errorf("tenant A REPL: expected output containing %q, got %q", "alpha", gotA)
	}
	if strings.Contains(gotA, "beta") {
		t.Errorf("tenant A REPL: output unexpectedly contains %q (cross-tenant leak): %q", "beta", gotA)
	}

	gotB := startREPLAndExec(ctx, t, env, tenantB, "tenantname.who()")
	if !strings.Contains(gotB, "beta") {
		t.Errorf("tenant B REPL: expected output containing %q, got %q", "beta", gotB)
	}
	if strings.Contains(gotB, "alpha") {
		t.Errorf("tenant B REPL: output unexpectedly contains %q (cross-tenant leak): %q", "alpha", gotB)
	}

	// Regression: the process runtime builds healthmonitor, which needs the
	// process Temporal client, and tenant runtimes never do. If a tenant REPL
	// ever fell back to the process runtime, or picked up modules outside its
	// TOML, healthmonitor would be defined there. The probe first proves the
	// process runtime has it, so the check cannot pass for nothing.
	if _, err := env.Runtime.LoadScript(&scriptrt.Script{Name: "healthmonitor_probe.star", Contents: "probe = healthmonitor\n"}); err != nil {
		t.Fatalf("process runtime has no healthmonitor, so the leak check below proves nothing: %v", err)
	}
	gotLeak := startREPLAndExec(ctx, t, env, tenantA, "healthmonitor")
	if !strings.Contains(gotLeak, "undefined: healthmonitor") {
		t.Errorf("tenant A REPL: expected 'undefined: healthmonitor' for a process-only module, got %q", gotLeak)
	}
}

// startREPLAndExec starts a REPL for the given tenant, sends one Starlark
// expression, and returns the latest execution-output message content.
func startREPLAndExec(ctx context.Context, t *testing.T, env *TestEnvironment, tenantUUID, code string) string {
	t.Helper()

	startReq, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/debug/repl", nil)
	if err != nil {
		t.Fatalf("failed to build start request: %v", err)
	}
	startReq.Header.Set("X-Tenant-UUID", tenantUUID)
	startRes, err := env.HTTPClient().Do(startReq)
	if err != nil {
		t.Fatalf("failed to start REPL: %v", err)
	}
	startRes.Body.Close()
	if startRes.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 starting REPL, got %d", startRes.StatusCode)
	}

	const prefix = "/debug/repl/"
	redirect := startRes.Header.Get("HX-Redirect")
	if !strings.HasPrefix(redirect, prefix) {
		t.Fatalf("unexpected HX-Redirect: %q", redirect)
	}
	workflowID := strings.TrimPrefix(redirect, prefix)
	if i := strings.IndexByte(workflowID, '?'); i >= 0 {
		workflowID = workflowID[:i]
	}

	stateURL := fmt.Sprintf("%s/debug/repl/%s/state", env.ServerURL, workflowID)
	runningDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(runningDeadline) {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, stateURL, nil)
		if reqErr != nil {
			t.Fatalf("failed to build state request: %v", reqErr)
		}
		req.Header.Set("X-Tenant-UUID", tenantUUID)
		res, doErr := env.HTTPClient().Do(req)
		if doErr != nil {
			t.Fatalf("failed to fetch state: %v", doErr)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		var state struct {
			IsRunning bool `json:"is_running"`
		}
		if jsonErr := json.Unmarshal(body, &state); jsonErr == nil && state.IsRunning {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context canceled while waiting for REPL to start")
		case <-time.After(100 * time.Millisecond):
		}
	}

	form := url.Values{"message": {"print(" + code + ")"}}
	msgURL := fmt.Sprintf("%s/debug/repl/%s/message", env.ServerURL, workflowID)
	msgReq, err := http.NewRequestWithContext(ctx, http.MethodPost, msgURL, strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatalf("failed to build message request: %v", err)
	}
	msgReq.Header.Set("X-Tenant-UUID", tenantUUID)
	msgReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	msgRes, err := env.HTTPClient().Do(msgReq)
	if err != nil {
		t.Fatalf("failed to send message: %v", err)
	}
	msgRes.Body.Close()
	if msgRes.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 sending message, got %d", msgRes.StatusCode)
	}

	// Poll state until we see an execution-output message.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, stateURL, nil)
		if err != nil {
			t.Fatalf("failed to build state request: %v", err)
		}
		req.Header.Set("X-Tenant-UUID", tenantUUID)
		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("failed to fetch state: %v", err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()

		var state struct {
			Messages []struct {
				Kind    string `json:"kind"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.Unmarshal(body, &state); err == nil {
			for i := len(state.Messages) - 1; i >= 0; i-- {
				if state.Messages[i].Kind == "output" {
					return state.Messages[i].Content
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context canceled while waiting for output")
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for execution output")
	return ""
}
