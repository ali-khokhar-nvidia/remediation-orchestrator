// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestREPL_TenantModules_Integration verifies the end-to-end MT REPL flow:
// - A tenant with module config starts a REPL session
// - It accesses tenant-specific modules via the completions endpoint
func TestREPL_TenantModules_Integration(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	tenantUUID := uuid.New()
	tenantID := fmt.Sprintf("test-tenant-%s", tenantUUID.String()[:8])

	// Register a tenant with a testing module config in the tenant store.
	// The "testing" module has no infrastructure dependencies and is safe to load with NoopModuleInfra
	const configTOML = `
datacenter = "test-dc"
temporal_ui_base_url = "/"
workflow_logs_base_url = "http://grafana.test/d/test-dashboard?"

[modules.testing]
`
	if err := env.TenantStore.UpsertDefaultTenant(ctx, tenantUUID, tenantID, configTOML); err != nil {
		t.Fatalf("failed to upsert tenant: %v", err)
	}

	// Start a REPL session for this tenant
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/debug/repl", nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("X-Tenant-UUID", tenantUUID.String())

	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("failed to start REPL: %v", err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 starting REPL, got %d", res.StatusCode)
	}

	redirect := res.Header.Get("HX-Redirect")
	if redirect == "" {
		t.Fatalf("missing HX-Redirect header")
	}
	const prefix = "/debug/repl/"
	if !strings.HasPrefix(redirect, prefix) {
		t.Fatalf("unexpected HX-Redirect: %q", redirect)
	}
	workflowID := strings.TrimPrefix(redirect, prefix)
	if i := strings.IndexByte(workflowID, '?'); i >= 0 {
		workflowID = workflowID[:i]
	}
	if workflowID == "" {
		t.Fatalf("empty workflowID from redirect")
	}

	// Poll the state endpoint until the session reports as running
	stateURL := fmt.Sprintf("%s/debug/repl/%s/state", env.ServerURL, workflowID)
	if waitErr := waitForREPLRunning(ctx, env.HTTPClient(), stateURL, tenantUUID.String()); waitErr != nil {
		t.Fatalf("REPL session did not become running: %v", waitErr)
	}

	// Query the completions endpoint with the tenant UUID header
	completionsURL := fmt.Sprintf("%s/debug/repl/%s/completions", env.ServerURL, workflowID)
	completionsReq, err := http.NewRequestWithContext(ctx, http.MethodGet, completionsURL, nil)
	if err != nil {
		t.Fatalf("failed to create completions request: %v", err)
	}
	completionsReq.Header.Set("X-Tenant-UUID", tenantUUID.String())

	completionsRes, err := env.HTTPClient().Do(completionsReq)
	if err != nil {
		t.Fatalf("failed to fetch completions: %v", err)
	}
	defer completionsRes.Body.Close()

	if completionsRes.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(completionsRes.Body)
		t.Fatalf("expected 200 for completions, got %d: %s", completionsRes.StatusCode, body)
	}

	body, err := io.ReadAll(completionsRes.Body)
	if err != nil {
		t.Fatalf("failed to read completions body: %v", err)
	}

	// The response is a JSON array of module documentation objects.
	// Verify the testing module is present.
	var mods []map[string]any
	if err := json.Unmarshal(body, &mods); err != nil {
		t.Fatalf("completions response is not valid JSON array: %v\nbody: %s", err, body)
	}

	testingFound := false
	for _, m := range mods {
		if name, ok := m["name"].(string); ok && name == "testing" {
			testingFound = true
			break
		}
	}
	if !testingFound {
		t.Errorf("expected 'testing' module in completions, got modules: %s", body)
	}
}

// waitForREPLRunning polls the state endpoint until is_running==true or ctx expires.
func waitForREPLRunning(ctx context.Context, client *http.Client, stateURL, tenantUUID string) error {
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, stateURL, nil)
		if err != nil {
			return err
		}
		if tenantUUID != "" {
			req.Header.Set("X-Tenant-UUID", tenantUUID)
		}

		res, err := client.Do(req)
		if err != nil {
			return err
		}

		var state struct {
			IsRunning bool `json:"is_running"`
		}
		if res.StatusCode == http.StatusOK {
			body, _ := io.ReadAll(res.Body)
			res.Body.Close()
			if jsonErr := json.Unmarshal(body, &state); jsonErr == nil && state.IsRunning {
				return nil
			}
		} else {
			res.Body.Close()
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}
