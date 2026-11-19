// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestREPL_AmbientFlags_Integration validates that REPL initializes ambient feature flags
// and exposes them via query handlers in a real worker/client environment.
func TestREPL_AmbientFlags_Integration(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Seed flags in the real store
	if err := env.Store.SetFeatureFlag(ctx, "flag_true", true); err != nil {
		t.Fatalf("failed to set flag_true: %v", err)
	}
	if err := env.Store.SetFeatureFlag(ctx, "flag_false", false); err != nil {
		t.Fatalf("failed to set flag_false: %v", err)
	}

	// Start a REPL via the HTTP endpoint
	req, errReq := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/debug/repl", nil)
	if errReq != nil {
		t.Fatalf("failed to create request: %v", errReq)
	}
	res, errDo := env.HTTPClient().Do(req)
	if errDo != nil {
		t.Fatalf("failed to start repl: %v", errDo)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 starting repl, got %d", res.StatusCode)
	}

	// Extract workflowID from HX-Redirect header
	redirect := res.Header.Get("HX-Redirect")
	if redirect == "" {
		t.Fatalf("missing HX-Redirect header")
	}
	// Redirect format: /debug/repl/{workflowID}[?tenant=...]
	const prefix = "/debug/repl/"
	if len(redirect) <= len(prefix) || redirect[:len(prefix)] != prefix {
		t.Fatalf("unexpected HX-Redirect: %q", redirect)
	}
	workflowID := redirect[len(prefix):]
	// Strip query string if present (e.g. ?tenant=...)
	if i := strings.IndexByte(workflowID, '?'); i >= 0 {
		workflowID = workflowID[:i]
	}
	if workflowID == "" {
		t.Fatalf("empty workflowID from redirect")
	}

	// Query ambient flags from the running workflow
	qHas, errQueryHas := env.TemporalService.GetClient().QueryWorkflow(ctx, workflowID, "", "has_ambient_flags")
	if errQueryHas != nil {
		t.Fatalf("query has_ambient_flags failed: %v", errQueryHas)
	}
	var has bool
	if err := qHas.Get(&has); err != nil {
		t.Fatalf("decode has_ambient_flags failed: %v", err)
	}
	if !has {
		t.Fatalf("expected has_ambient_flags to be true")
	}

	qTrue, errQueryTrue := env.TemporalService.GetClient().QueryWorkflow(ctx, workflowID, "", "ambient_flag", "flag_true")
	if errQueryTrue != nil {
		t.Fatalf("query ambient_flag(flag_true) failed: %v", errQueryTrue)
	}
	var vTrue bool
	if err := qTrue.Get(&vTrue); err != nil {
		t.Fatalf("decode ambient_flag(flag_true) failed: %v", err)
	}
	if !vTrue {
		t.Fatalf("expected flag_true to be true")
	}

	qFalse, errQueryFalse := env.TemporalService.GetClient().QueryWorkflow(ctx, workflowID, "", "ambient_flag", "flag_false")
	if errQueryFalse != nil {
		t.Fatalf("query ambient_flag(flag_false) failed: %v", errQueryFalse)
	}
	var vFalse bool
	if err := qFalse.Get(&vFalse); err != nil {
		t.Fatalf("decode ambient_flag(flag_false) failed: %v", err)
	}
	if vFalse {
		t.Fatalf("expected flag_false to be false")
	}
}
