// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexuslifecycle

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
)

func lifecycleAPI(t *testing.T, store Store) http.Handler {
	t.Helper()
	mux := http.NewServeMux()
	NewServer(slogt.New(t), store).RegisterRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewRBACAuthorizer("site-admins")))
	return mux
}

func nexusRequest(t *testing.T, handler http.Handler, method, path string, input any) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	ctx := token.ContextWithClaims(t.Context(), &token.Claims{Email: "admin@example.com", Groups: []string{"site-admins"}})
	req := httptest.NewRequestWithContext(ctx, method, path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestLifecycleAPIRequiresSiteAdminForEveryRoute(t *testing.T) {
	// An empty store makes accidental access past authorization fail the test.
	handler := lifecycleAPI(t, Store{})
	for _, route := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/nexus/catalog/plan"},
		{http.MethodPut, "/api/v1/nexus/catalog"},
		{http.MethodGet, "/api/v1/nexus/retirements/1"},
	} {
		t.Run(route.method+route.path, func(t *testing.T) {
			for _, authenticated := range []bool{false, true} {
				ctx := t.Context()
				want := http.StatusUnauthorized
				if authenticated {
					ctx = token.ContextWithClaims(ctx, &token.Claims{Email: "tenant-admin@example.com", Groups: []string{"tenant-admins"}})
					want = http.StatusForbidden
				}
				req := httptest.NewRequestWithContext(ctx, route.method, route.path, strings.NewReader("{}"))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				if rec.Code != want {
					t.Fatalf("authenticated=%t status=%d body=%s", authenticated, rec.Code, rec.Body.String())
				}
			}
		})
	}
}

func TestLifecycleAPIPlansAppliesAndReportsRetirement(t *testing.T) {
	store := newStore(t)
	handler := lifecycleAPI(t, store)
	catalog := initialCatalog()
	rec := nexusRequest(t, handler, http.MethodPost, "/api/v1/nexus/catalog/plan", catalog)
	if rec.Code != http.StatusOK {
		t.Fatalf("plan status=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := store.Acquire(t.Context(), tenantA, svc, execution("before-apply")); err != ErrUnavailable {
		t.Fatalf("planning changed admission: %v", err)
	}
	rec = nexusRequest(t, handler, http.MethodPut, "/api/v1/nexus/catalog", ApplyRequest{Catalog: catalog})
	if rec.Code != http.StatusOK {
		t.Fatalf("apply status=%d body=%s", rec.Code, rec.Body.String())
	}
	acquire(t, store, tenantA, svc, "dependent")
	catalog.Revision = 2
	catalog.Description = "retire through API"
	catalog.Services = nil
	rec = nexusRequest(t, handler, http.MethodPost, "/api/v1/nexus/catalog/plan", catalog)
	if rec.Code != http.StatusOK {
		t.Fatalf("removal plan status=%d body=%s", rec.Code, rec.Body.String())
	}
	var plan Plan
	if err := json.Unmarshal(rec.Body.Bytes(), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.Acceptance == "" || plan.AffectedCount != 1 || len(plan.Affected) != 1 {
		t.Fatalf("plan=%+v", plan)
	}
	for _, acceptance := range []string{"", "incorrect"} {
		rec = nexusRequest(t, handler, http.MethodPut, "/api/v1/nexus/catalog", ApplyRequest{Catalog: catalog, Acceptance: acceptance})
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "removal_acceptance_required") {
			t.Fatalf("unaccepted apply status=%d body=%s", rec.Code, rec.Body.String())
		}
	}
	acquire(t, store, tenantA, svc, "still-enabled")
	for range 2 {
		rec = nexusRequest(t, handler, http.MethodPut, "/api/v1/nexus/catalog", ApplyRequest{Catalog: catalog, Acceptance: plan.Acceptance})
		if rec.Code != http.StatusOK {
			t.Fatalf("accepted/idempotent apply status=%d body=%s", rec.Code, rec.Body.String())
		}
	}
	rec = nexusRequest(t, handler, http.MethodPut, "/api/v1/nexus/catalog", ApplyRequest{Catalog: initialCatalog()})
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "revision_conflict") {
		t.Fatalf("stale apply status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = nexusRequest(t, handler, http.MethodGet, "/api/v1/nexus/retirements/2", nil)
	var status RetirementStatus
	if decodeErr := json.Unmarshal(rec.Body.Bytes(), &status); decodeErr != nil || rec.Code != http.StatusOK || status.Outstanding != 2 {
		t.Fatalf("pending status=%d body=%s err=%v", rec.Code, rec.Body.String(), decodeErr)
	}
	pending, err := retiredDependencies(t, store)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pending {
		if settleErr := store.Settle(t.Context(), p); settleErr != nil {
			t.Fatal(settleErr)
		}
	}
	rec = nexusRequest(t, handler, http.MethodGet, "/api/v1/nexus/retirements/2", nil)
	if decodeErr := json.Unmarshal(rec.Body.Bytes(), &status); decodeErr != nil || rec.Code != http.StatusOK || status.Outstanding != 0 {
		t.Fatalf("settled status=%d body=%s err=%v", rec.Code, rec.Body.String(), decodeErr)
	}
}

func TestLifecycleAPIRejectsInvalidRequests(t *testing.T) {
	handler := lifecycleAPI(t, Store{})
	for _, test := range []struct {
		name, method, path, body, contentType string
		status                                int
	}{
		{"tenant policy in plan", http.MethodPost, "/api/v1/nexus/catalog/plan", `{"revision":1,"description":"deployment","tenants":{}}`, "application/json", http.StatusBadRequest},
		{"tenant policy in apply", http.MethodPut, "/api/v1/nexus/catalog", `{"catalog":{"revision":1,"description":"deployment","tenants":{}}}`, "application/json", http.StatusBadRequest},
		{"invalid JSON", http.MethodPost, "/api/v1/nexus/catalog/plan", "{", "application/json", http.StatusBadRequest},
		{"invalid catalog", http.MethodPost, "/api/v1/nexus/catalog/plan", "{}", "application/json", http.StatusBadRequest},
		{"unknown field", http.MethodPut, "/api/v1/nexus/catalog", `{"catalog":{},"unexpected":true}`, "application/json", http.StatusBadRequest},
		{"trailing JSON", http.MethodPut, "/api/v1/nexus/catalog", "{} {}", "application/json", http.StatusBadRequest},
		{"invalid apply", http.MethodPut, "/api/v1/nexus/catalog", `{"catalog":{}}`, "application/json", http.StatusBadRequest},
		{"wrong media", http.MethodPost, "/api/v1/nexus/catalog/plan", "{}", "text/plain", http.StatusUnsupportedMediaType},
		{"wrong charset", http.MethodPost, "/api/v1/nexus/catalog/plan", "{}", "application/json; charset=iso-8859-1", http.StatusUnsupportedMediaType},
		{"invalid UTF-8", http.MethodPost, "/api/v1/nexus/catalog/plan", "{\"description\":\"\xff\"}", "application/json", http.StatusBadRequest},
		{"oversized", http.MethodPost, "/api/v1/nexus/catalog/plan", `{"description":"` + strings.Repeat("x", 4<<20) + `"}`, "application/json", http.StatusRequestEntityTooLarge},
		{"invalid revision", http.MethodGet, "/api/v1/nexus/retirements/not-a-number", "", "", http.StatusBadRequest},
		{"negative revision", http.MethodGet, "/api/v1/nexus/retirements/-1", "", "", http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := token.ContextWithClaims(t.Context(), &token.Claims{Email: "admin@example.com", Groups: []string{"site-admins"}})
			req := httptest.NewRequestWithContext(ctx, test.method, test.path, strings.NewReader(test.body))
			req.Header.Set("Content-Type", test.contentType)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != test.status {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
		})
	}
}
