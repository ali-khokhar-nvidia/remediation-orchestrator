// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboarding

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/bcm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/mqtt"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()
	pool := dbtest.NewMaestroTestDB(t)
	store := tenantstore.NewPgxTenantStore(pool)
	return NewServer(slogt.New(t), store)
}

func TestTenantNotFoundResponsesRespectRouteKind(t *testing.T) {
	server := NewServer(slogt.New(t), tenantstore.NewMockTenantStore())
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(mux, authz.NewRBACAuthorizer()), true)
	tenantID := uuid.New().String()
	for _, test := range []struct {
		name   string
		path   string
		accept string
		header string
		value  string
		page   bool
	}{
		{name: "tenant page", path: "/tenants/" + tenantID, accept: "text/html", page: true},
		{name: "edit page", path: "/onboarding/edit/" + tenantID, accept: "text/html", page: true},
		{name: "JSON caller on page route", path: "/tenants/" + tenantID, accept: "application/json"},
		{name: "HTMX", path: "/tenants/" + tenantID, accept: "text/html", header: "HX-Request", value: "true"},
		{name: "background fetch", path: "/tenants/" + tenantID, accept: "text/html", header: "Sec-Fetch-Dest", value: "empty"},
		{name: "status history fragment", path: "/tenants/" + tenantID + "/status-history", accept: "text/html"},
		{name: "configuration fragment", path: "/tenants/" + tenantID + "/configs", accept: "text/html"},
		{name: "API JSON caller", path: "/api/v1/tenant/" + tenantID + "/config", accept: "application/json"},
		{name: "API HTML caller", path: "/api/v1/tenant/" + tenantID + "/config", accept: "text/html"},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, test.path, nil)
			r.Header.Set("Accept", test.accept)
			r.Header.Set("Sec-Fetch-Dest", "document")
			if test.header != "" {
				r.Header.Set(test.header, test.value)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != http.StatusNotFound {
				t.Fatalf("status = %d, want 404", w.Code)
			}
			if test.page {
				if w.Header().Get("Content-Type") != "text/html; charset=utf-8" || !strings.Contains(w.Body.String(), "Page not found.") {
					t.Fatalf("missing rendered 404 page: %s", w.Body.String())
				}
			} else if w.Header().Get("Content-Type") != "text/plain; charset=utf-8" || w.Body.String() != "Tenant not found\n" {
				t.Fatalf("payload changed: headers=%v, body=%q", w.Header(), w.Body.String())
			}
		})
	}
}

type recordingDenyAuthorizer struct {
	scope string
}

func (a *recordingDenyAuthorizer) Authorize(_ context.Context, scope string) error {
	a.scope = scope
	return &authz.ForbiddenError{Scope: scope}
}

func (a *recordingDenyAuthorizer) IsEnforced() bool {
	return true
}

func TestRegisterRoutesRequiresExactScopes(t *testing.T) {
	tenantUUID := uuid.New()
	tenantID := "target-tenant"
	configID := int64(1)
	store := tenantstore.NewMockTenantStore()
	store.Tenants[tenantUUID] = &tenantstore.Tenant{
		UUID:           tenantUUID,
		ID:             &tenantID,
		Status:         tenantstore.TenantStatusActive,
		ActiveConfigID: &configID,
	}
	store.Configs[tenantUUID] = &tenantstore.TenantConfig{
		ID:               configID,
		TenantUUID:       tenantUUID,
		ValidationStatus: tenantstore.ConfigValidationActive,
	}

	authorizer := &recordingDenyAuthorizer{}
	server := NewServer(
		slogt.New(t),
		store,
		WithSmokeTestStore(faultySmokeStore{}),
		WithSmokeTestDispatcher(&fakeDispatcher{}),
	)
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authorizer), true)

	routes := []struct {
		method string
		path   string
		scope  string
	}{
		{http.MethodGet, "/onboarding", rbac.ScopeSiteAdmin},
		{http.MethodGet, "/onboarding/edit/" + tenantUUID.String(), rbac.ScopeTenantWrite},
		{http.MethodGet, "/tenants", rbac.ScopeTenantList},
		{http.MethodGet, "/tenants/" + tenantUUID.String(), rbac.ScopeTenantRead},
		{http.MethodGet, "/tenants/" + tenantUUID.String() + "/status-history", rbac.ScopeTenantRead},
		{http.MethodGet, "/tenants/" + tenantUUID.String() + "/configs", rbac.ScopeTenantRead},
		{http.MethodPost, "/api/v1/tenant", rbac.ScopeSiteAdmin},
		{http.MethodPatch, "/api/v1/tenant/" + tenantUUID.String(), rbac.ScopeSiteAdmin},
		{http.MethodDelete, "/api/v1/tenant/" + tenantUUID.String(), rbac.ScopeSiteAdmin},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/config/step", rbac.ScopeSiteAdmin},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/edit/config/step", rbac.ScopeTenantWrite},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/finalize", rbac.ScopeSiteAdmin},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/edit/finalize", rbac.ScopeTenantWrite},
		{http.MethodGet, "/api/v1/tenant/" + tenantUUID.String() + "/config", rbac.ScopeTenantWrite},
		{http.MethodPut, "/api/v1/tenant/" + tenantUUID.String() + "/config", rbac.ScopeTenantWrite},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/config/1/smoketest/run", rbac.ScopeSiteAdmin},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/edit/config/1/smoketest/run", rbac.ScopeTenantWrite},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/config/1/smoketest/skip", rbac.ScopeSiteAdmin},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/edit/config/1/smoketest/skip", rbac.ScopeSiteAdmin},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/config/1/smoketest/check/poll", rbac.ScopeSiteAdmin},
		{http.MethodPost, "/api/v1/tenant/" + tenantUUID.String() + "/edit/config/1/smoketest/check/poll", rbac.ScopeTenantWrite},
		{http.MethodGet, "/api/v1/tenant/" + tenantUUID.String() + "/config/1/smoketest", rbac.ScopeSiteAdmin},
		{http.MethodGet, "/api/v1/tenant/" + tenantUUID.String() + "/edit/config/1/smoketest", rbac.ScopeTenantWrite},
	}

	for _, route := range routes {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			authorizer.scope = ""
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(route.method, route.path, nil)
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusForbidden, rec.Body.String())
			}
			if authorizer.scope != route.scope {
				t.Errorf("scope = %q, want %q", authorizer.scope, route.scope)
			}
		})
	}
}

func TestOnboardingPageSkipChecksVisibility(t *testing.T) {
	tests := []struct {
		name       string
		canSkip    bool
		wantButton bool
	}{
		{
			name:       "site admin",
			canSkip:    true,
			wantButton: true,
		},
		{
			name:       "tenant administrator",
			wantButton: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := NewServer(slogt.New(t), tenantstore.NewMockTenantStore())
			ctx := rbac.ContextWithScopeChecker(t.Context(), func(_ context.Context, scope string) bool {
				return test.canSkip && scope == rbac.ScopeSiteAdmin
			})
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/onboarding", nil)
			rec := httptest.NewRecorder()

			server.renderOnboardingPage(rec, req, nil)

			gotButton := strings.Contains(rec.Body.String(), `class="step-skip-checks-btn"`)
			if gotButton != test.wantButton {
				t.Errorf("Skip Checks button visible = %t, want %t", gotButton, test.wantButton)
			}
		})
	}
}

func TestTargetTenantRoutesAuthorizeAgainstPathTenant(t *testing.T) {
	tenantUUID := uuid.New()
	tenantID := "target-tenant"
	configID := int64(1)
	store := tenantstore.NewMockTenantStore()
	store.Tenants[tenantUUID] = &tenantstore.Tenant{
		UUID:           tenantUUID,
		ID:             &tenantID,
		Status:         tenantstore.TenantStatusActive,
		ActiveConfigID: &configID,
	}
	store.Configs[tenantUUID] = &tenantstore.TenantConfig{
		ID:         configID,
		TenantUUID: tenantUUID,
		ConfigTOML: `[rbac]
default_role = "viewer"

[[rbac.group_mappings]]
group = "target-admins"
role = "admin"
`,
		ValidationStatus: tenantstore.ConfigValidationActive,
	}

	server := NewServer(slogt.New(t), store)
	mux := http.NewServeMux()
	server.RegisterRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewRBACAuthorizer()), true)
	path := "/api/v1/tenant/" + tenantUUID.String() + "/config"

	tests := []struct {
		name        string
		method      string
		claims      *token.Claims
		initialRole rbac.Role
		wantStatus  int
	}{
		{
			name:        "PUT rejects stale admin role from selected tenant",
			method:      http.MethodPut,
			claims:      &token.Claims{Email: "admin@example.com", Groups: []string{"source-admins"}},
			initialRole: rbac.RoleAdmin,
			wantStatus:  http.StatusForbidden,
		},
		{
			name:        "PUT accepts admin role from path tenant",
			method:      http.MethodPut,
			claims:      &token.Claims{Email: "admin@example.com", Groups: []string{"target-admins"}},
			initialRole: rbac.RoleViewer,
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "GET rejects stale admin role from selected tenant",
			method:      http.MethodGet,
			claims:      &token.Claims{Email: "admin@example.com", Groups: []string{"source-admins"}},
			initialRole: rbac.RoleAdmin,
			wantStatus:  http.StatusForbidden,
		},
		{
			name:        "GET accepts admin role from path tenant",
			method:      http.MethodGet,
			claims:      &token.Claims{Email: "admin@example.com", Groups: []string{"target-admins"}},
			initialRole: rbac.RoleViewer,
			wantStatus:  http.StatusOK,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := token.ContextWithClaims(t.Context(), tt.claims)
			ctx = rbac.ContextWithRole(ctx, tt.initialRole)
			req := httptest.NewRequestWithContext(ctx, tt.method, path, strings.NewReader(`{}`))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d; body=%s", rec.Code, tt.wantStatus, rec.Body.String())
			}
		})
	}
}

func TestHandleGetTenantConfig(t *testing.T) {
	t.Run("returns the active config", func(t *testing.T) {
		tenantUUID := uuid.New()
		store := tenantstore.NewMockTenantStore()
		store.Configs[tenantUUID] = &tenantstore.TenantConfig{
			TenantUUID: tenantUUID,
			ConfigTOML: `cluster_name = "cluster-a"`,
			Version:    7,
		}
		srv := NewServer(slogt.New(t), store)
		req := httptest.NewRequest(http.MethodGet, "/api/v1/tenant/"+tenantUUID.String()+"/config", nil)
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()

		srv.handleGetTenantConfig(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		if got := rec.Header().Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", got)
		}
		wantBody := `{"config_toml":"cluster_name = \"cluster-a\"","version":7}` + "\n"
		if got := rec.Body.String(); got != wantBody {
			t.Errorf("body = %q, want %q", got, wantBody)
		}
	})

	t.Run("rejects an invalid tenant UUID", func(t *testing.T) {
		srv := NewServer(slogt.New(t), tenantstore.NewMockTenantStore())
		req := httptest.NewRequest(http.MethodGet, "/api/v1/tenant/not-a-uuid/config", nil)
		req.SetPathValue("uuid", "not-a-uuid")
		rec := httptest.NewRecorder()

		srv.handleGetTenantConfig(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusBadRequest, rec.Body.String())
		}
		if got, want := rec.Body.String(), "Invalid tenant UUID\n"; got != want {
			t.Errorf("body = %q, want %q", got, want)
		}
	})

	t.Run("returns not found for a missing tenant", func(t *testing.T) {
		server := NewServer(slogt.New(t), tenantstore.NewMockTenantStore())
		mux := http.NewServeMux()
		server.RegisterRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewRBACAuthorizer()), true)
		tenantUUID := uuid.New()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/tenant/"+tenantUUID.String()+"/config", nil)
		rec := httptest.NewRecorder()

		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusNotFound, rec.Body.String())
		}
		if got, want := rec.Body.String(), "Tenant not found\n"; got != want {
			t.Errorf("body = %q, want %q", got, want)
		}
	})

	t.Run("returns not found when the tenant has no active config", func(t *testing.T) {
		tenantUUID := uuid.New()
		store := tenantstore.NewMockTenantStore()
		store.Tenants[tenantUUID] = &tenantstore.Tenant{UUID: tenantUUID}
		srv := NewServer(slogt.New(t), store)
		req := httptest.NewRequest(http.MethodGet, "/api/v1/tenant/"+tenantUUID.String()+"/config", nil)
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()

		srv.handleGetTenantConfig(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusNotFound, rec.Body.String())
		}
		if got, want := rec.Body.String(), "Active configuration not found\n"; got != want {
			t.Errorf("body = %q, want %q", got, want)
		}
	})

	t.Run("returns internal server error when the config cannot be loaded", func(t *testing.T) {
		srv := NewServer(slogt.New(t), &failingTenantStore{errOnGetActiveConfig: true})
		tenantUUID := uuid.New()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/tenant/"+tenantUUID.String()+"/config", nil)
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()

		srv.handleGetTenantConfig(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusInternalServerError, rec.Body.String())
		}
		if got, want := rec.Body.String(), "Failed to load active configuration\n"; got != want {
			t.Errorf("body = %q, want %q", got, want)
		}
	})
}

// expectedModuleSubstrings returns the HTML substrings that must appear in the
// rendered onboarding page for a single module's selection checkbox, configure
// step, and each declared form field. The substrings mirror the template's
// rendering rules in onboarding.html: checkbox fields don't emit
// data-field-type, number fields emit data-field-type="number" explicitly, and
// every other type emits data-field-type=<type> verbatim.
func expectedModuleSubstrings(desc modules.ModuleConfigDescriptor) []string {
	subs := []string{
		fmt.Sprintf(`data-module-option=%q`, desc.ModuleName),
		fmt.Sprintf(`data-step=%q`, desc.ModuleName),
	}
	for _, group := range desc.FieldGroups {
		for _, row := range group.Rows {
			for _, f := range row.Fields {
				subs = append(subs,
					fmt.Sprintf(`id=%q`, f.ID),
					fmt.Sprintf(`data-json-path=%q`, f.JSONPath),
					fmt.Sprintf(`data-field-id=%q`, f.ID),
				)
				if f.Type != "" && f.Type != "checkbox" {
					subs = append(subs, fmt.Sprintf(`data-field-type=%q`, f.Type))
				}
			}
		}
	}
	return subs
}

func TestHandleOnboardingPage(t *testing.T) {
	logger := slogt.New(t)
	store := &failingTenantStore{}
	srv := NewServer(logger, store)

	req := httptest.NewRequest(http.MethodGet, "/onboarding?tenant=default", nil)
	req = req.WithContext(token.ContextWithClaims(req.Context(), &token.Claims{Email: "creator@example.com"}))
	rec := httptest.NewRecorder()

	srv.handleOnboardingPage(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d", rec.Code, http.StatusOK)
	}
	body := rec.Body.String()

	wantContains := []string{
		"Tenant Onboarding",
		"Tenant Information",
		`id="onboarding-steps"`,
		`id="btn-back"`,
		`id="btn-next"`,
		`id="step-indicator"`,
		`<nve-page-panel slot="footer">`,
		`data-stage="general"`,
		`data-stage="select"`,
		`data-stage="configure"`,
		"<label>Display Name</label>",
		`placeholder="e.g. PDX Production"`,
		"Shown as the tenant display name in lists and detail pages",
		"<label>Cloud Service Provider (optional)</label>",
		"<nve-combobox>",
		`placeholder="Select or enter a provider"`,
		`<datalist id="field-csp-options">`,
		`value="aws"`,
		`label="AWS"`,
		"Select a known provider or enter a custom value.",
		"<label>Cluster Type (optional)</label>",
		"Hint for recommended modules to activate",
		`value="creator@example.com"`,
		`autocomplete="email"`,
		`cluster_name: getFieldValue('field-id')`,
		"SSH username for the default connection profile; leave blank to use the top-level SSH user",
		">Client Options</span>",
	}
	// Derive per-module expectations from each registered ModuleConfigDescriptor so
	// adding a new module to onboarding requires no changes to this test (the
	// only setup needed is a blank import in testmain_test.go).
	for _, desc := range modules.ListModuleConfigDescriptors() {
		wantContains = append(wantContains, expectedModuleSubstrings(desc)...)
	}
	for _, want := range wantContains {
		if !bytes.Contains([]byte(body), []byte(want)) {
			t.Errorf("response body missing %q", want)
		}
	}

	wantRequirementCounts := map[string]int{"required": 0, "optional": 0}
	for _, desc := range modules.ListModuleConfigDescriptors() {
		for _, group := range desc.FieldGroups {
			for _, row := range group.Rows {
				for _, field := range row.Fields {
					requirement := "optional"
					if field.Required {
						requirement = "required"
					}
					wantRequirementCounts[requirement]++
				}
			}
		}
	}
	for requirement, wantCount := range wantRequirementCounts {
		attribute := fmt.Sprintf(`data-field-requirement=%q`, requirement)
		if gotCount := strings.Count(body, attribute); gotCount != wantCount {
			t.Errorf("%s field indicator count = %d, want %d", requirement, gotCount, wantCount)
		}
	}

	wantAbsent := []string{
		`data-step="module1"`,
		`id="ssh-jumpbox-to-worker-options"`,
		`id="field-cluster-name"`,
		"<label>Cluster Name</label>",
		"Default Client Options",
	}
	for _, absent := range wantAbsent {
		if bytes.Contains([]byte(body), []byte(absent)) {
			t.Errorf("response body should not contain %q", absent)
		}
	}
}

func TestHandleCreateNewTenant_Success(t *testing.T) {
	logger := slogt.New(t)
	store := &failingTenantStore{}
	srv := NewServer(logger, store)

	t.Run("ssh cluster", func(t *testing.T) {
		body := map[string]any{
			"id":           "tenant-ssh-1",
			"display_name": "SSH Tenant",
			"cluster_name": "ssh-cluster",
			"csp":          "on-prem",
			"cluster_type": "ssh",
			"created_by":   "ops@example.com",
			"module_configs": append([]map[string]any{
				{
					"module": "ssh",
					"config": map[string]any{
						"user":                    "maestro",
						"target_hosts":            []string{"host1", "host2"},
						"use_ssh_agent":           true,
						"allow_insecure_host_key": true,
					},
				},
			}, sshDepConfigMaps()...),
		}
		bodyBytes, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		srv.handleCreateNewTenant(rec, req)

		if rec.Code != http.StatusCreated {
			t.Errorf("got status %d, want %d", rec.Code, http.StatusCreated)
		}
		var resp tenantResponse
		if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.UUID == "" {
			t.Error("expected non-empty uuid")
		}
		if resp.Status != string(tenantstore.TenantStatusRegistered) {
			t.Errorf("got status %q, want %q", resp.Status, tenantstore.TenantStatusRegistered)
		}
	})

	t.Run("kubernetes cluster", func(t *testing.T) {
		body := map[string]any{
			"id":           "tenant-k8s-1",
			"display_name": "K8s Tenant",
			"cluster_name": "k8s-cluster",
			"csp":          "aws",
			"cluster_type": "kubernetes",
			"created_by":   "ops@example.com",
			"module_configs": []map[string]any{
				{
					"module": "kubernetes",
					"config": map[string]any{
						"kube_config_path":    "/etc/maestro/kubeconfig",
						"sync_nodes_interval": "5m",
					},
				},
			},
		}
		bodyBytes, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		srv.handleCreateNewTenant(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
		}
		var resp tenantResponse
		if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.UUID == "" {
			t.Error("expected non-empty uuid")
		}
		if resp.Status != string(tenantstore.TenantStatusRegistered) {
			t.Errorf("got status %q, want %q", resp.Status, tenantstore.TenantStatusRegistered)
		}
	})

	t.Run("history module", func(t *testing.T) {
		body := map[string]any{
			"id":           "tenant-history-1",
			"display_name": "History Tenant",
			"cluster_name": "history-cluster",
			"csp":          "on-prem",
			"cluster_type": "ssh",
			"created_by":   "ops@example.com",
			"module_configs": []map[string]any{
				{
					"module": "history",
					"config": map[string]any{
						"provider_issue_base_url": "https://provider.example.com/issues/",
						"provider_issue_prefix":   "SDO-",
						"jira_issue_base_url":     "https://jira.example.com/browse/",
						"jira_issue_projects":     []string{"PROJ1", "PROJ2"},
					},
				},
			},
		}
		bodyBytes, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		srv.handleCreateNewTenant(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
		}
		var resp tenantResponse
		if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.UUID == "" {
			t.Error("expected non-empty uuid")
		}
		if resp.Status != string(tenantstore.TenantStatusRegistered) {
			t.Errorf("got status %q, want %q", resp.Status, tenantstore.TenantStatusRegistered)
		}
	})

	t.Run("ssh cluster with module_configs_toml", func(t *testing.T) {
		body := map[string]any{
			"id":           "tenant-ssh-toml-1",
			"display_name": "SSH Tenant",
			"cluster_name": "ssh-cluster",
			"csp":          "on-prem",
			"cluster_type": "ssh",
			"created_by":   "ops@example.com",
			"module_configs_toml": `
[ssh]
user = "maestro"
use_ssh_agent = true
allow_insecure_host_key = true
target_hosts = ["host1", "host2"]
` + sshDepTOML,
		}
		bodyBytes, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		srv.handleCreateNewTenant(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
		}
		var resp tenantResponse
		if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.UUID == "" {
			t.Error("expected non-empty uuid")
		}
	})

	t.Run("module_configs_toml with invalid TOML", func(t *testing.T) {
		body := map[string]any{
			"id":                  "tenant-ssh-toml-bad",
			"display_name":        "SSH Tenant",
			"cluster_name":        "ssh-cluster",
			"csp":                 "on-prem",
			"cluster_type":        "ssh",
			"created_by":          "ops@example.com",
			"module_configs_toml": "not = a [valid toml",
		}
		bodyBytes, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		srv.handleCreateNewTenant(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
		}
		if !bytes.Contains(rec.Body.Bytes(), []byte("invalid module_configs_toml")) {
			t.Errorf("response body %q should mention invalid module_configs_toml", rec.Body.String())
		}
	})

	t.Run("module_configs and module_configs_toml together", func(t *testing.T) {
		body := map[string]any{
			"id":                  "tenant-ssh-both-inputs",
			"display_name":        "SSH Tenant",
			"cluster_name":        "ssh-cluster",
			"csp":                 "on-prem",
			"cluster_type":        "ssh",
			"created_by":          "ops@example.com",
			"module_configs":      []map[string]any{{"module": "ssh", "config": map[string]any{"user": "root"}}},
			"module_configs_toml": "[ssh]\nuser = \"root\"\n",
		}
		bodyBytes, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		srv.handleCreateNewTenant(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
		}
		if !bytes.Contains(rec.Body.Bytes(), []byte("set module_configs or module_configs_toml, not both")) {
			t.Errorf("response body %q should name the two inputs", rec.Body.String())
		}
	})

	t.Run("module_configs_toml with scalar top-level key", func(t *testing.T) {
		body := map[string]any{
			"id":           "tenant-ssh-toml-scalar",
			"display_name": "SSH Tenant",
			"cluster_name": "ssh-cluster",
			"csp":          "on-prem",
			"cluster_type": "ssh",
			"created_by":   "ops@example.com",
			"module_configs_toml": `
unexpected = "top-level scalar"
`,
		}
		bodyBytes, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		srv.handleCreateNewTenant(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
		}
		if !bytes.Contains(rec.Body.Bytes(), []byte("must be a table")) {
			t.Errorf("response body %q should complain about non-table top-level key", rec.Body.String())
		}
	})
}

func TestHandleCreateNewTenant_MQTT(t *testing.T) {
	wantConfig := mqtt.ModuleConfig{
		BrokerURL:        "ssl://broker.example:8883",
		MQTTClientID:     "tenant-mqtt-client",
		AuthMethod:       "oauth2",
		SSATokenURL:      "https://auth.example/token",
		ClientID:         "tenant-oauth-client",
		Scope:            "mqtt-test",
		ClientSecretPath: "/tmp/mqtt-client-secret",
		RootCAPath:       "/tmp/mqtt-root-ca.pem",
	}
	for _, test := range []struct {
		name       string
		inputField string
		input      any
		wantError  string
	}{
		{
			name:       "JSON config activates tenant",
			inputField: "module_configs",
			input: []map[string]any{
				{"module": "signalstore", "config": map[string]any{}},
				{"module": "mqtt", "config": map[string]any{
					"broker_url":         wantConfig.BrokerURL,
					"mqtt_client_id":     wantConfig.MQTTClientID,
					"auth_method":        wantConfig.AuthMethod,
					"ssa_token_url":      wantConfig.SSATokenURL,
					"client_id":          wantConfig.ClientID,
					"scope":              wantConfig.Scope,
					"client_secret_path": wantConfig.ClientSecretPath,
					"root_ca_path":       wantConfig.RootCAPath,
				}},
			},
		},
		{
			name:       "TOML config activates tenant",
			inputField: "module_configs_toml",
			input: fmt.Sprintf(`[signalstore]
[mqtt]
broker_url = %q
mqtt_client_id = %q
auth_method = %q
ssa_token_url = %q
client_id = %q
scope = %q
client_secret_path = %q
root_ca_path = %q
`, wantConfig.BrokerURL, wantConfig.MQTTClientID, wantConfig.AuthMethod, wantConfig.SSATokenURL,
				wantConfig.ClientID, wantConfig.Scope, wantConfig.ClientSecretPath, wantConfig.RootCAPath),
		},
		{
			name:       "missing signalstore is rejected",
			inputField: "module_configs",
			input: []map[string]any{{"module": "mqtt", "config": map[string]any{
				"broker_url": "tcp://broker.example:1883",
			}}},
			wantError: `module "mqtt" requires "signalstore"`,
		},
		{
			name:       "missing broker is rejected",
			inputField: "module_configs_toml",
			input:      "[signalstore]\n[mqtt]\nauth_method = \"none\"\n",
			wantError:  "broker_url is required",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := tenantstore.NewMockTenantStore()
			server := NewServer(slogt.New(t), store)
			body := map[string]any{
				"id":            "tenant-mqtt",
				"display_name":  "MQTT Tenant",
				"cluster_name":  "mqtt-cluster",
				test.inputField: test.input,
			}
			rec := postJSON(t, server, http.MethodPost, "/api/v1/tenant", body)
			if test.wantError != "" {
				if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), test.wantError) {
					t.Fatalf("status = %d, body = %q; want HTTP 400 containing %q", rec.Code, rec.Body.String(), test.wantError)
				}
				if len(store.Tenants) != 0 || len(store.Configs) != 0 {
					t.Fatal("invalid MQTT configuration persisted a tenant or config")
				}
				return
			}
			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusCreated, rec.Body.String())
			}
			var response tenantResponse
			if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
				t.Fatalf("decode tenant response: %v", err)
			}
			id, err := uuid.Parse(response.UUID)
			if err != nil {
				t.Fatalf("created tenant UUID: %v", err)
			}
			created, err := store.GetByUUID(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			active, err := store.GetActiveConfig(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			if created.Status != tenantstore.TenantStatusActive || created.ActiveConfigID == nil || *created.ActiveConfigID != active.ID {
				t.Fatalf("created tenant = %+v, want active tenant selecting config %d", created, active.ID)
			}
			if active.ValidationStatus != tenantstore.ConfigValidationActive {
				t.Fatalf("config validation status = %q, want active", active.ValidationStatus)
			}
			parsed, err := moduleloader.NewConfigFromTOML(active.ConfigTOML)
			if err != nil {
				t.Fatalf("parse activated TOML: %v", err)
			}
			if !slices.Contains(parsed.GetModuleNames(), "signalstore") {
				t.Fatal("activated config omitted the signalstore dependency")
			}
			var actual mqtt.ModuleConfig
			if configErr := parsed.GetModuleConfig("mqtt", &actual); configErr != nil {
				t.Fatalf("read activated MQTT config: %v", configErr)
			}
			if actual != wantConfig {
				t.Fatalf("activated MQTT config = %+v, want %+v", actual, wantConfig)
			}
		})
	}
}

func TestHandleCreateNewTenant_RejectsInvalidRuntimeModuleConfig(t *testing.T) {
	srv := NewServer(slogt.New(t), &failingTenantStore{})
	body := map[string]any{
		"id":           "tenant-invalid-ssh",
		"display_name": "Invalid SSH Tenant",
		"cluster_name": "invalid-ssh-cluster",
		"created_by":   "ops@example.com",
		"module_configs": append([]map[string]any{
			{
				"module": "ssh",
				"config": map[string]any{
					"use_ssh_agent": true,
				},
			},
		}, sshDepConfigMaps()...),
	}

	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ssh config: user is required") {
		t.Errorf("response body %q does not include the module validation error", rec.Body.String())
	}
}

// builtins registers a constructor and no descriptor, so onboarding must
// reject a raw create that names it.
func TestHandleCreateNewTenant_RejectsAModuleWithOnlyAConstructor(t *testing.T) {
	if _, ok := modules.LookupConstruct("builtins"); !ok {
		t.Fatal("builtins has no registered constructor in this binary, so a 400 here would prove nothing")
	}
	srv := NewServer(slogt.New(t), &failingTenantStore{})
	for name, field := range map[string]struct {
		key   string
		value any
	}{
		"module_configs":      {"module_configs", []map[string]any{{"module": "builtins", "config": map[string]any{}}}},
		"module_configs_toml": {"module_configs_toml", "[builtins]\n"},
	} {
		t.Run(name, func(t *testing.T) {
			body := map[string]any{
				"id":           "tenant-builtins-only",
				"display_name": "Builtins Only Tenant",
				"cluster_name": "builtins-only-cluster",
				"created_by":   "ops@example.com",
				field.key:      field.value,
			}

			rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)

			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "unknown module: builtins") {
				t.Fatalf("got status %d %q, want %d naming unknown module: builtins", rec.Code, rec.Body.String(), http.StatusBadRequest)
			}
		})
	}
}

// Named tables such as bcm_primary have no registration of their own, so
// create parses each through its family's config and activates it under its
// own name, in a config the loaders accept.
func TestHandleCreateNewTenant_AcceptsNamedFamilyMembers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		key     string
		value   any
		wantErr string
	}{
		{name: "module_configs", key: "module_configs", value: []map[string]any{
			{"module": "bcm_primary", "config": map[string]any{"url": "https://bcm.example.com"}},
			{"module": "objectstore_artifacts", "config": map[string]any{
				"bucket_name":       "artifacts",
				"access_key_id":     "key",
				"secret_access_key": "secret",
				"base_endpoint":     "https://s3.example.com",
			}},
			{"module": "llm_fast", "config": map[string]any{"api_key": "key", "base_url": "https://llm.example.com", "default_model": "fast"}},
		}},
		{name: "module_configs_toml", key: "module_configs_toml", value: `
[bcm_primary]
url = "https://bcm.example.com"

[objectstore_artifacts]
bucket_name = "artifacts"
access_key_id = "key"
secret_access_key = "secret"
base_endpoint = "https://s3.example.com"

[llm_fast]
api_key = "key"
base_url = "https://llm.example.com"
default_model = "fast"
`},
		// The family's Validate runs on the member, so a table missing its
		// bucket fails the way an objectstore table would.
		{
			name: "member missing a required value", key: "module_configs_toml",
			value:   "[objectstore_artifacts]\naccess_key_id = \"key\"\n",
			wantErr: "bucket name must be specified",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := tenantstore.NewMockTenantStore()
			srv := NewServer(slogt.New(t), store)
			body := map[string]any{
				"id":           "tenant-family-members",
				"display_name": "Family Members Tenant",
				"cluster_name": "family-members-cluster",
				"created_by":   "ops@example.com",
				tc.key:         tc.value,
			}

			rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)

			if tc.wantErr != "" {
				if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), tc.wantErr) {
					t.Fatalf("got status %d %q, want %d containing %q", rec.Code, rec.Body.String(), http.StatusBadRequest, tc.wantErr)
				}
				if len(store.Tenants) != 0 || len(store.Configs) != 0 {
					t.Fatal("an invalid member persisted a tenant or config")
				}
				return
			}
			if rec.Code != http.StatusCreated {
				t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
			}
			var response tenantResponse
			if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
				t.Fatalf("decode tenant response: %v", err)
			}
			id, err := uuid.Parse(response.UUID)
			if err != nil {
				t.Fatalf("created tenant UUID: %v", err)
			}
			active, err := store.GetActiveConfig(t.Context(), id)
			if err != nil {
				t.Fatalf("read the activated config: %v", err)
			}
			parsed, err := moduleloader.NewConfigFromTOML(active.ConfigTOML)
			if err != nil {
				t.Fatalf("parse activated TOML: %v", err)
			}
			var bcmPrimary bcm.ModuleConfig
			var artifacts objectstore.ModuleConfig
			var fast llm.ModuleConfig
			for member, dest := range map[string]modules.ModuleConfig{"bcm_primary": &bcmPrimary, "objectstore_artifacts": &artifacts, "llm_fast": &fast} {
				if err := parsed.GetModuleConfig(member, dest); err != nil {
					t.Fatalf("read activated %s: %v", member, err)
				}
			}
			if bcmPrimary.URL != "https://bcm.example.com" || artifacts.BucketName != "artifacts" || fast.BaseURL != "https://llm.example.com" {
				t.Fatalf("activated url, bucket and base_url = %q, %q, %q; want the request's values", bcmPrimary.URL, artifacts.BucketName, fast.BaseURL)
			}
			if err := moduleloader.ValidateConfiguredModuleConfigs(parsed); err != nil {
				t.Fatalf("the loaders reject the activated config: %v", err)
			}
		})
	}
}

func TestHandleCreateNewTenant_ValidateOnly(t *testing.T) {
	logger := slogt.New(t)
	srv := NewServer(logger, &failingTenantStore{})

	tests := []struct {
		name        string
		body        map[string]any
		wantValid   bool
		wantErr     string
		wantModules []string
	}{
		{
			name:      "empty is valid",
			body:      map[string]any{"validate_only": true},
			wantValid: true,
		},
		{
			name: "valid ssh",
			body: map[string]any{
				"validate_only":       true,
				"module_configs_toml": "[ssh]\nuser = \"maestro\"\nuse_ssh_agent = true\n" + sshDepTOML,
			},
			wantValid:   true,
			wantModules: []string{"ssh", "command", "noderegistry"},
		},
		{
			name: "invalid toml syntax",
			body: map[string]any{
				"validate_only":       true,
				"module_configs_toml": "[ssh\nuser = \"maestro\"",
			},
			wantValid: false,
			wantErr:   "invalid module_configs_toml",
		},
		{
			name: "scalar top-level key",
			body: map[string]any{
				"validate_only":       true,
				"module_configs_toml": "unexpected = 1\n",
			},
			wantValid: false,
			wantErr:   "must be a table",
		},
		{
			// Only a form card's empty table skips validation, so an empty
			// member from Advanced Config fails its family's Validate here
			// instead of after activation.
			name: "empty named family member",
			body: map[string]any{
				"validate_only":       true,
				"module_configs_toml": "[bcm_primary]\n",
			},
			wantValid: false,
			wantErr:   "BCM config must have url",
		},
		{
			name: "unknown module",
			body: map[string]any{
				"validate_only":       true,
				"module_configs_toml": "[nope]\nfoo = \"bar\"\n",
			},
			wantValid: false,
			wantErr:   "unknown module",
		},
		{
			name: "advanced module retained during edit",
			body: map[string]any{
				"validate_only":             true,
				"preserve_advanced_modules": true,
				"module_configs_toml":       "[legacy]\ntoken = \"preserved\"\n",
			},
			wantValid:   true,
			wantModules: []string{"legacy"},
		},
		{
			// Make sure an operator can paste their existing maestro module
			// config (including nested [ssh.teleport], [ssh.teleport.labels],
			// and multiple [ssh.client_options.*] tables) and have the UI
			// validator accept it.
			name: "nested ssh with teleport and client_options",
			body: map[string]any{
				"validate_only": true,
				"module_configs_toml": `
[ssh]
user = "svc-maestro-ssh-sudo"
known_hosts_file = "/etc/maestro/ssh/known_hosts"
jumpbox = "ssh-jumpbox.example.com"
jumpbox_to_worker_options = "worker"

[ssh.teleport]
identity_path = "/etc/tbot/identity/identity"
proxy_address = "teleport.example.com:443"

[ssh.teleport.labels]
cluster = "example-cluster"

[ssh.client_options.default]
identity_file = "/etc/maestro/ssh/id_rsa"
known_hosts_file = "/etc/maestro/ssh/known_hosts"
port = 22

[ssh.client_options.worker]
user = "root"
identity_file = "/etc/maestro/ssh/id_rsa"
known_hosts_file = "/etc/maestro/ssh/known_hosts"
port = 2223
` + sshDepTOML,
			},
			wantValid:   true,
			wantModules: []string{"ssh", "command", "noderegistry"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bodyBytes, _ := json.Marshal(tt.body)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			srv.handleCreateNewTenant(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("got status %d, want 200: %s", rec.Code, rec.Body.String())
			}
			var resp validateOnlyResponse
			if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp.Valid != tt.wantValid {
				t.Errorf("valid = %t, want %t (error=%q)", resp.Valid, tt.wantValid, resp.Error)
			}
			if tt.wantErr != "" && !bytes.Contains([]byte(resp.Error), []byte(tt.wantErr)) {
				t.Errorf("error %q does not contain %q", resp.Error, tt.wantErr)
			}
			if len(tt.wantModules) > 0 {
				if len(resp.Modules) != len(tt.wantModules) {
					t.Fatalf("modules = %v, want %v", resp.Modules, tt.wantModules)
				}
				for i, want := range tt.wantModules {
					if resp.Modules[i] != want {
						t.Errorf("modules[%d] = %q, want %q", i, resp.Modules[i], want)
					}
				}
			}
		})
	}
}

func TestHandleCreateNewTenant_ValidationErrors(t *testing.T) {
	srv := newTestServer(t)

	validBody := map[string]any{
		"id":             "tid",
		"display_name":   "Tenant",
		"cluster_name":   "cluster",
		"csp":            "csp",
		"cluster_type":   "ssh",
		"created_by":     "user@example.com",
		"module_configs": []map[string]any{{"module": "ssh", "config": map[string]any{}}},
	}

	tests := []struct {
		name       string
		override   map[string]any
		wantStatus int
		wantBody   string
	}{
		{"missing id", map[string]any{"id": ""}, http.StatusBadRequest, "id is required"},
		{"missing display_name", map[string]any{"display_name": ""}, http.StatusBadRequest, "display_name is required"},
		{"missing cluster_name", map[string]any{"cluster_name": ""}, http.StatusBadRequest, "cluster_name is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := make(map[string]any)
			for k, v := range validBody {
				body[k] = v
			}
			for k, v := range tt.override {
				body[k] = v
			}
			bodyBytes, _ := json.Marshal(body)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()

			srv.handleCreateNewTenant(rec, req)

			if rec.Code != tt.wantStatus {
				t.Errorf("got status %d, want %d", rec.Code, tt.wantStatus)
			}
			if tt.wantBody != "" && !bytes.Contains(rec.Body.Bytes(), []byte(tt.wantBody)) {
				t.Errorf("response body %q does not contain %q", rec.Body.String(), tt.wantBody)
			}
		})
	}
}

func TestHandleCreateNewTenant_UsesAuthenticatedActor(t *testing.T) {
	store := tenantstore.NewMockTenantStore()
	srv := NewServer(slogt.New(t), store)
	body := strings.NewReader(`{
		"id":"tenant-a",
		"display_name":"Tenant A",
		"cluster_name":"cluster-a",
		"created_by":"spoofed@example.com"
	}`)
	ctx := token.ContextWithClaims(t.Context(), &token.Claims{Email: "actor@example.com"})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/tenant", body)
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusCreated, rec.Body.String())
	}
	var response wizardCreateResponse
	if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
		t.Fatal(err)
	}
	tenantUUID, err := uuid.Parse(response.UUID)
	if err != nil {
		t.Fatal(err)
	}
	created, err := store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if created.CreatedBy == nil || *created.CreatedBy != "actor@example.com" {
		t.Fatalf("created_by = %v, want authenticated actor", created.CreatedBy)
	}
}

func TestHandleCreateNewTenant_LegacyUsesAuthenticatedActor(t *testing.T) {
	store := tenantstore.NewMockTenantStore()
	srv := NewServer(slogt.New(t), store)
	bodyBytes, err := json.Marshal(map[string]any{
		"id":           "tenant-legacy-a",
		"display_name": "Legacy Tenant A",
		"cluster_name": "legacy-cluster-a",
		"created_by":   "spoofed@example.com",
		"module_configs": append([]map[string]any{{
			"module": "ssh",
			"config": map[string]any{
				"user":                    "maestro",
				"target_hosts":            []string{"host1"},
				"use_ssh_agent":           true,
				"allow_insecure_host_key": true,
			},
		}}, sshDepConfigMaps()...),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := token.ContextWithClaims(t.Context(), &token.Claims{Email: "actor@example.com"})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusCreated, rec.Body.String())
	}
	var response tenantResponse
	if err = json.NewDecoder(rec.Body).Decode(&response); err != nil {
		t.Fatal(err)
	}
	tenantUUID := uuid.MustParse(response.UUID)
	created, err := store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if created.CreatedBy == nil || *created.CreatedBy != "actor@example.com" {
		t.Fatalf("tenant created_by = %v, want authenticated actor", created.CreatedBy)
	}
	config, err := store.GetActiveConfig(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if config.CreatedBy == nil || *config.CreatedBy != "actor@example.com" {
		t.Fatalf("config created_by = %v, want authenticated actor", config.CreatedBy)
	}
}

func TestHandleCreateNewTenant_InvalidJSON(t *testing.T) {
	srv := newTestServer(t)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader([]byte("not json")))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("invalid request body")) {
		t.Errorf("response body %q should mention invalid request body", rec.Body.String())
	}
}

func TestHandleCreateNewTenant_UnsupportedClusterType(t *testing.T) {
	srv := newTestServer(t)

	body := map[string]any{
		"id":           "tid",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "csp",
		"cluster_type": "unknown",
		"created_by":   "user@example.com",
		"module_configs": []map[string]any{
			{"module": "unknown", "config": map[string]any{}},
		},
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestHandleCreateNewTenant_StoreCreateError(t *testing.T) {
	logger := slogt.New(t)
	store := &failingTenantStore{errOnCreate: true}
	srv := NewServer(logger, store)

	body := map[string]any{
		"id":           "tid",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "csp",
		"cluster_type": "ssh",
		"created_by":   "user@example.com",
		"module_configs": append([]map[string]any{{"module": "ssh", "config": map[string]any{
			"user":                    "maestro",
			"use_ssh_agent":           true,
			"allow_insecure_host_key": true,
		}}}, sshDepConfigMaps()...),
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("Failed to complete onboarding")) {
		t.Errorf("response body %q should mention Failed to complete onboarding", rec.Body.String())
	}
}

func TestHandleCreateNewTenant_StoreCreateConfigError(t *testing.T) {
	logger := slogt.New(t)
	store := &failingTenantStore{errOnCreateConfig: true}
	srv := NewServer(logger, store)

	body := map[string]any{
		"id":           "tid",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "csp",
		"cluster_type": "ssh",
		"created_by":   "user@example.com",
		"module_configs": append([]map[string]any{{"module": "ssh", "config": map[string]any{
			"user":                    "maestro",
			"use_ssh_agent":           true,
			"allow_insecure_host_key": true,
		}}}, sshDepConfigMaps()...),
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("Failed to save configuration")) {
		t.Errorf("response body %q should mention Failed to save configuration", rec.Body.String())
	}
}

func TestHandleCreateNewTenant_SetActiveConfigError(t *testing.T) {
	logger := slogt.New(t)
	store := &failingTenantStore{errOnSetActiveConfig: true}
	srv := NewServer(logger, store)

	body := map[string]any{
		"id":           "tid",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "csp",
		"cluster_type": "ssh",
		"created_by":   "user@example.com",
		"module_configs": append([]map[string]any{{"module": "ssh", "config": map[string]any{
			"user":                    "maestro",
			"use_ssh_agent":           true,
			"allow_insecure_host_key": true,
		}}}, sshDepConfigMaps()...),
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("Failed to activate configuration")) {
		t.Errorf("response body %q should mention Failed to activate configuration", rec.Body.String())
	}
}

// TestHandleCreateNewTenant_MissingDependency verifies that a request which
// includes a module declaring dependencies (syncnoderegistry -> noderegistry)
// is rejected with 400 when the dependency is not also configured. This locks
// in the contract that non-UI clients (TOML payloads, raw API consumers) must
// honor declared module dependencies.
func TestHandleCreateNewTenant_MissingDependency(t *testing.T) {
	srv := newTestServer(t)

	body := map[string]any{
		"id":           "tid-missing-dep",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "on-prem",
		"cluster_type": "ssh",
		"created_by":   "user@example.com",
		"module_configs": []map[string]any{
			{"module": "syncnoderegistry", "config": map[string]any{
				"sync_interval": "5m",
				"populator":     "script",
			}},
		},
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	for _, want := range []string{"missing module dependencies", "syncnoderegistry", "noderegistry"} {
		if !bytes.Contains(rec.Body.Bytes(), []byte(want)) {
			t.Errorf("response body %q does not contain %q", rec.Body.String(), want)
		}
	}
}

// TestHandleCreateNewTenant_DependencySatisfied verifies that the same request
// succeeds once the declared dependency is also present in module_configs.
func TestHandleCreateNewTenant_DependencySatisfied(t *testing.T) {
	srv := newTestServer(t)

	body := map[string]any{
		"id":           "tid-dep-satisfied",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "on-prem",
		"cluster_type": "ssh",
		"created_by":   "user@example.com",
		"module_configs": []map[string]any{
			{"module": "syncnoderegistry", "config": map[string]any{
				"sync_interval": "5m",
				"populator":     "script",
			}},
			{"module": "noderegistry", "config": map[string]any{}},
			{"module": "scriptnoderegistrypopulator", "config": map[string]any{}},
		},
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
	}
}

// TestHandleCreateNewTenant_MissingPopulatorModule verifies that
// syncnoderegistry names its populator's module as a dependency, so a
// kubernetes populator without the kubernetes module is rejected.
func TestHandleCreateNewTenant_MissingPopulatorModule(t *testing.T) {
	srv := newTestServer(t)

	body := map[string]any{
		"id":           "tid-missing-populator",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "on-prem",
		"cluster_type": "ssh",
		"created_by":   "user@example.com",
		"module_configs": []map[string]any{
			{"module": "syncnoderegistry", "config": map[string]any{
				"sync_interval": "5m",
				"populator":     "kubernetes",
			}},
			{"module": "noderegistry", "config": map[string]any{}},
		},
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	for _, want := range []string{"missing module dependencies", `"kubernetes"`} {
		if !bytes.Contains(rec.Body.Bytes(), []byte(want)) {
			t.Errorf("response body %q does not contain %q", rec.Body.String(), want)
		}
	}
}

// TestHandleCreateNewTenant_MissingDependencies verifies that a module missing
// more than one declared dependency (ssh -> command, noderegistry) is rejected
// with 400, naming every missing dependency so the caller can fix the request in
// one shot.
func TestHandleCreateNewTenant_MissingDependencies(t *testing.T) {
	srv := newTestServer(t)

	body := map[string]any{
		"id":           "tid-missing-deps",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "on-prem",
		"cluster_type": "ssh",
		"created_by":   "user@example.com",
		"module_configs": []map[string]any{
			{"module": "ssh", "config": map[string]any{}},
		},
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	for _, want := range []string{"missing module dependencies", `module "ssh" requires "command"`, `module "ssh" requires "noderegistry"`} {
		if !bytes.Contains(rec.Body.Bytes(), []byte(want)) {
			t.Errorf("response body %q does not contain %q", rec.Body.String(), want)
		}
	}
}

// TestHandleCreateNewTenant_ValidateOnly_MissingDependency verifies that the
// same dep enforcement runs through the validate_only path so the UI can warn
// the user before they hit submit.
func TestHandleCreateNewTenant_ValidateOnly_MissingDependency(t *testing.T) {
	logger := slogt.New(t)
	srv := NewServer(logger, &failingTenantStore{})

	body := map[string]any{
		"validate_only":       true,
		"module_configs_toml": "[syncnoderegistry]\nsync_interval = \"5m\"\npopulator = \"script\"\n",
	}
	bodyBytes, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	srv.handleCreateNewTenant(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var resp validateOnlyResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Valid {
		t.Errorf("Valid = true, want false (response=%+v)", resp)
	}
	if !bytes.Contains([]byte(resp.Error), []byte("missing module dependencies")) {
		t.Errorf("Error %q does not mention missing module dependencies", resp.Error)
	}
}

// The Advanced Config check sends only the textarea, so card_modules carries
// the modules the form cards will save with it. A dependency a card supplies
// is met there, and nowhere else, since the create and step saves send every
// table themselves.
func TestHandleCreateNewTenant_CardModulesMeetDependenciesOnlyInValidateOnly(t *testing.T) {
	const tunneledBCM = "[bcm_primary]\nurl = \"https://bcm.example.com\"\nuse_ssh_tunnel = true\n"
	const wantMissing = `module "bcm_primary" requires "ssh"`
	for _, tc := range []struct {
		name        string
		body        map[string]any
		wantStatus  int
		wantValid   bool
		wantErr     string
		wantModules []string
	}{
		{
			name:        "validate_only with the ssh card",
			body:        map[string]any{"validate_only": true, "module_configs_toml": tunneledBCM, "card_modules": []string{" ssh "}},
			wantStatus:  http.StatusOK,
			wantValid:   true,
			wantModules: []string{"bcm_primary"},
		},
		{
			name:       "validate_only with another card",
			body:       map[string]any{"validate_only": true, "module_configs_toml": tunneledBCM, "card_modules": []string{"slurm"}},
			wantStatus: http.StatusOK,
			wantErr:    wantMissing,
		},
		{
			name:       "validate_only without cards",
			body:       map[string]any{"validate_only": true, "module_configs_toml": tunneledBCM},
			wantStatus: http.StatusOK,
			wantErr:    wantMissing,
		},
		{
			name: "create ignores card_modules",
			body: map[string]any{
				"id":                  "tenant-card-modules",
				"display_name":        "Card Modules Tenant",
				"cluster_name":        "card-modules-cluster",
				"created_by":          "ops@example.com",
				"module_configs_toml": tunneledBCM,
				"card_modules":        []string{"ssh"},
			},
			wantStatus: http.StatusBadRequest,
			wantErr:    wantMissing,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := tenantstore.NewMockTenantStore()
			srv := NewServer(slogt.New(t), store)

			rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", tc.body)

			if rec.Code != tc.wantStatus {
				t.Fatalf("got status %d, want %d: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if len(store.Tenants) != 0 || len(store.Configs) != 0 {
				t.Fatal("the request persisted a tenant or config")
			}
			if tc.wantStatus != http.StatusOK {
				if !strings.Contains(rec.Body.String(), tc.wantErr) {
					t.Fatalf("body %q does not contain %q", rec.Body.String(), tc.wantErr)
				}
				return
			}
			var resp validateOnlyResponse
			if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp.Valid != tc.wantValid || !strings.Contains(resp.Error, tc.wantErr) || !slices.Equal(resp.Modules, tc.wantModules) {
				t.Fatalf("got %+v, want valid=%v error containing %q modules=%v", resp, tc.wantValid, tc.wantErr, tc.wantModules)
			}
		})
	}
}

// TestWizardCreateTenant_GeneralStepOnly verifies that POST /api/v1/tenant
// with a General-step-only body (no module_configs / module_configs_toml)
// creates a tenant in TenantStatusConfiguring with no active config. This is
// the wizard's "General Next" affordance.
func TestWizardCreateTenant_GeneralStepOnly(t *testing.T) {
	srv := newTestServer(t)

	body := map[string]any{
		"id":           "tid-wizard-1",
		"display_name": "Wizard Tenant",
		"cluster_name": "wcluster",
		"csp":          "aws",
		"cluster_type": "",
		"created_by":   "user@example.com",
	}
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)

	if rec.Code != http.StatusCreated {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
	}
	var resp wizardCreateResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode wizard response: %v", err)
	}
	if resp.UUID == "" {
		t.Fatal("expected non-empty uuid")
	}
	if resp.Status != string(tenantstore.TenantStatusConfiguring) {
		t.Errorf("got status %q, want %q", resp.Status, tenantstore.TenantStatusConfiguring)
	}

	tenantUUID := uuid.MustParse(resp.UUID)
	got, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatalf("GetByUUID: %v", err)
	}
	if got.Status != tenantstore.TenantStatusConfiguring {
		t.Errorf("DB status = %q, want %q", got.Status, tenantstore.TenantStatusConfiguring)
	}
	if got.ActiveConfigID != nil {
		t.Errorf("expected ActiveConfigID to be nil for fresh configuring tenant, got %v", *got.ActiveConfigID)
	}
	if got.ClusterType != nil {
		t.Errorf("expected ClusterType to be nil when optional hint is blank, got %q", *got.ClusterType)
	}
	if got.ClusterName == nil || *got.ClusterName != "wcluster" {
		t.Errorf("ClusterName = %v, want %q", got.ClusterName, "wcluster")
	}
	if got.CSP == nil || *got.CSP != "aws" {
		t.Errorf("CSP = %v, want %q", got.CSP, "aws")
	}
	configs, err := srv.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil {
		t.Fatalf("ListConfigs: %v", err)
	}
	if len(configs) != 0 {
		t.Errorf("expected no configs for wizard-created tenant, got %d", len(configs))
	}
}

// TestWizardCreateTenant_GeneralValidationErrors verifies that wizard create
// still enforces the General-step required fields even though no module
// configs are present.
func TestWizardCreateTenant_GeneralValidationErrors(t *testing.T) {
	srv := newTestServer(t)

	body := map[string]any{
		"id":           "",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"csp":          "csp",
		"cluster_type": "ssh",
		"created_by":   "user@example.com",
	}
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("id is required")) {
		t.Errorf("response %q should mention id is required", rec.Body.String())
	}
}

func TestCreateNewTenant_RejectsInvalidTenantID(t *testing.T) {
	srv := NewServer(slogt.New(t), &failingTenantStore{})
	body := map[string]any{
		"id":           "tenant:prod",
		"display_name": "Tenant",
		"cluster_name": "cluster",
		"created_by":   "user@example.com",
	}
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "must not contain ':'") {
		t.Fatalf("response %q should reject the colon", rec.Body.String())
	}
}

// TestCreateNewTenant_DiscriminatorPreservesLegacyPath confirms that when a
// caller supplies module_configs the legacy single-shot create path is
// preserved end-to-end: the tenant is NOT parked in 'configuring' and the
// response advertises the existing "registered" status downstream readers
// expect.
func TestCreateNewTenant_DiscriminatorPreservesLegacyPath(t *testing.T) {
	srv := newTestServer(t)

	body := map[string]any{
		"id":           "tid-legacy-1",
		"display_name": "Legacy Tenant",
		"cluster_name": "legacy-cluster",
		"csp":          "on-prem",
		"cluster_type": "ssh",
		"created_by":   "ops@example.com",
		"module_configs": append([]map[string]any{
			{"module": "ssh", "config": map[string]any{
				"user":                    "maestro",
				"target_hosts":            []string{"host1"},
				"use_ssh_agent":           true,
				"allow_insecure_host_key": true,
			}},
		}, sshDepConfigMaps()...),
	}
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
	}
	var resp tenantResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != string(tenantstore.TenantStatusRegistered) {
		t.Errorf("response status = %q, want %q (legacy path must surface 'registered')", resp.Status, tenantstore.TenantStatusRegistered)
	}
	tenantUUID := uuid.MustParse(resp.UUID)
	got, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatalf("GetByUUID: %v", err)
	}
	if got.Status == tenantstore.TenantStatusConfiguring {
		t.Errorf("legacy path produced a 'configuring' tenant, want a fully-created one")
	}
	if got.ActiveConfigID == nil {
		t.Error("legacy path should have set an active config")
	}
}

func TestTenantConfigGeneration_InheritsSiteConfigDefaults(t *testing.T) {
	store := tenantstore.NewMockTenantStore()
	srv := NewServer(slogt.New(t), store, WithTenantConfigDefaults(TenantConfigDefaults{
		EnvColor:            "#123456",
		TemporalUIBaseURL:   "https://site.example.com/temporal/",
		WorkflowLogsBaseURL: "https://site.example.com/logs/",
	}))

	body := map[string]any{
		"id":           "tid-site-defaults",
		"display_name": "Site Defaults Tenant",
		"cluster_name": "site-defaults-cluster",
		"csp":          "on-prem",
		"cluster_type": "ssh",
		"created_by":   "ops@example.com",
		"module_configs": append([]map[string]any{
			{"module": "ssh", "config": map[string]any{
				"user":                    "maestro",
				"target_hosts":            []string{"host1"},
				"use_ssh_agent":           true,
				"allow_insecure_host_key": true,
			}},
		}, sshDepConfigMaps()...),
	}
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
	}
	var resp tenantResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	config, err := store.GetActiveConfig(t.Context(), uuid.MustParse(resp.UUID))
	if err != nil {
		t.Fatalf("GetActiveConfig: %v", err)
	}
	var top tenantTopLevel
	if _, decodeErr := toml.Decode(config.ConfigTOML, &top); decodeErr != nil {
		t.Fatalf("decode config: %v", decodeErr)
	}
	if top.EnvColor != "#123456" {
		t.Errorf("env_color = %q, want #123456", top.EnvColor)
	}
	if top.TemporalUIBaseURL != "https://site.example.com/temporal/" {
		t.Errorf("temporal_ui_base_url = %q", top.TemporalUIBaseURL)
	}
	if top.WorkflowLogsBaseURL != "https://site.example.com/logs/" {
		t.Errorf("workflow_logs_base_url = %q", top.WorkflowLogsBaseURL)
	}

	wizardUUID := createConfiguringTenant(t, srv, "tid-site-defaults-wizard")
	wizardConfigID := stepCumulativeTOML(t, srv, wizardUUID, "[ssh]\nuser = \"maestro\"\nuse_ssh_agent = true\n"+sshDepTOML)
	wizardConfig, err := store.GetConfigByID(t.Context(), wizardUUID, wizardConfigID)
	if err != nil {
		t.Fatalf("GetConfigByID: %v", err)
	}
	var wizardTop tenantTopLevel
	if _, decodeErr := toml.Decode(wizardConfig.ConfigTOML, &wizardTop); decodeErr != nil {
		t.Fatalf("decode wizard config: %v", decodeErr)
	}
	if wizardTop.EnvColor != top.EnvColor || wizardTop.TemporalUIBaseURL != top.TemporalUIBaseURL || wizardTop.WorkflowLogsBaseURL != top.WorkflowLogsBaseURL {
		t.Errorf("wizard defaults = %+v, want %+v", wizardTop, top)
	}
}

// TestPatchTenant_ConfiguringOnly verifies PATCH /api/v1/tenant/{uuid}
// updates General-step fields while configuring and refuses once the tenant
// has been finalized (or otherwise moved on).
func TestPatchTenant_ConfiguringOnly(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-patch")

	t.Run("patches while configuring", func(t *testing.T) {
		newName := "Renamed Tenant"
		newClusterName := "renamed-cluster"
		newCSP := "aws"
		newType := "kubernetes"
		body := map[string]any{
			"display_name": newName,
			"cluster_name": newClusterName,
			"csp":          newCSP,
			"cluster_type": newType,
		}
		rec := postJSON(t, srv, http.MethodPatch, "/api/v1/tenant/"+tenantUUID.String(), body)
		if rec.Code != http.StatusOK {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
		}
		got, err := srv.store.GetByUUID(t.Context(), tenantUUID)
		if err != nil {
			t.Fatalf("GetByUUID: %v", err)
		}
		if got.DisplayName == nil || *got.DisplayName != newName {
			t.Errorf("DisplayName = %v, want %q", got.DisplayName, newName)
		}
		if got.ClusterName == nil || *got.ClusterName != newClusterName {
			t.Errorf("ClusterName = %v, want %q", got.ClusterName, newClusterName)
		}
		if got.CSP == nil || *got.CSP != newCSP {
			t.Errorf("CSP = %v, want %q", got.CSP, newCSP)
		}
		if got.ClusterType == nil || *got.ClusterType != newType {
			t.Errorf("ClusterType = %v, want %q", got.ClusterType, newType)
		}
		if got.Status != tenantstore.TenantStatusConfiguring {
			t.Errorf("status changed to %q, want still 'configuring'", got.Status)
		}
	})

	t.Run("clears optional cluster type while configuring", func(t *testing.T) {
		body := map[string]any{"cluster_type": ""}
		rec := postJSON(t, srv, http.MethodPatch, "/api/v1/tenant/"+tenantUUID.String(), body)
		if rec.Code != http.StatusOK {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
		}
		got, err := srv.store.GetByUUID(t.Context(), tenantUUID)
		if err != nil {
			t.Fatalf("GetByUUID: %v", err)
		}
		if got.ClusterType != nil {
			t.Errorf("ClusterType = %v, want nil after clearing optional hint", got.ClusterType)
		}
	})

	t.Run("clears the optional CSP while configuring", func(t *testing.T) {
		body := map[string]any{"csp": "  "}
		rec := postJSON(t, srv, http.MethodPatch, "/api/v1/tenant/"+tenantUUID.String(), body)
		if rec.Code != http.StatusOK {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
		}
		got, err := srv.store.GetByUUID(t.Context(), tenantUUID)
		if err != nil {
			t.Fatalf("GetByUUID: %v", err)
		}
		if got.CSP != nil {
			t.Errorf("CSP = %v, want nil after clearing optional hint", got.CSP)
		}
	})

	t.Run("refuses after finalize-equivalent status flip", func(t *testing.T) {
		if err := srv.store.UpdateStatus(t.Context(), tenantUUID, tenantstore.TenantStatusActive); err != nil {
			t.Fatalf("flip status: %v", err)
		}
		body := map[string]any{"display_name": "Should Not Apply"}
		rec := postJSON(t, srv, http.MethodPatch, "/api/v1/tenant/"+tenantUUID.String(), body)
		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})
}

func TestPatchTenant_RejectsInvalidTenantID(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-invalid-patch")
	rec := postJSON(t, srv, http.MethodPatch, "/api/v1/tenant/"+tenantUUID.String(), map[string]any{"id": "tenant prod"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "must not contain whitespace") {
		t.Fatalf("response %q should reject whitespace", rec.Body.String())
	}

	got, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatalf("GetByUUID: %v", err)
	}
	if got.ID == nil || *got.ID != "tid-invalid-patch" {
		t.Fatalf("tenant ID = %v, want unchanged ID %q", got.ID, "tid-invalid-patch")
	}
}

func TestPatchTenant_InvalidatesValidatedConfigAndPersistsSelection(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-patch-invalidates")
	configID := stepCumulativeTOML(t, srv, tenantUUID, "[featureflags]\nuse_ambient_featureflags = true\n")
	if err := srv.store.UpdateConfigValidation(t.Context(), configID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatal(err)
	}

	rec := postJSON(t, srv, http.MethodPatch, "/api/v1/tenant/"+tenantUUID.String(), map[string]any{
		"cluster_name":     "updated-cluster",
		"csp":              "  aws  ",
		"selected_modules": []string{"featureflags"},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	tenant, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if got := derefStr(tenant.CSP); got != "aws" {
		t.Errorf("CSP = %q, want trimmed value %q", got, "aws")
	}
	if !slices.Equal(tenant.OnboardingSelectedModules, []string{"featureflags"}) {
		t.Errorf("OnboardingSelectedModules = %v, want [featureflags]", tenant.OnboardingSelectedModules)
	}
	configs, err := srv.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if got := configs[0].ValidationStatus; got != tenantstore.ConfigValidationPending {
		t.Errorf("ValidationStatus = %q, want pending", got)
	}

	finalize := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/finalize", map[string]any{})
	if finalize.Code != http.StatusConflict {
		t.Fatalf("finalize got status %d, want %d: %s", finalize.Code, http.StatusConflict, finalize.Body.String())
	}
}

// TestConfigStep_CreatesPendingConfig verifies that /config/step appends a
// new pending tenant_configs row on every wizard Next click that carries
// semantically-new module config.
//
// The two cumulative payloads model the realistic wizard progression of
// "user finishes SSH, clicks Next; user then adds noderegistry, clicks
// Next again." Posting the same TOML twice is intentionally NOT modelled
// here — CreateConfig dedups on SHA so a redundant /config/step is a
// no-op (and that's the right behavior; see TestConfigStep_DedupesEqualTOML).
func TestConfigStep_CreatesPendingConfig(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-step")

	const toml1 = `[ssh]
user = "maestro"
use_ssh_agent = true
` + sshDepTOML
	const toml2 = `[ssh]
user = "maestro"
use_ssh_agent = true

[command]
default_timeout = "30s"
execution_method = "ssh"

[noderegistry]
enable_atomic_sync = true
`
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"module_configs_toml": toml1,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("first step got status %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var first configStepResponse
	if err := json.NewDecoder(rec.Body).Decode(&first); err != nil {
		t.Fatalf("decode first: %v", err)
	}
	if first.ConfigID == 0 {
		t.Fatal("expected non-zero config_id")
	}
	if first.ValidationStatus != string(tenantstore.ConfigValidationPending) {
		t.Errorf("first ValidationStatus = %q, want %q", first.ValidationStatus, tenantstore.ConfigValidationPending)
	}

	rec = postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"module_configs_toml": toml2,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("second step got status %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var second configStepResponse
	if err := json.NewDecoder(rec.Body).Decode(&second); err != nil {
		t.Fatalf("decode second: %v", err)
	}
	if second.ConfigID == first.ConfigID {
		t.Error("second /config/step returned the same config_id; should have created a new row")
	}

	configs, err := srv.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil {
		t.Fatalf("ListConfigs: %v", err)
	}
	if len(configs) != 2 {
		t.Fatalf("expected 2 config rows after two /config/step calls, got %d", len(configs))
	}
	for _, c := range configs {
		if c.ValidationStatus != tenantstore.ConfigValidationPending {
			t.Errorf("config %d ValidationStatus = %q, want %q", c.ID, c.ValidationStatus, tenantstore.ConfigValidationPending)
		}
		for _, want := range []string{`datacenter = "tid-step-cluster"`, `csp = "on-prem"`, `env_color = "#76b900"`} {
			if !strings.Contains(c.ConfigTOML, want) {
				t.Errorf("config %d missing tenant-level value %q", c.ID, want)
			}
		}
	}

	// Tenant should still be configuring; no active config.
	tenant, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if tenant.Status != tenantstore.TenantStatusConfiguring {
		t.Errorf("status = %q, want still 'configuring'", tenant.Status)
	}
	if tenant.ActiveConfigID != nil {
		t.Errorf("expected no active config; got %d", *tenant.ActiveConfigID)
	}
}

func TestConfigStep_PersistsRBACConfigurationInMappingOrder(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-rbac")

	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"rbac": map[string]any{
			"default_role": "no-access",
			"client_mappings": []map[string]string{
				{"client_id": "script-manager", "role": "script-uploader"},
			},
			"group_mappings": []map[string]string{
				{"group": "operators", "role": "operator"},
				{"group": "admins", "role": "admin"},
			},
			"role_mappings": []map[string]string{
				{"claim_role": "workflow-maintainers", "role": "maintainer"},
				{"claim_role": "workflow-viewers", "role": "viewer"},
			},
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("config step got status %d, want 200: %s", rec.Code, rec.Body.String())
	}

	configs, err := srv.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 1 {
		t.Fatalf("config rows = %d, want 1", len(configs))
	}
	if configs[0].ValidationStatus != tenantstore.ConfigValidationValidated {
		t.Errorf("ValidationStatus = %q, want %q", configs[0].ValidationStatus, tenantstore.ConfigValidationValidated)
	}

	var parsed tenant.ParsedConfig
	if _, err := toml.Decode(configs[0].ConfigTOML, &parsed); err != nil {
		t.Fatalf("decode persisted config: %v\n%s", err, configs[0].ConfigTOML)
	}
	if parsed.RBAC == nil {
		t.Fatal("persisted config has no rbac section")
	}
	if parsed.RBAC.DefaultRole != "no-access" {
		t.Errorf("DefaultRole = %q, want no-access", parsed.RBAC.DefaultRole)
	}
	if !strings.Contains(configs[0].ConfigTOML, "[[rbac.client_mappings]]\nclient_id = \"script-manager\"\nrole = \"script-uploader\"") {
		t.Errorf("config does not contain the script manager client mapping table:\n%s", configs[0].ConfigTOML)
	}
	if !strings.Contains(configs[0].ConfigTOML, "[[rbac.group_mappings]]\ngroup = \"operators\"\nrole = \"operator\"") {
		t.Errorf("config does not contain the operator group mapping table:\n%s", configs[0].ConfigTOML)
	}
	if !strings.Contains(configs[0].ConfigTOML, "[[rbac.group_mappings]]\ngroup = \"admins\"\nrole = \"admin\"") {
		t.Errorf("config does not contain the admin group mapping table:\n%s", configs[0].ConfigTOML)
	}
	if !strings.Contains(configs[0].ConfigTOML, "[[rbac.role_mappings]]\nclaim_role = \"workflow-maintainers\"\nrole = \"maintainer\"") {
		t.Errorf("config does not contain the maintainer role mapping table:\n%s", configs[0].ConfigTOML)
	}
	if got := parsed.RBAC.GroupMappings; len(got) != 2 || got[0].Group != "operators" || got[1].Group != "admins" {
		t.Errorf("GroupMappings = %#v, want ordered operator/admin mappings", got)
	}
	if got := parsed.RBAC.ClientMappings; len(got) != 1 || got[0].ClientID != "script-manager" || got[0].Role != "script-uploader" {
		t.Errorf("ClientMappings = %#v, want script-manager/script-uploader mapping", got)
	}
	if got := parsed.RBAC.ClaimRoleMappings; len(got) != 2 || got[0].ClaimRole != "workflow-maintainers" || got[1].ClaimRole != "workflow-viewers" {
		t.Errorf("ClaimRoleMappings = %#v, want ordered maintainer/viewer mappings", got)
	}
}

func TestConfigStep_PersistsSecretsConfiguration(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-secrets")

	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"secrets": map[string]string{
			"environment_secret": "{env:ISSUE_TRACKER_TOKEN}",
			"file_secret":        "{file:/workspace/secret.txt}",
			"json_file_secret":   "{jsonfile:/workspace/secrets.json:issue_tracker_token}",
			"json_file_as_file":  "{jsonfile_as_file:/workspace/secrets.json:private_key}",
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("config step got status %d, want 200: %s", rec.Code, rec.Body.String())
	}

	configs, err := srv.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 1 {
		t.Fatalf("config rows = %d, want 1", len(configs))
	}
	var parsed tenant.ParsedConfig
	if _, err := toml.Decode(configs[0].ConfigTOML, &parsed); err != nil {
		t.Fatalf("decode persisted config: %v\n%s", err, configs[0].ConfigTOML)
	}
	want := map[string]string{
		"environment_secret": "{env:ISSUE_TRACKER_TOKEN}",
		"file_secret":        "{file:/workspace/secret.txt}",
		"json_file_secret":   "{jsonfile:/workspace/secrets.json:issue_tracker_token}",
		"json_file_as_file":  "{jsonfile_as_file:/workspace/secrets.json:private_key}",
	}
	if !maps.Equal(parsed.Secrets, want) {
		t.Errorf("Secrets = %#v, want %#v", parsed.Secrets, want)
	}
}

func TestNormalizeSecretsConfigRejectsInvalidMappings(t *testing.T) {
	tests := []struct {
		name       string
		secrets    map[string]string
		wantErrSub string
	}{
		{
			name:       "empty secret name",
			secrets:    map[string]string{"": "{env:SECRET_NAME}"},
			wantErrSub: "empty or whitespace-padded name",
		},
		{
			name:       "whitespace-padded secret name",
			secrets:    map[string]string{" secret_name ": "{env:SECRET_NAME}"},
			wantErrSub: "empty or whitespace-padded name",
		},
		{
			name:       "lowercase environment variable",
			secrets:    map[string]string{"secret_name": "{env:lowercase_var}"},
			wantErrSub: "supported reference",
		},
		{
			name:       "JSON file without field",
			secrets:    map[string]string{"secret_name": "{jsonfile:/workspace/secrets.json}"},
			wantErrSub: "supported reference",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := normalizeSecretsConfig(tt.secrets)
			if err == nil {
				t.Fatal("normalizeSecretsConfig() error = nil, want error")
			}
			if !strings.Contains(err.Error(), tt.wantErrSub) {
				t.Errorf("normalizeSecretsConfig() error = %q, want substring %q", err, tt.wantErrSub)
			}
		})
	}
}

func TestConfigStep_AcceptsRBACConfigurationWithoutSecrets(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-rbac-without-secrets")

	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"rbac": map[string]string{"default_role": "viewer"},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("config step got status %d, want 200: %s", rec.Code, rec.Body.String())
	}

	configs, err := srv.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 1 {
		t.Fatalf("config rows = %d, want 1", len(configs))
	}
	if strings.Contains(configs[0].ConfigTOML, "[secrets]") {
		t.Errorf("config unexpectedly contains secrets section:\n%s", configs[0].ConfigTOML)
	}
}

func TestConfigStep_RejectsInvalidRBACRole(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-rbac-invalid")

	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"rbac": map[string]any{"default_role": "owner"},
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("config step got status %d, want 400: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "rbac.default_role") {
		t.Errorf("response %q does not identify default role", rec.Body.String())
	}
}

// TestConfigStep_DedupesEqualTOML verifies that posting the same
// cumulative TOML twice in a row does NOT create a second tenant_configs
// row. CreateConfig keys on the normalized SHA, and /config/step normalizes
// through the module encoder before persisting, so two semantically-equal
// posts (even with byte-different inputs that the module parser collapses)
// resolve to the same row. This is the intended behavior for a wizard
// that may re-submit on "Back/Next" navigation.
func TestConfigStep_DedupesEqualTOML(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-step-dedup")

	const tomlOnce = `[ssh]
user = "maestro"
use_ssh_agent = true
` + sshDepTOML
	// Byte-different but semantically equivalent to tomlOnce: target_hosts
	// is not a real ssh.ModuleConfig field and the parser drops it, so the
	// normalized SHA matches.
	const tomlAgainNoisy = `[ssh]
user = "maestro"
use_ssh_agent = true
target_hosts = ["h1"]
` + sshDepTOML

	first := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"module_configs_toml": tomlOnce,
	})
	if first.Code != http.StatusOK {
		t.Fatalf("first /config/step got status %d: %s", first.Code, first.Body.String())
	}
	var firstResp configStepResponse
	if err := json.NewDecoder(first.Body).Decode(&firstResp); err != nil {
		t.Fatalf("decode first: %v", err)
	}

	second := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"module_configs_toml": tomlAgainNoisy,
	})
	if second.Code != http.StatusOK {
		t.Fatalf("second /config/step got status %d: %s", second.Code, second.Body.String())
	}
	var secondResp configStepResponse
	if err := json.NewDecoder(second.Body).Decode(&secondResp); err != nil {
		t.Fatalf("decode second: %v", err)
	}

	if secondResp.ConfigID != firstResp.ConfigID {
		t.Errorf("dedup expected: second config_id = %d, want %d", secondResp.ConfigID, firstResp.ConfigID)
	}
	configs, err := srv.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil {
		t.Fatalf("ListConfigs: %v", err)
	}
	if len(configs) != 1 {
		t.Errorf("expected 1 config row after two equivalent /config/step posts, got %d", len(configs))
	}
}

// TestConfigStep_EnforcesDependencies verifies that /config/step uses the
// same dep-check the legacy create path uses, so the wizard cannot post a
// dependent without its dependency.
func TestConfigStep_EnforcesDependencies(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-step-deps")

	body := map[string]any{
		"module_configs_toml": "[syncnoderegistry]\nsync_interval = \"5m\"\npopulator = \"script\"\n",
	}
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", body)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	for _, want := range []string{"missing module dependencies", "syncnoderegistry", "noderegistry"} {
		if !bytes.Contains(rec.Body.Bytes(), []byte(want)) {
			t.Errorf("response %q does not contain %q", rec.Body.String(), want)
		}
	}
}

// TestConfigStep_RequiresConfiguringStatus verifies /config/step is rejected
// once the tenant has moved past 'configuring'.
func TestConfigStep_RequiresConfiguringStatus(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-step-status")
	if err := srv.store.UpdateStatus(t.Context(), tenantUUID, tenantstore.TenantStatusActive); err != nil {
		t.Fatal(err)
	}

	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"module_configs_toml": "[ssh]\nuser = \"maestro\"\n",
	})
	if rec.Code != http.StatusConflict {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
	}
}

func TestConfigEditWizardPreservesActiveConfigUntilFinalize(t *testing.T) {
	srv := newTestServer(t)
	id := "edit-wizard"
	displayName := "Edit Wizard"
	clusterName := "old-cluster"
	csp := "custom-cloud"
	clusterType := "custom-runtime"
	createdBy := "editor@example.com"
	created, err := srv.store.Create(t.Context(), &tenantstore.Tenant{
		ID:          &id,
		DisplayName: &displayName,
		ClusterName: &clusterName,
		CSP:         &csp,
		ClusterType: &clusterType,
		CreatedBy:   &createdBy,
		Status:      tenantstore.TenantStatusActive,
	})
	if err != nil {
		t.Fatal(err)
	}
	base, err := srv.store.CreateConfig(t.Context(), created.UUID, `datacenter = "old-cluster"
csp = "custom-cloud"
env_color = "#123456"
temporal_ui_base_url = "https://temporal.example.com/"
maestro_hostname = "maestro.example.com"

[rbac]
default_role = "viewer"

[secrets]
provider = "example"

[loglevels]
maestro = "debug"

[loglevels.path_levels]
onboarding = "debug"

[[environments]]
name = "example"
url = "https://example.com"

[modules.featureflags]
use_ambient_featureflags = true

[modules.legacy]
token = "preserved"
`, createdBy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = srv.store.SetActiveConfig(t.Context(), created.UUID, base.ID); err != nil {
		t.Fatal(err)
	}

	step := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+created.UUID.String()+"/edit/config/step", map[string]any{
		"base_config_id":      base.ID,
		"cluster_name":        "new-cluster",
		"csp":                 csp,
		"change_reason":       "Tune feature settings",
		"module_configs_toml": "[featureflags]\nuse_ambient_featureflags = true\n\n[legacy]\ntoken = \"preserved\"\n",
		"rbac": map[string]any{
			"default_role": "viewer",
			"group_mappings": []map[string]string{
				{"group": "operators", "role": "operator"},
			},
		},
	})
	if step.Code != http.StatusOK {
		t.Fatalf("config edit step got status %d: %s", step.Code, step.Body.String())
	}
	var stepResponse configStepResponse
	if err = json.NewDecoder(step.Body).Decode(&stepResponse); err != nil {
		t.Fatal(err)
	}
	if stepResponse.ConfigID == base.ID {
		t.Fatal("config edit did not create a draft version")
	}

	beforeFinalize, err := srv.store.GetByUUID(t.Context(), created.UUID)
	if err != nil {
		t.Fatal(err)
	}
	if beforeFinalize.ActiveConfigID == nil || *beforeFinalize.ActiveConfigID != base.ID {
		t.Errorf("active config changed before finalize: %v", beforeFinalize.ActiveConfigID)
	}
	draft, err := srv.store.GetConfigByID(t.Context(), created.UUID, stepResponse.ConfigID)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`datacenter = "new-cluster"`,
		`csp = "custom-cloud"`,
		`env_color = "#123456"`,
		`temporal_ui_base_url = "https://temporal.example.com/"`,
		`maestro_hostname = "maestro.example.com"`,
		`[rbac]`,
		`[[rbac.group_mappings]]`,
		`group = "operators"`,
		`role = "operator"`,
		`[secrets]`,
		`[loglevels]`,
		"maestro = \"debug\"\n\n[loglevels.path_levels]\nonboarding = \"debug\"",
		`[[environments]]`,
		`[modules.featureflags]`,
		`[modules.legacy]`,
	} {
		if !strings.Contains(draft.ConfigTOML, want) {
			t.Errorf("draft config missing %q:\n%s", want, draft.ConfigTOML)
		}
	}
	if draft.ChangeReason == nil || *draft.ChangeReason != "Tune feature settings" {
		t.Errorf("draft change reason = %v, want operator-authored reason", draft.ChangeReason)
	}
	if err = srv.store.UpdateConfigValidation(t.Context(), draft.ID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatal(err)
	}

	finalize := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+created.UUID.String()+"/edit/finalize", map[string]any{
		"base_config_id":   base.ID,
		"config_id":        draft.ID,
		"id":               id,
		"display_name":     "Edited Wizard",
		"cluster_name":     "new-cluster",
		"csp":              csp,
		"cluster_type":     clusterType,
		"change_reason":    "Tune feature settings",
		"selected_modules": []string{"featureflags"},
	})
	if finalize.Code != http.StatusOK {
		t.Fatalf("config edit finalize got status %d: %s", finalize.Code, finalize.Body.String())
	}

	updated, err := srv.store.GetByUUID(t.Context(), created.UUID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.ActiveConfigID == nil || *updated.ActiveConfigID != draft.ID {
		t.Errorf("active config = %v, want %d", updated.ActiveConfigID, draft.ID)
	}
	if derefStr(updated.DisplayName) != "Edited Wizard" || derefStr(updated.ClusterName) != "new-cluster" || derefStr(updated.CSP) != csp || derefStr(updated.ClusterType) != clusterType {
		t.Errorf("updated tenant metadata = %+v", updated)
	}
	active, err := srv.store.GetActiveConfig(t.Context(), created.UUID)
	if err != nil {
		t.Fatal(err)
	}
	if active.ChangeReason == nil || *active.ChangeReason != "Tune feature settings" {
		t.Errorf("active change reason = %v, want operator-authored reason", active.ChangeReason)
	}
}

func TestConfigEditAllowsEmptyCSP(t *testing.T) {
	srv := newTestServer(t)
	tenantRecord, config := seedConfigEditTenant(t, srv.store, tenantstore.TenantStatusActive)

	step := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantRecord.UUID.String()+"/edit/config/step", map[string]any{
		"base_config_id": config.ID,
		"cluster_name":   derefStr(tenantRecord.ClusterName),
		"csp":            "  ",
	})
	if step.Code != http.StatusOK {
		t.Fatalf("config edit step got status %d, want %d: %s", step.Code, http.StatusOK, step.Body.String())
	}
	var stepResponse configStepResponse
	if err := json.NewDecoder(step.Body).Decode(&stepResponse); err != nil {
		t.Fatal(err)
	}
	draft, err := srv.store.GetConfigByID(t.Context(), tenantRecord.UUID, stepResponse.ConfigID)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(draft.ConfigTOML, "csp =") {
		t.Errorf("draft config should omit an empty CSP:\n%s", draft.ConfigTOML)
	}
	if !strings.Contains(draft.ConfigTOML, `default_role = ""`) {
		t.Errorf("CSP edit changed the stored empty RBAC default:\n%s", draft.ConfigTOML)
	}
	if err = srv.store.UpdateConfigValidation(t.Context(), draft.ID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatal(err)
	}

	finalize := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantRecord.UUID.String()+"/edit/finalize", map[string]any{
		"base_config_id": config.ID,
		"config_id":      draft.ID,
		"id":             derefStr(tenantRecord.ID),
		"display_name":   derefStr(tenantRecord.DisplayName),
		"cluster_name":   derefStr(tenantRecord.ClusterName),
		"csp":            "",
		"cluster_type":   derefStr(tenantRecord.ClusterType),
	})
	if finalize.Code != http.StatusOK {
		t.Fatalf("config edit finalize got status %d, want %d: %s", finalize.Code, http.StatusOK, finalize.Body.String())
	}
	updated, err := srv.store.GetByUUID(t.Context(), tenantRecord.UUID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.CSP != nil {
		t.Errorf("CSP = %v, want nil", updated.CSP)
	}
}

func seedConfigEditTenant(t *testing.T, store tenantstore.TenantStore, status tenantstore.TenantStatus) (*tenantstore.Tenant, *tenantstore.TenantConfig) {
	t.Helper()
	id := "mock-config-edit"
	displayName := "Mock Config Edit"
	clusterName := "existing-cluster"
	csp := "custom-cloud"
	clusterType := "custom-runtime"
	createdBy := "editor@example.com"
	created, err := store.Create(t.Context(), &tenantstore.Tenant{
		ID:          &id,
		DisplayName: &displayName,
		ClusterName: &clusterName,
		CSP:         &csp,
		ClusterType: &clusterType,
		CreatedBy:   &createdBy,
		Status:      tenantstore.TenantStatusActive,
	})
	if err != nil {
		t.Fatal(err)
	}
	config, err := store.CreateConfig(t.Context(), created.UUID, `datacenter = "existing-cluster"
csp = "custom-cloud"
[rbac]
default_role = ""
`, createdBy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.SetActiveConfig(t.Context(), created.UUID, config.ID); err != nil {
		t.Fatal(err)
	}
	if status != tenantstore.TenantStatusActive {
		if err = store.UpdateStatus(t.Context(), created.UUID, status); err != nil {
			t.Fatal(err)
		}
	}
	return created, config
}

func TestHandleUpdateTenantConfigRequiresActivatableConfig(t *testing.T) {
	t.Run("rejects invalid module configuration", func(t *testing.T) {
		srv := newTestServer(t)
		tenantRecord, activeConfig := seedConfigEditTenant(t, srv.store, tenantstore.TenantStatusActive)
		configTOML := `datacenter = "updated-cluster"
env_color = "#76b900"
temporal_ui_base_url = "http://localhost:8080/namespaces/default/"

[modules.kubernetes]
sync_nodes_interval = "5m"
`
		reqBody, err := json.Marshal(updateTenantConfigRequest{ConfigTOML: configTOML})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPut, "/api/v1/tenant/"+tenantRecord.UUID.String()+"/config", bytes.NewReader(reqBody))
		req.SetPathValue("uuid", tenantRecord.UUID.String())
		rec := httptest.NewRecorder()

		srv.handleUpdateTenantConfig(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "config must have kube config path") {
			t.Errorf("response body %q does not include the module validation error", rec.Body.String())
		}
		got, err := srv.store.GetByUUID(t.Context(), tenantRecord.UUID)
		if err != nil {
			t.Fatal(err)
		}
		if got.ActiveConfigID == nil || *got.ActiveConfigID != activeConfig.ID {
			t.Errorf("active config changed after rejected update: got %v, want %d", got.ActiveConfigID, activeConfig.ID)
		}
		configs, err := srv.store.ListConfigs(t.Context(), tenantRecord.UUID)
		if err != nil {
			t.Fatal(err)
		}
		if len(configs) != 1 {
			t.Errorf("config count = %d, want 1 after rejected update", len(configs))
		}
	})

	t.Run("rejects invalid loader module without onboarding form", func(t *testing.T) {
		srv := newTestServer(t)
		tenantRecord, activeConfig := seedConfigEditTenant(t, srv.store, tenantstore.TenantStatusActive)
		configTOML := `[modules.gcp]
enable_reservation_sub_block_discovery_schedule = true
`
		reqBody, err := json.Marshal(updateTenantConfigRequest{ConfigTOML: configTOML})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPut, "/api/v1/tenant/"+tenantRecord.UUID.String()+"/config", bytes.NewReader(reqBody))
		req.SetPathValue("uuid", tenantRecord.UUID.String())
		rec := httptest.NewRecorder()

		srv.handleUpdateTenantConfig(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "GCP project must be set") {
			t.Errorf("response body %q does not include the module validation error", rec.Body.String())
		}
		got, err := srv.store.GetByUUID(t.Context(), tenantRecord.UUID)
		if err != nil {
			t.Fatal(err)
		}
		if got.ActiveConfigID == nil || *got.ActiveConfigID != activeConfig.ID {
			t.Errorf("active config changed after rejected update: got %v, want %d", got.ActiveConfigID, activeConfig.ID)
		}
	})

	t.Run("returns not found before validating config", func(t *testing.T) {
		srv := newTestServer(t)
		tenantUUID := uuid.New()
		reqBody, err := json.Marshal(updateTenantConfigRequest{ConfigTOML: `[modules.gcp]`})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPut, "/api/v1/tenant/"+tenantUUID.String()+"/config", bytes.NewReader(reqBody))
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()

		srv.handleUpdateTenantConfig(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusNotFound, rec.Body.String())
		}
	})

	t.Run("does not bypass configuring workflow", func(t *testing.T) {
		srv := newTestServer(t)
		tenantUUID := createConfiguringTenant(t, srv, "tenant-direct-update-configuring")
		configTOML := `datacenter = "updated-cluster"
env_color = "#76b900"
temporal_ui_base_url = "http://localhost:8080/namespaces/default/"
`
		reqBody, err := json.Marshal(updateTenantConfigRequest{ConfigTOML: configTOML})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPut, "/api/v1/tenant/"+tenantUUID.String()+"/config", bytes.NewReader(reqBody))
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()

		srv.handleUpdateTenantConfig(rec, req)

		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
		got, err := srv.store.GetByUUID(t.Context(), tenantUUID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != tenantstore.TenantStatusConfiguring || got.ActiveConfigID != nil {
			t.Errorf("configuring tenant changed after rejected update: %+v", got)
		}
		configs, err := srv.store.ListConfigs(t.Context(), tenantUUID)
		if err != nil {
			t.Fatal(err)
		}
		if len(configs) != 0 {
			t.Errorf("config count = %d, want 0 after rejected update", len(configs))
		}
	})
}

func TestConfigEditRequiresActiveTenant(t *testing.T) {
	srv := newTestServer(t)
	tenantRecord, config := seedConfigEditTenant(t, srv.store, tenantstore.TenantStatusSuspended)

	tenantUUID := tenantRecord.UUID.String()
	pageReq := httptest.NewRequest(http.MethodGet, "/onboarding/edit/"+tenantUUID, nil)
	pageReq.SetPathValue("uuid", tenantUUID)
	pageRec := httptest.NewRecorder()
	srv.handleOnboardingEditPage(pageRec, pageReq)
	if pageRec.Code != http.StatusFound {
		t.Errorf("edit page status = %d, want %d", pageRec.Code, http.StatusFound)
	}

	step := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantRecord.UUID.String()+"/edit/config/step", map[string]any{
		"base_config_id":      config.ID,
		"cluster_name":        "existing-cluster",
		"csp":                 "custom-cloud",
		"module_configs_toml": "",
	})
	if step.Code != http.StatusConflict {
		t.Errorf("config step status = %d, want %d: %s", step.Code, http.StatusConflict, step.Body.String())
	}

	finalize := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantRecord.UUID.String()+"/edit/finalize", map[string]any{
		"base_config_id": config.ID,
		"config_id":      config.ID,
		"id":             derefStr(tenantRecord.ID),
		"display_name":   derefStr(tenantRecord.DisplayName),
		"cluster_name":   "existing-cluster",
		"csp":            "custom-cloud",
		"cluster_type":   "custom-runtime",
	})
	if finalize.Code != http.StatusConflict {
		t.Errorf("finalize status = %d, want %d: %s", finalize.Code, http.StatusConflict, finalize.Body.String())
	}
	got, err := srv.store.GetByUUID(t.Context(), tenantRecord.UUID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != tenantstore.TenantStatusSuspended {
		t.Errorf("tenant status = %q, want %q", got.Status, tenantstore.TenantStatusSuspended)
	}
}

func TestConfigEditFinalizeRejectsMetadataMismatch(t *testing.T) {
	srv := newTestServer(t)
	tenantRecord, config := seedConfigEditTenant(t, srv.store, tenantstore.TenantStatusActive)

	finalize := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantRecord.UUID.String()+"/edit/finalize", map[string]any{
		"base_config_id": config.ID,
		"config_id":      config.ID,
		"id":             derefStr(tenantRecord.ID),
		"display_name":   derefStr(tenantRecord.DisplayName),
		"cluster_name":   "different-cluster",
		"csp":            "custom-cloud",
		"cluster_type":   "custom-runtime",
	})
	if finalize.Code != http.StatusConflict {
		t.Fatalf("finalize status = %d, want %d: %s", finalize.Code, http.StatusConflict, finalize.Body.String())
	}
	got, err := srv.store.GetByUUID(t.Context(), tenantRecord.UUID)
	if err != nil {
		t.Fatal(err)
	}
	if derefStr(got.ClusterName) != "existing-cluster" || got.ActiveConfigID == nil || *got.ActiveConfigID != config.ID {
		t.Errorf("tenant changed after metadata mismatch: %+v", got)
	}
}

type configLookupErrorStore struct {
	*tenantstore.MockTenantStore
	err error
}

func (s *configLookupErrorStore) GetConfigByID(context.Context, uuid.UUID, int64) (*tenantstore.TenantConfig, error) {
	return nil, s.err
}

func TestConfigEditStepDistinguishesMissingConfigFromStoreFailure(t *testing.T) {
	baseStore := tenantstore.NewMockTenantStore()
	tenantRecord, config := seedConfigEditTenant(t, baseStore, tenantstore.TenantStatusActive)
	tests := []struct {
		name       string
		err        error
		wantStatus int
	}{
		{name: "missing config", err: tenantstore.ErrConfigNotFound, wantStatus: http.StatusConflict},
		{name: "store failure", err: context.DeadlineExceeded, wantStatus: http.StatusInternalServerError},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			srv := NewServer(slogt.New(t), &configLookupErrorStore{MockTenantStore: baseStore, err: test.err})
			rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantRecord.UUID.String()+"/edit/config/step", map[string]any{
				"base_config_id":      config.ID,
				"cluster_name":        "existing-cluster",
				"csp":                 "custom-cloud",
				"module_configs_toml": "",
			})
			if rec.Code != test.wantStatus {
				t.Errorf("status = %d, want %d: %s", rec.Code, test.wantStatus, rec.Body.String())
			}
		})
	}
}

// TestFinalizeTenant_RequiresValidatedConfig covers both 4xx paths for
// /finalize before the smoke-test runner produces a validated config.
func TestFinalizeTenant_RequiresValidatedConfig(t *testing.T) {
	srv := newTestServer(t)

	t.Run("rejects without any configs", func(t *testing.T) {
		tenantUUID := createConfiguringTenant(t, srv, "tid-finalize-empty")
		rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/finalize", map[string]any{})
		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})

	t.Run("rejects with only pending configs", func(t *testing.T) {
		tenantUUID := createConfiguringTenant(t, srv, "tid-finalize-pending")
		stepCumulativeTOML(t, srv, tenantUUID, "[ssh]\nuser = \"maestro\"\n"+sshDepTOML)
		rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/finalize", map[string]any{})
		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})

	t.Run("rejects when tenant is not configuring", func(t *testing.T) {
		tenantUUID := createConfiguringTenant(t, srv, "tid-finalize-not-configuring")
		if err := srv.store.UpdateStatus(t.Context(), tenantUUID, tenantstore.TenantStatusActive); err != nil {
			t.Fatal(err)
		}
		rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/finalize", map[string]any{})
		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})
}

// TestFinalizeTenant_SucceedsWithValidatedConfig drives the success path by
// directly seeding the latest tenant_configs row with
// validation_status='validated' (the runner's eventual job, deferred to PR
// 5). /finalize must call SetActiveConfig which flips the tenant to active.
//
// In addition to the store-level state, the activated config is round-
// tripped through moduleloader.NewConfigFromTOML and a typed
// GetModuleConfig("ssh", ...) so the test locks in the real contract of
// finalize: the persisted TOML must be loader-compatible. An earlier
// version of /config/step stored the wizard's raw [ssh]-style input
// verbatim, which passed every store assertion but blew up at the loader
// because the loader reads modules from [modules.<name>] tables. The
// loader assertions below are what catch that regression.
func TestFinalizeTenant_SucceedsWithValidatedConfig(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "tid-finalize-ok")
	configID := stepCumulativeTOML(t, srv, tenantUUID, "[ssh]\nuser = \"maestro\"\nuse_ssh_agent = true\n"+sshDepTOML)
	if err := srv.store.UpdateConfigValidation(t.Context(), configID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatalf("seed validated: %v", err)
	}

	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/finalize", map[string]any{})
	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp finalizeTenantResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode finalize response: %v", err)
	}
	if resp.ConfigID != configID {
		t.Errorf("finalize config_id = %d, want %d", resp.ConfigID, configID)
	}
	if resp.Status != string(tenantstore.TenantStatusRegistered) {
		t.Errorf("finalize status surface = %q, want %q", resp.Status, tenantstore.TenantStatusRegistered)
	}

	got, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != tenantstore.TenantStatusActive {
		t.Errorf("after finalize tenant status = %q, want %q", got.Status, tenantstore.TenantStatusActive)
	}
	if got.ActiveConfigID == nil || *got.ActiveConfigID != configID {
		t.Errorf("ActiveConfigID = %v, want %d", got.ActiveConfigID, configID)
	}

	// Load the activated config through the real loader and read the SSH
	// module back out. This is the contract /finalize exists to uphold:
	// after activation, modules.<name>.GetModuleConfig must succeed for
	// every module the wizard accepted in /config/step.
	active, err := srv.store.GetActiveConfig(t.Context(), tenantUUID)
	if err != nil {
		t.Fatalf("GetActiveConfig: %v", err)
	}
	parsed, err := moduleloader.NewConfigFromTOML(active.ConfigTOML)
	if err != nil {
		t.Fatalf("activated config_toml is not loader-parseable: %v\n--- TOML ---\n%s", err, active.ConfigTOML)
	}
	var sshCfg ssh.ModuleConfig
	if err := parsed.GetModuleConfig("ssh", &sshCfg); err != nil {
		t.Fatalf("GetModuleConfig(\"ssh\") on activated config: %v\n--- TOML ---\n%s", err, active.ConfigTOML)
	}
	if sshCfg.User != "maestro" {
		t.Errorf("activated ssh.User = %q, want %q", sshCfg.User, "maestro")
	}
	if !sshCfg.UseSSHAgent {
		t.Errorf("activated ssh.UseSSHAgent = false, want true")
	}
}

// TestDeleteTenant_ConfiguringOnly verifies DELETE /api/v1/tenant/{uuid}
// works only while the tenant is in 'configuring'.
func TestDeleteTenant_ConfiguringOnly(t *testing.T) {
	srv := newTestServer(t)

	t.Run("deletes configuring tenant", func(t *testing.T) {
		tenantUUID := createConfiguringTenant(t, srv, "tid-delete-ok")
		req := httptest.NewRequest(http.MethodDelete, "/api/v1/tenant/"+tenantUUID.String(), nil)
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()
		srv.handleDeleteTenant(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
		}
		// soft-deleted: GetByUUID excludes deleted_at IS NOT NULL.
		if _, err := srv.store.GetByUUID(t.Context(), tenantUUID); err == nil {
			t.Error("expected GetByUUID to fail after delete")
		}
	})

	t.Run("refuses to delete non-configuring", func(t *testing.T) {
		tenantUUID := createConfiguringTenant(t, srv, "tid-delete-finalized")
		if err := srv.store.UpdateStatus(t.Context(), tenantUUID, tenantstore.TenantStatusActive); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodDelete, "/api/v1/tenant/"+tenantUUID.String(), nil)
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()
		srv.handleDeleteTenant(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})
}

// TestWizardMutations_RaceWithFinalize regresses the TOCTOU window where a
// concurrent /finalize transition could land between the wizard handler's
// initial GetByUUID (which reads status='configuring') and the subsequent
// write. The fix is the atomic status-gated store methods: when the
// status no longer matches the caller's expectation, the conditional UPDATE
// affects 0 rows and surfaces ErrTenantStatusChanged → 409.
//
// We simulate the race deterministically with a wrapping store whose
// GetByUUID still reports the tenant as 'configuring' (the stale read the
// handler made first) but whose conditional mutations return
// ErrTenantStatusChanged (the post-flip world the SQL would observe).
func TestWizardMutations_RaceWithFinalize(t *testing.T) {
	racy := &raceFinalizeTenantStore{tenants: map[uuid.UUID]*tenantstore.Tenant{}}
	srv := NewServer(slogt.New(t), racy)
	tid := uuid.New()
	configuring := tenantstore.TenantStatusConfiguring
	idStr := "tid-race"
	racy.tenants[tid] = &tenantstore.Tenant{UUID: tid, ID: &idStr, Status: configuring}

	t.Run("PATCH returns 409 when status flipped between read and write", func(t *testing.T) {
		body := map[string]any{"display_name": "Should Not Apply"}
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPatch, "/api/v1/tenant/"+tid.String(), bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.SetPathValue("uuid", tid.String())
		rec := httptest.NewRecorder()
		srv.handlePatchTenant(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})

	t.Run("DELETE returns 409 when status flipped between read and write", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodDelete, "/api/v1/tenant/"+tid.String(), nil)
		req.SetPathValue("uuid", tid.String())
		rec := httptest.NewRecorder()
		srv.handleDeleteTenant(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})

	t.Run("config step returns 409 when status flipped between read and write", func(t *testing.T) {
		rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tid.String()+"/config/step", map[string]any{
			"module_configs_toml": "[ssh]\nuser = \"maestro\"\n" + sshDepTOML,
		})
		if rec.Code != http.StatusConflict {
			t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})
}

// TestConfiguringTenant_ExcludedFromActiveList is the regression-prevention
// test for the configuring-status audit: a tenant in 'configuring' must not
// be returned when callers filter to 'active' tenants (the pattern the
// module schedule sync uses to fan reconciliation out to live tenants).
func TestConfiguringTenant_ExcludedFromActiveList(t *testing.T) {
	srv := newTestServer(t)
	configuringUUID := createConfiguringTenant(t, srv, "tid-audit-configuring")

	// Create a separate active tenant via the legacy path so the active
	// filter has a positive case to anchor on.
	body := map[string]any{
		"id":           "tid-audit-active",
		"display_name": "Active Tenant",
		"cluster_name": "active-cluster",
		"csp":          "on-prem",
		"cluster_type": "ssh",
		"created_by":   "ops@example.com",
		"module_configs": append([]map[string]any{
			{"module": "ssh", "config": map[string]any{
				"user": "maestro", "use_ssh_agent": true, "allow_insecure_host_key": true,
			}},
		}, sshDepConfigMaps()...),
	}
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create active tenant: %d: %s", rec.Code, rec.Body.String())
	}

	active := tenantstore.TenantStatusActive
	got, err := srv.store.List(t.Context(), &tenantstore.TenantFilter{Status: &active})
	if err != nil {
		t.Fatalf("List(active): %v", err)
	}
	var foundConfiguring bool
	var foundActive bool
	for _, tn := range got {
		if tn.UUID == configuringUUID {
			foundConfiguring = true
		}
		if tn.Status == tenantstore.TenantStatusActive {
			foundActive = true
		}
	}
	if foundConfiguring {
		t.Errorf("List(filter=active) included configuring tenant %s", configuringUUID)
	}
	if !foundActive {
		t.Error("List(filter=active) did not include the active anchor tenant; test setup may be off")
	}
}

// sshDepConfigMaps returns the module_configs JSON entries for ssh's declared
// dependencies (command, noderegistry), so legacy-create fixtures using ssh
// satisfy checkModuleDependencies. See ssh.ModuleConfig.Dependencies.
func sshDepConfigMaps() []map[string]any {
	return []map[string]any{
		{"module": "command", "config": map[string]any{"default_timeout": "30s", "execution_method": "ssh"}},
		{"module": "noderegistry", "config": map[string]any{}},
	}
}

// sshDepTOML is the TOML for ssh's declared dependencies, appended to ssh
// fixtures posted as module_configs_toml.
const sshDepTOML = `
[command]
default_timeout = "30s"
execution_method = "ssh"

[noderegistry]
`

// createConfiguringTenant POSTs a General-step-only body and returns the new
// tenant UUID. Test helper.
func createConfiguringTenant(t *testing.T, srv *Server, id string) uuid.UUID {
	t.Helper()
	body := map[string]any{
		"id":           id,
		"display_name": id + " display name",
		"cluster_name": id + "-cluster",
		"csp":          "on-prem",
		"cluster_type": "ssh",
		"created_by":   "wizard@example.com",
	}
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant", body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("createConfiguringTenant got status %d: %s", rec.Code, rec.Body.String())
	}
	var resp wizardCreateResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode wizard response: %v", err)
	}
	return uuid.MustParse(resp.UUID)
}

// stepCumulativeTOML POSTs one /config/step and returns the new config_id.
func stepCumulativeTOML(t *testing.T, srv *Server, tenantUUID uuid.UUID, toml string) int64 {
	t.Helper()
	rec := postJSON(t, srv, http.MethodPost, "/api/v1/tenant/"+tenantUUID.String()+"/config/step", map[string]any{
		"module_configs_toml": toml,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("stepCumulativeTOML status %d: %s", rec.Code, rec.Body.String())
	}
	var resp configStepResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode step response: %v", err)
	}
	return resp.ConfigID
}

// postJSON sends a JSON request to the onboarding server, dispatching to the
// right handler based on method + URL path. Returns the response recorder.
// Centralizing this means new wizard tests don't reinvent path routing.
func postJSON(t *testing.T, srv *Server, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	dispatchToHandler(srv, rec, req, path)
	return rec
}

// dispatchToHandler is a tiny test-only router that maps method+path to the
// onboarding handler. We can't rely on a real http.ServeMux because tests
// frequently inject failingTenantStore by calling handlers directly; this
// shim mirrors the routes registered by RegisterRoutes so wizard tests can
// call the same paths and exercise the live PathValue extraction.
func dispatchToHandler(srv *Server, rec *httptest.ResponseRecorder, req *http.Request, path string) {
	uuidPathSegment := func(prefix, suffix string) (string, bool) {
		if !strings.HasPrefix(path, prefix) || !strings.HasSuffix(path, suffix) {
			return "", false
		}
		mid := path[len(prefix):]
		if suffix != "" {
			mid = mid[:len(mid)-len(suffix)]
		}
		if mid == "" || strings.Contains(mid, "/") {
			return "", false
		}
		return mid, true
	}

	// smokePathSegments parses create and edit smoke-test paths:
	// /api/v1/tenant/{uuid}/config/{configID}/smoketest...
	// /api/v1/tenant/{uuid}/edit/config/{configID}/smoketest...
	smokePathSegments := func() (tenantUUID, configID, smokeTestID, kind string, ok bool) {
		parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
		if len(parts) < 7 || parts[0] != "api" || parts[1] != "v1" || parts[2] != "tenant" {
			return "", "", "", "", false
		}
		configIdx := 4
		if parts[4] == "edit" {
			configIdx = 5
		}
		if len(parts) < configIdx+3 || parts[configIdx] != "config" || parts[configIdx+2] != "smoketest" {
			return "", "", "", "", false
		}
		tenantUUID = parts[3]
		configID = parts[configIdx+1]
		switch len(parts) - configIdx {
		case 3:
			return tenantUUID, configID, "", "list", true
		case 4:
			switch parts[configIdx+3] {
			case "run", "skip":
				return tenantUUID, configID, "", parts[configIdx+3], true
			}
		case 5:
			if parts[configIdx+4] == "poll" && parts[configIdx+3] != "" {
				return tenantUUID, configID, parts[configIdx+3], "poll", true
			}
		}
		return "", "", "", "", false
	}

	switch {
	case req.Method == http.MethodPost && path == "/api/v1/tenant":
		srv.handleCreateNewTenant(rec, req)
	case req.Method == http.MethodGet:
		if tenantUUID, configID, _, kind, ok := smokePathSegments(); ok && kind == "list" {
			req.SetPathValue("uuid", tenantUUID)
			req.SetPathValue("configID", configID)
			srv.handleListSmokeTests(rec, req)
			return
		}
		http.NotFound(rec, req)
	case req.Method == http.MethodPatch:
		if u, ok := uuidPathSegment("/api/v1/tenant/", ""); ok {
			req.SetPathValue("uuid", u)
			srv.handlePatchTenant(rec, req)
			return
		}
		http.NotFound(rec, req)
	case req.Method == http.MethodDelete:
		if u, ok := uuidPathSegment("/api/v1/tenant/", ""); ok {
			req.SetPathValue("uuid", u)
			srv.handleDeleteTenant(rec, req)
			return
		}
		http.NotFound(rec, req)
	case req.Method == http.MethodPost:
		if u, ok := uuidPathSegment("/api/v1/tenant/", "/edit/config/step"); ok {
			req.SetPathValue("uuid", u)
			srv.handleConfigStep(rec, req)
			return
		}
		if u, ok := uuidPathSegment("/api/v1/tenant/", "/config/step"); ok {
			req.SetPathValue("uuid", u)
			srv.handleConfigStep(rec, req)
			return
		}
		if u, ok := uuidPathSegment("/api/v1/tenant/", "/edit/finalize"); ok {
			req.SetPathValue("uuid", u)
			srv.handleFinalizeTenant(rec, req)
			return
		}
		if u, ok := uuidPathSegment("/api/v1/tenant/", "/finalize"); ok {
			req.SetPathValue("uuid", u)
			srv.handleFinalizeTenant(rec, req)
			return
		}
		if tenantUUID, configID, smokeTestID, kind, ok := smokePathSegments(); ok {
			req.SetPathValue("uuid", tenantUUID)
			req.SetPathValue("configID", configID)
			switch kind {
			case "run":
				srv.handleRunSmokeTests(rec, req)
				return
			case "skip":
				srv.handleSkipSmokeTests(rec, req)
				return
			case "poll":
				req.SetPathValue("smokeTestID", smokeTestID)
				srv.handlePollSmokeTest(rec, req)
				return
			}
		}
		http.NotFound(rec, req)
	default:
		http.NotFound(rec, req)
	}
}

// failingTenantStore implements TenantStore and returns errors where configured.
type failingTenantStore struct {
	errOnCreate          bool
	errOnCreateConfig    bool
	errOnGetActiveConfig bool
	errOnUpdateStatus    bool
	errOnSetActiveConfig bool
}

func (f *failingTenantStore) Create(_ context.Context, tenant *tenantstore.Tenant) (*tenantstore.Tenant, error) {
	if f.errOnCreate {
		return nil, context.DeadlineExceeded
	}
	if tenant.UUID == uuid.Nil {
		tenant.UUID = uuid.New()
	}
	return tenant, nil
}

func (f *failingTenantStore) GetByUUID(_ context.Context, _ uuid.UUID) (*tenantstore.Tenant, error) {
	return nil, tenantstore.ErrTenantNotFound
}

func (f *failingTenantStore) GetByID(_ context.Context, _ string) (*tenantstore.Tenant, error) {
	return nil, tenantstore.ErrTenantNotFound
}

func (f *failingTenantStore) List(_ context.Context, _ *tenantstore.TenantFilter) ([]*tenantstore.Tenant, error) {
	return nil, nil
}

func (f *failingTenantStore) Update(_ context.Context, _ *tenantstore.Tenant) error {
	return nil
}

func (f *failingTenantStore) UpdateIfStatus(_ context.Context, _ *tenantstore.Tenant, _ tenantstore.TenantStatus) error {
	return nil
}

func (f *failingTenantStore) UpdateStatus(_ context.Context, _ uuid.UUID, _ tenantstore.TenantStatus) error {
	if f.errOnUpdateStatus {
		return context.DeadlineExceeded
	}
	return nil
}

func (f *failingTenantStore) Delete(_ context.Context, _ uuid.UUID) error {
	return nil
}

func (f *failingTenantStore) DeleteIfStatus(_ context.Context, _ uuid.UUID, _ tenantstore.TenantStatus) error {
	return nil
}

func (f *failingTenantStore) CreateConfig(_ context.Context, tenantUUID uuid.UUID, configTOML, _ string, _ *string) (*tenantstore.TenantConfig, error) {
	if f.errOnCreateConfig {
		return nil, context.DeadlineExceeded
	}
	return &tenantstore.TenantConfig{ID: 1, TenantUUID: tenantUUID, ConfigTOML: configTOML, Version: 1}, nil
}

func (f *failingTenantStore) CreateConfigIfStatus(ctx context.Context, tenantUUID uuid.UUID, configTOML, createdBy string, changeReason *string, _ tenantstore.TenantStatus) (*tenantstore.TenantConfig, error) {
	return f.CreateConfig(ctx, tenantUUID, configTOML, createdBy, changeReason)
}

func (f *failingTenantStore) GetActiveConfig(_ context.Context, _ uuid.UUID) (*tenantstore.TenantConfig, error) {
	if f.errOnGetActiveConfig {
		return nil, context.DeadlineExceeded
	}
	return nil, tenantstore.ErrConfigNotFound
}

func (f *failingTenantStore) GetConfigByID(_ context.Context, _ uuid.UUID, _ int64) (*tenantstore.TenantConfig, error) {
	return nil, tenantstore.ErrConfigNotFound
}

func (f *failingTenantStore) ListConfigs(_ context.Context, _ uuid.UUID) ([]*tenantstore.TenantConfig, error) {
	return nil, nil
}

func (f *failingTenantStore) SetActiveConfig(_ context.Context, _ uuid.UUID, _ int64) error {
	if f.errOnSetActiveConfig {
		return context.DeadlineExceeded
	}
	return nil
}

func (f *failingTenantStore) FinalizeLatestConfig(_ context.Context, tenantUUID uuid.UUID) (*tenantstore.TenantConfig, error) {
	if f.errOnSetActiveConfig {
		return nil, context.DeadlineExceeded
	}
	return &tenantstore.TenantConfig{ID: 1, TenantUUID: tenantUUID}, nil
}

func (f *failingTenantStore) FinalizeConfigEdit(_ context.Context, tenant *tenantstore.Tenant, _ int64, configID int64, _ *string) (*tenantstore.TenantConfig, error) {
	if f.errOnSetActiveConfig {
		return nil, context.DeadlineExceeded
	}
	return &tenantstore.TenantConfig{ID: configID, TenantUUID: tenant.UUID}, nil
}

func (f *failingTenantStore) UpsertDefaultTenant(_ context.Context, _ uuid.UUID, _ string, _ string) error {
	return nil
}

func (f *failingTenantStore) ListStatusHistory(_ context.Context, _ uuid.UUID) ([]*tenantstore.TenantStatusChange, error) {
	return nil, nil
}

func (f *failingTenantStore) UpdateConfigValidation(_ context.Context, _ int64, _ tenantstore.ConfigValidationStatus, _ *string) error {
	return nil
}

// raceFinalizeTenantStore simulates the TOCTOU race between the wizard's
// pre-write GetByUUID and a concurrent /finalize that flips status to
// active before the write commits. Reads still see the tenant as it was
// snapshotted ('configuring'), but the conditional writes refuse via
// ErrTenantStatusChanged the way the real conditional SQL UPDATE would
// when status no longer matches.
type raceFinalizeTenantStore struct {
	tenants map[uuid.UUID]*tenantstore.Tenant
}

func (r *raceFinalizeTenantStore) Create(_ context.Context, t *tenantstore.Tenant) (*tenantstore.Tenant, error) {
	if t.UUID == uuid.Nil {
		t.UUID = uuid.New()
	}
	r.tenants[t.UUID] = t
	return t, nil
}

func (r *raceFinalizeTenantStore) GetByUUID(_ context.Context, u uuid.UUID) (*tenantstore.Tenant, error) {
	t, ok := r.tenants[u]
	if !ok {
		return nil, tenantstore.ErrTenantNotFound
	}
	return t, nil
}

func (r *raceFinalizeTenantStore) GetByID(_ context.Context, _ string) (*tenantstore.Tenant, error) {
	return nil, tenantstore.ErrTenantNotFound
}

func (r *raceFinalizeTenantStore) List(_ context.Context, _ *tenantstore.TenantFilter) ([]*tenantstore.Tenant, error) {
	return nil, nil
}

func (r *raceFinalizeTenantStore) Update(_ context.Context, _ *tenantstore.Tenant) error { return nil }

func (r *raceFinalizeTenantStore) UpdateIfStatus(_ context.Context, _ *tenantstore.Tenant, _ tenantstore.TenantStatus) error {
	return tenantstore.ErrTenantStatusChanged
}

func (r *raceFinalizeTenantStore) UpdateStatus(_ context.Context, _ uuid.UUID, _ tenantstore.TenantStatus) error {
	return nil
}

func (r *raceFinalizeTenantStore) Delete(_ context.Context, _ uuid.UUID) error { return nil }

func (r *raceFinalizeTenantStore) DeleteIfStatus(_ context.Context, _ uuid.UUID, _ tenantstore.TenantStatus) error {
	return tenantstore.ErrTenantStatusChanged
}

func (r *raceFinalizeTenantStore) CreateConfig(_ context.Context, _ uuid.UUID, _ string, _ string, _ *string) (*tenantstore.TenantConfig, error) {
	return nil, nil
}

func (r *raceFinalizeTenantStore) CreateConfigIfStatus(_ context.Context, _ uuid.UUID, _ string, _ string, _ *string, _ tenantstore.TenantStatus) (*tenantstore.TenantConfig, error) {
	return nil, tenantstore.ErrTenantStatusChanged
}

func (r *raceFinalizeTenantStore) GetActiveConfig(_ context.Context, _ uuid.UUID) (*tenantstore.TenantConfig, error) {
	return nil, tenantstore.ErrConfigNotFound
}

func (r *raceFinalizeTenantStore) GetConfigByID(_ context.Context, _ uuid.UUID, _ int64) (*tenantstore.TenantConfig, error) {
	return nil, tenantstore.ErrConfigNotFound
}

func (r *raceFinalizeTenantStore) ListConfigs(_ context.Context, _ uuid.UUID) ([]*tenantstore.TenantConfig, error) {
	return nil, nil
}

func (r *raceFinalizeTenantStore) SetActiveConfig(_ context.Context, _ uuid.UUID, _ int64) error {
	return nil
}

func (r *raceFinalizeTenantStore) FinalizeLatestConfig(_ context.Context, _ uuid.UUID) (*tenantstore.TenantConfig, error) {
	return nil, tenantstore.ErrTenantStatusChanged
}

func (r *raceFinalizeTenantStore) FinalizeConfigEdit(_ context.Context, _ *tenantstore.Tenant, _ int64, _ int64, _ *string) (*tenantstore.TenantConfig, error) {
	return nil, tenantstore.ErrActiveConfigChanged
}

func (r *raceFinalizeTenantStore) UpdateConfigValidation(_ context.Context, _ int64, _ tenantstore.ConfigValidationStatus, _ *string) error {
	return nil
}

func (r *raceFinalizeTenantStore) ListStatusHistory(_ context.Context, _ uuid.UUID) ([]*tenantstore.TenantStatusChange, error) {
	return nil, nil
}

func (r *raceFinalizeTenantStore) UpsertDefaultTenant(_ context.Context, _ uuid.UUID, _ string, _ string) error {
	return nil
}

// "none" reads like "no access" but is not a role name, so the save paths
// reject it rather than storing a value the loader cannot resolve.
func TestNormalizeRBACConfigRejectsNoneSpelling(t *testing.T) {
	t.Parallel()

	err := normalizeRBACConfig(&tenant.RBACConfig{DefaultRole: "none"}, false)
	if err == nil {
		t.Fatal("default_role \"none\" accepted; it is not a role name")
	}
	if !strings.Contains(err.Error(), rbac.RoleNamesForError) {
		t.Errorf("error %q does not list the accepted role names", err)
	}
}

func TestValidateActivatableTenantConfigIgnoresRetiredArtifacts(t *testing.T) {
	t.Parallel()

	// Retired tables are opaque, so an obsolete field cannot prevent activation.
	const config = `
datacenter = "test"
[modules.artifacts]
cache_ttl = "obsolete-value"
`
	if err := validateActivatableTenantConfig(config); err != nil {
		t.Fatalf("retired module configuration prevented activation: %v", err)
	}
}

// The raw-TOML write path is the one the wizard's normalizeRBACConfig never
// sees, and [rbac] is a top-level table rather than a module, so the module
// validation alongside this check does not look at it. Without this guard a
// misspelled role activates immediately and is ignored at runtime.
func TestValidateActivatableTenantConfigRejectsUnknownRoleNames(t *testing.T) {
	t.Parallel()

	const valid = `
datacenter = "test-dc"

[rbac]
default_role = "no-access"

[[rbac.group_mappings]]
group = "ops"
role = "operator"
`
	if err := validateActivatableTenantConfig(valid); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	tests := []struct {
		name   string
		config string
		want   string
	}{
		{
			name: "unknown default role",
			config: `
datacenter = "test-dc"

[rbac]
default_role = "no-akcess"
`,
			want: `rbac.default_role has unknown role "no-akcess"`,
		},
		{
			name: "unknown role in a group mapping",
			config: `
datacenter = "test-dc"

[[rbac.group_mappings]]
group = "ops"
role = "maintaner"
`,
			want: `rbac.group_mappings group="ops" has unknown role "maintaner"`,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateActivatableTenantConfig(tt.config)
			if err == nil {
				t.Fatal("config with an unknown role name was accepted")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not name the offending entry %q", err, tt.want)
			}
		})
	}
}

// A differently cased role name grants nothing today, so accepting it on
// activation would quietly widen access. The rejection names the spelling the
// author meant so the fix is obvious.
func TestValidateActivatableTenantConfigRejectsMiscasedRoles(t *testing.T) {
	t.Parallel()

	const config = `
datacenter = "test-dc"

[rbac]
default_role = "No-Access"

[[rbac.group_mappings]]
group = "ops"
role = " Operator "
`
	err := validateActivatableTenantConfig(config)
	if err == nil {
		t.Fatal("config with differently cased roles accepted; role lookup is exact so those entries grant nothing")
	}
	if !strings.Contains(err.Error(), rbac.RoleNamesForError) {
		t.Errorf("error %q does not list the accepted role names", err)
	}
}

// The detail page reads role problems straight off the stored TOML, so a
// config that does not decode yields nothing rather than a bogus warning.
func TestRBACProblemsForConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		config *tenantstore.TenantConfig
		want   []string
	}{
		{name: "nil config"},
		{name: "empty TOML", config: &tenantstore.TenantConfig{ConfigTOML: "   "}},
		{name: "undecodable TOML", config: &tenantstore.TenantConfig{ConfigTOML: "not = = toml"}},
		{
			name:   "clean config",
			config: &tenantstore.TenantConfig{ConfigTOML: "[rbac]\ndefault_role = \"viewer\"\n"},
		},
		{
			name: "unknown names reported with a suggestion",
			config: &tenantstore.TenantConfig{ConfigTOML: `
[rbac]
default_role = "Admin"

[[rbac.group_mappings]]
group = "ops"
role = "maintaner"
`},
			want: []string{
				`rbac.group_mappings group="ops" has unknown role "maintaner", so it grants no access`,
				`rbac.default_role has unknown role "Admin", so it grants no access`,
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := rbacProblemsForConfig(tt.config)
			if !slices.Equal(got, tt.want) {
				t.Errorf("rbacProblemsForConfig() = %q, want %q", got, tt.want)
			}
		})
	}
}
