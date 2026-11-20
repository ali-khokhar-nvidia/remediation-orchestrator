// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboarding

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/smoketeststore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

func TestTenantsTableLinksRespectTargetTenantAccess(t *testing.T) {
	store := tenantstore.NewMockTenantStore()
	viewerUUID := uuid.New()
	operatorUUID := uuid.New()
	deniedUUID := uuid.New()
	viewerID := "viewer-tenant"
	operatorID := "operator-tenant"
	deniedID := "denied-tenant"

	for tenantUUID, tenantID := range map[uuid.UUID]*string{
		viewerUUID:   &viewerID,
		operatorUUID: &operatorID,
		deniedUUID:   &deniedID,
	} {
		store.Tenants[tenantUUID] = &tenantstore.Tenant{
			UUID:   tenantUUID,
			ID:     tenantID,
			Status: tenantstore.TenantStatusActive,
		}
	}
	store.Configs[viewerUUID] = &tenantstore.TenantConfig{
		TenantUUID: viewerUUID,
		ConfigTOML: `[rbac]
default_role = "no-access"

[[rbac.group_mappings]]
group = "tenant-users"
role = "viewer"
`,
	}
	store.Configs[operatorUUID] = &tenantstore.TenantConfig{
		TenantUUID: operatorUUID,
		ConfigTOML: `[rbac]
default_role = "no-access"

[[rbac.group_mappings]]
group = "tenant-users"
role = "operator"
`,
	}
	store.Configs[deniedUUID] = &tenantstore.TenantConfig{
		TenantUUID: deniedUUID,
		ConfigTOML: `[rbac]
default_role = "no-access"
`,
	}

	server := NewServer(slogt.New(t), store)
	server.authorizer = authz.NewRBACAuthorizer()
	table, err := server.createTenantsTable()
	if err != nil {
		t.Fatalf("createTenantsTable() error = %v", err)
	}

	ctx := token.ContextWithClaims(t.Context(), &token.Claims{
		Email:  "viewer@example.com",
		Groups: []string{"tenant-users"},
	})
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/tenants", nil)
	rendered, err := table.RenderWithRequest(req)
	if err != nil {
		t.Fatalf("RenderWithRequest() error = %v", err)
	}
	body := string(rendered)

	if !strings.Contains(body, `href="/tenants?tenant=`+viewerID+`"`) {
		t.Errorf("table does not contain switch link for viewer tenant %q", viewerID)
	}
	if !strings.Contains(body, `href="/tenants?tenant=`+operatorID+`"`) {
		t.Errorf("table does not contain switch link for readable tenant %q", operatorID)
	}
	if strings.Contains(body, `href="/tenants?tenant=`+deniedID+`"`) {
		t.Errorf("table contains switch link for inaccessible tenant %q", deniedID)
	}

	if strings.Contains(body, `href="/tenants/`+viewerUUID.String()+`"`) {
		t.Errorf("table contains configuration link for viewer-only tenant %q", viewerID)
	}
	if !strings.Contains(body, `href="/tenants/`+operatorUUID.String()+`"`) {
		t.Errorf("table does not contain configuration link for readable tenant %q", operatorID)
	}
	if strings.Contains(body, `href="/tenants/`+deniedUUID.String()+`"`) {
		t.Errorf("table contains configuration link for inaccessible tenant %q", deniedID)
	}
}

func TestTargetTenantAuthorizationInheritsSiteMapping(t *testing.T) {
	store := tenantstore.NewMockTenantStore()
	server := NewServer(slogt.New(t), store)
	server.authorizer = authz.NewRBACAuthorizer("site-admins").WithSiteRoleMapping(
		rbac.NewRoleMapping().Add("ops", rbac.RoleOperator))
	for _, test := range []struct {
		name, config, want string
	}{
		{"inherits site role", "[rbac]\ndefault_role = 'no-access'", "operator"},
		{"tenant denial overrides site role", "[[rbac.group_mappings]]\ngroup = 'ops'\nrole = 'no-access'", "no-access"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tenantUUID := uuid.New()
			record := &tenantstore.Tenant{UUID: tenantUUID, Status: tenantstore.TenantStatusActive}
			store.Configs[tenantUUID] = &tenantstore.TenantConfig{TenantUUID: tenantUUID, ConfigTOML: test.config}
			ctx := token.ContextWithClaims(t.Context(), &token.Claims{Groups: []string{"ops"}})
			ctx = rbac.ContextWithRole(ctx, rbac.RoleAdmin)
			ctx, err := server.targetTenantAuthorizationContextForTenant(ctx, record)
			if err != nil {
				t.Fatal(err)
			}
			if role, ok := rbac.RoleFromContext(ctx); !ok || role.Name != test.want {
				t.Fatalf("target role = %q, present = %v, want %q", role.Name, ok, test.want)
			}
		})
	}
}

// TestLoadSmokeTestResultsForDetail_MergesPersistedAndNeverRun verifies
// the detail-page loader includes a persisted row for one registered
// smoke test and synthesizes never_run for another that has no row yet.
// This is the read shape the detail page's "Smoke tests" card depends on.
func TestLoadSmokeTestResultsForDetail_MergesPersistedAndNeverRun(t *testing.T) {
	h := newSmokeTestServerHarness(t)
	registerFakeSmokeTest(t, &fakeInProcessSmokeTest{&fakeSmokeTest{
		id: "detailmod.ran", moduleName: "detailmod", displayName: "Detail Ran",
	}})
	registerFakeSmokeTest(t, &fakeInProcessSmokeTest{&fakeSmokeTest{
		id: "detailmod.unran", moduleName: "detailmod", displayName: "Detail Unran",
	}})

	tenantUUID, configID := createConfiguringTenantForSmoke(t, h, "detailmod")

	if err := h.smokeStore.Upsert(t.Context(), smoketeststore.SmokeTestRow{
		TenantUUID: tenantUUID, ConfigID: configID, WorkflowID: "detailmod.ran", ModuleName: "detailmod",
		Status: string(modules.SmokeTestPassed), Message: "ok",
	}); err != nil {
		t.Fatalf("seed row: %v", err)
	}

	cfg, err := h.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil || len(cfg) == 0 {
		t.Fatalf("ListConfigs: %v len=%d", err, len(cfg))
	}

	results, err := h.srv.loadSmokeTestResultsForDetail(t.Context(), tenantUUID, cfg[0])
	if err != nil {
		t.Fatalf("loadSmokeTestResultsForDetail: %v", err)
	}

	byID := map[string]smokeTestResultDTO{}
	for _, r := range results {
		byID[r.SmokeTestID] = r
	}
	if r, ok := byID["detailmod.ran"]; !ok || r.Status != string(modules.SmokeTestPassed) {
		t.Errorf("detailmod.ran = %+v, want passed", r)
	}
	if r, ok := byID["detailmod.unran"]; !ok || r.Status != neverRunStatus {
		t.Errorf("detailmod.unran = %+v, want never_run", r)
	}
}

// TestLoadSmokeTestResultsForDetail_NoActiveConfig confirms the loader
// returns nil (no card to render) when the tenant has no active config —
// the wizard's 'configuring' state where /finalize hasn't run yet.
func TestLoadSmokeTestResultsForDetail_NoActiveConfig(t *testing.T) {
	h := newSmokeTestServerHarness(t)

	results, err := h.srv.loadSmokeTestResultsForDetail(t.Context(), [16]byte{}, nil)
	if err != nil {
		t.Fatalf("loadSmokeTestResultsForDetail: %v", err)
	}
	if results != nil {
		t.Errorf("results = %+v, want nil for nil active config", results)
	}
}

// TestLoadSmokeTestResultsForDetail_NoEligibleTests covers a config whose
// modules have no registered smoke tests at all: the loader returns nil
// so the template renders the empty-state copy instead of an empty card.
func TestLoadSmokeTestResultsForDetail_NoEligibleTests(t *testing.T) {
	h := newSmokeTestServerHarness(t)

	tenantUUID, configID := createConfiguringTenantForSmoke(t, h, "no_smoke_tests_registered_module")
	cfg, err := h.store.ListConfigs(t.Context(), tenantUUID)
	if err != nil || len(cfg) == 0 {
		t.Fatalf("ListConfigs: %v", err)
	}

	results, err := h.srv.loadSmokeTestResultsForDetail(t.Context(), tenantUUID, cfg[0])
	if err != nil {
		t.Fatalf("loadSmokeTestResultsForDetail: %v", err)
	}
	if results != nil {
		t.Errorf("results = %+v, want nil for config with no eligible smoke tests", results)
	}
	_ = configID
}

// TestLoadSmokeTestResultsForDetail_NoSmokeStore confirms that a server
// built without WithSmokeTestStore (legacy single-shot callers) returns
// nil results without erroring — the detail page renders without the
// card, matching the pre-card behavior on that detail page.
func TestLoadSmokeTestResultsForDetail_NoSmokeStore(t *testing.T) {
	h := newSmokeTestServerHarness(t)
	bareServer := NewServer(h.srv.logger, h.store) // no smoke options

	cfg := &tenantstore.TenantConfig{ID: 1, ConfigTOML: "[modules.example]\nx = 1\n"}
	results, err := bareServer.loadSmokeTestResultsForDetail(t.Context(), [16]byte{}, cfg)
	if err != nil {
		t.Fatalf("loadSmokeTestResultsForDetail: %v", err)
	}
	if results != nil {
		t.Errorf("results = %+v, want nil when smokeStore is unwired", results)
	}
}

// TestHandleTenantDetailPage_RendersSmokeTestPartial drives the full
// HTTP render path so a missing partial-template registration surfaces
// as a 500 here instead of waiting for production traffic. The earlier
// loader-only tests cover the data shape but never invoked
// html/template.Execute, so a {{template "smoke_test_status"}} lookup
// against an unparsed partial would have slipped through them.
func TestHandleTenantDetailPage_RendersSmokeTestPartial(t *testing.T) {
	h := newSmokeTestServerHarness(t)
	registerFakeSmokeTest(t, &fakeInProcessSmokeTest{&fakeSmokeTest{
		id: "rendermod.check", moduleName: "rendermod", displayName: "Render Mod Check",
	}})

	tenantUUID, configID := createConfiguringTenantForSmoke(t, h, "rendermod")
	if err := h.store.UpdateConfigValidation(t.Context(), configID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatalf("UpdateConfigValidation: %v", err)
	}
	if err := h.store.SetActiveConfig(t.Context(), tenantUUID, configID); err != nil {
		t.Fatalf("SetActiveConfig: %v", err)
	}
	if err := h.smokeStore.Upsert(t.Context(), smoketeststore.SmokeTestRow{
		TenantUUID: tenantUUID, ConfigID: configID, WorkflowID: "rendermod.check", ModuleName: "rendermod",
		Status: string(modules.SmokeTestPassed), Message: "ok",
	}); err != nil {
		t.Fatalf("seed row: %v", err)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tenants/"+tenantUUID.String(), nil)
	req.SetPathValue("uuid", tenantUUID.String())
	req = req.WithContext(rbac.ContextWithScopeChecker(req.Context(), func(_ context.Context, scope string) bool {
		// Site admins authorize every scope in production; this stub covers
		// the detail-page actions exercised here.
		return scope == rbac.ScopeSiteAdmin || scope == rbac.ScopeTenantWrite
	}))
	rec := httptest.NewRecorder()

	h.srv.handleTenantDetailPage(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	body := rec.Body.String()
	// Smoke-test partial output: status badge label and the registered
	// display name both have to appear, or the partial wasn't rendered.
	if !strings.Contains(body, "Render Mod Check") {
		t.Errorf("response missing smoke-test display name; partial may not have rendered")
	}
	if !strings.Contains(body, "Smoke Tests") {
		t.Errorf("response missing Smoke Tests card header")
	}
	if !strings.Contains(body, `id="deactivate-tenant-btn"`) {
		t.Errorf("active tenant detail response missing deactivate action")
	}
	if !strings.Contains(body, `id="config-edit-btn"`) {
		t.Errorf("active tenant detail response missing config edit action")
	}
	if !strings.Contains(body, "window.location.assign(`/onboarding/edit/"+tenantUUID.String()+"`)") {
		t.Errorf("active tenant detail response does not link config editing to onboarding")
	}
	if strings.Contains(body, `id="config-toml-editor"`) {
		t.Error("active tenant detail response still contains the direct TOML editor")
	}
}

func TestHandleTenantDetailPageAuthorizesDeactivateForSiteAdmin(t *testing.T) {
	h := newSmokeTestServerHarness(t)
	tenantUUID, _ := createConfiguringTenantForSmoke(t, h, "targetauth")
	if err := h.store.UpdateStatus(t.Context(), tenantUUID, tenantstore.TenantStatusActive); err != nil {
		t.Fatal(err)
	}
	server := NewServer(h.srv.logger, h.store)
	server.authorizer = authz.NewRBACAuthorizer("site-admins")

	render := func(ctx context.Context) string {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/tenants/"+tenantUUID.String(), nil)
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()
		server.handleTenantDetailPage(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		return rec.Body.String()
	}

	tenantAdminCtx := token.ContextWithClaims(t.Context(), &token.Claims{Groups: []string{"target-admins"}})
	if strings.Contains(render(tenantAdminCtx), `id="deactivate-tenant-btn"`) {
		t.Error("tenant admin response contains deactivate action")
	}

	siteAdminCtx := token.ContextWithClaims(t.Context(), &token.Claims{Groups: []string{"site-admins"}})
	if !strings.Contains(render(siteAdminCtx), `id="deactivate-tenant-btn"`) {
		t.Error("site admin response is missing deactivate action")
	}
}

func TestHandleTenantsPageGatesOnboardOnSiteAdmin(t *testing.T) {
	srv := newTestServer(t)

	render := func(siteAdmin bool) string {
		t.Helper()
		ctx := rbac.ContextWithScopeChecker(t.Context(), func(_ context.Context, scope string) bool {
			return siteAdmin && scope == rbac.ScopeSiteAdmin
		})
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/tenants", nil)
		rec := httptest.NewRecorder()
		srv.handleTenantsPage(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		return rec.Body.String()
	}

	if strings.Contains(render(false), "Onboard Tenant") {
		t.Error("non site admin response contains onboard action")
	}
	if !strings.Contains(render(true), "Onboard Tenant") {
		t.Error("site admin response is missing onboard action")
	}
}

func TestHandleTenantsPageShowsUpdatedAtColumn(t *testing.T) {
	srv := newTestServer(t)
	tenantID := "audit-columns"
	createdBy := "creator@example.com"
	_, err := srv.store.Create(t.Context(), &tenantstore.Tenant{
		ID:        &tenantID,
		Status:    tenantstore.TenantStatusActive,
		CreatedBy: &createdBy,
	})
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tenants", nil)
	rec := httptest.NewRecorder()
	srv.handleTenantsPage(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{"Updated At"} {
		if !strings.Contains(body, want) {
			t.Errorf("response missing %q; body=%s", want, body)
		}
	}
}

func TestHandleTenantDetailPageGatesEditOnTenantWrite(t *testing.T) {
	h := newSmokeTestServerHarness(t)
	tenantUUID, configID := createConfiguringTenantForSmoke(t, h, "editgate")
	if err := h.store.UpdateConfigValidation(t.Context(), configID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatalf("UpdateConfigValidation: %v", err)
	}
	if err := h.store.SetActiveConfig(t.Context(), tenantUUID, configID); err != nil {
		t.Fatalf("SetActiveConfig: %v", err)
	}

	render := func(canWrite bool) string {
		t.Helper()
		ctx := rbac.ContextWithScopeChecker(t.Context(), func(_ context.Context, scope string) bool {
			return canWrite && scope == rbac.ScopeTenantWrite
		})
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/tenants/"+tenantUUID.String(), nil)
		req.SetPathValue("uuid", tenantUUID.String())
		rec := httptest.NewRecorder()
		h.srv.handleTenantDetailPage(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		return rec.Body.String()
	}

	readOnlyBody := render(false)
	if strings.Contains(readOnlyBody, `id="config-edit-btn"`) {
		t.Error("response without tenant:write contains config edit action")
	}
	if strings.Contains(readOnlyBody, `id="config-view"`) {
		t.Error("response without tenant:write contains raw configuration")
	}

	writableBody := render(true)
	if !strings.Contains(writableBody, `id="config-edit-btn"`) {
		t.Error("response with tenant:write is missing config edit action")
	}
	if !strings.Contains(writableBody, `id="config-view"`) {
		t.Error("response with tenant:write is missing raw configuration")
	}
}

// faultySmokeStore wraps a real SmokeTestStore but errors on
// ListForConfig so the detail page's degrade-on-error path can be
// exercised end-to-end without relying on data corruption or DB
// downtime to surface it.
type faultySmokeStore struct {
	smoketeststore.SmokeTestStore
}

func (faultySmokeStore) ListForConfig(_ context.Context, _ string, _ int64) ([]smoketeststore.SmokeTestRow, error) {
	return nil, errors.New("simulated smoke-store outage")
}

// TestHandleTenantDetailPage_DegradesOnSmokeStoreFailure asserts the
// detail page still renders 200 (with the Smoke Tests card showing the
// "results unavailable" marker) when the smoke-test assembly fails.
// Tenant identity, status history, and config tables are still useful
// for diagnosis, so we should never 500 the whole page over a hiccup
// in a secondary surface.
func TestHandleTenantDetailPage_DegradesOnSmokeStoreFailure(t *testing.T) {
	h := newSmokeTestServerHarness(t)
	registerFakeSmokeTest(t, &fakeInProcessSmokeTest{&fakeSmokeTest{
		id: "degrademod.check", moduleName: "degrademod", displayName: "Degrade Check",
	}})

	tenantUUID, configID := createConfiguringTenantForSmoke(t, h, "degrademod")
	if err := h.store.UpdateConfigValidation(t.Context(), configID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatalf("UpdateConfigValidation: %v", err)
	}
	if err := h.store.SetActiveConfig(t.Context(), tenantUUID, configID); err != nil {
		t.Fatalf("SetActiveConfig: %v", err)
	}

	// Rewire the server with a faulty smoke store on top of the real
	// tenant store so loadSmokeTestResultsForDetail will surface an
	// error and the handler will hit the degrade branch.
	bareLogger := h.srv.logger
	srv := NewServer(bareLogger, h.store, WithSmokeTestStore(faultySmokeStore{h.smokeStore}), WithSmokeTestDispatcher(h.dispatcher))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tenants/"+tenantUUID.String(), nil)
	req.SetPathValue("uuid", tenantUUID.String())
	rec := httptest.NewRecorder()

	srv.handleTenantDetailPage(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want 200 (handler should degrade, not 500); body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Smoke-test results unavailable") {
		t.Errorf("response missing the degrade marker; body=%s", body)
	}
	// Surrounding sections must still render — that's the whole point
	// of degrading rather than aborting.
	if !strings.Contains(body, "Tenant Details") {
		t.Errorf("response missing the Tenant Details card; degrade swallowed too much")
	}
}
