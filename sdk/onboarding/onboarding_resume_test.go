// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboarding

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/smoketeststore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

func TestHandleOnboardingPageResumesLatestConfig(t *testing.T) {
	srv := newTestServer(t)
	id := "resume-configuring"
	displayName := "Resume Configuring"
	clusterName := "resume-cluster"
	csp := "aws"
	clusterType := "ssh"
	createdBy := "resume@nvidia.com"
	tenant, err := srv.store.Create(t.Context(), &tenantstore.Tenant{
		ID:                        &id,
		DisplayName:               &displayName,
		ClusterName:               &clusterName,
		CSP:                       &csp,
		ClusterType:               &clusterType,
		CreatedBy:                 &createdBy,
		OnboardingSelectedModules: []string{"featureflags"},
		Status:                    tenantstore.TenantStatusConfiguring,
	})
	if err != nil {
		t.Fatal(err)
	}
	config, err := srv.store.CreateConfig(t.Context(), tenant.UUID, `
datacenter = "resume-cluster"
csp = "aws"

[modules.featureflags]
use_ambient_featureflags = true
`, createdBy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.store.UpdateConfigValidation(t.Context(), config.ID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/onboarding?resume="+tenant.UUID.String(), nil)
	rec := httptest.NewRecorder()
	srv.handleOnboardingPage(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		`"tenant_uuid":"` + tenant.UUID.String() + `"`,
		`"cluster_name":"resume-cluster"`,
		`"stage":"configure"`,
		`"selected_modules":["featureflags"]`,
		`"config_validation_status":"validated"`,
		`"featureflags":{"use_ambient_featureflags":true}`,
		`"passed":true`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("response missing %q", want)
		}
	}
}

func TestLoadOnboardingResumePreservesUnsavedSelections(t *testing.T) {
	srv := newTestServer(t)
	id := "resume-unsaved-selection"
	displayName := "Unsaved Selection"
	clusterName := "unsaved-cluster"
	tenant, err := srv.store.Create(t.Context(), &tenantstore.Tenant{
		ID:                        &id,
		DisplayName:               &displayName,
		ClusterName:               &clusterName,
		OnboardingSelectedModules: []string{"command", "ssh"},
		Status:                    tenantstore.TenantStatusConfiguring,
	})
	if err != nil {
		t.Fatal(err)
	}

	resume, err := srv.loadOnboardingResume(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}
	if resume.Stage != "configure" {
		t.Errorf("Stage = %q, want configure", resume.Stage)
	}
	want := []string{"command", "ssh"}
	if !slices.Equal(resume.SelectedModules, want) {
		t.Errorf("SelectedModules = %v, want %v", resume.SelectedModules, want)
	}
	if len(resume.Modules) != 0 {
		t.Errorf("Modules = %v, want no saved module configs", resume.Modules)
	}
}

func TestLoadOnboardingResumePendingNoSmokeModuleIsIncomplete(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "resume-pending-no-smoke")
	if _, err := srv.store.CreateConfig(t.Context(), tenantUUID, `
[modules.featureflags]
use_ambient_featureflags = true
`, "resume@nvidia.com", nil); err != nil {
		t.Fatal(err)
	}
	tenant, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	resume, err := srv.loadOnboardingResume(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}
	if resume.ConfigValidationStatus != string(tenantstore.ConfigValidationPending) {
		t.Errorf("ConfigValidationStatus = %q, want pending", resume.ConfigValidationStatus)
	}
	if resume.ModuleState["featureflags"].Passed {
		t.Error("pending featureflags config must not resume as passed")
	}
}

func TestLoadOnboardingResumeKeepsParserOnlyTablesInAdvanced(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "resume-parser-only")
	stepCumulativeTOML(t, srv, tenantUUID, `
[featureflags]
use_ambient_featureflags = true

[`+parserOnlyTestModule+`]
endpoint = "https://broker.example.com"
`)
	tenant, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	resume, err := srv.loadOnboardingResume(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}

	wantAdvanced := "[" + parserOnlyTestModule + "]\nendpoint = \"https://broker.example.com\""
	if resume.AdvancedTOML != wantAdvanced {
		t.Errorf("AdvancedTOML = %q, want %q", resume.AdvancedTOML, wantAdvanced)
	}
	if _, ok := resume.Modules[parserOnlyTestModule]; ok {
		t.Errorf("Modules holds %q, which has no form card", parserOnlyTestModule)
	}
	if slices.Contains(resume.SelectedModules, parserOnlyTestModule) {
		t.Errorf("SelectedModules = %v, want no %q", resume.SelectedModules, parserOnlyTestModule)
	}
	if _, ok := resume.Modules["featureflags"]; !ok {
		t.Errorf("Modules = %v, want featureflags kept for its form card", resume.Modules)
	}
}

// The http form has no auth controls, so its summary sends operators to
// Advanced Config, whose [http.auth.<name>] tables join the form's [http]
// table when the wizard appends them after the form tables. A
// resumed or edited wizard hands a stored profile to the http card, which
// sends it back, so it must not also return in Advanced Config, where its
// table would be defined twice.
func TestLoadOnboardingResumeKeepsHTTPAuthProfilesInTheHTTPCard(t *testing.T) {
	srv := newTestServer(t)
	tenantUUID := createConfiguringTenant(t, srv, "resume-http-auth")
	stepCumulativeTOML(t, srv, tenantUUID, `
[http]
timeout = "30s"

[http.auth.billing]
token_url = "https://auth.example.com/token"
client_id = "billing"
client_secret = "{env:HTTP_BILLING_SECRET}"
`)
	tenant, err := srv.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}

	resume, err := srv.loadOnboardingResume(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}

	if resume.AdvancedTOML != "" {
		t.Errorf("AdvancedTOML = %q, want the profile in the http card only", resume.AdvancedTOML)
	}
	want := map[string]any{
		"timeout": "30s",
		"auth": map[string]any{"billing": map[string]any{
			"token_url":     "https://auth.example.com/token",
			"client_id":     "billing",
			"client_secret": "{env:HTTP_BILLING_SECRET}",
		}},
	}
	if got := resume.Modules["http"]; !reflect.DeepEqual(got, want) {
		t.Errorf("Modules[http] = %v, want %v", got, want)
	}
}

func TestHandleOnboardingPageOldDraftReturnsToGeneral(t *testing.T) {
	srv := newTestServer(t)
	id := "resume-old-draft"
	displayName := "Old Draft"
	createdBy := "resume@nvidia.com"
	tenant, err := srv.store.Create(t.Context(), &tenantstore.Tenant{
		ID:          &id,
		DisplayName: &displayName,
		CreatedBy:   &createdBy,
		Status:      tenantstore.TenantStatusConfiguring,
	})
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/onboarding?resume="+tenant.UUID.String(), nil)
	rec := httptest.NewRecorder()
	srv.handleOnboardingPage(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"stage":"general"`) {
		t.Errorf("response should reopen an incomplete legacy draft on General")
	}
}

func TestHandleOnboardingPageRedirectsNonConfiguringTenant(t *testing.T) {
	srv := newTestServer(t)
	tenant, err := srv.store.Create(t.Context(), &tenantstore.Tenant{Status: tenantstore.TenantStatusActive})
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/onboarding?resume="+tenant.UUID.String(), nil)
	rec := httptest.NewRecorder()
	srv.handleOnboardingPage(rec, req)

	if rec.Code != http.StatusFound {
		t.Fatalf("got status %d, want %d", rec.Code, http.StatusFound)
	}
	if got, want := rec.Header().Get("Location"), "/tenants/"+tenant.UUID.String(); got != want {
		t.Errorf("got Location %q, want %q", got, want)
	}
}

func TestHandleOnboardingPageEditsActiveTenant(t *testing.T) {
	srv := newTestServer(t)
	id := "edit-active"
	displayName := "Edit Active"
	clusterName := "tenant-cluster"
	createdBy := "editor@example.com"
	tenant, err := srv.store.Create(t.Context(), &tenantstore.Tenant{
		ID:                        &id,
		DisplayName:               &displayName,
		ClusterName:               &clusterName,
		CreatedBy:                 &createdBy,
		OnboardingSelectedModules: []string{"featureflags"},
		Status:                    tenantstore.TenantStatusActive,
	})
	if err != nil {
		t.Fatal(err)
	}
	config, err := srv.store.CreateConfig(t.Context(), tenant.UUID, `
datacenter = "config-cluster"
csp = "aws"
env_color = "#123456"
temporal_ui_base_url = "https://temporal.example.com/"

[modules.featureflags]
use_ambient_featureflags = true

[modules.legacy]
token = "preserved"

[modules.legacy.limits]
burst = 2
`, createdBy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = srv.store.SetActiveConfig(t.Context(), tenant.UUID, config.ID); err != nil {
		t.Fatal(err)
	}
	activeTenant, err := srv.store.GetByUUID(t.Context(), tenant.UUID)
	if err != nil {
		t.Fatal(err)
	}
	editData, err := srv.loadOnboardingEdit(t.Context(), activeTenant)
	if err != nil {
		t.Fatal(err)
	}
	if editData.AdvancedTOML != "[legacy]\ntoken = \"preserved\"\n\n[legacy.limits]\nburst = 2" {
		t.Errorf("AdvancedTOML = %q, want legacy module config", editData.AdvancedTOML)
	}

	req := httptest.NewRequest(http.MethodGet, "/onboarding/edit/"+tenant.UUID.String(), nil)
	req.SetPathValue("uuid", tenant.UUID.String())
	rec := httptest.NewRecorder()
	srv.handleOnboardingEditPage(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	for _, want := range []string{
		"Edit Tenant Configuration - edit-active",
		`"editing":true`,
		`"base_config_id":` + strconv.FormatInt(config.ID, 10),
		`"stage":"general"`,
		`"cluster_name":"config-cluster"`,
		`"csp":"aws"`,
		`"featureflags":{"use_ambient_featureflags":true}`,
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("response missing %q", want)
		}
	}
}

func TestHandleOnboardingPageRejectsInvalidOrMissingResumeTenant(t *testing.T) {
	srv := newTestServer(t)
	tests := []struct {
		name       string
		tenantUUID string
		wantStatus int
	}{
		{name: "invalid UUID", tenantUUID: "not-a-uuid", wantStatus: http.StatusBadRequest},
		{name: "missing tenant", tenantUUID: "00000000-0000-0000-0000-000000000001", wantStatus: http.StatusNotFound},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/onboarding?resume="+test.tenantUUID, nil)
			rec := httptest.NewRecorder()
			srv.handleOnboardingPage(rec, req)
			if rec.Code != test.wantStatus {
				t.Errorf("got status %d, want %d", rec.Code, test.wantStatus)
			}
		})
	}
}

func TestLoadOnboardingResumeRestoresPassedSmokeTests(t *testing.T) {
	h := newSmokeTestServerHarness(t)
	registerFakeFormModule(t, "resumecheck")
	registerFakeSmokeTest(t, &fakeInProcessSmokeTest{&fakeSmokeTest{
		id: "resumecheck.passed", moduleName: "resumecheck", displayName: "Resume Check",
	}})
	tenantUUID, configID := createConfiguringTenantForSmoke(t, h, "resumecheck")
	if err := h.store.UpdateConfigValidation(t.Context(), configID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatal(err)
	}
	if err := h.smokeStore.Upsert(t.Context(), smoketeststore.SmokeTestRow{
		TenantUUID: tenantUUID,
		ConfigID:   configID,
		WorkflowID: "resumecheck.passed",
		ModuleName: "resumecheck",
		Status:     string(modules.SmokeTestPassed),
		Message:    "ok",
	}); err != nil {
		t.Fatal(err)
	}
	tenant, err := h.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	resume, err := h.srv.loadOnboardingResume(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}
	state, ok := resume.ModuleState["resumecheck"]
	if !ok {
		t.Fatal("resume state missing resumecheck module")
	}
	if !state.Passed {
		t.Error("resumecheck should retain its passed status")
	}
	if len(state.Results) != 1 || state.Results[0].Status != string(modules.SmokeTestPassed) {
		t.Errorf("resumecheck results = %+v, want one passed result", state.Results)
	}
}

func TestLoadOnboardingResumeNeverRunSmokeTestIsIncomplete(t *testing.T) {
	h := newSmokeTestServerHarness(t)
	registerFakeFormModule(t, "resumenever")
	registerFakeSmokeTest(t, &fakeInProcessSmokeTest{&fakeSmokeTest{
		id: "resumenever.unrun", moduleName: "resumenever", displayName: "Never Run",
	}})
	tenantUUID, configID := createConfiguringTenantForSmoke(t, h, "resumenever")
	if err := h.store.UpdateConfigValidation(t.Context(), configID, tenantstore.ConfigValidationValidated, nil); err != nil {
		t.Fatal(err)
	}
	tenant, err := h.store.GetByUUID(t.Context(), tenantUUID)
	if err != nil {
		t.Fatal(err)
	}
	resume, err := h.srv.loadOnboardingResume(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}
	state := resume.ModuleState["resumenever"]
	if state.Passed {
		t.Error("module with a never_run smoke test must not resume as passed")
	}
	if len(state.Results) != 1 || state.Results[0].Status != neverRunStatus {
		t.Errorf("Results = %+v, want one never_run result", state.Results)
	}
}

func TestTenantsPageLinksConfiguringTenantToOnboarding(t *testing.T) {
	srv := newTestServer(t)
	configuring, err := srv.store.Create(t.Context(), &tenantstore.Tenant{Status: tenantstore.TenantStatusConfiguring})
	if err != nil {
		t.Fatal(err)
	}
	active, err := srv.store.Create(t.Context(), &tenantstore.Tenant{Status: tenantstore.TenantStatusActive})
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/tenants", nil)
	rec := httptest.NewRecorder()
	srv.handleTenantsPage(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `href="/onboarding?resume=`+configuring.UUID.String()+`"`) {
		t.Errorf("configuring tenant does not link to onboarding")
	}
	if !strings.Contains(body, `href="/tenants/`+active.UUID.String()+`"`) {
		t.Errorf("active tenant does not link to its detail page")
	}
}
