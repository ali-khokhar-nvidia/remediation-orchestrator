// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboarding

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/smoketeststore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

//go:embed templates/*
var templateFS embed.FS

const (
	onboardingResumeQueryParam = "resume"
	onboardingEditQueryParam   = "edit"
)

// configEditTenantStore keeps the edit-only mutation out of the shared store
// contract so unrelated consumers do not need to implement it.
type configEditTenantStore interface {
	FinalizeConfigEdit(ctx context.Context, tenant *tenantstore.Tenant, expectedActiveConfigID, configID int64, changeReason *string) (*tenantstore.TenantConfig, error)
}

// Server provides HTTP handlers for tenant onboarding API endpoints.
type Server struct {
	logger               *slog.Logger
	store                tenantstore.TenantStore
	smokeStore           smoketeststore.SmokeTestStore
	dispatcher           SmokeTestWorkflowDispatcher
	authorizer           authz.Authorizer
	tenantConfigDefaults TenantConfigDefaults
}

// ServerOption configures optional Server dependencies. Smoke-test gating
// (PR 5) is the first feature that requires more than the base tenant store,
// and the smoke-test pieces are opt-in so existing callers that only need
// the General-step + /config/step + /finalize lifecycle keep working
// unchanged.
type ServerOption func(*Server)

// WithSmokeTestStore wires the per-(tenant, config, smoke test) result store
// used by /smoketest/run, /poll, and the GET list endpoint.
func WithSmokeTestStore(s smoketeststore.SmokeTestStore) ServerOption {
	return func(srv *Server) { srv.smokeStore = s }
}

// WithSmokeTestDispatcher wires the workflow client used to dispatch and
// poll ScriptSmokeTest invocations. Production passes a Temporal-backed
// implementation; tests pass a stub so the runner can be exercised without a
// live cluster.
func WithSmokeTestDispatcher(d SmokeTestWorkflowDispatcher) ServerOption {
	return func(srv *Server) { srv.dispatcher = d }
}

// WithTenantConfigDefaults makes new tenant configs inherit the running site's
// public top-level UI values when the request does not override them.
func WithTenantConfigDefaults(defaults TenantConfigDefaults) ServerOption {
	return func(srv *Server) { srv.tenantConfigDefaults = defaults }
}

// NewServer creates a new onboarding server.
func NewServer(logger *slog.Logger, store tenantstore.TenantStore, opts ...ServerOption) *Server {
	srv := &Server{
		logger:     logger,
		store:      store,
		authorizer: authz.NewAllowAllAuthorizer(),
	}
	for _, opt := range opts {
		opt(srv)
	}
	return srv
}

// RegisterRoutes registers the tenant onboarding API routes on the given mux.
// enableUI controls whether the onboarding UI page is served at GET /onboarding.
//
// Creating a tenant (wizard + draft APIs) requires site:admin. Editing an
// active tenant's configuration requires tenant:write (RoleAdmin).
func (s *Server) RegisterRoutes(mux *authz.AuthorizedMux, enableUI bool) {
	s.authorizer = mux.Authorizer()
	if enableUI {
		mux.HandleFunc("GET /onboarding", rbac.ScopeSiteAdmin, s.handleOnboardingPage)
		s.registerTargetTenantRoute(mux, "GET /onboarding/edit/{uuid}", rbac.ScopeTenantWrite, s.handleOnboardingEditPage, true)
		mux.HandleFunc("GET /tenants", rbac.ScopeTenantList, s.handleTenantsPage)
		s.registerTargetTenantRoute(mux, "GET /tenants/{uuid}", rbac.ScopeTenantRead, s.handleTenantDetailPage, true)
		s.registerTargetTenantRoute(mux, "GET /tenants/{uuid}/status-history", rbac.ScopeTenantRead, s.handleTenantStatusHistoryTable, false)
		s.registerTargetTenantRoute(mux, "GET /tenants/{uuid}/configs", rbac.ScopeTenantRead, s.handleTenantConfigsTable, false)
		mux.HandleFunc("POST /api/v1/tenant", rbac.ScopeSiteAdmin, s.handleCreateNewTenant)
		mux.HandleFunc("PATCH /api/v1/tenant/{uuid}", rbac.ScopeSiteAdmin, s.handlePatchTenant)
		mux.HandleFunc("DELETE /api/v1/tenant/{uuid}", rbac.ScopeSiteAdmin, s.handleDeleteTenant)
		mux.HandleFunc("POST /api/v1/tenant/{uuid}/config/step", rbac.ScopeSiteAdmin, s.handleConfigStep)
		s.registerTargetTenantRoute(mux, "POST /api/v1/tenant/{uuid}/edit/config/step", rbac.ScopeTenantWrite, s.handleConfigStep, false)
		mux.HandleFunc("POST /api/v1/tenant/{uuid}/finalize", rbac.ScopeSiteAdmin, s.handleFinalizeTenant)
		s.registerTargetTenantRoute(mux, "POST /api/v1/tenant/{uuid}/edit/finalize", rbac.ScopeTenantWrite, s.handleFinalizeTenant, false)
		s.registerTargetTenantRoute(mux, "GET /api/v1/tenant/{uuid}/config", rbac.ScopeTenantWrite, s.handleGetTenantConfig, false)
		s.registerTargetTenantRoute(mux, "PUT /api/v1/tenant/{uuid}/config", rbac.ScopeTenantWrite, s.handleUpdateTenantConfig, false)
		// Smoke-test runner endpoints (PR 5). Registered only when both
		// dependencies are wired; legacy single-shot callers that don't
		// gate on smoke tests can construct a Server without these and
		// the routes simply won't exist.
		if s.smokeStore != nil && s.dispatcher != nil {
			mux.HandleFunc("POST /api/v1/tenant/{uuid}/config/{configID}/smoketest/run", rbac.ScopeSiteAdmin, s.handleRunSmokeTests)
			s.registerTargetTenantRoute(mux, "POST /api/v1/tenant/{uuid}/edit/config/{configID}/smoketest/run", rbac.ScopeTenantWrite, s.handleRunSmokeTests, false)
			mux.HandleFunc("POST /api/v1/tenant/{uuid}/config/{configID}/smoketest/skip", rbac.ScopeSiteAdmin, s.handleSkipSmokeTests)
			mux.HandleFunc("POST /api/v1/tenant/{uuid}/edit/config/{configID}/smoketest/skip", rbac.ScopeSiteAdmin, s.handleSkipSmokeTests)
			mux.HandleFunc("POST /api/v1/tenant/{uuid}/config/{configID}/smoketest/{smokeTestID}/poll", rbac.ScopeSiteAdmin, s.handlePollSmokeTest)
			s.registerTargetTenantRoute(mux, "POST /api/v1/tenant/{uuid}/edit/config/{configID}/smoketest/{smokeTestID}/poll", rbac.ScopeTenantWrite, s.handlePollSmokeTest, false)
			mux.HandleFunc("GET /api/v1/tenant/{uuid}/config/{configID}/smoketest", rbac.ScopeSiteAdmin, s.handleListSmokeTests)
			s.registerTargetTenantRoute(mux, "GET /api/v1/tenant/{uuid}/edit/config/{configID}/smoketest", rbac.ScopeTenantWrite, s.handleListSmokeTests, false)
		}
	}
}

// pageRoute is explicit because API and fragment routes also resolve tenants
// here, and their payloads must not depend on a caller accepting HTML.
func (s *Server) registerTargetTenantRoute(mux *authz.AuthorizedMux, pattern, scope string, handler http.HandlerFunc, pageRoute bool) {
	authorizedHandler := authz.RequireFunc(s.authorizer, scope, handler)
	mux.HandlePublicFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		tenantUUID, err := uuid.Parse(r.PathValue("uuid"))
		if err != nil {
			http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
			return
		}

		ctx, err := s.targetTenantAuthorizationContext(r.Context(), tenantUUID)
		if errors.Is(err, tenantstore.ErrTenantNotFound) {
			if pageRoute {
				htmlutil.WriteNotFound(w, r, "Tenant not found")
			} else {
				http.Error(w, "Tenant not found", http.StatusNotFound)
			}
			return
		}
		if err != nil {
			s.logger.Error("failed to load tenant for authorization", "error", err, "uuid", tenantUUID)
			http.Error(w, "Failed to authorize tenant operation", http.StatusInternalServerError)
			return
		}

		authorizedHandler(w, r.WithContext(ctx))
	})
}

func (s *Server) targetTenantAuthorizationContext(ctx context.Context, tenantUUID uuid.UUID) (context.Context, error) {
	if !s.authorizer.IsEnforced() {
		return ctx, nil
	}

	tenantRecord, err := s.store.GetByUUID(ctx, tenantUUID)
	if err != nil {
		return nil, err
	}
	return s.targetTenantAuthorizationContextForTenant(ctx, tenantRecord)
}

func (s *Server) targetTenantAuthorizationContextForTenant(ctx context.Context, tenantRecord *tenantstore.Tenant) (context.Context, error) {
	if !s.authorizer.IsEnforced() {
		return ctx, nil
	}

	tenantUUID := tenantRecord.UUID
	var configTOML string
	var parsedConfig *tenant.ParsedConfig
	activeConfig, err := s.store.GetActiveConfig(ctx, tenantUUID)
	if err != nil && !errors.Is(err, tenantstore.ErrConfigNotFound) {
		return nil, fmt.Errorf("load active tenant config: %w", err)
	}
	if activeConfig != nil {
		configTOML = activeConfig.ConfigTOML
		parsedConfig = &tenant.ParsedConfig{}
		if _, err := toml.Decode(configTOML, parsedConfig); err != nil {
			return nil, fmt.Errorf("parse active tenant config: %w", err)
		}
	}

	tenantID := ""
	if tenantRecord.ID != nil {
		tenantID = *tenantRecord.ID
	}
	tenantInfo := &tenant.TenantInfo{
		Tenant:       tenantRecord,
		ConfigTOML:   configTOML,
		ParsedConfig: parsedConfig,
	}
	if current := tenant.FromContext(ctx); current != nil {
		if loaded := current.TenantInfos[tenantUUID]; loaded != nil {
			tenantInfo = loaded
		}
	}

	targetContext := &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantInfos:     map[uuid.UUID]*tenant.TenantInfo{tenantUUID: tenantInfo},
		TenantID:        tenantID,
	}
	if current := tenant.FromContext(ctx); current != nil {
		cloned := *current
		targetContext = &cloned
		targetContext.SelectedTenants = []uuid.UUID{tenantUUID}
		targetContext.TenantInfos = map[uuid.UUID]*tenant.TenantInfo{tenantUUID: tenantInfo}
		targetContext.TenantID = tenantID
	}
	ctx = tenant.NewContext(ctx, targetContext)
	role := authz.ResolveRole(ctx, s.authorizer)
	return rbac.ContextWithRole(ctx, role), nil
}

// isWizardEditRoute reports whether r targets the parallel /edit/ wizard API
// surface (as opposed to create/onboarding draft routes).
func isWizardEditRoute(r *http.Request) bool {
	return strings.Contains(r.URL.Path, "/edit/")
}

// handleOnboardingPage renders the create/resume onboarding wizard.
func (s *Server) handleOnboardingPage(w http.ResponseWriter, r *http.Request) {
	if editTenantUUID := strings.TrimSpace(r.URL.Query().Get(onboardingEditQueryParam)); editTenantUUID != "" {
		http.Redirect(w, r, "/onboarding/edit/"+editTenantUUID, http.StatusFound)
		return
	}

	var resume *onboardingResumeData
	resumeTenantUUID := strings.TrimSpace(r.URL.Query().Get(onboardingResumeQueryParam))
	if resumeTenantUUID != "" {
		tenantUUID, err := uuid.Parse(resumeTenantUUID)
		if err != nil {
			http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
			return
		}
		tenant, err := s.store.GetByUUID(r.Context(), tenantUUID)
		if errors.Is(err, tenantstore.ErrTenantNotFound) {
			htmlutil.WriteNotFound(w, r, "Tenant not found")
			return
		}
		if err != nil {
			s.logger.Error("failed to load tenant for onboarding resume", "error", err, "uuid", tenantUUID)
			htmlutil.WriteInternalServerError(w, r, "Failed to load tenant")
			return
		}
		if tenant.Status != tenantstore.TenantStatusConfiguring {
			http.Redirect(w, r, "/tenants/"+tenant.UUID.String(), http.StatusFound)
			return
		}
		resume, err = s.loadOnboardingResume(r.Context(), tenant)
		if err != nil {
			s.logger.Error("failed to load onboarding state", "error", err, "uuid", tenantUUID)
			htmlutil.WriteInternalServerError(w, r, "Failed to load onboarding")
			return
		}
	}

	s.renderOnboardingPage(w, r, resume)
}

// handleOnboardingEditPage renders the edit wizard for an active tenant.
func (s *Server) handleOnboardingEditPage(w http.ResponseWriter, r *http.Request) {
	tenantUUID, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
		return
	}
	tenant, err := s.store.GetByUUID(r.Context(), tenantUUID)
	if errors.Is(err, tenantstore.ErrTenantNotFound) {
		htmlutil.WriteNotFound(w, r, "Tenant not found")
		return
	}
	if err != nil {
		s.logger.Error("failed to load tenant for onboarding edit", "error", err, "uuid", tenantUUID)
		htmlutil.WriteInternalServerError(w, r, "Failed to load tenant")
		return
	}
	if tenant.Status != tenantstore.TenantStatusActive || tenant.ActiveConfigID == nil {
		http.Redirect(w, r, "/tenants/"+tenant.UUID.String(), http.StatusFound)
		return
	}
	resume, err := s.loadOnboardingEdit(r.Context(), tenant)
	if err != nil {
		s.logger.Error("failed to load onboarding edit state", "error", err, "uuid", tenantUUID)
		htmlutil.WriteInternalServerError(w, r, "Failed to load onboarding")
		return
	}
	s.renderOnboardingPage(w, r, resume)
}

func (s *Server) renderOnboardingPage(w http.ResponseWriter, r *http.Request, resume *onboardingResumeData) {
	// Render stages in declared-dependency order: every smoke test the wizard
	// fires for module A needs A's dependencies present in the cumulative TOML,
	// which in turn requires their stages to have run earlier.
	moduleDescriptors := modules.ListModuleConfigDescriptorsTopo()

	// A module with no registered smoke test still needs its filled-in config
	// persisted, so the wizard renders a "Save" affordance instead of "Run
	// Checks" for it. Precompute per module so the template can branch.
	hasSmokeTests := make(map[string]bool, len(moduleDescriptors))
	// validWhenEmpty[name] is true when the module's zero-value config passes
	// Validate(). The wizard uses it to decide membership: a selected module
	// whose default config is valid (e.g. featureflags) is persisted even when
	// the user set no fields, while a module with unmet required fields (e.g.
	// slurm) is omitted until configured so it can't fail the runtime build of
	// an unrelated module's smoke test.
	validWhenEmpty := make(map[string]bool, len(moduleDescriptors))
	for _, d := range moduleDescriptors {
		hasSmokeTests[d.ModuleName] = len(modules.ListSmokeTestsForModule(d.ModuleName)) > 0
		if cfg, err := modules.ParseModuleInput(d.ModuleName, json.RawMessage(`{}`)); err == nil {
			validWhenEmpty[d.ModuleName] = cfg.Validate() == nil
		}
	}

	htmlutil.RenderTemplate(r.Context(), templateFS, "templates/onboarding.html", w, htmlutil.MapPage{
		"Title":                "Tenant Onboarding",
		"ContentLayoutType":    "None",
		"CreatedBy":            auth.UserIDFromContext(r.Context()),
		"Modules":              moduleDescriptors,
		"ModuleHasSmokeTests":  hasSmokeTests,
		"ModuleValidWhenEmpty": validWhenEmpty,
		"CSPSuggestions":       builtInCSPSuggestions,
		"Resume":               resume,
	})
}

type cspSuggestion struct {
	Value string
	Label string
}

var builtInCSPSuggestions = []cspSuggestion{
	{Value: "aws", Label: "AWS"},
	{Value: "azure", Label: "Azure"},
	{Value: "gcp", Label: "GCP"},
	{Value: "oci", Label: "OCI"},
	{Value: "on-prem", Label: "On-Premises"},
}

// createNewTenantRequest is the JSON request for POST /api/v1/tenant
// (CreateNewTenant). Required top-level fields identify the tenant; csp and
// cluster_type are optional hints. Either module_configs (JSON array) or
// module_configs_toml (TOML string, one top-level table per module) must
// describe the selected module config(s).
type createNewTenantRequest struct {
	ID                  string              `json:"id"`                               // Readable identifier (e.g. "pdx-prod")
	DisplayName         string              `json:"display_name"`                     // Tenant display name
	ClusterName         string              `json:"cluster_name"`                     // Cluster name
	CSP                 string              `json:"csp"`                              // Optional cloud service provider hint
	ClusterType         string              `json:"cluster_type"`                     // Optional module-selection hint, e.g. "slurm", "kubernetes", "ssh"
	EnvColor            string              `json:"env_color,omitempty"`              // Top-level env_color; falls back to the site value when empty
	TemporalUIBaseURL   string              `json:"temporal_ui_base_url,omitempty"`   // Top-level temporal_ui_base_url; falls back to the site value when empty
	WorkflowLogsBaseURL string              `json:"workflow_logs_base_url,omitempty"` // Top-level workflow_logs_base_url; falls back to the site value when empty
	RBAC                *tenant.RBACConfig  `json:"rbac,omitempty"`
	Secrets             map[string]string   `json:"secrets,omitempty"`
	ModuleConfigs       []moduleConfigInput `json:"module_configs"`                // Module configs; include one entry per module (e.g. module "ssh" with ssh config for cluster_type ssh).
	ModuleConfigsTOML   string              `json:"module_configs_toml,omitempty"` // Optional TOML form of module configs; each top-level table becomes a module entry. Set this or module_configs, not both.
	ValidateOnly        bool                `json:"validate_only,omitempty"`       // If true, the handler only validates module_configs / module_configs_toml and returns a validation result without persisting anything. Other fields are not required in this mode.
	PreserveAdvanced    bool                `json:"preserve_advanced_modules,omitempty"`
}

// moduleConfigInput is one entry in the module_configs array.
// Module identifies the module; Config holds the module-specific JSON payload.
type moduleConfigInput struct {
	Module string          `json:"module"` // "ssh", "slurm", "kubernetes", etc.
	Config json.RawMessage `json:"config"` // module-specific payload

	// tomlConfig is set only for module_configs_toml input. Keeping the table
	// body lets converter decode duration strings and other TOML-native values
	// directly into the registered config type instead of lossy JSON bridging.
	tomlConfig *string
}

// opaqueModuleConfig lets edit mode retain runtime module tables that the
// onboarding registry does not own.
type opaqueModuleConfig map[string]any

func (opaqueModuleConfig) Validate() error { return nil }

// converter dispatches to the registered parser for this module.
func (m *moduleConfigInput) converter() (modules.ModuleConfig, error) {
	if m == nil {
		return nil, fmt.Errorf("nil module config input")
	}
	if m.tomlConfig != nil {
		return modules.ParseModuleTOMLInput(strings.TrimSpace(m.Module), *m.tomlConfig)
	}
	return modules.ParseModuleInput(strings.TrimSpace(m.Module), m.Config)
}

func (m *moduleConfigInput) opaqueConverter() (modules.ModuleConfig, error) {
	if m == nil {
		return nil, errors.New("nil module config input")
	}
	config := opaqueModuleConfig{}
	if m.tomlConfig != nil {
		if strings.TrimSpace(*m.tomlConfig) == "" {
			return config, nil
		}
		if _, err := toml.Decode(*m.tomlConfig, &config); err != nil {
			return nil, fmt.Errorf("decode advanced module %s from TOML: %w", strings.TrimSpace(m.Module), err)
		}
		return config, nil
	}
	if len(m.Config) == 0 {
		return config, nil
	}
	if err := json.Unmarshal(m.Config, &config); err != nil {
		return nil, fmt.Errorf("decode advanced module %s from JSON: %w", strings.TrimSpace(m.Module), err)
	}
	return config, nil
}

// moduleConfigsFromRequest converts each module_configs entry into a moduleConfigEntry
// by dispatching to the registered module parser, or to the family config of a
// member such as bcm_primary. Other unregistered names are rejected.
// ModuleConfigsTOML, when set, is parsed in place of ModuleConfigs, and a
// request that sets both is rejected.
// Modules that declare dependencies via DependencyDeclarer must have those
// dependencies present in the request; otherwise an error is returned so that
// non-UI clients (TOML, raw API) cannot bypass the rule.
func moduleConfigsFromRequest(req *createNewTenantRequest) ([]moduleConfigEntry, error) {
	return moduleConfigsFromRequestMode(req, false)
}

func moduleConfigsFromEditRequest(req *createNewTenantRequest) ([]moduleConfigEntry, error) {
	return moduleConfigsFromRequestMode(req, true)
}

func moduleConfigsFromRequestMode(req *createNewTenantRequest, preserveAdvanced bool) ([]moduleConfigEntry, error) {
	if req == nil {
		return nil, fmt.Errorf("request is required")
	}
	if strings.TrimSpace(req.ModuleConfigsTOML) != "" {
		if len(req.ModuleConfigs) > 0 {
			return nil, errors.New("set module_configs or module_configs_toml, not both")
		}
		inputs, err := parseModuleConfigsTOML(req.ModuleConfigsTOML)
		if err != nil {
			return nil, err
		}
		req.ModuleConfigs = inputs
	}
	var entries []moduleConfigEntry
	for _, m := range req.ModuleConfigs {
		name := strings.TrimSpace(m.Module)
		if name == "" {
			return nil, errors.New("each module_configs entry must have a non-empty module name")
		}
		_, hasForm := modules.GetModuleConfigDescriptor(name)
		var cfg modules.ModuleConfig
		var err error
		if preserveAdvanced && !hasForm {
			cfg, err = m.opaqueConverter()
		} else {
			cfg, err = m.converter()
		}
		if err != nil {
			return nil, fmt.Errorf("module_configs entry %q: %w", name, err)
		}
		// Validate configs for modules with no smoke test that the caller
		// actually supplied values for. Modules that register a smoke test are
		// validated when that test dispatches and builds the runtime; a module
		// with no smoke test never is, so a partial config (e.g. Kubernetes)
		// would otherwise parse cleanly, get marked "Saved", and only fail when
		// the activated config is loaded at runtime. Skip the empty `{}` the
		// wizard sends for a default/dependency module so the incremental flow
		// is not rejected before the user fills it in. Only a form card gets
		// that `{}`, so a table without a form, such as bcm_primary from
		// Advanced Config, is validated even when empty.
		if (hasConfigContent(m.Config) || !hasForm) && len(modules.ListSmokeTestsForModule(name)) == 0 {
			if err := cfg.Validate(); err != nil {
				return nil, fmt.Errorf("module_configs entry %q: %w", name, err)
			}
		}
		entries = append(entries, moduleConfigEntry{
			Name:   name,
			Config: cfg,
		})
	}
	if err := checkModuleDependencies(entries); err != nil {
		return nil, err
	}
	return entries, nil
}

// hasConfigContent reports whether raw is a JSON object with at least one key.
// Used to skip validation of modules sent at their defaults (`{}`) while still
// validating any module the caller put values into.
func hasConfigContent(raw json.RawMessage) bool {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return false
	}
	return len(m) > 0
}

// checkModuleDependencies verifies that every module in entries also has each
// of its declared dependencies present. The error message lists each missing
// dependency along with the module that requires it so callers can fix the
// request in one shot.
func checkModuleDependencies(entries []moduleConfigEntry) error {
	if len(entries) == 0 {
		return nil
	}
	present := make(map[string]bool, len(entries))
	for _, e := range entries {
		present[e.Name] = true
	}
	var missing []string
	seen := map[string]bool{}
	for _, e := range entries {
		cfg := e.Config
		dep, ok := cfg.(modules.DependencyDeclarer)
		if !ok {
			continue
		}
		for _, depName := range dep.Dependencies() {
			depName = strings.TrimSpace(depName)
			if depName == "" || present[depName] {
				continue
			}
			key := e.Name + "->" + depName
			if seen[key] {
				continue
			}
			seen[key] = true
			missing = append(missing, fmt.Sprintf("module %q requires %q", e.Name, depName))
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("missing module dependencies: %s", strings.Join(missing, "; "))
}

// parseModuleConfigsTOML decodes a TOML document where each top-level table is a module config
// (e.g. `[ssh]\nuser = "maestro"`) and returns the equivalent moduleConfigInput entries. Top-level
// keys whose values are not tables are rejected. Entries are returned in the order the tables
// appear in the TOML document so that downstream encoding is deterministic.
func parseModuleConfigsTOML(src string) ([]moduleConfigInput, error) {
	var parsed map[string]any
	meta, err := toml.Decode(src, &parsed)
	if err != nil {
		return nil, fmt.Errorf("invalid module_configs_toml: %w", err)
	}
	// A full tenant config header would be wrapped in another [modules] table.
	if _, ok := parsed["modules"].(map[string]any); ok {
		return nil, errors.New("module_configs_toml: omit the modules prefix; use [monitor] instead of [modules.monitor]")
	}
	seen := map[string]bool{}
	var inputs []moduleConfigInput
	for _, key := range meta.Keys() {
		if len(key) == 0 {
			continue
		}
		// A single toml.Key holds the full dotted path; we only want each distinct top-level name once.
		name := key[0]
		if seen[name] {
			continue
		}
		seen[name] = true
		val, ok := parsed[name]
		if !ok {
			continue
		}
		tbl, ok := val.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("module_configs_toml: top-level key %q must be a table (e.g. [%s])", name, name)
		}
		raw, err := json.Marshal(tbl)
		if err != nil {
			return nil, fmt.Errorf("module_configs_toml: encode %q: %w", name, err)
		}
		var body bytes.Buffer
		encoder := toml.NewEncoder(&body)
		encoder.Indent = ""
		if err := encoder.Encode(tbl); err != nil {
			return nil, fmt.Errorf("module_configs_toml: encode TOML table %q: %w", name, err)
		}
		tomlConfig := strings.TrimSpace(body.String())
		inputs = append(inputs, moduleConfigInput{Module: name, Config: raw, tomlConfig: &tomlConfig})
	}
	return inputs, nil
}

func validateActivatableModuleConfigs(entries []moduleConfigEntry) error {
	for _, entry := range entries {
		if entry.Config == nil {
			continue
		}
		if err := entry.Config.Validate(); err != nil {
			return fmt.Errorf("module config %q: %w", entry.Name, err)
		}
	}
	return nil
}

// Validate checks the tenant ID and required fields, trims non-ID request strings in place, and returns an error suitable for HTTP 400 responses.
func (req *createNewTenantRequest) Validate() error {
	if err := tenant.ValidateID(req.ID); err != nil {
		return err
	}
	if strings.TrimSpace(req.DisplayName) == "" {
		return errors.New("display_name is required")
	}
	req.DisplayName = strings.TrimSpace(req.DisplayName)
	if strings.TrimSpace(req.ClusterName) == "" {
		return errors.New("cluster_name is required")
	}
	req.ClusterName = strings.TrimSpace(req.ClusterName)
	req.CSP = strings.TrimSpace(req.CSP)
	req.ClusterType = strings.TrimSpace(req.ClusterType)
	if err := normalizeRBACConfig(req.RBAC); err != nil {
		return err
	}
	if err := normalizeSecretsConfig(req.Secrets); err != nil {
		return err
	}
	return nil
}

func optionalStringPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// tenantResponse is the JSON response for the create tenant API.
type tenantResponse struct {
	UUID        string `json:"uuid"`
	Type        string `json:"type"`
	ID          string `json:"id"`
	DisplayName string `json:"display_name"`
	Status      string `json:"status"`
}

// validateOnlyResponse is returned when the create tenant request is invoked with validate_only=true.
// Valid indicates whether the supplied module configs parse cleanly; Modules lists the resolved
// module names so the UI can surface them.
type validateOnlyResponse struct {
	Valid   bool     `json:"valid"`
	Error   string   `json:"error,omitempty"`
	Modules []string `json:"modules,omitempty"`
}

// hasModuleConfigsInRequest returns true if the request carries module
// configuration (legacy single-shot path) and false if it contains only
// General-step fields (wizard path).
func hasModuleConfigsInRequest(req *createNewTenantRequest) bool {
	if req == nil {
		return false
	}
	if strings.TrimSpace(req.ModuleConfigsTOML) != "" {
		return true
	}
	return len(req.ModuleConfigs) > 0
}

// wizardCreateResponse is the JSON response for the wizard-flavored POST
// /api/v1/tenant which only collects General-step fields and parks the new
// tenant in TenantStatusConfiguring with no active config.
type wizardCreateResponse struct {
	// UUID matches the legacy tenantResponse.UUID JSON tag so the
	// onboarding form's redirect (which reads result.uuid) works for both
	// create paths.
	UUID   string `json:"uuid"`
	Status string `json:"status"`
}

// handleCreateNewTenant dispatches POST /api/v1/tenant based on the request
// body shape:
//
//   - validate_only=true → schema-only validation pass on module_configs /
//     module_configs_toml; nothing is persisted.
//   - module_configs[*] OR module_configs_toml present → legacy single-shot
//     create. Persists the tenant, generates the config TOML, stores +
//     activates it, and returns the existing tenantResponse with
//     status="registered". Programmatic / TOML-only clients use this path
//     and it is preserved end to end.
//   - Otherwise → wizard create. Persists the tenant in
//     TenantStatusConfiguring with no active config and returns the new
//     UUID. The onboarding wizard then accumulates module config via
//     /config/step and flips status via /finalize.
//
// The wizard / legacy discriminator is the presence of module_configs or
// module_configs_toml. The companion endpoints (PATCH /tenant/{uuid},
// /config/step, /finalize, DELETE) only operate on tenants in the
// configuring state; everything else is rejected with 409.
//
// @Summary Create New Tenant
// @Description Creates a new tenant. When called without module_configs/module_configs_toml the tenant is parked in 'configuring' for the onboarding wizard; when called with them the legacy single-shot create path is taken and the tenant is registered immediately. If `validate_only` is true the handler returns a 200 validation result without persisting anything.
// @Tags Tenant
// @Accept json
// @Produce json
// @Param request body createNewTenantRequest true "Request body"
// @Success 201 {object} tenantResponse "Legacy: tenant created and activated"
// @Success 201 {object} wizardCreateResponse "Wizard: tenant created in 'configuring'"
// @Success 200 {object} validateOnlyResponse "validate_only=true result"
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/tenant [post]
func (s *Server) handleCreateNewTenant(w http.ResponseWriter, r *http.Request) {
	var req createNewTenantRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	if req.ValidateOnly {
		s.writeValidateOnlyResponse(w, &req)
		return
	}

	if hasModuleConfigsInRequest(&req) {
		s.handleLegacyCreateTenant(w, r, &req)
		return
	}

	s.handleWizardCreateTenant(w, r, &req)
}

// handleLegacyCreateTenant preserves the pre-wizard behavior of POST
// /api/v1/tenant for programmatic and TOML-only clients. The flow is
// intentionally unchanged from the original handler so existing callers
// (raw API, scripted tenants) keep working without modification while the
// wizard moves to the multi-step path.
func (s *Server) handleLegacyCreateTenant(w http.ResponseWriter, r *http.Request, req *createNewTenantRequest) {
	ctx := r.Context()
	createdBy := strings.TrimSpace(auth.UserIDFromContext(ctx))

	if err := req.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	moduleConfigs, err := moduleConfigsFromRequest(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err = validateActivatableModuleConfigs(moduleConfigs); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	configTOML, err := generateTenantConfigWithDefaults(req, moduleConfigs, s.tenantConfigDefaults)
	if err != nil {
		s.logger.Error("failed to generate tenant config", "error", err)
		http.Error(w, "Failed to generate configuration", http.StatusInternalServerError)
		return
	}

	tenant := &tenantstore.Tenant{
		ID:          &req.ID,
		DisplayName: &req.DisplayName,
		ClusterName: &req.ClusterName,
		CSP:         optionalStringPtr(req.CSP),
		ClusterType: optionalStringPtr(req.ClusterType),
		Status:      tenantstore.TenantStatusCreating,
		CreatedBy:   optionalStringPtr(createdBy),
	}
	tenantUUID, err := s.store.Create(ctx, tenant)
	if err != nil {
		s.logger.Error("failed to create tenant", "error", err, "tenant_id", req.ID)
		http.Error(w, "Failed to complete onboarding", http.StatusInternalServerError)
		return
	}

	tenantUUIDStr := tenantUUID.UUID.String()

	initialConfig, err := s.store.CreateConfig(ctx, tenantUUID.UUID, configTOML, createdBy, nil)
	if err != nil {
		s.logger.Error("failed to create tenant config", "error", err, "tenant_uuid", tenantUUID)
		if updateErr := s.store.UpdateStatus(ctx, tenantUUID.UUID, tenantstore.TenantStatusErrorCreate); updateErr != nil {
			s.logger.Error("failed to update tenant status to error_create", "error", updateErr, "tenant_uuid", tenantUUID)
		}
		http.Error(w, "Failed to save configuration", http.StatusInternalServerError)
		return
	}

	if err = s.store.SetActiveConfig(ctx, tenantUUID.UUID, initialConfig.ID); err != nil {
		s.logger.Error("failed to set active config", "error", err, "tenant_uuid", tenantUUID, "config_id", initialConfig.ID)
		if updateErr := s.store.UpdateStatus(ctx, tenantUUID.UUID, tenantstore.TenantStatusErrorCreate); updateErr != nil {
			s.logger.Error("failed to update tenant status to error_create", "error", updateErr, "tenant_uuid", tenantUUID)
		}
		http.Error(w, "Failed to activate configuration", http.StatusInternalServerError)
		return
	}

	resp := tenantResponse{
		UUID:   tenantUUIDStr,
		Status: string(tenantstore.TenantStatusRegistered),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(resp)
}

// handleWizardCreateTenant creates a tenant in TenantStatusConfiguring with no
// active config. The wizard subsequently calls /config/step (cumulative
// module TOML) and eventually /finalize to flip status to active.
//
// The wizard path validates the same required General-step fields the legacy
// path does so the row is well formed even before any module config exists.
// csp and cluster_type are optional hints.
func (s *Server) handleWizardCreateTenant(w http.ResponseWriter, r *http.Request, req *createNewTenantRequest) {
	ctx := r.Context()
	createdBy := strings.TrimSpace(auth.UserIDFromContext(ctx))

	if err := req.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	tenant := &tenantstore.Tenant{
		ID:          &req.ID,
		DisplayName: &req.DisplayName,
		ClusterName: &req.ClusterName,
		CSP:         optionalStringPtr(req.CSP),
		ClusterType: optionalStringPtr(req.ClusterType),
		Status:      tenantstore.TenantStatusConfiguring,
		CreatedBy:   optionalStringPtr(createdBy),
	}
	created, err := s.store.Create(ctx, tenant)
	if err != nil {
		s.logger.Error("failed to create configuring tenant", "error", err, "tenant_id", req.ID)
		http.Error(w, "Failed to create tenant", http.StatusInternalServerError)
		return
	}

	resp := wizardCreateResponse{
		UUID:   created.UUID.String(),
		Status: string(tenantstore.TenantStatusConfiguring),
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(resp)
}

// writeValidateOnlyResponse runs the module_configs/TOML parsing pipeline and emits a validation
// result. It does not require the rest of the tenant fields so the UI can call it while the user
// is still filling in the form. Empty module config input is treated as valid.
func (s *Server) writeValidateOnlyResponse(w http.ResponseWriter, req *createNewTenantRequest) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)

	if strings.TrimSpace(req.ModuleConfigsTOML) == "" && len(req.ModuleConfigs) == 0 {
		_ = enc.Encode(validateOnlyResponse{Valid: true})
		return
	}

	var entries []moduleConfigEntry
	var err error
	if req.PreserveAdvanced {
		entries, err = moduleConfigsFromEditRequest(req)
	} else {
		entries, err = moduleConfigsFromRequest(req)
	}
	if err != nil {
		_ = enc.Encode(validateOnlyResponse{Valid: false, Error: err.Error()})
		return
	}

	modules := make([]string, 0, len(entries))
	for _, e := range entries {
		modules = append(modules, e.Name)
	}
	_ = enc.Encode(validateOnlyResponse{Valid: true, Modules: modules})
}

type updateTenantConfigRequest struct {
	ConfigTOML   string `json:"config_toml"`
	ChangeReason string `json:"change_reason"`
}

type getTenantConfigResponse struct {
	ConfigTOML string `json:"config_toml"`
	Version    int    `json:"version"`
}

type updateTenantConfigResponse struct {
	Version          int    `json:"version"`
	ValidationStatus string `json:"validation_status"`
}

// @Summary Get Tenant Config
// @Description Returns the active configuration for a tenant.
// @Tags Tenant
// @Produce json
// @Param uuid path string true "Tenant UUID"
// @Success 200 {object} getTenantConfigResponse "Active tenant configuration"
// @Failure 400 {string} string "Bad Request - invalid UUID"
// @Failure 404 {string} string "Not Found - tenant or active configuration does not exist"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/tenant/{uuid}/config [get]
func (s *Server) handleGetTenantConfig(w http.ResponseWriter, r *http.Request) {
	tenantUUID, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
		return
	}

	config, err := s.store.GetActiveConfig(r.Context(), tenantUUID)
	if errors.Is(err, tenantstore.ErrConfigNotFound) {
		http.Error(w, "Active configuration not found", http.StatusNotFound)
		return
	}
	if err != nil {
		s.logger.Error("failed to get active tenant config", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to load active configuration", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(getTenantConfigResponse{
		ConfigTOML: config.ConfigTOML,
		Version:    config.Version,
	})
}

// handleUpdateTenantConfig creates a new config version for an existing
// tenant and sets it as active.
//
// Relationship to the onboarding wizard (POST /config/step + POST /finalize):
// this endpoint is the post-onboarding "edit a live tenant's config" path,
// not part of the wizard lifecycle. It is intended for tenants that have
// already moved past 'configuring', where the operator is owning the change
// directly — the new config row is created and immediately stamped active
// without going through the wizard's smoke-test gate (the runner that
// produces validation_status='validated'). The wizard's /config/step +
// /finalize pair covers the inverse case (new tenant, gated activation).
//
// @Summary Update Tenant Config
// @Description Creates a new versioned config for a tenant and sets it as the active config. The TOML and configured modules are validated before saving.
// @Tags Tenant
// @Accept json
// @Produce json
// @Param uuid path string true "Tenant UUID"
// @Param request body updateTenantConfigRequest true "Request body with config_toml (required) and optional change_reason"
// @Success 200 {object} updateTenantConfigResponse "Config version created and activated"
// @Failure 400 {string} string "Bad Request - invalid UUID, empty config, TOML, or module configuration"
// @Failure 404 {string} string "Not Found - tenant does not exist"
// @Failure 409 {string} string "Conflict - tenant is still configuring"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/tenant/{uuid}/config [put]
func (s *Server) handleUpdateTenantConfig(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantUUID, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
		return
	}

	var req updateTenantConfigRequest
	err = json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	if strings.TrimSpace(req.ConfigTOML) == "" {
		http.Error(w, "config_toml is required", http.StatusBadRequest)
		return
	}

	existing, err := s.store.GetByUUID(ctx, tenantUUID)
	if errors.Is(err, tenantstore.ErrTenantNotFound) {
		http.Error(w, "Tenant not found", http.StatusNotFound)
		return
	} else if err != nil {
		s.logger.Error("failed to get tenant", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to load tenant", http.StatusInternalServerError)
		return
	}
	if existing.Status == tenantstore.TenantStatusConfiguring {
		http.Error(w, "direct config updates are not allowed while tenant is 'configuring'", http.StatusConflict)
		return
	}

	if err = validateActivatableTenantConfig(req.ConfigTOML); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	createdBy := auth.UserIDFromContext(ctx)

	var changeReason *string
	if strings.TrimSpace(req.ChangeReason) != "" {
		trimmed := strings.TrimSpace(req.ChangeReason)
		changeReason = &trimmed
	}

	config, err := s.store.CreateConfig(ctx, tenantUUID, req.ConfigTOML, createdBy, changeReason)
	if err != nil {
		s.logger.Error("failed to create tenant config", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to save configuration", http.StatusInternalServerError)
		return
	}

	err = s.store.SetActiveConfig(ctx, tenantUUID, config.ID)
	if err != nil {
		s.logger.Error("failed to set active config", "error", err, "uuid", tenantUUID, "config_id", config.ID)
		http.Error(w, "Failed to activate configuration", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(updateTenantConfigResponse{
		Version:          config.Version,
		ValidationStatus: string(tenantstore.ConfigValidationActive),
	})
}

// validateActivatableTenantConfig applies the runtime loader's typed module
// validation at an activation boundary. Incremental wizard steps remain free
// to save partial input until their smoke-test step validates it.
func validateActivatableTenantConfig(configTOML string) error {
	config, err := moduleloader.NewConfigFromTOML(configTOML, moduleloader.WithoutExternalPlaceholderResolution())
	if err != nil {
		return fmt.Errorf("invalid tenant configuration: %w", err)
	}
	if err := moduleloader.ValidateConfiguredModuleConfigs(config); err != nil {
		return fmt.Errorf("invalid tenant configuration: %w", err)
	}
	// [rbac] is a top-level table rather than a module, so the module
	// validation above never looks at it. This is the only check on the
	// raw-TOML write path, where the wizard's normalizeRBACConfig does not run.
	var parsed tenant.ParsedConfig
	if _, err := toml.Decode(configTOML, &parsed); err != nil {
		return fmt.Errorf("invalid tenant configuration: %w", err)
	}
	if _, ok := parsed.Modules["modules"]; ok {
		return errors.New("invalid tenant configuration: nested [modules.modules] table; module tables must use [modules.<name>]")
	}
	if problems := tenant.RoleNameProblemsFromParsedConfig(&parsed); len(problems) > 0 {
		return fmt.Errorf("invalid tenant configuration: %s; role must be one of %s",
			strings.Join(rbac.ProblemStrings(problems), "; "), rbac.RoleNamesForError)
	}
	return nil
}

// patchTenantRequest is the JSON body for PATCH /api/v1/tenant/{uuid}. All
// fields are optional; omitted ones are left unchanged. Only allowed while
// the tenant is in TenantStatusConfiguring (the wizard's "go back to General
// step" affordance).
type patchTenantRequest struct {
	ID              *string   `json:"id,omitempty"`
	DisplayName     *string   `json:"display_name,omitempty"`
	ClusterName     *string   `json:"cluster_name,omitempty"`
	CSP             *string   `json:"csp,omitempty"`
	ClusterType     *string   `json:"cluster_type,omitempty"`
	SelectedModules *[]string `json:"selected_modules,omitempty"`
}

// patchTenantResponse echoes the post-PATCH tenant snapshot.
type patchTenantResponse struct {
	UUID              string   `json:"uuid"`
	ID                string   `json:"id"`
	DisplayName       string   `json:"display_name"`
	ClusterName       string   `json:"cluster_name"`
	CSP               string   `json:"csp"`
	ClusterType       string   `json:"cluster_type"`
	SelectedModules   []string `json:"selected_modules"`
	ConfigInvalidated bool     `json:"config_invalidated"`
	Status            string   `json:"status"`
}

// handlePatchTenant updates mutable General-step fields on a configuring
// tenant. The wizard issues this when the user clicks "Back" from a later
// step and edits the tenant identity. Editing fields on a tenant that has
// already moved past 'configuring' is a separate detail-page concern and is
// rejected here with 409.
func (s *Server) handlePatchTenant(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantUUID, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
		return
	}

	var req patchTenantRequest
	if err = json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	existing, err := s.store.GetByUUID(ctx, tenantUUID)
	if errors.Is(err, tenantstore.ErrTenantNotFound) {
		http.Error(w, "Tenant not found", http.StatusNotFound)
		return
	} else if err != nil {
		s.logger.Error("failed to load tenant for patch", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to load tenant", http.StatusInternalServerError)
		return
	}
	if existing.Status != tenantstore.TenantStatusConfiguring {
		http.Error(w, "tenant is no longer in 'configuring' and cannot be edited via this endpoint", http.StatusConflict)
		return
	}

	updated := *existing
	updated.OnboardingSelectedModules = append([]string{}, existing.OnboardingSelectedModules...)

	if req.ID != nil {
		if err := tenant.ValidateID(*req.ID); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		updated.ID = req.ID
	}
	if req.DisplayName != nil {
		trimmed := strings.TrimSpace(*req.DisplayName)
		if trimmed == "" {
			http.Error(w, "display_name must not be empty when provided", http.StatusBadRequest)
			return
		}
		updated.DisplayName = &trimmed
	}
	if req.ClusterName != nil {
		trimmed := strings.TrimSpace(*req.ClusterName)
		if trimmed == "" {
			http.Error(w, "cluster_name must not be empty when provided", http.StatusBadRequest)
			return
		}
		updated.ClusterName = &trimmed
	}
	if req.CSP != nil {
		trimmed := strings.TrimSpace(*req.CSP)
		updated.CSP = optionalStringPtr(trimmed)
	}
	if req.ClusterType != nil {
		trimmed := strings.TrimSpace(*req.ClusterType)
		updated.ClusterType = optionalStringPtr(trimmed)
	}
	if req.SelectedModules != nil {
		selectedModules, normalizeErr := normalizeSelectedModules(*req.SelectedModules)
		if normalizeErr != nil {
			http.Error(w, normalizeErr.Error(), http.StatusBadRequest)
			return
		}
		updated.OnboardingSelectedModules = selectedModules
	}
	configInvalidated := derefStr(existing.ClusterName) != derefStr(updated.ClusterName) ||
		derefStr(existing.CSP) != derefStr(updated.CSP) ||
		!slices.Equal(existing.OnboardingSelectedModules, updated.OnboardingSelectedModules)

	// UpdateIfStatus locks the tenant while re-checking 'configuring' and
	// invalidating any config made stale by this edit. A concurrent finalize
	// therefore wins or loses as one transaction rather than activating TOML
	// built from the previous tenant fields.
	switch err := s.store.UpdateIfStatus(ctx, &updated, tenantstore.TenantStatusConfiguring); {
	case errors.Is(err, tenantstore.ErrTenantNotFound):
		http.Error(w, "Tenant not found", http.StatusNotFound)
		return
	case errors.Is(err, tenantstore.ErrTenantStatusChanged):
		http.Error(w, "tenant is no longer in 'configuring' and cannot be edited via this endpoint", http.StatusConflict)
		return
	case err != nil:
		s.logger.Error("failed to update tenant", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to update tenant", http.StatusInternalServerError)
		return
	}

	resp := patchTenantResponse{
		UUID:              updated.UUID.String(),
		ID:                derefStr(updated.ID),
		DisplayName:       derefStr(updated.DisplayName),
		ClusterName:       derefStr(updated.ClusterName),
		CSP:               derefStr(updated.CSP),
		ClusterType:       derefStr(updated.ClusterType),
		SelectedModules:   updated.OnboardingSelectedModules,
		ConfigInvalidated: configInvalidated,
		Status:            string(updated.Status),
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func normalizeSelectedModules(raw []string) ([]string, error) {
	seen := make(map[string]bool, len(raw))
	selected := make([]string, 0, len(raw))
	for _, candidate := range raw {
		name := strings.TrimSpace(candidate)
		if name == "" {
			return nil, errors.New("selected_modules must not contain empty module names")
		}
		if _, ok := modules.GetModuleConfigDescriptor(name); !ok {
			return nil, fmt.Errorf("unknown selected module %q", name)
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		selected = append(selected, name)
	}
	sort.Strings(selected)
	return selected, nil
}

// encodeWizardConfigTOML keeps the tenant-level configuration alongside every
// cumulative module save so the row can be activated without a later merge.
func encodeWizardConfigTOML(tenantRecord *tenantstore.Tenant, rbacConfig *tenant.RBACConfig, secrets map[string]string, entries []moduleConfigEntry, defaults TenantConfigDefaults) (string, error) {
	if tenantRecord == nil {
		return "", errors.New("tenant is required")
	}
	return generateTenantConfigWithDefaults(&createNewTenantRequest{
		ClusterName: derefStr(tenantRecord.ClusterName),
		CSP:         derefStr(tenantRecord.CSP),
		RBAC:        rbacConfig,
		Secrets:     secrets,
	}, entries, defaults)
}

func encodeWizardEditConfigTOML(baseConfig string, clusterName, csp string, rbacConfig *tenant.RBACConfig, secrets map[string]string, entries []moduleConfigEntry) (string, error) {
	var top map[string]any
	if _, err := toml.Decode(baseConfig, &top); err != nil {
		return "", fmt.Errorf("decode active config: %w", err)
	}
	top["datacenter"] = clusterName
	if csp == "" {
		delete(top, "csp")
	} else {
		top["csp"] = csp
	}
	if rbacConfig != nil {
		top["rbac"] = rbacTOMLValue(rbacConfig)
	}
	if secrets != nil {
		top["secrets"] = secrets
	}
	delete(top, "modules")

	var buf bytes.Buffer
	encoder := toml.NewEncoder(&buf)
	encoder.Indent = ""
	if err := encoder.Encode(top); err != nil {
		return "", fmt.Errorf("encode preserved tenant config: %w", err)
	}
	serializedConfig := modules.SeparateTOMLTables(strings.TrimSpace(buf.String()))
	for _, entry := range entries {
		section, err := modules.EncodeModuleConfigSectionToTOML(entry.Name, entry.Config)
		if err != nil {
			return "", fmt.Errorf("encode module %q: %w", entry.Name, err)
		}
		if serializedConfig == "" {
			serializedConfig = section
		} else {
			serializedConfig += "\n\n" + section
		}
	}
	return serializedConfig, nil
}

func normalizeRBACConfig(cfg *tenant.RBACConfig) error {
	if cfg == nil {
		return nil
	}
	// The wizard offers an explicit choice, so an omitted default_role is a
	// form that was not filled in rather than a deliberate setting. The TOML
	// path accepts omission and denies, which is the safe reading there.
	cfg.DefaultRole = strings.TrimSpace(cfg.DefaultRole)
	if _, ok := rbac.RoleByName(cfg.DefaultRole); !ok {
		return fmt.Errorf("rbac.default_role must be one of %s", rbac.RoleNamesForError)
	}
	for i := range cfg.ClientMappings {
		m := &cfg.ClientMappings[i]
		if err := normalizeRoleMappingEntry("client_mappings", i, "client_id", &m.ClientID, &m.Role); err != nil {
			return err
		}
	}
	for i := range cfg.GroupMappings {
		m := &cfg.GroupMappings[i]
		if err := normalizeRoleMappingEntry("group_mappings", i, "group", &m.Group, &m.Role); err != nil {
			return err
		}
	}
	for i := range cfg.ClaimRoleMappings {
		m := &cfg.ClaimRoleMappings[i]
		if err := normalizeRoleMappingEntry("role_mappings", i, "claim_role", &m.ClaimRole, &m.Role); err != nil {
			return err
		}
	}
	return nil
}

// normalizeRoleMappingEntry trims and validates one [[rbac.*_mappings]]
// entry in place. The three mapping kinds differ only in the name of the field
// that identifies the subject, so key points at that field and keyName names
// it in the error. Both the subject and the role are required.
func normalizeRoleMappingEntry(list string, index int, keyName string, key, role *string) error {
	*key = strings.TrimSpace(*key)
	*role = strings.TrimSpace(*role)
	if *key == "" {
		return fmt.Errorf("rbac.%s[%d].%s is required", list, index, keyName)
	}
	if _, ok := rbac.RoleByName(*role); !ok {
		return fmt.Errorf("rbac.%s[%d].role must be one of %s", list, index, rbac.RoleNamesForError)
	}
	return nil
}

var secretReferencePattern = regexp.MustCompile(`^\{(?:env:[A-Z_][A-Z0-9_]*|file:[^{}]+|jsonfile:[^{}]+:[^{}]+|jsonfile_as_file:[^{}]+:[^{}]+)\}$`)

func normalizeSecretsConfig(secrets map[string]string) error {
	for name, value := range secrets {
		if name == "" || name != strings.TrimSpace(name) {
			return errors.New("secrets must not contain an empty or whitespace-padded name")
		}
		value = strings.TrimSpace(value)
		if !secretReferencePattern.MatchString(value) {
			return fmt.Errorf("secrets.%s must be a supported reference: {env:...}, {file:...}, {jsonfile:...}, or {jsonfile_as_file:...}", name)
		}
		secrets[name] = value
	}
	return nil
}

// configStepRequest is the JSON body for POST /api/v1/tenant/{uuid}/config/step.
// The wizard sends the CUMULATIVE TOML — i.e. every module configured so far
// concatenated into one document — on every Next click. The server creates a
// new pending tenant_configs row from it (validation_status='pending'); the
// smoke-test runner introduced in PR 5 then attaches results to that
// config_id and eventually flips validation_status to 'validated' (or
// 'failed').
type configStepRequest struct {
	ModuleConfigsTOML string             `json:"module_configs_toml"`
	RBAC              *tenant.RBACConfig `json:"rbac,omitempty"`
	Secrets           map[string]string  `json:"secrets,omitempty"`
	BaseConfigID      int64              `json:"base_config_id,omitempty"`
	ClusterName       string             `json:"cluster_name,omitempty"`
	CSP               string             `json:"csp,omitempty"`
	ChangeReason      string             `json:"change_reason,omitempty"`
}

type configStepResponse struct {
	ConfigID         int64  `json:"config_id"`
	Version          int    `json:"version"`
	ValidationStatus string `json:"validation_status"`
}

// handleConfigStep persists one wizard step's cumulative TOML as a new
// pending tenant_configs row. The wizard frontend posts raw per-module
// tables (e.g. `[ssh]\nuser = ...`), but the loader and the smoke-test
// runner read modules from the namespaced `[modules.<name>]` shape that
// the legacy create path produces. To keep wizard rows interchangeable
// with legacy rows — and consumable by moduleloader.NewConfigFromTOML —
// the handler re-encodes the parsed entries through
// modules.EncodeModuleConfigSectionToTOML before persisting, instead of
// storing the raw input verbatim. Re-runs checkModuleDependencies along
// the way so a client that skips a dependency stage fails fast with the
// same error format used by the legacy create path.
func (s *Server) handleConfigStep(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantUUID, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
		return
	}

	var req configStepRequest
	if err = json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	editing := req.BaseConfigID > 0
	if isWizardEditRoute(r) != editing {
		http.Error(w, "base_config_id must be set for edit wizard routes and omitted for create wizard routes", http.StatusBadRequest)
		return
	}
	if req.RBAC != nil {
		if normalizeErr := normalizeRBACConfig(req.RBAC); normalizeErr != nil {
			http.Error(w, normalizeErr.Error(), http.StatusBadRequest)
			return
		}
	}
	if normalizeErr := normalizeSecretsConfig(req.Secrets); normalizeErr != nil {
		http.Error(w, normalizeErr.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.ModuleConfigsTOML) == "" && !editing && req.RBAC == nil && len(req.Secrets) == 0 {
		http.Error(w, "module_configs_toml, rbac, or secrets is required", http.StatusBadRequest)
		return
	}

	existing, err := s.store.GetByUUID(ctx, tenantUUID)
	if errors.Is(err, tenantstore.ErrTenantNotFound) {
		http.Error(w, "Tenant not found", http.StatusNotFound)
		return
	} else if err != nil {
		s.logger.Error("failed to load tenant for config step", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to load tenant", http.StatusInternalServerError)
		return
	}
	if editing {
		if existing.Status != tenantstore.TenantStatusActive || existing.ActiveConfigID == nil || *existing.ActiveConfigID != req.BaseConfigID {
			http.Error(w, "the tenant's active configuration changed; reload the editor", http.StatusConflict)
			return
		}
		if strings.TrimSpace(req.ClusterName) == "" {
			http.Error(w, "cluster_name is required", http.StatusBadRequest)
			return
		}
	} else if existing.Status != tenantstore.TenantStatusConfiguring {
		http.Error(w, "/config/step is only allowed while tenant is 'configuring'", http.StatusConflict)
		return
	}

	// Parse the cumulative TOML the same way the legacy create path does so
	// the wizard and the raw API share one dep-checking codepath. Reuses
	// createNewTenantRequest only as a thin transport for
	// moduleConfigsFromRequest.
	var entries []moduleConfigEntry
	if strings.TrimSpace(req.ModuleConfigsTOML) != "" {
		inputReq := &createNewTenantRequest{ModuleConfigsTOML: req.ModuleConfigsTOML}
		if editing {
			entries, err = moduleConfigsFromEditRequest(inputReq)
		} else {
			entries, err = moduleConfigsFromRequest(inputReq)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}

	// Re-encode each parsed entry into the namespaced [modules.<name>]
	// shape the loader expects. Without this step the raw client input
	// (e.g. [ssh]) would be persisted verbatim and the loader's
	// GetModuleConfig(<name>, ...) would fail after /finalize.
	var normalizedTOML string
	if editing {
		baseConfig, getErr := s.store.GetConfigByID(ctx, tenantUUID, req.BaseConfigID)
		if errors.Is(getErr, tenantstore.ErrConfigNotFound) {
			http.Error(w, "Active configuration not found", http.StatusConflict)
			return
		} else if getErr != nil {
			s.logger.Error("failed to load active configuration for edit", "error", getErr, "uuid", tenantUUID, "config_id", req.BaseConfigID)
			http.Error(w, "Failed to load active configuration", http.StatusInternalServerError)
			return
		}
		normalizedTOML, err = encodeWizardEditConfigTOML(baseConfig.ConfigTOML, strings.TrimSpace(req.ClusterName), strings.TrimSpace(req.CSP), req.RBAC, req.Secrets, entries)
	} else {
		normalizedTOML, err = encodeWizardConfigTOML(existing, req.RBAC, req.Secrets, entries, s.tenantConfigDefaults)
	}
	if err != nil {
		s.logger.Error("failed to encode wizard step config TOML", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to encode configuration", http.StatusInternalServerError)
		return
	}

	createdBy := auth.UserIDFromContext(ctx)
	var config *tenantstore.TenantConfig
	if editing {
		config, err = s.store.CreateConfigIfStatus(ctx, tenantUUID, normalizedTOML, createdBy, optionalStringPtr(strings.TrimSpace(req.ChangeReason)), tenantstore.TenantStatusActive)
	} else {
		config, err = s.store.CreateConfigIfStatus(ctx, tenantUUID, normalizedTOML, createdBy, nil, tenantstore.TenantStatusConfiguring)
	}
	if errors.Is(err, tenantstore.ErrTenantNotFound) {
		http.Error(w, "Tenant not found", http.StatusNotFound)
		return
	} else if errors.Is(err, tenantstore.ErrTenantStatusChanged) {
		if editing {
			http.Error(w, "configuration editing is only allowed while tenant is 'active'", http.StatusConflict)
		} else {
			http.Error(w, "/config/step is only allowed while tenant is 'configuring'", http.StatusConflict)
		}
		return
	} else if err != nil {
		s.logger.Error("failed to create wizard step config", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to save configuration", http.StatusInternalServerError)
		return
	}
	if len(entries) == 0 {
		if err := s.store.UpdateConfigValidation(ctx, config.ID, tenantstore.ConfigValidationValidated, nil); err != nil {
			s.logger.Error("failed to validate module-free config edit", "error", err, "uuid", tenantUUID, "config_id", config.ID)
			http.Error(w, "Failed to validate configuration", http.StatusInternalServerError)
			return
		}
		config.ValidationStatus = tenantstore.ConfigValidationValidated
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(configStepResponse{
		ConfigID:         config.ID,
		Version:          config.Version,
		ValidationStatus: string(config.ValidationStatus),
	})
}

// finalizeTenantResponse is the JSON response for POST /api/v1/tenant/{uuid}/finalize.
type finalizeTenantResponse struct {
	UUID     string `json:"uuid"`
	ConfigID int64  `json:"config_id"`
	Status   string `json:"status"`
}

type finalizeTenantRequest struct {
	BaseConfigID    int64    `json:"base_config_id,omitempty"`
	ConfigID        int64    `json:"config_id,omitempty"`
	ID              string   `json:"id,omitempty"`
	DisplayName     string   `json:"display_name,omitempty"`
	ClusterName     string   `json:"cluster_name,omitempty"`
	CSP             string   `json:"csp,omitempty"`
	ClusterType     string   `json:"cluster_type,omitempty"`
	ChangeReason    string   `json:"change_reason,omitempty"`
	SelectedModules []string `json:"selected_modules,omitempty"`
}

// handleFinalizeTenant activates a validated onboarding config or applies a
// validated edit while the tenant remains active.
//
// Behavior:
//   - 409 if the tenant status does not allow the requested operation.
//   - 409 if the selected tenant_configs row is not in a finalizable state.
//   - Otherwise atomically activates the selected config and keeps or moves
//     the tenant to active. The response preserves the same
//     externally-facing "registered" label that the legacy create path uses
//     so wizard clients see no rename.
//
// This handler intentionally contains no smoke-test logic. PR 5 owns the
// runner that produces the 'validated' state.
func (s *Server) handleFinalizeTenant(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantUUID, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
		return
	}

	var req finalizeTenantRequest
	if decodeErr := json.NewDecoder(r.Body).Decode(&req); decodeErr != nil && !errors.Is(decodeErr, io.EOF) {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	editing := req.BaseConfigID > 0
	if isWizardEditRoute(r) != editing {
		http.Error(w, "base_config_id must be set for edit wizard routes and omitted for create wizard routes", http.StatusBadRequest)
		return
	}

	var target *tenantstore.TenantConfig
	if editing {
		if req.ConfigID <= 0 {
			http.Error(w, "config_id is required for a configuration edit", http.StatusBadRequest)
			return
		}
		tenantID := strings.TrimSpace(req.ID)
		if validationErr := tenant.ValidateID(tenantID); validationErr != nil {
			http.Error(w, validationErr.Error(), http.StatusBadRequest)
			return
		}
		displayName := strings.TrimSpace(req.DisplayName)
		clusterName := strings.TrimSpace(req.ClusterName)
		if displayName == "" || clusterName == "" {
			http.Error(w, "display_name and cluster_name are required", http.StatusBadRequest)
			return
		}
		selectedModules, normalizeErr := normalizeSelectedModules(req.SelectedModules)
		if normalizeErr != nil {
			http.Error(w, normalizeErr.Error(), http.StatusBadRequest)
			return
		}
		existing, getErr := s.store.GetByUUID(ctx, tenantUUID)
		if getErr != nil {
			err = getErr
		} else if editStore, ok := s.store.(configEditTenantStore); !ok {
			err = errors.New("tenant store does not support configuration edits")
		} else {
			updated := *existing
			updated.ID = &tenantID
			updated.DisplayName = &displayName
			updated.ClusterName = &clusterName
			updated.CSP = optionalStringPtr(strings.TrimSpace(req.CSP))
			updated.ClusterType = optionalStringPtr(strings.TrimSpace(req.ClusterType))
			updated.OnboardingSelectedModules = selectedModules
			target, err = editStore.FinalizeConfigEdit(ctx, &updated, req.BaseConfigID, req.ConfigID, optionalStringPtr(strings.TrimSpace(req.ChangeReason)))
		}
	} else {
		target, err = s.store.FinalizeLatestConfig(ctx, tenantUUID)
	}
	if errors.Is(err, tenantstore.ErrTenantNotFound) {
		http.Error(w, "Tenant not found", http.StatusNotFound)
		return
	} else if errors.Is(err, tenantstore.ErrTenantStatusChanged) {
		if req.BaseConfigID > 0 {
			http.Error(w, "configuration editing is only allowed while tenant is 'active'", http.StatusConflict)
		} else {
			http.Error(w, "tenant is not in 'configuring'", http.StatusConflict)
		}
		return
	} else if errors.Is(err, tenantstore.ErrActiveConfigChanged) {
		http.Error(w, "the tenant's active configuration changed; reload the editor", http.StatusConflict)
		return
	} else if errors.Is(err, tenantstore.ErrConfigMetadataMismatch) {
		http.Error(w, "tenant metadata does not match the configuration being finalized", http.StatusConflict)
		return
	} else if errors.Is(err, tenantstore.ErrConfigNotFound) {
		http.Error(w, "tenant has no configuration; submit at least one /config/step before /finalize", http.StatusConflict)
		return
	} else if errors.Is(err, tenantstore.ErrConfigNotFinalizable) {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	} else if err != nil {
		s.logger.Error("failed to finalize tenant", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to finalize tenant", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(finalizeTenantResponse{
		UUID:     tenantUUID.String(),
		ConfigID: target.ID,
		Status:   string(tenantstore.TenantStatusRegistered),
	})
}

// handleDeleteTenant soft-deletes a tenant that is still in
// TenantStatusConfiguring. Used by the wizard's Discard button and (in a
// follow-up) by the scheduled cleanup for abandoned wizard sessions. Once a
// tenant has been finalized this endpoint will refuse with 409 — the rest
// of the system relies on Delete preserving non-configuring tenant
// integrity.
func (s *Server) handleDeleteTenant(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantUUID, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		http.Error(w, "Invalid tenant UUID", http.StatusBadRequest)
		return
	}

	existing, err := s.store.GetByUUID(ctx, tenantUUID)
	if errors.Is(err, tenantstore.ErrTenantNotFound) {
		http.Error(w, "Tenant not found", http.StatusNotFound)
		return
	} else if err != nil {
		s.logger.Error("failed to load tenant for delete", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to load tenant", http.StatusInternalServerError)
		return
	}
	if existing.Status != tenantstore.TenantStatusConfiguring {
		http.Error(w, "DELETE is only allowed while tenant is 'configuring'", http.StatusConflict)
		return
	}

	// DeleteIfStatus re-checks status='configuring' atomically inside the
	// soft-delete UPDATE, so a concurrent /finalize that lands between the
	// status check above and this write turns into ErrTenantStatusChanged
	// → 409 rather than soft-deleting a now-active tenant.
	switch err := s.store.DeleteIfStatus(ctx, tenantUUID, tenantstore.TenantStatusConfiguring); {
	case errors.Is(err, tenantstore.ErrTenantNotFound):
		http.Error(w, "Tenant not found", http.StatusNotFound)
		return
	case errors.Is(err, tenantstore.ErrTenantStatusChanged):
		http.Error(w, "DELETE is only allowed while tenant is 'configuring'", http.StatusConflict)
		return
	case err != nil:
		s.logger.Error("failed to delete configuring tenant", "error", err, "uuid", tenantUUID)
		http.Error(w, "Failed to delete tenant", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
