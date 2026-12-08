// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package tenantmanager owns tenant lifecycle and resolved tenant artifacts.
// It is split from the tenant package so it can orchestrate persistence and
// module-derived resources while moduleloader continues depending only on
// tenant types.
package tenantmanager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

// TenantManager handles loading tenant data.
// Also holds global values (Environments) that are copied to TenantContext per-request.
type TenantManager struct {
	store tenantstore.TenantStore

	// Global values - same for all tenants, set at startup
	environments     []tenant.Environment
	dynamicUIEnabled bool
	dynamicUIOpts    []moduleloader.DynamicDefinitionOption
	// staticUIRegistry is merged into the default tenant's UIRegistry at load
	// time. This is the bridge for modules registered at compile time; it goes
	// away once every module is loaded dynamically.
	staticUIRegistry *tenant.UIRegistry
}

// TenantManagerOption configures a TenantManager.
type TenantManagerOption func(*TenantManager)

// WithDynamicUIBuilder enables building per-tenant UIRegistry entries from the
// tenant's TOML config. The supplied options are forwarded to every build call.
func WithDynamicUIBuilder(opts ...moduleloader.DynamicDefinitionOption) TenantManagerOption {
	return func(m *TenantManager) {
		m.dynamicUIEnabled = true
		m.dynamicUIOpts = append(m.dynamicUIOpts, opts...)
	}
}

// WithStaticModules registers the compile-time module UI for the default tenant.
func WithStaticModules(reg *tenant.UIRegistry) TenantManagerOption {
	return func(m *TenantManager) {
		m.staticUIRegistry = reg
	}
}

// WithEnvironments sets the available environments for the environment switcher.
func WithEnvironments(environments []tenant.Environment) TenantManagerOption {
	return func(m *TenantManager) {
		m.environments = environments
	}
}

// NewTenantManager creates a new TenantManager.
func NewTenantManager(store tenantstore.TenantStore, opts ...TenantManagerOption) *TenantManager {
	m := &TenantManager{
		store: store,
	}

	for _, opt := range opts {
		opt(m)
	}

	return m
}

// DeactivateTenant suspends a tenant. Schedule cleanup remains asynchronous so
// the shared reconciler is the only component that creates or removes schedules.
func (m *TenantManager) DeactivateTenant(ctx context.Context, tenantUUID uuid.UUID) error {
	tenantRecord, err := m.store.GetByUUID(ctx, tenantUUID)
	if err != nil {
		return err
	}

	switch tenantRecord.Status {
	case tenantstore.TenantStatusActive:
		if updateErr := m.store.UpdateStatus(ctx, tenantUUID, tenantstore.TenantStatusSuspended); updateErr != nil {
			return fmt.Errorf("suspend tenant: %w", updateErr)
		}
	case tenantstore.TenantStatusSuspended:
		return nil
	default:
		return tenantstore.ErrTenantStatusChanged
	}
	return nil
}

// GetTenant loads tenant info for the given UUID.
// Tenant config is loaded from the store on every call so config updates are
// reflected immediately in request-scoped tenant state.
//
// Onboarding-wizard tenants (tenantstore.TenantStatusConfiguring) are loaded
// like any other tenant if explicitly requested by UUID, but they have no
// active config so their resolved UIRegistry / ParsedConfig will be empty.
// Callers that fan out across "live" tenants should filter the store list to
// active statuses up front (see moduleloader.RegisterModuleScheduleSync).
func (m *TenantManager) GetTenant(ctx context.Context, tenantUUID uuid.UUID) (*tenant.TenantInfo, error) {
	t, err := m.store.GetByUUID(ctx, tenantUUID)
	if err != nil {
		return nil, err
	}

	return m.loadTenantConfig(ctx, t)
}

// loadTenantConfig loads config for an already-fetched tenant and builds
// request-scoped TenantInfo. Callers must not use this from workflow context;
// it can parse TOML and build UI metadata for HTTP request handling.
func (m *TenantManager) loadTenantConfig(ctx context.Context, t *tenantstore.Tenant) (*tenant.TenantInfo, error) {
	var configTOML string
	config, err := m.store.GetActiveConfig(ctx, t.UUID)
	if err != nil && err != tenantstore.ErrConfigNotFound {
		return nil, err
	}
	if config != nil {
		configTOML = config.ConfigTOML
	}

	info := &tenant.TenantInfo{
		Tenant:     t,
		ConfigTOML: configTOML,
		UIRegistry: tenant.NewUIRegistry(),
	}
	info.UIRegistry.Register(tenant.CoreUI())
	isDefaultTenant := t.ID != nil && *t.ID == tenant.DefaultTenantID

	if configTOML != "" {
		if _, err := toml.Decode(configTOML, &info.ParsedConfig); err != nil {
			info.ParsedConfig = nil
			info.ConfigParseError = err.Error()
			slog.Warn("failed to parse tenant config TOML",
				"tenantUUID", t.UUID,
				"error", err)
		}
	}

	// The default tenant uses the startup-loaded static module UI set.
	if isDefaultTenant && m.staticUIRegistry != nil {
		info.UIRegistry.Merge(m.staticUIRegistry)
	}

	if m.dynamicUIEnabled && configTOML != "" {
		if reg, err := moduleloader.BuildUIRegistryFromTOML(configTOML, m.dynamicUIOpts...); err == nil {
			info.UIRegistry.Merge(reg)
		} else {
			slog.Warn("failed to build UIRegistry from tenant config",
				"tenantUUID", t.UUID, "error", err)
		}
	}

	return info, nil
}

// GetTenants loads active tenant info for multiple UUIDs.
// Returns a map of UUID to TenantInfo. Missing, inactive, or errored tenants are omitted.
func (m *TenantManager) GetTenants(ctx context.Context, tenantUUIDs []uuid.UUID) (map[uuid.UUID]*tenant.TenantInfo, error) {
	result := make(map[uuid.UUID]*tenant.TenantInfo, len(tenantUUIDs))

	for _, tenantUUID := range tenantUUIDs {
		t, err := m.store.GetByUUID(ctx, tenantUUID)
		if err == nil {
			t, err = activeTenantRecord(t)
		}
		if err != nil {
			continue
		}
		info, err := m.loadTenantConfig(ctx, t)
		if err != nil {
			continue
		}
		result[tenantUUID] = info
	}

	return result, nil
}

// Environments returns the available environments for the environment switcher.
func (m *TenantManager) Environments() []tenant.Environment {
	return m.environments
}

func (m *TenantManager) ListTenantOptions(ctx context.Context) ([]tenant.TenantOption, error) {
	active := tenantstore.TenantStatusActive
	tenants, err := m.store.List(ctx, &tenantstore.TenantFilter{Status: &active})
	if err != nil {
		return nil, fmt.Errorf("failed to list active tenants: %w", err)
	}

	options := make([]tenant.TenantOption, 0, len(tenants))
	for _, t := range tenants {
		id := derefString(t.ID)
		displayName := derefString(t.DisplayName)
		queryValue := id
		if queryValue == "" {
			queryValue = t.UUID.String()
		}
		label := tenant.TenantDisplayLabel(id, displayName)
		if label == "" {
			label = t.UUID.String()
		}
		options = append(options, tenant.TenantOption{
			UUID:        t.UUID.String(),
			ID:          id,
			DisplayName: displayName,
			Label:       label,
			QueryValue:  queryValue,
			Status:      string(t.Status),
		})
	}
	sort.Slice(options, func(i, j int) bool {
		return strings.ToLower(options[i].Label) < strings.ToLower(options[j].Label)
	})
	return options, nil
}

// ResolveTenant loads active tenant info by any identifier (UUID or human-readable ID).
func (m *TenantManager) ResolveTenant(ctx context.Context, identifier string) (*tenant.TenantInfo, error) {
	t, err := m.resolveActiveTenantRecord(ctx, identifier)
	if err != nil {
		return nil, err
	}
	return m.loadTenantConfig(ctx, t)
}

func (m *TenantManager) resolveTenantRecord(ctx context.Context, identifier string) (*tenantstore.Tenant, error) {
	if tenantcontext.IsDefaultMetricTenantAlias(identifier) {
		identifier = tenant.DefaultTenantID
	}
	if u, err := uuid.Parse(identifier); err == nil {
		return m.store.GetByUUID(ctx, u)
	}
	return m.store.GetByID(ctx, identifier)
}

func (m *TenantManager) resolveActiveTenantRecord(ctx context.Context, identifier string) (*tenantstore.Tenant, error) {
	t, err := m.resolveTenantRecord(ctx, identifier)
	if err != nil {
		return nil, err
	}
	return activeTenantRecord(t)
}

func activeTenantRecord(t *tenantstore.Tenant) (*tenantstore.Tenant, error) {
	if t.IsDeleted() || t.Status != tenantstore.TenantStatusActive {
		// Runtime callers intentionally do not reveal whether an unavailable tenant exists.
		return nil, tenantstore.ErrTenantNotFound
	}
	return t, nil
}

// GetTenantByID loads tenant info by human-readable ID (e.g., "pdx-prod").
func (m *TenantManager) GetTenantByID(ctx context.Context, id string) (*tenant.TenantInfo, error) {
	t, err := m.store.GetByID(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("failed to load tenant by ID %q: %w", id, err)
	}
	return m.loadTenantConfig(ctx, t)
}

// GetDefaultTenant loads the active tenant with ID "default".
// It returns tenantstore.ErrTenantNotFound when the tenant is missing, deleted, or inactive.
func (m *TenantManager) GetDefaultTenant(ctx context.Context) (*tenant.TenantInfo, error) {
	return m.ResolveTenant(ctx, tenant.DefaultTenantID)
}

// GetConfigByUUID fetches the ConfigTOML for a tenant by UUID.
func (m *TenantManager) GetConfigByUUID(ctx context.Context, tenantUUID uuid.UUID) (string, error) {
	info, err := m.GetTenant(ctx, tenantUUID)
	if err != nil {
		return "", err
	}
	return info.ConfigTOML, nil
}

// GetDynamicConfig fetches the ConfigTOML for a tenant by ID.
// Accepts both raw UUIDs and human-readable tenant IDs (e.g. "default").
func (m *TenantManager) GetDynamicConfig(ctx context.Context, tenantID string) (string, error) {
	info, err := m.ResolveTenant(ctx, tenantID)
	if err != nil {
		return "", fmt.Errorf("failed to get tenant %q: %w", tenantID, err)
	}
	return info.ConfigTOML, nil
}

// GetDynamicConfigSnapshot fetches the active ConfigTOML and stable config
// identity for a tenant.
func (m *TenantManager) GetDynamicConfigSnapshot(ctx context.Context, tenantID string) (*tenant.ConfigSnapshot, error) {
	t, err := m.resolveActiveTenantRecord(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("failed to get tenant %q: %w", tenantID, err)
	}
	config, err := m.store.GetActiveConfig(ctx, t.UUID)
	if err != nil {
		return nil, fmt.Errorf("failed to get active config for tenant %q: %w", tenantID, err)
	}
	return tenantConfigSnapshot(config), nil
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// GetDynamicConfigSnapshotByRef fetches the exact config version referenced by
// a running workflow. The SHA check catches accidental ID/tenant mismatches.
func (m *TenantManager) GetDynamicConfigSnapshotByRef(ctx context.Context, tenantID string, ref tenant.ConfigRef) (*tenant.ConfigSnapshot, error) {
	t, err := m.resolveTenantRecord(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("failed to get tenant %q: %w", tenantID, err)
	}
	if t.IsDeleted() || (t.Status != tenantstore.TenantStatusActive && t.Status != tenantstore.TenantStatusConfiguring) {
		// Configuring tenants need pinned config access for onboarding smoke tests.
		return nil, fmt.Errorf("failed to get tenant %q: %w", tenantID, tenantstore.ErrTenantNotFound)
	}
	if ref.ConfigID == 0 {
		return nil, fmt.Errorf("config ID is required")
	}
	config, err := m.store.GetConfigByID(ctx, t.UUID, ref.ConfigID)
	if err != nil {
		return nil, fmt.Errorf("failed to get config %d for tenant %q: %w", ref.ConfigID, tenantID, err)
	}
	if ref.ConfigSHA != "" && config.ConfigSHA != ref.ConfigSHA {
		return nil, fmt.Errorf("config SHA mismatch for tenant %q config %d", tenantID, ref.ConfigID)
	}
	return tenantConfigSnapshot(config), nil
}

// GetRuntimeConfigSnapshot fetches the config a tenant runtime is built from:
// the pinned version for a non-zero ref, else the active version. A tenant without an
// active config gets an empty snapshot, as GetDynamicConfig gives an empty TOML.
func (m *TenantManager) GetRuntimeConfigSnapshot(ctx context.Context, tenantID string, ref tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
	var snapshot *tenant.ConfigSnapshot
	var err error
	if ref.IsZero() {
		snapshot, err = m.GetDynamicConfigSnapshot(ctx, tenantID)
		if errors.Is(err, tenantstore.ErrConfigNotFound) {
			return tenant.ConfigSnapshot{}, nil
		}
	} else {
		snapshot, err = m.GetDynamicConfigSnapshotByRef(ctx, tenantID, ref)
	}
	if err != nil {
		return tenant.ConfigSnapshot{}, err
	}
	return *snapshot, nil
}

func tenantConfigSnapshot(config *tenantstore.TenantConfig) *tenant.ConfigSnapshot {
	return &tenant.ConfigSnapshot{
		ConfigRef: tenant.ConfigRef{
			ConfigID:  config.ID,
			ConfigSHA: config.ConfigSHA,
		},
		ConfigTOML: config.ConfigTOML,
	}
}
