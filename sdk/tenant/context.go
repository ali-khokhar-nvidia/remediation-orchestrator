// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package tenant provides multi-tenant context and utilities for Remediation Orchestrator.
package tenant

import (
	"context"
	"strings"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

type contextKey struct{}

type (
	activityContextKey struct{}
	workflowContextKey struct{}
)

// ActivityTenantInfo holds tenant-scoped information stored in an activity context.
type ActivityTenantInfo struct {
	TenantID string
}

// WorkflowTenantInfo holds tenant-scoped information stored in a Temporal workflow context.
type WorkflowTenantInfo struct {
	TenantID string
	ConfigRef
	ConfigTOML string // ConfigTOML is the raw module config string, before any replacements
}

// Environment is one entry in the environment switcher. It is defined here,
// with the context that hands it to the templates, because tenant must not
// import modules. The modules package already imports tenant through
// workflowexec, so modules.Config naming this type adds no edge.
type Environment struct {
	Name        string
	URL         string
	Color       string
	Description string
}

// TenantContext holds tenant information for injection into request context.
// Currently supports single-tenant selection; data structures are multi-tenant ready for future use.
type TenantContext struct {
	// SelectedTenants contains the UUIDs of tenants selected by the user.
	// Currently limited to single tenant; slice preserved for future multi-tenant support.
	SelectedTenants []uuid.UUID
	// TenantInfos maps tenant UUIDs to their loaded information.
	// May be nil if tenants haven't been loaded yet.
	TenantInfos map[uuid.UUID]*TenantInfo

	// Resolved from the primary (first) tenant's parsed config.
	// Populated by enrichment middleware from tenant's ConfigTOML.
	TenantID             string // Human-readable ID from Tenant.ID (e.g., "default")
	Datacenter           string // e.g., "pdx-prod"
	CSP                  string // e.g., "gcp"
	EnvColor             string // Environment indicator color (e.g., "#76b900" for prod)
	TemporalUIBaseURL    string // Base URL for Temporal UI links
	SlurmRacksConfigured bool   // Whether Slurm racks are configured
	TopologyAvailable    bool   // Whether any topology provider is enabled

	// Environments available for the environment switcher.
	Environments []Environment
	// TenantOptions available for the tenant switcher.
	TenantOptions []TenantOption
}

// TenantOption is the lightweight tenant metadata rendered by the tenant switcher.
type TenantOption struct {
	UUID        string
	ID          string
	DisplayName string
	Label       string
	QueryValue  string
	Status      string
}

// TenantInfo contains loaded information for a single tenant.
type TenantInfo struct {
	// Tenant is the tenant record from the database.
	Tenant *tenantstore.Tenant
	// ConfigTOML is the raw TOML configuration string.
	ConfigTOML string
	// ParsedConfig contains the parsed TOML config. May be nil if parsing failed.
	ParsedConfig *ParsedConfig
	// ConfigParseError is non-empty when TOML parsing failed.
	ConfigParseError string
	// UIRegistry holds the fully resolved UI metadata for this tenant.
	// It always includes core navigation. The default tenant also gets the
	// static compile-time module registry; non-default tenants get TOML-derived
	// dynamic entries when dynamic UI loading is enabled.
	UIRegistry *UIRegistry
}

// TenantDisplayLabel formats tenant identity for callers that render the shared navbar/switcher label.
func TenantDisplayLabel(id, displayName string) string {
	id = strings.TrimSpace(id)
	displayName = strings.TrimSpace(displayName)
	if id != "" && displayName != "" {
		return id + " - " + displayName
	}
	if id != "" {
		return id
	}
	return displayName
}

// ParsedConfig contains the parsed tenant configuration from ConfigTOML.
// TenantManager populates this while building request-scoped TenantInfo.
type ParsedConfig struct {
	Datacenter        string `toml:"datacenter"`
	CSP               string `toml:"csp"`
	EnvColor          string `toml:"env_color"`
	TemporalUIBaseURL string `toml:"temporal_ui_base_url"`

	UploadsRemoveOmittedScripts bool `toml:"uploads_remove_omitted_scripts"`

	Modules map[string]any    `toml:"modules"`
	RBAC    *RBACConfig       `toml:"rbac"`
	Secrets map[string]string `toml:"secrets"`
}

// RBACConfig holds per-tenant role-based access control configuration.
// The shape mirrors what a future Casbin enforcer would consume.
type RBACConfig struct {
	DefaultRole       string             `toml:"default_role" json:"default_role"`
	ClientMappings    []ClientMapping    `toml:"client_mappings" json:"client_mappings"`
	GroupMappings     []GroupMapping     `toml:"group_mappings" json:"group_mappings"`
	ClaimRoleMappings []ClaimRoleMapping `toml:"role_mappings" json:"role_mappings"`
}

// ClientMapping maps an authenticated application client ID to a role name.
type ClientMapping struct {
	ClientID string `toml:"client_id" json:"client_id"`
	Role     string `toml:"role" json:"role"`
}

// GroupMapping maps an OIDC group claim value (e.g. Entra group UUID) to a role name.
type GroupMapping struct {
	Group string `toml:"group" json:"group"`
	Role  string `toml:"role" json:"role"`
}

// ClaimRoleMapping maps a token role claim value to a Remediation Orchestrator role name.
type ClaimRoleMapping struct {
	ClaimRole string `toml:"claim_role" json:"claim_role"`
	Role      string `toml:"role" json:"role"`
}

// RoleMappingFromParsedConfig builds a RoleMapping from [rbac] TOML on
// ParsedConfig. Role names the config got wrong are reported separately by
// RoleNameProblemsFromParsedConfig; resolving a request must not depend on the
// config being clean.
func RoleMappingFromParsedConfig(pc *ParsedConfig) *rbac.RoleMapping {
	mapping, _ := roleMappingFromParsedConfig(pc)
	return mapping
}

// RoleNameProblemsFromParsedConfig reports every [rbac] entry naming a role
// that does not exist. Write paths reject on a non-empty result; the tenant
// detail page lists it so an operator can see which entry to fix.
func RoleNameProblemsFromParsedConfig(pc *ParsedConfig) []rbac.RoleNameProblem {
	_, problems := roleMappingFromParsedConfig(pc)
	return problems
}

func roleMappingFromParsedConfig(pc *ParsedConfig) (*rbac.RoleMapping, []rbac.RoleNameProblem) {
	if pc == nil {
		return rbac.NewRoleMapping(), nil
	}
	return RoleMappingFromRBACConfig(pc.RBAC)
}

// RoleMappingFromRBACConfig builds a RoleMapping from an [rbac] table and
// reports every entry naming a role that does not exist.
func RoleMappingFromRBACConfig(cfg *RBACConfig) (*rbac.RoleMapping, []rbac.RoleNameProblem) {
	if cfg == nil {
		return rbac.NewRoleMapping(), nil
	}
	groups := make([]rbac.GroupToRoleMapping, 0, len(cfg.GroupMappings))
	for _, gm := range cfg.GroupMappings {
		groups = append(groups, rbac.GroupToRoleMapping{Group: gm.Group, Role: gm.Role})
	}
	claimRoles := make([]rbac.ClaimRoleToRoleMapping, 0, len(cfg.ClaimRoleMappings))
	for _, rm := range cfg.ClaimRoleMappings {
		claimRoles = append(claimRoles, rbac.ClaimRoleToRoleMapping{ClaimRole: rm.ClaimRole, Role: rm.Role})
	}
	clients := make([]rbac.ClientToRoleMapping, 0, len(cfg.ClientMappings))
	for _, cm := range cfg.ClientMappings {
		clients = append(clients, rbac.ClientToRoleMapping{ClientID: cm.ClientID, Role: cm.Role})
	}
	return rbac.NewRoleMappingFromConfig(groups, claimRoles, clients, cfg.DefaultRole)
}

// HasSlurmRackNamingPattern returns true when the rack naming configuration
// includes the node ID pattern required for the Racks page.
func (pc *ParsedConfig) HasSlurmRackNamingPattern() bool {
	if pc == nil {
		return false
	}
	slurmRaw, ok := pc.Modules["slurm"]
	if !ok {
		return false
	}
	slurmMap, ok := slurmRaw.(map[string]any)
	if !ok {
		return false
	}
	rackRaw, ok := slurmMap["rack_naming_pattern"]
	if !ok {
		return false
	}
	rackMap, ok := rackRaw.(map[string]any)
	if !ok {
		return false
	}
	nodeIDPattern, ok := rackMap["node_id_pattern"].(string)
	return ok && strings.TrimSpace(nodeIDPattern) != ""
}

// IsTopologyAvailable returns true if any module provides topology data.
// Checks [modules.slurm.topology_enabled] and
// [modules.noderegistry.topology_provider] = "per_node".
func (pc *ParsedConfig) IsTopologyAvailable() bool {
	if pc == nil {
		return false
	}
	if nodeRegistryRaw, ok := pc.Modules["noderegistry"]; ok {
		if nodeRegistryMap, ok := nodeRegistryRaw.(map[string]any); ok {
			// Keep in sync with noderegistry.TopologyProviderPerNode; this
			// package cannot import the module.
			if provider, ok := nodeRegistryMap["topology_provider"].(string); ok && provider == "per_node" {
				return true
			}
		}
	}
	slurmRaw, ok := pc.Modules["slurm"]
	if !ok {
		return false
	}
	slurmMap, ok := slurmRaw.(map[string]any)
	if !ok {
		return false
	}
	enabled, ok := slurmMap["topology_enabled"]
	if !ok {
		return false
	}
	b, ok := enabled.(bool)
	return ok && b
}

// NewContext returns a new context with the given TenantContext injected.
func NewContext(parent context.Context, tc *TenantContext) context.Context {
	return context.WithValue(parent, contextKey{}, tc)
}

// FromContext retrieves the TenantContext from the context, if present.
func FromContext(ctx context.Context) *TenantContext {
	val := ctx.Value(contextKey{})
	if val == nil {
		return nil
	}
	return val.(*TenantContext)
}

// IdentifierFromContext returns the human-readable tenant ID, falling back to the primary tenant UUID.
// It returns an empty string when no tenant is selected.
func IdentifierFromContext(ctx context.Context) string {
	tc := FromContext(ctx)
	if tc == nil {
		return ""
	}
	if tc.TenantID != "" {
		return tc.TenantID
	}
	if tenantUUID := tc.PrimaryTenantUUID(); tenantUUID != nil {
		return tenantUUID.String()
	}
	return ""
}

// PrimaryTenant returns the primary (first) selected tenant info, or nil if none selected.
// This is the main accessor for single-tenant operations and will continue to work
// when multi-tenant support is added (returns the first/primary tenant).
func (tc *TenantContext) PrimaryTenant() *TenantInfo {
	if tc == nil || len(tc.SelectedTenants) == 0 || tc.TenantInfos == nil {
		return nil
	}
	return tc.TenantInfos[tc.SelectedTenants[0]]
}

// UIRegistry returns the primary tenant's resolved UIRegistry, or nil if none.
func (tc *TenantContext) UIRegistry() *UIRegistry {
	if primary := tc.PrimaryTenant(); primary != nil {
		return primary.UIRegistry
	}
	return nil
}

// HasModuleUI reports whether the primary tenant's UI registry contains moduleName.
func (tc *TenantContext) HasModuleUI(moduleName string) bool {
	return tc.UIRegistry().HasModule(moduleName)
}

// PrimaryTenantUUID returns the UUID of the primary tenant, or nil if none selected.
func (tc *TenantContext) PrimaryTenantUUID() *uuid.UUID {
	if tc == nil || len(tc.SelectedTenants) == 0 {
		return nil
	}
	return &tc.SelectedTenants[0]
}

// WithActivityTenantInfo stores tenant info in an activity context.
func WithActivityTenantInfo(ctx context.Context, info ActivityTenantInfo) context.Context {
	return context.WithValue(ctx, activityContextKey{}, info)
}

// ActivityTenantInfoFromContext retrieves tenant info from an activity context.
func ActivityTenantInfoFromContext(ctx context.Context) (ActivityTenantInfo, bool) {
	info, ok := ctx.Value(activityContextKey{}).(ActivityTenantInfo)
	return info, ok
}

// WithWorkflowTenantInfo stores tenant info in a Temporal workflow context.
func WithWorkflowTenantInfo(ctx workflow.Context, info WorkflowTenantInfo) workflow.Context {
	return workflow.WithValue(ctx, workflowContextKey{}, info)
}

// WorkflowTenantInfoFromContext retrieves tenant info from a Temporal workflow context.
func WorkflowTenantInfoFromContext(ctx workflow.Context) (WorkflowTenantInfo, bool) {
	info, ok := ctx.Value(workflowContextKey{}).(WorkflowTenantInfo)
	return info, ok
}
