// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package rbac

import (
	"context"
	"fmt"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
)

type resolvedRoleKey struct{}

// ContextWithRole stores a pre-resolved Role in ctx, bypassing claims and
// group-mapping resolution. Authorization middleware caches the caller's role
// here so the authorizer and capability-aware template funcs share one
// resolution per request.
func ContextWithRole(ctx context.Context, role Role) context.Context {
	return context.WithValue(ctx, resolvedRoleKey{}, role)
}

// RoleFromContext returns the pre-resolved Role stored by ContextWithRole, and
// true if one was set. Returns zero value and false when no role is in context.
func RoleFromContext(ctx context.Context) (Role, bool) {
	r, ok := ctx.Value(resolvedRoleKey{}).(Role)
	return r, ok
}

// Scope constants define the authorization scopes used by Remediation Orchestrator.
const (
	// Workflow scopes
	ScopeWorkflowList      = "workflow:list"
	ScopeWorkflowView      = "workflow:view"
	ScopeWorkflowOperate   = "workflow:operate"
	ScopeWorkflowAdmin     = "workflow:admin"
	ScopeWorkflowTerminate = "workflow:terminate"
	// Script scopes
	ScopeScriptRead   = "script:read"
	ScopeScriptWrite  = "script:write" // create and update scripts
	ScopeScriptAdmin  = "script:admin"
	ScopeScriptDelete = "script:delete" // remove scripts omitted from a bundle upload
	// Indexer scopes
	ScopeIndexerRead  = "indexer:read"
	ScopeIndexerWrite = "indexer:write"
	// REPL scopes
	ScopeREPLRead  = "repl:read"
	ScopeREPLWrite = "repl:write"
	// Tenant scopes
	ScopeTenantList  = "tenant:list"
	ScopeTenantRead  = "tenant:read"
	ScopeTenantWrite = "tenant:write"
	// ScopeSiteAdmin is defined in the deployment-wide OIDC group membership. It gates tenant create/delete and other cross-tenant admin tasks.
	ScopeSiteAdmin = "site:admin"
	// Feature flag scopes
	ScopeFeatureFlagRead   = "featureflag:read"
	ScopeFeatureFlagUpdate = "featureflag:update" // update existing flags; not create
	ScopeFeatureFlagAdmin  = "featureflag:admin"  // create or delete flags
	// Signals scopes
	ScopeSignalsRead  = "signals:read"
	ScopeSignalsWrite = "signals:write" // reset or delete signals
	// Slurm scopes
	ScopeSlurmView      = "slurm:view"       // view node information
	ScopeSlurmRackAdmin = "slurm:rack_admin" // update rack metadata
	// MCP scopes
	ScopeMCPRead = "mcp:read" // mcp read-only tools
	// Node scopes
	ScopeNodeView = "node:view" // view node monitoring, history, and insights
	// Personal table settings are available to every authenticated viewer.
	ScopeUserPreferences = "user:preferences"
	// Screentest scopes
	ScopeScreentestView   = "screentest:view"   // view screen tests, test results, and acceptance and fitness data
	ScopeScreentestManage = "screentest:manage" // start and cancel screen tests, and edit their tags, overrides, notes and notifications
	ScopeScreentestIngest = "screentest:ingest" // post test results, dispatches, fitness policies and fitness decisions
	ScopeScreentestDelete = "screentest:delete" // delete a kept test result record
)

// AllScopes is the canonical list of every authorization scope. Adding a new
// Scope* constant requires adding it here (and granting it to the right roles).
var AllScopes = []string{
	ScopeWorkflowList,
	ScopeWorkflowView,
	ScopeWorkflowOperate,
	ScopeWorkflowAdmin,
	ScopeWorkflowTerminate,
	ScopeScriptRead,
	ScopeScriptWrite,
	ScopeScriptAdmin,
	ScopeScriptDelete,
	ScopeIndexerRead,
	ScopeIndexerWrite,
	ScopeREPLRead,
	ScopeREPLWrite,
	ScopeTenantList,
	ScopeTenantRead,
	ScopeTenantWrite,
	ScopeSiteAdmin,
	ScopeFeatureFlagRead,
	ScopeFeatureFlagUpdate,
	ScopeFeatureFlagAdmin,
	ScopeSignalsRead,
	ScopeSignalsWrite,
	ScopeSlurmView,
	ScopeSlurmRackAdmin,
	ScopeMCPRead,
	ScopeNodeView,
	ScopeUserPreferences,
	ScopeScreentestView,
	ScopeScreentestManage,
	ScopeScreentestIngest,
	ScopeScreentestDelete,
}

// Role represents a named set of authorization scopes.
type Role struct {
	Name   string
	Scopes map[string]bool
}

// mergeScopes returns a new scope set containing every scope in base plus any
// additional scopes. The base map is never mutated, so roles can be layered
// (operator builds on viewer, maintainer on operator, etc.) without sharing
// or clobbering each other's underlying maps.
func mergeScopes(base map[string]bool, additional ...string) map[string]bool {
	merged := make(map[string]bool, len(base)+len(additional))
	for scope := range base {
		merged[scope] = true
	}
	for _, scope := range additional {
		merged[scope] = true
	}
	return merged
}

// Roles are defined as a hierarchy: each role inherits the scopes of the role
// below it and adds its own. Package-level initialization order follows these
// references (viewer -> operator -> maintainer -> admin).
var (
	// RoleNoAccess is an explicit deny-by-default role, intended as the
	// default_role for tenants that opt into lockdown: callers whose claims
	// match no mapping get no scopes at all. It intentionally sits outside
	// the role hierarchy so built-in inheritance cannot grant it permissions.
	RoleNoAccess = Role{
		Name:   "no-access",
		Scopes: map[string]bool{},
	}

	// RoleScriptUploader is intentionally outside the role hierarchy so CI can
	// manage script bundles without inheriting unrelated human permissions.
	RoleScriptUploader = Role{
		Name: "script-uploader",
		Scopes: mergeScopes(nil,
			ScopeScriptRead,
			ScopeScriptWrite,
			ScopeScriptDelete,
		),
	}

	RoleViewer = Role{
		Name: "viewer",
		Scopes: mergeScopes(nil,
			ScopeSlurmView,
			ScopeWorkflowList,
			ScopeWorkflowView,
			ScopeScriptRead,
			ScopeIndexerRead,
			ScopeREPLRead,
			ScopeFeatureFlagRead,
			ScopeSignalsRead,
			ScopeMCPRead,
			ScopeNodeView,
			ScopeTenantList,
			ScopeUserPreferences,
			ScopeScreentestView,
		),
	}

	RoleOperator = Role{
		Name: "operator",
		Scopes: mergeScopes(RoleViewer.Scopes,
			ScopeWorkflowOperate,
			ScopeREPLWrite,
			ScopeTenantRead,
			ScopeFeatureFlagUpdate,
			ScopeScreentestManage,
			ScopeScreentestIngest,
		),
	}

	RoleMaintainer = Role{
		Name: "maintainer",
		Scopes: mergeScopes(RoleOperator.Scopes,
			ScopeWorkflowAdmin,
			ScopeScriptWrite,
			ScopeScriptAdmin,
			ScopeScriptDelete,
			ScopeIndexerWrite,
			ScopeFeatureFlagAdmin,
			ScopeSignalsWrite,
			ScopeSlurmRackAdmin,
		),
	}

	RoleAdmin = Role{
		Name: "admin",
		Scopes: mergeScopes(RoleMaintainer.Scopes,
			ScopeWorkflowTerminate,
			ScopeTenantWrite,
			ScopeScreentestDelete,
		),
	}

	// DefaultRole applies when a tenant's config names no default. Access is
	// granted only where a tenant says so, so a tenant that configured nothing
	// grants nothing. Deployments with authorization turned off never reach
	// this, since the allow-all authorizer short-circuits before role lookup.
	DefaultRole = RoleNoAccess
)

// builtinRoles maps role name strings to their Role definitions.
var builtinRoles = map[string]Role{
	RoleNoAccess.Name:       RoleNoAccess,
	RoleScriptUploader.Name: RoleScriptUploader,
	RoleViewer.Name:         RoleViewer,
	RoleOperator.Name:       RoleOperator,
	RoleMaintainer.Name:     RoleMaintainer,
	RoleAdmin.Name:          RoleAdmin,
}

// RoleNamesForError lists the config-accepted role spellings for validation
// messages, ordered least to most privileged.
const RoleNamesForError = "no-access, viewer, operator, maintainer, admin, or script-uploader"

// RoleByName looks up a built-in role by its exact string name. Returns the
// role and true if found, or zero value and false if not.
//
// "none" is not a role name, because this product already uses that word for
// the opposite meaning: the authorization provider setting reads none as
// allow-all, so letting a role name share it would put one word on both ends
// of the access spectrum.
//
// Matching is exact on purpose. Folding case or trimming padding here would
// turn names that grant nothing today into live grants the moment this code
// deploys, which is a privilege change nobody reviewed. A name that does not
// match is rejected, and the error lists the names that are accepted.
func RoleByName(name string) (Role, bool) {
	r, ok := builtinRoles[name]
	return r, ok
}

// RoleNameProblem names one config entry whose role does not exist. The entry
// is identified by the subject it names rather than by its position, since
// that is what someone editing the TOML searches for; counting rows in a long
// mapping list is not.
type RoleNameProblem struct {
	// Field is the config key or list, such as "default_role" or
	// "group_mappings".
	Field string
	// KeyName and Key identify the entry within a mapping list, for example
	// "group" and "dca-maestro-developer". Both are empty for default_role,
	// which has no subject.
	KeyName string
	Key     string
	// Value is the role name that does not resolve.
	Value string
}

// String renders the problem with its consequence attached, so the line stands
// on its own wherever it is listed without a surrounding explanation.
func (p RoleNameProblem) String() string {
	if p.Key == "" {
		return fmt.Sprintf("rbac.%s has unknown role %q, so it grants no access", p.Field, p.Value)
	}
	return fmt.Sprintf("rbac.%s %s=%q has unknown role %q, so it grants no access", p.Field, p.KeyName, p.Key, p.Value)
}

// ProblemStrings renders problems for logs and operator-facing surfaces.
func ProblemStrings(problems []RoleNameProblem) []string {
	out := make([]string, 0, len(problems))
	for _, p := range problems {
		out = append(out, p.String())
	}
	return out
}

// GroupToRoleMapping pairs an OIDC group claim value with a Remediation Orchestrator role name.
// Callers convert from their config representation (e.g. tenant.GroupMapping) to this type.
type GroupToRoleMapping struct {
	Group string
	Role  string
}

// ClaimRoleToRoleMapping pairs a token role-claim value with a Remediation Orchestrator role name.
// ClaimRole is the JWT/OIDC role claim, not a Remediation Orchestrator role.
// Callers convert from their config representation (e.g. tenant.ClaimRoleMapping) to this type.
type ClaimRoleToRoleMapping struct {
	ClaimRole string
	Role      string
}

// ClientToRoleMapping pairs an authenticated application client ID with a
// Remediation Orchestrator role name.
type ClientToRoleMapping struct {
	ClientID string
	Role     string
}

// NewRoleMappingFromConfig builds a RoleMapping from group, claim-role, and
// client mappings, and reports every entry whose role name does not exist.
// Every unresolvable name falls closed to RoleNoAccess rather than being
// dropped or guessed, so no caller gains access from a name Remediation Orchestrator cannot
// read. A defaultRole that names nothing, or names something that does not
// resolve, lands on DefaultRole, which denies.
//
// Callers that own a write path turn the problems into a rejection. Callers on
// the read path resolve with what parsed and ignore the problems, so a broken
// entry cannot take a tenant offline mid-request.
func NewRoleMappingFromConfig(
	groups []GroupToRoleMapping,
	claimRoles []ClaimRoleToRoleMapping,
	clients []ClientToRoleMapping,
	defaultRole string,
) (*RoleMapping, []RoleNameProblem) {
	rm := &RoleMapping{}
	var problems []RoleNameProblem
	// An entry naming a role that does not resolve keeps matching its caller
	// but grants nothing. Dropping it instead would send those callers to
	// default_role, so a mapping written to deny someone would start handing
	// them the tenant default. Entries are matched in config order, so a
	// broken entry shadows a later one for the same caller, which is the
	// conservative reading of a config that cannot be understood.
	for _, m := range groups {
		role, ok := RoleByName(m.Role)
		if !ok {
			problems = append(problems, RoleNameProblem{Field: "group_mappings", KeyName: "group", Key: m.Group, Value: m.Role})
			role = RoleNoAccess
		}
		rm.groupEntries = append(rm.groupEntries, groupMappingEntry{Group: m.Group, Role: role})
	}
	for _, m := range claimRoles {
		role, ok := RoleByName(m.Role)
		if !ok {
			problems = append(problems, RoleNameProblem{Field: "role_mappings", KeyName: "claim_role", Key: m.ClaimRole, Value: m.Role})
			role = RoleNoAccess
		}
		rm.roleEntries = append(rm.roleEntries, roleMappingEntry{ClaimRole: m.ClaimRole, Role: role})
	}
	for _, m := range clients {
		role, ok := RoleByName(m.Role)
		if !ok {
			problems = append(problems, RoleNameProblem{Field: "client_mappings", KeyName: "client_id", Key: m.ClientID, Value: m.Role})
			role = RoleNoAccess
		}
		// An entry with no client ID can never match a caller, so it is
		// dropped rather than falling closed.
		if m.ClientID == "" {
			continue
		}
		rm.clientEntries = append(rm.clientEntries, clientMappingEntry{ClientID: m.ClientID, Role: role})
	}
	// Neither a missing default_role nor one that does not resolve grants
	// access. A tenant that named no default never said anyone should get in,
	// and a misspelling of "viewer" is indistinguishable from a misspelling of
	// "no-access", so both land on DefaultRole, which denies.
	switch dr, ok := RoleByName(defaultRole); {
	case ok:
		rm.defaultRole = dr
	case strings.TrimSpace(defaultRole) == "":
		rm.defaultRole = DefaultRole
	default:
		problems = append(problems, RoleNameProblem{Field: "default_role", Value: defaultRole})
		rm.defaultRole = RoleNoAccess
	}
	return rm, problems
}

// RoleMapping maps group claims, role claims, and authenticated client IDs to
// Remediation Orchestrator roles. Group mappings are checked first, followed by role and client
// mappings. Within each mapping type the first match wins.
type RoleMapping struct {
	groupEntries  []groupMappingEntry
	roleEntries   []roleMappingEntry
	clientEntries []clientMappingEntry
	defaultRole   Role
}

type clientMappingEntry struct {
	ClientID string
	Role     Role
}

type groupMappingEntry struct {
	Group string
	Role  Role
}

type roleMappingEntry struct {
	ClaimRole string
	Role      Role
}

// NewRoleMapping returns an empty mapping with DefaultRole as the
// least-privilege fallback.
func NewRoleMapping() *RoleMapping {
	return &RoleMapping{defaultRole: DefaultRole}
}

// AddClient registers an application-client-to-role mapping. Client mappings
// are checked after group and role claim mappings.
func (rm *RoleMapping) AddClient(clientID string, role Role) *RoleMapping {
	rm.clientEntries = append(rm.clientEntries, clientMappingEntry{ClientID: clientID, Role: role})
	return rm
}

// Add registers a group-to-role mapping. The first matching group wins
// during resolution, so add higher-privilege groups first.
func (rm *RoleMapping) Add(group string, role Role) *RoleMapping {
	rm.groupEntries = append(rm.groupEntries, groupMappingEntry{Group: group, Role: role})
	return rm
}

// AddClaimRole registers a role-claim-to-Remediation-Orchestrator-role mapping. Claim role
// mappings are checked after group mappings, before client mappings, and in
// registration order.
func (rm *RoleMapping) AddClaimRole(claimRole string, role Role) *RoleMapping {
	rm.roleEntries = append(rm.roleEntries, roleMappingEntry{ClaimRole: claimRole, Role: role})
	return rm
}

// SetDefaultRole sets the default role to use when no mapping matches.
func (rm *RoleMapping) SetDefaultRole(defaultRole Role) *RoleMapping {
	rm.defaultRole = defaultRole
	return rm
}

// ResolveRole checks explicit mappings before inherited mappings, then applies
// this mapping's default. Inherited defaults never override the tenant default.
func (rm *RoleMapping) ResolveRole(claims *token.Claims, inherited ...*RoleMapping) Role {
	if role, matched := rm.MatchRole(claims); matched {
		return role
	}
	for _, mapping := range inherited {
		if role, matched := mapping.MatchRole(claims); matched {
			return role
		}
	}
	if rm.defaultRole.Name != "" {
		return rm.defaultRole
	}
	return DefaultRole
}

// MatchRole distinguishes an explicit denial from no matching identity, so
// callers can inherit site mappings without overriding tenant denials.
func (rm *RoleMapping) MatchRole(claims *token.Claims) (Role, bool) {
	if rm == nil || claims == nil {
		return Role{}, false
	}
	groupSet := make(map[string]struct{}, len(claims.Groups))
	for _, g := range claims.Groups {
		groupSet[g] = struct{}{}
	}

	for _, entry := range rm.groupEntries {
		if _, ok := groupSet[entry.Group]; ok {
			return entry.Role, true
		}
	}
	claimRoleSet := make(map[string]struct{}, len(claims.Roles))
	for _, role := range claims.Roles {
		claimRoleSet[role] = struct{}{}
	}

	for _, entry := range rm.roleEntries {
		if _, ok := claimRoleSet[entry.ClaimRole]; ok {
			return entry.Role, true
		}
	}
	if clientID := claims.ClientID(); clientID != "" {
		for _, entry := range rm.clientEntries {
			if clientID == entry.ClientID {
				return entry.Role, true
			}
		}
	}

	return Role{}, false
}

// HasScope returns true if the claims holder has the given scope, as
// determined by resolving their role through the provided mapping.
func HasScope(claims *token.Claims, scope string, mapping *RoleMapping) bool {
	role := mapping.ResolveRole(claims)
	return role.Scopes[scope]
}
