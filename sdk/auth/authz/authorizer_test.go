// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package authz

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestAllowAllAuthorizerAuthorize(t *testing.T) {
	authorizer := NewAllowAllAuthorizer()
	if err := authorizer.Authorize(context.Background(), "workflow:admin"); err != nil {
		t.Fatalf("Authorize() error = %v, want nil", err)
	}
}

func TestEnforced(t *testing.T) {
	if Enforced(nil) {
		t.Fatal("nil authorizer should not be enforced")
	}
	if Enforced(NewAllowAllAuthorizer()) {
		t.Fatal("allow-all authorizer should not be enforced")
	}
	if !Enforced(NewRBACAuthorizer()) {
		t.Fatal("RBAC authorizer should be enforced")
	}
}

func TestRBACAuthorizerSiteAdmin(t *testing.T) {
	authorizer := NewRBACAuthorizer("site-admins", "emergency-admins")

	t.Run("allows a configured group", func(t *testing.T) {
		ctx := token.ContextWithClaims(t.Context(), &token.Claims{Groups: []string{"site-admins"}})
		if err := authorizer.Authorize(ctx, rbac.ScopeSiteAdmin); err != nil {
			t.Fatalf("Authorize() error = %v, want nil", err)
		}
	})

	t.Run("allows every scope for a configured group", func(t *testing.T) {
		ctx := contextWithRBACAndClaims(nil, rbac.RoleNoAccess.Name, &token.Claims{Groups: []string{"site-admins"}})
		if err := authorizer.Authorize(ctx, rbac.ScopeWorkflowTerminate); err != nil {
			t.Fatalf("Authorize() error = %v, want nil", err)
		}
	})

	t.Run("rejects tenant admin groups", func(t *testing.T) {
		ctx := token.ContextWithClaims(t.Context(), &token.Claims{Groups: []string{"tenant-admins"}})
		err := authorizer.Authorize(ctx, rbac.ScopeSiteAdmin)
		var forbidden *ForbiddenError
		if !errors.As(err, &forbidden) {
			t.Fatalf("Authorize() error = %v, want ForbiddenError", err)
		}
		if forbidden.Scope != rbac.ScopeSiteAdmin {
			t.Errorf("scope = %q, want %q", forbidden.Scope, rbac.ScopeSiteAdmin)
		}
	})

	t.Run("rejects requests without claims", func(t *testing.T) {
		err := authorizer.Authorize(t.Context(), rbac.ScopeSiteAdmin)
		var unauthorized *UnauthorizedError
		if !errors.As(err, &unauthorized) {
			t.Fatalf("Authorize() error = %v, want UnauthorizedError", err)
		}
	})
}

func tenantInfoWithRBAC(pc *tenant.ParsedConfig) *tenant.TenantInfo {
	return &tenant.TenantInfo{
		ParsedConfig: pc,
	}
}

func TestRoleMappingFromTenantContext(t *testing.T) {
	// Unresolved tenant is not a tenant granting access, so it falls closed.
	// WithRequestContext runs outside WithAuthorizer, so this is defensive.
	t.Run("no tenant context grants nothing", func(t *testing.T) {
		mapping := RoleMappingFromContext(context.Background())
		role := mapping.ResolveRole(&token.Claims{Groups: []string{"any-group"}})
		if role.Name != rbac.RoleNoAccess.Name {
			t.Fatalf("role = %q, want %q", role.Name, rbac.RoleNoAccess.Name)
		}
	})

	t.Run("tenant without RBAC grants nothing", func(t *testing.T) {
		ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{})
		mapping := RoleMappingFromContext(ctx)
		role := mapping.ResolveRole(&token.Claims{Groups: []string{"admins"}})
		if role.Name != rbac.RoleNoAccess.Name {
			t.Fatalf("role = %q, want %q", role.Name, rbac.RoleNoAccess.Name)
		}
	})

	t.Run("uses client, group, and claim role mappings from tenant config", func(t *testing.T) {
		tenantUUID := uuid.New()
		pc := &tenant.ParsedConfig{
			RBAC: &tenant.RBACConfig{
				DefaultRole: "operator",
				ClientMappings: []tenant.ClientMapping{
					{ClientID: "script-manager", Role: "script-uploader"},
				},
				GroupMappings: []tenant.GroupMapping{
					{Group: "entra-admins", Role: "admin"},
					{Group: "entra-maintainers", Role: "maintainer"},
				},
				ClaimRoleMappings: []tenant.ClaimRoleMapping{
					{ClaimRole: "maestro-script-uploader", Role: "maintainer"},
				},
			},
		}
		ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
				tenantUUID: tenantInfoWithRBAC(pc),
			},
		})

		mapping := RoleMappingFromContext(ctx)

		if got := mapping.ResolveRole(&token.Claims{AuthorizedParty: "script-manager"}).Name; got != "script-uploader" {
			t.Errorf("client role = %q, want script-uploader", got)
		}
		if got := mapping.ResolveRole(&token.Claims{Groups: []string{"entra-admins"}}).Name; got != "admin" {
			t.Errorf("admin role = %q, want admin", got)
		}
		if got := mapping.ResolveRole(&token.Claims{Groups: []string{"entra-maintainers"}}).Name; got != "maintainer" {
			t.Errorf("maintainer role = %q, want maintainer", got)
		}
		if got := mapping.ResolveRole(&token.Claims{Roles: []string{"maestro-script-uploader"}}).Name; got != "maintainer" {
			t.Errorf("claim role = %q, want maintainer", got)
		}
		if got := mapping.ResolveRole(&token.Claims{Groups: []string{"no-match"}}).Name; got != "operator" {
			t.Errorf("default role = %q, want operator", got)
		}
	})

	t.Run("uses explicit no-access default while preserving group matches", func(t *testing.T) {
		tenantUUID := uuid.New()
		pc := &tenant.ParsedConfig{
			RBAC: &tenant.RBACConfig{
				DefaultRole: "no-access",
				GroupMappings: []tenant.GroupMapping{
					{Group: "entra-admins", Role: "admin"},
				},
			},
		}
		ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
				tenantUUID: tenantInfoWithRBAC(pc),
			},
		})

		mapping := RoleMappingFromContext(ctx)
		if got := mapping.ResolveRole(&token.Claims{Groups: []string{"no-match"}}).Name; got != "no-access" {
			t.Errorf("unmatched role = %q, want no-access", got)
		}
		if got := mapping.ResolveRole(&token.Claims{Groups: []string{"entra-admins"}}).Name; got != "admin" {
			t.Errorf("matched role = %q, want admin", got)
		}
	})

	t.Run("skips unknown roles in group mappings", func(t *testing.T) {
		tenantUUID := uuid.New()
		pc := &tenant.ParsedConfig{
			RBAC: &tenant.RBACConfig{
				GroupMappings: []tenant.GroupMapping{
					{Group: "bad-role-group", Role: "not-a-role"},
					{Group: "entra-admins", Role: "admin"},
				},
			},
		}
		ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
				tenantUUID: tenantInfoWithRBAC(pc),
			},
		})

		mapping := RoleMappingFromContext(ctx)
		if got := mapping.ResolveRole(&token.Claims{Groups: []string{"entra-admins"}}).Name; got != "admin" {
			t.Errorf("admin role = %q, want admin", got)
		}
	})
}

func TestRoleMappingFromContextDerivesFromTenantInfo(t *testing.T) {
	tenantUUID := uuid.New()
	pc := &tenant.ParsedConfig{
		RBAC: &tenant.RBACConfig{DefaultRole: "operator"},
	}
	info := tenantInfoWithRBAC(pc)
	ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantInfos:     map[uuid.UUID]*tenant.TenantInfo{tenantUUID: info},
	})

	first := RoleMappingFromContext(ctx)
	second := RoleMappingFromContext(ctx)
	if first == second {
		t.Fatal("expected RoleMappingFromContext to derive a fresh mapping from request tenant config")
	}
	if got := first.ResolveRole(&token.Claims{}).Name; got != "operator" {
		t.Fatalf("role = %q, want operator", got)
	}
	if got := second.ResolveRole(&token.Claims{}).Name; got != "operator" {
		t.Fatalf("role = %q, want operator", got)
	}
}

func TestRoleMappingFromContextRefreshesOnTenantSwitch(t *testing.T) {
	tenantA := uuid.New()
	tenantB := uuid.New()

	ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantA},
		TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
			tenantA: tenantInfoWithRBAC(&tenant.ParsedConfig{
				RBAC: &tenant.RBACConfig{DefaultRole: "admin"},
			}),
		},
	})

	roleA := RoleMappingFromContext(ctx).ResolveRole(&token.Claims{})
	if roleA.Name != "admin" {
		t.Fatalf("tenant A role = %q, want admin", roleA.Name)
	}

	ctx = tenant.NewContext(ctx, &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantB},
		TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
			tenantB: tenantInfoWithRBAC(&tenant.ParsedConfig{
				RBAC: &tenant.RBACConfig{DefaultRole: "viewer"},
			}),
		},
	})

	roleB := RoleMappingFromContext(ctx).ResolveRole(&token.Claims{})
	if roleB.Name != "viewer" {
		t.Fatalf("tenant B role = %q, want viewer after switch", roleB.Name)
	}
}

func TestRBACAuthorizerAuthorize(t *testing.T) {
	authorizer := NewRBACAuthorizer()

	t.Run("missing claims is unauthorized", func(t *testing.T) {
		err := authorizer.Authorize(context.Background(), rbac.ScopeWorkflowList)
		var unauthorized *UnauthorizedError
		if !errors.As(err, &unauthorized) {
			t.Fatalf("Authorize() error = %v, want *UnauthorizedError", err)
		}
	})

	ctx := contextWithRBACAndClaims(
		[]tenant.GroupMapping{{Group: "entra-admins", Role: "admin"}},
		rbac.RoleViewer.Name,
		&token.Claims{Groups: []string{"entra-admins"}},
	)

	t.Run("admin has workflow:admin", func(t *testing.T) {
		if err := authorizer.Authorize(ctx, rbac.ScopeWorkflowAdmin); err != nil {
			t.Fatalf("Authorize() error = %v, want nil", err)
		}
	})

	t.Run("claim role grants configured Maestro role scopes", func(t *testing.T) {
		tenantUUID := uuid.New()
		roleCtx := tenant.NewContext(context.Background(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
				tenantUUID: tenantInfoWithRBAC(&tenant.ParsedConfig{RBAC: &tenant.RBACConfig{
					ClaimRoleMappings: []tenant.ClaimRoleMapping{
						{ClaimRole: "maestro-script-uploader", Role: "maintainer"},
					},
				}}),
			},
		})
		roleCtx = token.ContextWithClaims(roleCtx, &token.Claims{Roles: []string{"maestro-script-uploader"}})

		if err := authorizer.Authorize(roleCtx, rbac.ScopeScriptWrite); err != nil {
			t.Fatalf("Authorize() error = %v, want nil", err)
		}
	})

	t.Run("application client receives only script uploader scopes", func(t *testing.T) {
		tenantUUID := uuid.New()
		clientCtx := tenant.NewContext(context.Background(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
				tenantUUID: tenantInfoWithRBAC(&tenant.ParsedConfig{RBAC: &tenant.RBACConfig{
					ClientMappings: []tenant.ClientMapping{
						{ClientID: "script-manager", Role: "script-uploader"},
					},
				}}),
			},
		})
		clientCtx = token.ContextWithClaims(clientCtx, &token.Claims{AuthorizedParty: "script-manager"})

		for _, scope := range []string{rbac.ScopeScriptRead, rbac.ScopeScriptWrite, rbac.ScopeScriptDelete} {
			if err := authorizer.Authorize(clientCtx, scope); err != nil {
				t.Errorf("Authorize(%q) error = %v, want nil", scope, err)
			}
		}
		for _, scope := range []string{rbac.ScopeScriptAdmin, rbac.ScopeWorkflowAdmin} {
			err := authorizer.Authorize(clientCtx, scope)
			var forbidden *ForbiddenError
			if !errors.As(err, &forbidden) {
				t.Errorf("Authorize(%q) error = %v, want ForbiddenError", scope, err)
			}
		}
	})

	t.Run("viewer lacks workflow:admin", func(t *testing.T) {
		viewerCtx := contextWithRBACAndClaims(nil, rbac.RoleViewer.Name, &token.Claims{Email: "u@example.com"})
		err := authorizer.Authorize(viewerCtx, rbac.ScopeWorkflowAdmin)
		var forbidden *ForbiddenError
		if !errors.As(err, &forbidden) {
			t.Fatalf("Authorize() error = %v, want *ForbiddenError", err)
		}
		if forbidden.Scope != rbac.ScopeWorkflowAdmin {
			t.Errorf("forbidden scope = %q, want %q", forbidden.Scope, rbac.ScopeWorkflowAdmin)
		}
	})

	t.Run("none lacks viewer scopes", func(t *testing.T) {
		noneCtx := contextWithRBACAndClaims(nil, rbac.RoleNoAccess.Name, &token.Claims{Email: "u@example.com"})
		err := authorizer.Authorize(noneCtx, rbac.ScopeWorkflowList)
		var forbidden *ForbiddenError
		if !errors.As(err, &forbidden) {
			t.Fatalf("Authorize() error = %v, want *ForbiddenError", err)
		}
	})

	t.Run("pre-resolved role bypasses mapping", func(t *testing.T) {
		viewerCtx := rbac.ContextWithRole(
			token.ContextWithClaims(context.Background(), &token.Claims{Email: "u@example.com"}),
			rbac.RoleOperator,
		)
		if err := authorizer.Authorize(viewerCtx, rbac.ScopeWorkflowOperate); err != nil {
			t.Fatalf("Authorize() error = %v, want nil", err)
		}
		if err := authorizer.Authorize(viewerCtx, rbac.ScopeWorkflowAdmin); err == nil {
			t.Fatal("Authorize() error = nil, want forbidden")
		}
	})
}

func contextWithRBACAndClaims(
	mappings []tenant.GroupMapping,
	defaultRole string,
	claims *token.Claims,
) context.Context {
	tenantUUID := uuid.New()
	pc := &tenant.ParsedConfig{
		RBAC: &tenant.RBACConfig{
			DefaultRole:   defaultRole,
			GroupMappings: mappings,
		},
	}
	ctx := tenant.NewContext(context.Background(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
			tenantUUID: tenantInfoWithRBAC(pc),
		},
	})
	return token.ContextWithClaims(ctx, claims)
}

// A misspelled default_role denies like an explicit lockdown rather than
// serving reads. The tenant asked for something we could not resolve, and
// guessing viewer would quietly hand out the access the config meant to
// withhold. Mappings the config got right keep working, so one bad line
// costs the tenant its default and nothing else.
func TestRBACAuthorizerUnknownDefaultRoleDenies(t *testing.T) {
	t.Parallel()

	mappings := []tenant.GroupMapping{{Group: "tenant-ops", Role: "operator"}}
	authorizer := NewRBACAuthorizer("site-admins")

	unmapped := contextWithRBACAndClaims(mappings, "restrikted",
		&token.Claims{Email: "outsider@example.com", Groups: []string{"unrelated"}})
	if err := authorizer.Authorize(unmapped, rbac.ScopeWorkflowList); err == nil {
		t.Error("unmapped caller was allowed to read a tenant whose default_role does not resolve")
	}

	mapped := contextWithRBACAndClaims(mappings, "restrikted",
		&token.Claims{Email: "op@example.com", Groups: []string{"tenant-ops"}})
	if err := authorizer.Authorize(mapped, rbac.ScopeWorkflowList); err != nil {
		t.Errorf("mapped caller denied: %v; a bad default must not invalidate the mappings that parsed", err)
	}

	admin := contextWithRBACAndClaims(mappings, "restrikted",
		&token.Claims{Email: "admin@example.com", Groups: []string{"site-admins"}})
	if err := authorizer.Authorize(admin, rbac.ScopeWorkflowList); err != nil {
		t.Errorf("site admin denied: %v; they are the ones who fix the config", err)
	}

	// A tenant that never configured a default granted nobody anything, so an
	// unmatched caller is denied there too. The reported problem is what
	// separates the two cases, not the outcome.
	noDefault := contextWithRBACAndClaims(mappings, "",
		&token.Claims{Email: "outsider@example.com", Groups: []string{"unrelated"}})
	if err := authorizer.Authorize(noDefault, rbac.ScopeWorkflowList); err == nil {
		t.Error("caller allowed on a tenant with no default_role; access is granted only where a tenant grants it")
	}
}

func TestSiteMappingPrecedence(t *testing.T) {
	for _, test := range []struct {
		name   string
		tenant *rbac.RoleMapping
		site   *rbac.RoleMapping
		claims *token.Claims
		want   string
	}{
		{"tenant group overrides site", rbac.NewRoleMapping().Add("ops", rbac.RoleAdmin), rbac.NewRoleMapping().Add("ops", rbac.RoleOperator), &token.Claims{Groups: []string{"ops"}}, "admin"},
		{"tenant role overrides site group", rbac.NewRoleMapping().AddClaimRole("local", rbac.RoleMaintainer), rbac.NewRoleMapping().Add("ops", rbac.RoleOperator), &token.Claims{Groups: []string{"ops"}, Roles: []string{"local"}}, "maintainer"},
		{"tenant client overrides site group", rbac.NewRoleMapping().AddClient("client", rbac.RoleViewer), rbac.NewRoleMapping().Add("ops", rbac.RoleAdmin), &token.Claims{Groups: []string{"ops"}, AuthorizedParty: "client"}, "viewer"},
		{"tenant denial overrides site", rbac.NewRoleMapping().Add("ops", rbac.RoleNoAccess), rbac.NewRoleMapping().Add("ops", rbac.RoleAdmin), &token.Claims{Groups: []string{"ops"}}, "no-access"},
		{"tenant grant overrides site denial", rbac.NewRoleMapping().Add("ops", rbac.RoleViewer), rbac.NewRoleMapping().Add("ops", rbac.RoleNoAccess), &token.Claims{Groups: []string{"ops"}}, "viewer"},
		{"unrelated tenant mapping permits inheritance", rbac.NewRoleMapping().Add("other", rbac.RoleAdmin), rbac.NewRoleMapping().Add("ops", rbac.RoleOperator), &token.Claims{Groups: []string{"ops"}}, "operator"},
		{"site role overrides tenant default", rbac.NewRoleMapping().SetDefaultRole(rbac.RoleAdmin), rbac.NewRoleMapping().AddClaimRole("reader", rbac.RoleViewer), &token.Claims{Roles: []string{"reader"}}, "viewer"},
		{"site client overrides tenant default", rbac.NewRoleMapping(), rbac.NewRoleMapping().AddClient("client", rbac.RoleOperator), &token.Claims{AuthorizedParty: "client"}, "operator"},
		{"site denial overrides tenant default", rbac.NewRoleMapping().SetDefaultRole(rbac.RoleAdmin), rbac.NewRoleMapping().Add("ops", rbac.RoleNoAccess), &token.Claims{Groups: []string{"ops"}}, "no-access"},
		{"unmatched uses tenant default", rbac.NewRoleMapping().SetDefaultRole(rbac.RoleViewer), rbac.NewRoleMapping().SetDefaultRole(rbac.RoleAdmin), &token.Claims{}, "viewer"},
		{"site group precedes role and client", rbac.NewRoleMapping(), rbac.NewRoleMapping().Add("ops", rbac.RoleOperator).AddClaimRole("reader", rbac.RoleViewer).AddClient("client", rbac.RoleAdmin), &token.Claims{Groups: []string{"ops"}, Roles: []string{"reader"}, AuthorizedParty: "client"}, "operator"},
		{"site role precedes client", rbac.NewRoleMapping(), rbac.NewRoleMapping().AddClaimRole("reader", rbac.RoleViewer).AddClient("client", rbac.RoleAdmin), &token.Claims{Roles: []string{"reader"}, AuthorizedParty: "client"}, "viewer"},
		{"site first match wins", rbac.NewRoleMapping(), rbac.NewRoleMapping().Add("first", rbac.RoleViewer).Add("second", rbac.RoleAdmin), &token.Claims{Groups: []string{"second", "first"}}, "viewer"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.tenant.ResolveRole(test.claims, test.site).Name; got != test.want {
				t.Fatalf("role = %q, want %q", got, test.want)
			}
		})
	}
}

func TestSiteMappingAuthorizationAndCachedRoleAgree(t *testing.T) {
	siteMapping := rbac.NewRoleMapping().Add("ops", rbac.RoleOperator)
	for _, groups := range [][]string{nil, {"", " "}, {"site-admins"}} {
		authorizer := NewRBACAuthorizer(groups...).WithSiteRoleMapping(siteMapping)
		for callerGroup, wantAllowed := range map[string]bool{"ops": true, "unmapped": false} {
			ctx := contextWithRBACAndClaims(nil, "no-access", &token.Claims{Groups: []string{callerGroup}})
			if got := authorizer.Authorize(ctx, rbac.ScopeWorkflowOperate) == nil; got != wantAllowed {
				t.Fatalf("groups %v, caller %s: direct authorization = %v, want %v", groups, callerGroup, got, wantAllowed)
			}
			handler := WithAuthorizer(authorizer, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				role, ok := rbac.RoleFromContext(r.Context())
				if !ok || role.Scopes[rbac.ScopeWorkflowOperate] != wantAllowed {
					t.Errorf("groups %v, caller %s: cached role = %v, present = %v", groups, callerGroup, role.Name, ok)
				}
				if got := rbac.Allowed(r.Context(), rbac.ScopeWorkflowOperate); got != wantAllowed {
					t.Errorf("groups %v, caller %s: UI authorization = %v, want %v", groups, callerGroup, got, wantAllowed)
				}
			}))
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx))
		}
	}
}

func TestSiteMappingCannotGrantOrRevokeSiteAdmin(t *testing.T) {
	authorizer := NewRBACAuthorizer("site-admins").WithSiteRoleMapping(
		rbac.NewRoleMapping().Add("ops", rbac.RoleAdmin).Add("site-admins", rbac.RoleNoAccess))
	ctx := contextWithRBACAndClaims(nil, "no-access", &token.Claims{Groups: []string{"ops"}})
	if err := authorizer.Authorize(ctx, rbac.ScopeSiteAdmin); err == nil {
		t.Fatal("site admin scope granted by a mapped admin role")
	}
	ctx = token.ContextWithClaims(ctx, &token.Claims{Groups: []string{"site-admins"}})
	if err := authorizer.Authorize(ctx, rbac.ScopeSiteAdmin); err != nil {
		t.Fatalf("site admin denied by mapping: %v", err)
	}
	if err := authorizer.Authorize(t.Context(), rbac.ScopeWorkflowList); err == nil {
		t.Fatal("anonymous caller granted access")
	}
}

func TestSiteMappingRequiresLoadedTenantConfig(t *testing.T) {
	authorizer := NewRBACAuthorizer("site-admins").WithSiteRoleMapping(rbac.NewRoleMapping().Add("ops", rbac.RoleOperator))
	tenantUUID := uuid.New()
	for name, ctx := range map[string]context.Context{
		"no tenant context": t.Context(),
		"tenant not loaded": tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantUUID}}),
		"broken tenant config": tenant.NewContext(t.Context(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantInfos:     map[uuid.UUID]*tenant.TenantInfo{tenantUUID: {ConfigParseError: "invalid TOML"}},
		}),
	} {
		t.Run(name, func(t *testing.T) {
			opsCtx := token.ContextWithClaims(ctx, &token.Claims{Groups: []string{"ops"}})
			if got := ResolveRole(opsCtx, authorizer).Name; got != "no-access" {
				t.Fatalf("role = %q, want no-access", got)
			}
			if err := authorizer.Authorize(opsCtx, rbac.ScopeWorkflowOperate); err == nil {
				t.Fatal("site mapping granted access without a loaded tenant config")
			}
			adminCtx := token.ContextWithClaims(ctx, &token.Claims{Groups: []string{"site-admins"}})
			if err := authorizer.Authorize(adminCtx, rbac.ScopeTenantWrite); err != nil {
				t.Fatalf("site admin denied: %v", err)
			}
		})
	}
}

func TestResolveRoleRecomputesTargetTenant(t *testing.T) {
	authorizer := NewRBACAuthorizer("site-admins").WithSiteRoleMapping(rbac.NewRoleMapping().Add("ops", rbac.RoleOperator))
	ctx := contextWithRBACAndClaims(nil, "no-access", &token.Claims{Groups: []string{"ops"}})
	ctx = rbac.ContextWithRole(ctx, rbac.RoleAdmin)
	if got := ResolveRole(ctx, authorizer).Name; got != "operator" {
		t.Fatalf("inherited role = %q, want operator", got)
	}
	tc := tenant.FromContext(ctx)
	tc.PrimaryTenant().ParsedConfig.RBAC.GroupMappings = []tenant.GroupMapping{{Group: "ops", Role: "viewer"}}
	if got := ResolveRole(ctx, authorizer).Name; got != "viewer" {
		t.Fatalf("target tenant role = %q, want viewer", got)
	}
}
