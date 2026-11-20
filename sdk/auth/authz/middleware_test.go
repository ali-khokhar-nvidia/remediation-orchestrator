// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package authz

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

type staticAuthorizer struct {
	err error
}

func (a *staticAuthorizer) Authorize(_ context.Context, _ string) error {
	return a.err
}

func (a *staticAuthorizer) IsEnforced() bool {
	return true
}

func TestRequireFuncUnauthorized(t *testing.T) {
	handler := RequireFunc(&staticAuthorizer{
		err: &UnauthorizedError{Reason: "missing claims"},
	}, "workflow:view", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/workflows", nil)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestRequireFuncForbidden(t *testing.T) {
	handler := RequireFunc(&staticAuthorizer{
		err: &ForbiddenError{Scope: "workflow:admin"},
	}, "workflow:admin", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodPost, "/workflows/x/y/disable", nil)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
	}
	if got := rec.Body.String(); got == "" || !strings.Contains(got, `"error":"forbidden"`) || !strings.Contains(got, `"scope":"workflow:admin"`) {
		t.Fatalf("unexpected body: %q", got)
	}
}

func TestRequireFuncForbiddenRendersStatusPageForBrowser(t *testing.T) {
	handler := RequireFunc(&staticAuthorizer{
		err: &ForbiddenError{Scope: "workflow:admin"},
	}, "workflow:admin", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/workflows", nil)
	req.Header.Set("Accept", "text/html")
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Errorf("Content-Type = %q, want text/html; charset=utf-8", got)
	}
	if body := rec.Body.String(); !strings.Contains(body, "Access denied.") || !strings.Contains(body, ">403<") {
		t.Fatalf("unexpected body: %q", body)
	}
}

func TestRequireFuncAllowsRequest(t *testing.T) {
	called := false
	handler := RequireFunc(&staticAuthorizer{}, "workflow:view", func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusAccepted)
	})

	req := httptest.NewRequest(http.MethodGet, "/workflows", nil)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusAccepted)
	}
	if !called {
		t.Fatal("expected wrapped handler to be called")
	}
}

func TestWithAuthorizerResolvesRoleAndScopeChecker(t *testing.T) {
	var gotCtx context.Context
	handler := WithAuthorizer(NewRBACAuthorizer(), http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		gotCtx = r.Context()
	}))

	claims := &token.Claims{Email: "u@example.com", Groups: []string{}}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(token.ContextWithClaims(req.Context(), claims))
	handler.ServeHTTP(httptest.NewRecorder(), req)

	check, ok := rbac.ScopeCheckerFromContext(gotCtx)
	if !ok {
		t.Fatal("ScopeCheckerFromContext() = false, want true")
	}
	// There is no tenant context here, so no tenant granted anything and the
	// checker denies. It is still installed, which is what this pins.
	if check(gotCtx, rbac.ScopeWorkflowList) {
		t.Fatal("no-access should not have workflow:list")
	}
	if check(gotCtx, rbac.ScopeWorkflowAdmin) {
		t.Fatal("no-access should not have workflow:admin")
	}
	if _, ok := rbac.RoleFromContext(gotCtx); ok {
		t.Fatal("RoleFromContext() = true, want false without tenant context")
	}
}

func TestWithAuthorizerAllowAllPromotesToAdmin(t *testing.T) {
	// When authorization is disabled (AllowAllAuthorizer), every caller should be
	// treated as RoleAdmin so client-side capability gating (which serializes
	// RoleFromContext) matches the permissive server-side behavior. Without
	// this, deployments with authorization off but no [rbac] tenant config
	// resolve callers as RoleViewer and falsely show "view-only" UI states.
	tenantUUID := uuid.New()
	tenantCtx := tenant.NewContext(context.Background(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
			tenantUUID: {ParsedConfig: &tenant.ParsedConfig{}},
		},
	})
	tenantCtx = token.ContextWithClaims(tenantCtx, &token.Claims{
		Email: "u@example.com",
	})

	var gotCtx context.Context
	handler := WithAuthorizer(NewAllowAllAuthorizer(), http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		gotCtx = r.Context()
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(tenantCtx)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	role, ok := rbac.RoleFromContext(gotCtx)
	if !ok {
		t.Fatal("RoleFromContext() = false, want true")
	}
	if role.Name != rbac.RoleAdmin.Name {
		t.Fatalf("role = %q, want %q", role.Name, rbac.RoleAdmin.Name)
	}
}

func TestEnsureRoleInContextSkipsWithoutTenant(t *testing.T) {
	claims := &token.Claims{Email: "u@example.com", Groups: []string{"entra-admins"}}
	ctx := token.ContextWithClaims(context.Background(), claims)

	got := ensureRoleInContext(ctx, NewRBACAuthorizer())
	if _, ok := rbac.RoleFromContext(got); ok {
		t.Fatal("RoleFromContext() = true, want false without tenant context")
	}
}

func TestWithAuthorizerResolvesRoleFromTenantMapping(t *testing.T) {
	tenantUUID := uuid.New()
	pc := &tenant.ParsedConfig{
		RBAC: &tenant.RBACConfig{
			GroupMappings: []tenant.GroupMapping{
				{Group: "entra-admins", Role: "admin"},
			},
		},
	}
	tenantCtx := tenant.NewContext(context.Background(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
			tenantUUID: {ParsedConfig: pc},
		},
	})
	tenantCtx = token.ContextWithClaims(tenantCtx, &token.Claims{
		Email:  "admin@example.com",
		Groups: []string{"entra-admins"},
	})

	var gotCtx context.Context
	inner := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		gotCtx = r.Context()
	})
	handler := WithAuthorizer(NewRBACAuthorizer(), inner)

	req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(tenantCtx)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	role, ok := rbac.RoleFromContext(gotCtx)
	if !ok {
		t.Fatal("RoleFromContext() = false, want true")
	}
	if role.Name != rbac.RoleAdmin.Name {
		t.Fatalf("role = %q, want %q", role.Name, rbac.RoleAdmin.Name)
	}
	check, ok := rbac.ScopeCheckerFromContext(gotCtx)
	if !ok {
		t.Fatal("ScopeCheckerFromContext() = false, want true")
	}
	if !check(gotCtx, rbac.ScopeWorkflowAdmin) {
		t.Fatal("admin should have workflow:admin")
	}
}
