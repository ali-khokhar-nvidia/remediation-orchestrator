// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package authz

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// RequireFunc wraps a handler function with scope authorization. Use with
// router.ServeMux.HandleFunc.
func RequireFunc(az Authorizer, scope string, next http.HandlerFunc) http.HandlerFunc {
	return require(az, scope, next)
}

// Require wraps a generic http.Handler with scope authorization. Prefer
// RequireFunc when registering method handlers via HandleFunc.
func Require(az Authorizer, scope string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return require(az, scope, next)
	}
}

func require(az Authorizer, scope string, next http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		err := az.Authorize(r.Context(), scope)
		auditRequest(slog.Default(), r, scope, Enforced(az), err)
		if err == nil {
			next.ServeHTTP(w, r)
			return
		}

		var unauthorizedErr *UnauthorizedError
		if errors.As(err, &unauthorizedErr) {
			writeJSONError(w, http.StatusUnauthorized, map[string]any{
				"error": "unauthorized",
			})
			return
		}

		var forbiddenErr *ForbiddenError
		if errors.As(err, &forbiddenErr) {
			rendered, renderErr := htmlutil.WriteStatusPage(w, r, http.StatusForbidden)
			if renderErr != nil {
				slog.Error("failed to render status page", "status", http.StatusForbidden, "error", renderErr)
			}
			if rendered {
				return
			}
			payload := map[string]any{
				"error": "forbidden",
				"scope": forbiddenErr.Scope,
			}
			writeJSONError(w, http.StatusForbidden, payload)
			return
		}

		rendered, renderErr := htmlutil.WriteStatusPage(w, r, http.StatusInternalServerError)
		if renderErr != nil {
			slog.Error("failed to render status page", "status", http.StatusInternalServerError, "error", renderErr)
		}
		if rendered {
			return
		}
		writeJSONError(w, http.StatusInternalServerError, map[string]any{
			"error": "authorization_failed",
		})
	}
}

func writeJSONError(w http.ResponseWriter, status int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

// WithAuthorizer stashes a scope checker backed by az in the request context,
// pre-resolves the caller's RBAC role when claims are present, and lets UI code
// gate via rbac.Allowed so rendered controls mirror route-level enforcement.
//
// When authorization is disabled (AllowAllAuthorizer), every caller is treated
// as RoleAdmin so client-side capability gating matches the permissive
// route-level behavior.
func WithAuthorizer(az Authorizer, next http.Handler) http.Handler {
	isAuthzEnforced := Enforced(az)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checker := func(ctx context.Context, scope string) bool {
			return az.Authorize(ctx, scope) == nil
		}
		ctx := rbac.ContextWithScopeChecker(r.Context(), checker)
		if !isAuthzEnforced {
			ctx = rbac.ContextWithRole(ctx, rbac.RoleAdmin)
		} else {
			ctx = ensureRoleInContext(ctx, az)
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// ensureRoleInContext resolves the caller's RBAC role once per request when
// claims and tenant context are present. Skips when a role was pre-injected
// (e.g. test harness) or tenant context is not yet available.
func ensureRoleInContext(ctx context.Context, az Authorizer) context.Context {
	if _, ok := rbac.RoleFromContext(ctx); ok {
		return ctx
	}
	if tenant.FromContext(ctx) == nil {
		return ctx
	}
	claims := token.ClaimsFromContext(ctx)
	if claims == nil {
		return ctx
	}
	role := ResolveRole(ctx, az)
	return rbac.ContextWithRole(ctx, role)
}
