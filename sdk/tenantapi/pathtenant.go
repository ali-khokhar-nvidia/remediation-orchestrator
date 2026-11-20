// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tenantapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

// TenantResolver resolves an active tenant from the request path, by tenant
// ID or UUID.
type TenantResolver interface {
	ResolveTenant(context.Context, string) (*tenant.TenantInfo, error)
}

// PathTenantHandler serves a request for the tenant named in its path.
type PathTenantHandler func(http.ResponseWriter, *http.Request, *tenant.TenantInfo)

// WithPathTenant resolves the {tenantID} path value and authorizes scope
// against that tenant's role mappings, falling back to site-wide mappings, so a
// caller's role in one tenant never carries over to another. Register it with
// HandlePublicFunc, because the scope can only be checked once the tenant is
// known.
func WithPathTenant(
	logger *slog.Logger,
	resolver TenantResolver,
	authorizer authz.Authorizer,
	scope string,
	next PathTenantHandler,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Reject an unauthenticated request before looking up a tenant. The
		// target tenant is needed for the later role check.
		if authorizer.IsEnforced() && token.ClaimsFromContext(r.Context()) == nil {
			authz.RequireFunc(authorizer, scope, func(http.ResponseWriter, *http.Request) {})(w, r)
			return
		}

		tenantID := r.PathValue("tenantID")
		info, err := resolver.ResolveTenant(r.Context(), tenantID)
		if err != nil {
			if errors.Is(err, tenantstore.ErrTenantNotFound) {
				WriteError(w, TenantNotFoundError())
				return
			}
			logger.Error("failed to resolve path tenant", "tenantID", tenantID, "error", err)
			WriteError(w, InternalError())
			return
		}
		ctx := tenant.NewContext(r.Context(), &tenant.TenantContext{
			SelectedTenants: []uuid.UUID{info.Tenant.UUID},
			TenantInfos: map[uuid.UUID]*tenant.TenantInfo{
				info.Tenant.UUID: info,
			},
			TenantID: tenantID,
		})
		if authorizer.IsEnforced() {
			role := authz.ResolveRole(ctx, authorizer)
			ctx = rbac.ContextWithRole(ctx, role)
		}
		authz.RequireFunc(authorizer, scope, func(w http.ResponseWriter, r *http.Request) {
			next(w, r, info)
		})(w, r.WithContext(ctx))
	}
}
