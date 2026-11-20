// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tenantapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

type fixedTenantResolver struct {
	info *tenant.TenantInfo
}

func (r fixedTenantResolver) ResolveTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return r.info, nil
}

func TestWithPathTenantSiteMapping(t *testing.T) {
	az := authz.NewRBACAuthorizer("site-admins").WithSiteRoleMapping(
		rbac.NewRoleMapping().Add("ops", rbac.RoleOperator))
	for _, test := range []struct {
		name       string
		mappings   []tenant.GroupMapping
		wantStatus int
	}{
		{"inherits site operator", nil, http.StatusOK},
		{"target tenant viewer overrides site operator", []tenant.GroupMapping{{Group: "ops", Role: "viewer"}}, http.StatusForbidden},
		{"target tenant denial overrides site operator", []tenant.GroupMapping{{Group: "ops", Role: "no-access"}}, http.StatusForbidden},
	} {
		t.Run(test.name, func(t *testing.T) {
			info := &tenant.TenantInfo{
				Tenant:       &tenantstore.Tenant{UUID: uuid.New()},
				ParsedConfig: &tenant.ParsedConfig{RBAC: &tenant.RBACConfig{GroupMappings: test.mappings}},
			}
			handler := WithPathTenant(slogt.New(t), fixedTenantResolver{info}, az, rbac.ScopeWorkflowOperate,
				func(w http.ResponseWriter, r *http.Request, _ *tenant.TenantInfo) {
					if role, _ := rbac.RoleFromContext(r.Context()); role.Name != "operator" {
						t.Errorf("target role = %q, want operator", role.Name)
					}
					w.WriteHeader(http.StatusOK)
				})
			ctx := token.ContextWithClaims(t.Context(), &token.Claims{Groups: []string{"ops"}})
			ctx = rbac.ContextWithRole(ctx, rbac.RoleAdmin)
			req := httptest.NewRequest(http.MethodGet, "/api/v1/tenants/target", nil).WithContext(ctx)
			req.SetPathValue("tenantID", "target")
			rec := httptest.NewRecorder()
			handler(rec, req)
			if rec.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, test.wantStatus, rec.Body.String())
			}
		})
	}
}
