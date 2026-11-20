// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package profile

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// testJWT builds a well-formed unsigned JWT; the handler parses without verifying.
func testJWT(t *testing.T, claims map[string]any) string {
	t.Helper()

	segment := func(v any) string {
		encoded, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshalling JWT segment: %v", err)
		}
		return base64.RawURLEncoding.EncodeToString(encoded)
	}
	header := map[string]string{"alg": "HS256", "typ": "JWT"}
	return segment(header) + "." + segment(claims) + ".c2ln"
}

func TestHandlerJSONReportsInheritedSiteRole(t *testing.T) {
	authorizer := authz.NewRBACAuthorizer("site-admins").WithSiteRoleMapping(
		rbac.NewRoleMapping().Add("ops", rbac.RoleOperator))
	tenantUUID := uuid.New()
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantInfos:     map[uuid.UUID]*tenant.TenantInfo{tenantUUID: {}},
	})
	ctx = token.ContextWithAuthentication(ctx, &token.Authentication{
		Claims: &token.Claims{Groups: []string{"ops"}},
	})
	req := httptest.NewRequest(http.MethodGet, "/auth/profile", nil).WithContext(ctx)
	req.Header.Set("Accept", "application/json")
	rec := httptest.NewRecorder()
	Handler(slogt.New(t), authorizer)(rec, req)
	var got profileJSON
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Role != "operator" {
		t.Fatalf("profile role = %q, want operator", got.Role)
	}
}

// TestHandlerJSONReportsAuthenticationState pins the machine-readable view of
// /auth/profile.
//
// The route answers 200 with or without a credential, so the body is all a
// programmatic caller has to go on. maestro_auth_check in tools/mcp-maestro is
// that caller: relaxing the anonymous case quietly returns it to reporting a
// valid token for a request that carried none.
func TestHandlerJSONReportsAuthenticationState(t *testing.T) {
	decodeJSON := func(t *testing.T, authorizer authz.Authorizer, ctx context.Context) map[string]any {
		t.Helper()

		req := httptest.NewRequest(http.MethodGet, "/auth/profile", nil).WithContext(ctx)
		req.Header.Set("Accept", "application/json")

		rec := httptest.NewRecorder()
		Handler(slogt.New(t), authorizer)(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("Content-Type = %q, want application/json; the handler answered a JSON request with %d bytes of markup",
				ct, rec.Body.Len())
		}

		var got map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("response is not JSON: %v (body %q)", err, rec.Body.String())
		}
		return got
	}

	getJSON := func(t *testing.T, ctxAuth *token.Authentication) map[string]any {
		t.Helper()

		ctx := context.Background()
		if ctxAuth != nil {
			ctx = token.ContextWithAuthentication(ctx, ctxAuth)
		}
		return decodeJSON(t, nil, ctx)
	}

	t.Run("anonymous request reports authenticated false", func(t *testing.T) {
		got := getJSON(t, nil)

		if got["authenticated"] != false {
			t.Errorf("authenticated = %v, want false", got["authenticated"])
		}
	})

	// The state that separates "a credential was presented" from "someone is
	// signed in": without it, relaxing the handler to `authn != nil` passes every
	// other subtest.
	t.Run("claims without a token report authenticated false", func(t *testing.T) {
		got := getJSON(t, &token.Authentication{
			Claims:    &token.Claims{Name: "Ada Lovelace", Email: "ada@example.com"},
			Mechanism: "OIDC",
		})

		if got["authenticated"] != false {
			t.Errorf("authenticated = %v, want false when the provider resolved no token", got["authenticated"])
		}
		// Identity is still reported; the field is about the credential.
		if got["email"] != "ada@example.com" {
			t.Errorf("email = %v, want ada@example.com", got["email"])
		}
	})

	t.Run("authenticated request reports the identity without echoing the token", func(t *testing.T) {
		expiry := time.Now().Add(time.Hour).Truncate(time.Second)
		rawToken := testJWT(t, map[string]any{
			"name":  "Ada Lovelace",
			"email": "ada@example.com",
			"exp":   expiry.Unix(),
		})

		got := getJSON(t, &token.Authentication{
			Claims:    &token.Claims{Name: "Ada Lovelace", Email: "ada@example.com"},
			Mechanism: "nvproxy",
			RawToken:  rawToken,
		})

		if got["authenticated"] != true {
			t.Errorf("authenticated = %v, want true", got["authenticated"])
		}
		if got["name"] != "Ada Lovelace" {
			t.Errorf("name = %v, want Ada Lovelace", got["name"])
		}
		if got["email"] != "ada@example.com" {
			t.Errorf("email = %v, want ada@example.com", got["email"])
		}
		if got["auth_provider"] != "nvproxy" {
			t.Errorf("auth_provider = %v, want nvproxy", got["auth_provider"])
		}
		if want := expiry.Format(time.RFC3339); got["expires_at"] != want {
			t.Errorf("expires_at = %v, want %v", got["expires_at"], want)
		}

		// Echoing it back would put a live token in MCP transcripts for nothing.
		for key, value := range got {
			if str, ok := value.(string); ok && strings.Contains(str, rawToken) {
				t.Errorf("field %q leaks the raw token", key)
			}
		}
	})

	// Role is only populated when authz is enforced, so a nil authorizer
	// everywhere would leave a renamed map key free to drop it silently.
	t.Run("role is reported when authorization is enforced", func(t *testing.T) {
		ctx := token.ContextWithAuthentication(context.Background(), &token.Authentication{
			Claims:    &token.Claims{Name: "Ada Lovelace", Email: "ada@example.com"},
			Mechanism: "nvproxy",
			RawToken:  testJWT(t, map[string]any{"email": "ada@example.com"}),
		})
		ctx = rbac.ContextWithRole(ctx, rbac.RoleAdmin)

		got := decodeJSON(t, authz.NewRBACAuthorizer(), ctx)

		if got["role"] != rbac.RoleAdmin.Name {
			t.Errorf("role = %v, want %q", got["role"], rbac.RoleAdmin.Name)
		}
	})

	t.Run("site admin role is reported from group membership", func(t *testing.T) {
		ctx := token.ContextWithAuthentication(context.Background(), &token.Authentication{
			Claims: &token.Claims{
				Name:   "Ada Lovelace",
				Email:  "ada@example.com",
				Groups: []string{"site-admins"},
			},
			Mechanism: "nvproxy",
			RawToken:  testJWT(t, map[string]any{"email": "ada@example.com"}),
		})

		got := decodeJSON(t, authz.NewRBACAuthorizer("site-admins"), ctx)

		if got["role"] != "Site Admin" {
			t.Errorf("role = %v, want Site Admin", got["role"])
		}
	})

	t.Run("browser request still gets the HTML page", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/auth/profile", nil)
		req.Header.Set("Accept", "text/html,application/xhtml+xml")

		rec := httptest.NewRecorder()
		Handler(slogt.New(t), nil)(rec, req)

		// Status and body both matter: htmlutil answers a template failure with
		// http.Error, whose text/plain would satisfy a Content-Type check alone.
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
			t.Errorf("Content-Type = %q, want text/html for a browser request", ct)
		}
		if body := rec.Body.String(); !strings.Contains(body, "No authenticated user") {
			t.Errorf("body does not look like the rendered profile page (%d bytes)", len(body))
		}
	})
}
