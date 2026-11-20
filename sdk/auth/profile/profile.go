// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package profile

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/provider"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	authtemplates "github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/templates"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/jwtutil"
)

// Handler serves /auth/profile as the HTML page, or as profileJSON when the
// caller sends Accept: application/json. The route answers 200 either way, so
// the JSON shape exists to give a programmatic caller something to read.
func Handler(logger *slog.Logger, authorizer authz.Authorizer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		authn := token.AuthenticationFromContext(r.Context())
		data := htmlutil.MapPage{
			"Title":         "Profile",
			"HasValidToken": false,
		}

		if authn != nil && authn.Claims != nil {
			claims := authn.Claims
			data["Name"] = claims.Name
			data["Email"] = claims.Email
			role, ok := rbac.RoleFromContext(r.Context())
			if !ok {
				role = authz.ResolveRole(r.Context(), authorizer)
			}
			if authz.Enforced(authorizer) {
				if authorizer.Authorize(r.Context(), rbac.ScopeSiteAdmin) == nil {
					data["Role"] = "Site Admin"
					data["Capabilities"] = allCapabilities()
				} else {
					data["Role"] = role.Name
					data["Capabilities"] = roleCapabilities(role)
				}
			}
		}

		if authn != nil {
			data["AuthProvider"] = authn.Mechanism
			data["HasOIDCSession"] = authn.Mechanism == provider.NameOIDC

			if authn.RawToken != "" {
				data["Token"] = authn.RawToken
				data["HasValidToken"] = true

				if authn.AuthHeader != "" {
					data["CurlCommand"] = curlCommand(r.Host, authn.AuthHeader)
				}

				userJWT, parseErr := jwtutil.ParseUnverifiedClaims(authn.RawToken)
				if parseErr != nil {
					logger.Error("failed to parse JWT for profile", slog.Any("error", parseErr))
				} else {
					data["JWTClaims"] = userJWT

					if exp, ok := userJWT["exp"].(float64); ok {
						data["ExpiryTime"] = time.Unix(int64(exp), 0).Format(time.RFC3339)
					}

					// Derive name/email from JWT if claims didn't provide them
					if data["Name"] == "" || data["Name"] == nil {
						if name, ok := userJWT["name"].(string); ok {
							data["Name"] = name
						}
					}
					if data["Email"] == "" || data["Email"] == nil {
						if email, ok := userJWT["email"].(string); ok {
							data["Email"] = email
						}
					}
				}
			}
		}

		// The route stays reachable without a credential — gating the page that
		// explains a failed login on a working login would be circular, so
		// "/auth/" sits in RequireLogin's public prefixes. It therefore never
		// rejects for auth reasons, and the status code carries no
		// authentication signal; only the body does.
		if strings.Contains(r.Header.Get("Accept"), "application/json") {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(profileJSON{ //nolint:errcheck
				Authenticated: data["HasValidToken"] == true,
				AuthProvider:  fieldString(data, "AuthProvider"),
				Name:          fieldString(data, "Name"),
				Email:         fieldString(data, "Email"),
				Role:          fieldString(data, "Role"),
				ExpiresAt:     fieldString(data, "ExpiryTime"),
			})
			return
		}

		htmlutil.RenderTemplate(r.Context(), authtemplates.FS, "profile.html", w, data)
	}
}

// profileJSON is the machine-readable view of /auth/profile. The token is
// omitted: a caller verifying a credential it already holds gains nothing from
// having it echoed back.
//
// Authenticated means a provider resolved and validated a raw token.
type profileJSON struct {
	Authenticated bool   `json:"authenticated"`
	AuthProvider  string `json:"auth_provider,omitempty"`
	Name          string `json:"name,omitempty"`
	Email         string `json:"email,omitempty"`
	Role          string `json:"role,omitempty"`
	ExpiresAt     string `json:"expires_at,omitempty"`
}

// fieldString reads a rendered page field, so the JSON reports what the page
// reports and inherits its JWT name/email fallbacks. The keys are string
// literals in both places: renaming one yields an empty field, not an error.
func fieldString(data htmlutil.MapPage, key string) string {
	switch v := data[key].(type) {
	case nil:
		return ""
	case string:
		return v
	default:
		return fmt.Sprintf("%v", v)
	}
}

// curlCommand renders a copy-pasteable request that reproduces an authenticated
// API call carrying the given auth header.
func curlCommand(host, authHeader string) string {
	return fmt.Sprintf(
		"curl -k -X POST https://%s/api/v1/script/print.star/entrypoint \\\n"+
			"  -H \"%s\" \\\n"+
			"  -H \"Content-Type: application/json\" \\\n"+
			"  -d '{}'",
		host, authHeader,
	)
}

type capabilityGroup struct {
	Resource   string
	Operations []string
}

func roleCapabilities(role rbac.Role) []capabilityGroup {
	operationsByResource := make(map[string][]string)
	resourceOrder := make([]string, 0)
	capabilities := make([]capabilityGroup, 0)

	for _, scope := range rbac.AllScopes {
		if !role.Scopes[scope] {
			continue
		}
		resource := scope
		operation := ""
		if idx := strings.Index(scope, ":"); idx >= 0 {
			resource = scope[:idx]
			operation = scope[idx+1:]
		}
		if _, exists := operationsByResource[resource]; !exists {
			resourceOrder = append(resourceOrder, resource)
		}
		operationsByResource[resource] = append(operationsByResource[resource], operation)
	}
	for _, resource := range resourceOrder {
		capabilities = append(capabilities, capabilityGroup{
			Resource:   resource,
			Operations: operationsByResource[resource],
		})
	}
	return capabilities
}

func allCapabilities() []capabilityGroup {
	scopes := make(map[string]bool, len(rbac.AllScopes))
	for _, scope := range rbac.AllScopes {
		scopes[scope] = true
	}
	return roleCapabilities(rbac.Role{Scopes: scopes})
}
