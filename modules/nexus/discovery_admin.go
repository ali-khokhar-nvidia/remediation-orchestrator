// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"log/slog"
	"net/http"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantapi"
)

type discoveryAdmin struct{ logger *slog.Logger }

// RegisterRoutes installs the deployment-wide cache flush command.
// Neither tenant administration nor ordinary REPL write access suffices.
func (a *discoveryAdmin) RegisterRoutes(mux *authz.AuthorizedMux) {
	mux.HandleFunc("POST /api/v1/nexus/discovery/flush", rbac.ScopeSiteAdmin, func(w http.ResponseWriter, r *http.Request) {
		tc := temporalutil.ClientFromContext(r.Context())
		if err := tc.SignalWorkflow(r.Context(), DiscoveryWorkflowID, "", discoveryFlush, struct{}{}); err != nil {
			a.logger.ErrorContext(r.Context(), "send Nexus discovery flush", "error", err)
			tenantapi.WriteError(w, &tenantapi.APIError{Status: http.StatusInternalServerError, Code: "discovery_admin_error", Message: "Could not confirm the Nexus discovery flush; try again later"})
			return
		}
		if err := tenantapi.WriteJSON(w, http.StatusAccepted, struct{}{}); err != nil {
			a.logger.ErrorContext(r.Context(), "write Nexus discovery flush acknowledgment", "error", err)
		}
	})
}
