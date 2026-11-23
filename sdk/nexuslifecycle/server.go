// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexuslifecycle

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantapi"
)

// ApplyRequest carries deployment inventory and the token accepting its service removals.
type ApplyRequest struct {
	Catalog    Catalog `json:"catalog"`
	Acceptance string  `json:"acceptance"`
}

// RetirementStatus reports unsettled dependency records for an accepted revision
// and earlier retirements, excluding tenants whose current configuration no longer
// applies Nexus. Zero means the retirement wait condition is satisfied.
type RetirementStatus struct {
	Outstanding int64 `json:"outstanding"`
}

// Server exposes deployment catalog planning, application, and retirement status
// through site-admin-authorized NRO routes.
type Server struct {
	logger *slog.Logger
	store  Store
}

// NewServer connects lifecycle API handlers to the service-owned store.
// Call RegisterRoutes to install them on the authorized mux.
func NewServer(logger *slog.Logger, store Store) *Server {
	return &Server{logger: logger, store: store}
}

// RegisterRoutes installs catalog plan/apply and retirement-status endpoints.
// Every endpoint requires site-admin scope because changes can affect all tenants.
func (s *Server) RegisterRoutes(mux *authz.AuthorizedMux) {
	// The inventory spans all tenants and can terminate their workflows.
	mux.HandleFunc("POST /api/v1/nexus/catalog/plan", rbac.ScopeSiteAdmin, s.plan)
	mux.HandleFunc("PUT /api/v1/nexus/catalog", rbac.ScopeSiteAdmin, s.apply)
	mux.HandleFunc("GET /api/v1/nexus/retirements/{revision}", rbac.ScopeSiteAdmin, s.status)
}

func (s *Server) plan(w http.ResponseWriter, r *http.Request) {
	var catalog Catalog
	if apiErr := tenantapi.DecodeJSONBody(w, r, 4<<20, &catalog); apiErr != nil {
		tenantapi.WriteError(w, apiErr)
		return
	}
	if err := catalog.Validate(); err != nil {
		tenantapi.WriteError(w, &tenantapi.APIError{Status: http.StatusBadRequest, Code: "invalid_catalog", Message: err.Error()})
		return
	}
	plan, err := s.store.Plan(r.Context(), catalog)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	if err := tenantapi.WriteJSON(w, http.StatusOK, plan); err != nil {
		s.logger.ErrorContext(r.Context(), "write Nexus catalog response", "error", err)
	}
}

func (s *Server) apply(w http.ResponseWriter, r *http.Request) {
	var input ApplyRequest
	if apiErr := tenantapi.DecodeJSONBody(w, r, 4<<20, &input); apiErr != nil {
		tenantapi.WriteError(w, apiErr)
		return
	}
	if err := input.Catalog.Validate(); err != nil {
		tenantapi.WriteError(w, &tenantapi.APIError{Status: http.StatusBadRequest, Code: "invalid_catalog", Message: err.Error()})
		return
	}
	plan, err := s.store.Apply(r.Context(), input.Catalog, input.Acceptance)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	if err := tenantapi.WriteJSON(w, http.StatusOK, plan); err != nil {
		s.logger.ErrorContext(r.Context(), "write Nexus catalog response", "error", err)
	}
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	revision, err := strconv.ParseInt(r.PathValue("revision"), 10, 64)
	if err != nil || revision <= 0 {
		tenantapi.WriteError(w, &tenantapi.APIError{Status: http.StatusBadRequest, Code: "invalid_revision", Message: "revision must be a positive integer"})
		return
	}
	n, err := s.store.Outstanding(r.Context(), revision)
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	if err := tenantapi.WriteJSON(w, http.StatusOK, RetirementStatus{Outstanding: n}); err != nil {
		s.logger.ErrorContext(r.Context(), "write Nexus retirement status", "error", err)
	}
}

func (s *Server) storeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrRevisionConflict):
		tenantapi.WriteError(w, &tenantapi.APIError{Status: http.StatusConflict, Code: "revision_conflict", Message: err.Error()})
	case errors.Is(err, ErrAcceptanceRequired):
		tenantapi.WriteError(w, &tenantapi.APIError{Status: http.StatusConflict, Code: "removal_acceptance_required", Message: err.Error()})
	default:
		s.logger.ErrorContext(r.Context(), "Nexus catalog operation failed", "error", err)
		tenantapi.WriteError(w, &tenantapi.APIError{Status: http.StatusInternalServerError, Code: "internal_error", Message: "Nexus catalog operation failed"})
	}
}
