// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// This file implements HTTP endpoints for managing pipeline domain threshold
// overrides.

package screentest

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
)

const maxDomainThresholdOverrideRequestBytes = 32 << 10 // 32KB

const (
	domainThresholdOverrideTerminalStateUsed        = "used"
	domainThresholdOverrideTerminalStateInvalidated = "invalidated"
)

type createDomainThresholdOverrideRequest struct {
	Domain         string               `json:"domain"`
	Phases         []pipeline.PhaseType `json:"phases"`
	MinNodes       int                  `json:"min_nodes"`
	OverrideReason string               `json:"override_reason"`
}

type revokeDomainThresholdOverrideConflictResponse struct {
	State             string `json:"state"`
	InvalidatedReason string `json:"invalidated_reason,omitempty"`
}

func thresholdOverrideScopeFromRequest(r *http.Request) (pipeline.PipelineScope, error) {
	view, err := screenTestResultsViewFromRequest(r)
	if err != nil {
		return pipeline.PipelineScope{}, err
	}
	scope, ok := view.pipelineScope()
	if !ok {
		return pipeline.PipelineScope{}, fmt.Errorf("threshold overrides require a pipeline")
	}
	return scope, nil
}

func (m *Module) handleCreateDomainThresholdOverride(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	scope, err := thresholdOverrideScopeFromRequest(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxDomainThresholdOverrideRequestBytes)

	var req createDomainThresholdOverrideRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	req.Domain = strings.TrimSpace(req.Domain)
	if req.Domain == "" {
		http.Error(w, "domain is required", http.StatusBadRequest)
		return
	}
	if len(req.Domain) > maxDomainNameLength {
		http.Error(w, "domain is too long", http.StatusBadRequest)
		return
	}
	if req.MinNodes < 1 {
		http.Error(w, "min_nodes must be greater than 0", http.StatusBadRequest)
		return
	}
	hostnames, err := m.domainHostnames(ctx, req.Domain)
	if err != nil {
		slog.ErrorContext(ctx, "failed to resolve domain for threshold override", "error", err, "domain", req.Domain)
		http.Error(w, "failed to resolve domain", http.StatusInternalServerError)
		return
	}
	if len(hostnames) == 0 {
		http.Error(w, "unknown domain", http.StatusNotFound)
		return
	}
	if req.MinNodes > len(hostnames) {
		http.Error(w, "min_nodes cannot exceed the domain's current node count", http.StatusBadRequest)
		return
	}
	createdAt := time.Now().UTC()
	_, err = pipeline.CreatePipelineDomainThresholdOverride(ctx, m.pool, router.UserFromRequest(r), pipeline.CreatePipelineDomainThresholdOverrideArgs{
		Scope:          scope,
		DomainName:     req.Domain,
		Phases:         req.Phases,
		MinNodes:       req.MinNodes,
		OverrideReason: req.OverrideReason,
		CreatedAt:      createdAt,
	})
	if err != nil {
		if pipeline.IsPipelineDomainThresholdOverrideValidationError(err) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		slog.ErrorContext(ctx, "failed to create domain threshold override", "error", err, "domain", req.Domain)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
}

func (m *Module) handleRevokeDomainThresholdOverride(w http.ResponseWriter, r *http.Request) {
	scope, err := thresholdOverrideScopeFromRequest(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	overrideID, err := strconv.ParseInt(r.PathValue("overrideID"), 10, 64)
	if err != nil || overrideID <= 0 {
		http.Error(w, "override ID must be positive", http.StatusBadRequest)
		return
	}

	result, err := pipeline.InvalidatePipelineDomainThresholdOverrides(r.Context(), m.pool, pipeline.InvalidatePipelineDomainThresholdOverridesArgs{
		Scope:             scope,
		OverrideIDs:       []int64{overrideID},
		InvalidatedAt:     time.Now().UTC(),
		InvalidatedReason: fmt.Sprintf("revoked by %s", router.UserFromRequest(r)),
	})
	if err != nil {
		if pipeline.IsPipelineDomainThresholdOverrideValidationError(err) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		slog.ErrorContext(r.Context(), "failed to revoke domain threshold override", "error", err, "override_id", overrideID)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if len(result.Overrides) == 0 {
		override, err := pipeline.GetPipelineDomainThresholdOverride(r.Context(), m.pool, pipeline.GetPipelineDomainThresholdOverrideArgs{
			Scope:      scope,
			OverrideID: overrideID,
		})
		if err != nil {
			slog.ErrorContext(r.Context(), "failed to read inactive domain threshold override", "error", err, "override_id", overrideID)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		if override == nil {
			http.Error(w, "threshold override not found", http.StatusNotFound)
			return
		}

		response := revokeDomainThresholdOverrideConflictResponse{}
		switch {
		case override.UsedAt != nil:
			response.State = domainThresholdOverrideTerminalStateUsed
		case override.InvalidatedAt != nil:
			response.State = domainThresholdOverrideTerminalStateInvalidated
			response.InvalidatedReason = override.InvalidatedReason
		default:
			slog.ErrorContext(r.Context(), "threshold override remained active after revoke conflict", "override_id", overrideID)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		body, err := json.Marshal(response)
		if err != nil {
			slog.ErrorContext(r.Context(), "failed to encode threshold override revoke conflict", "error", err, "override_id", overrideID)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		if _, err := w.Write(append(body, '\n')); err != nil {
			slog.ErrorContext(r.Context(), "failed to write threshold override revoke conflict", "error", err, "override_id", overrideID)
		}
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
