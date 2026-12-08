// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/dsx-ai-factory/remediation-orchestrator/internal/configrefcache"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type dynamicMuxCacheEntry struct {
	mux    *http.ServeMux
	setter func(ctx context.Context, enabled bool, updatedBy string) error
}

// DynamicHTTPMuxBuilder resolves a tenant ID to the HTTP mux for its active config.
type DynamicHTTPMuxBuilder func(ctx context.Context, tenantID string) (*http.ServeMux, error)

// DynamicMaintenanceModeSetterLookup resolves the MaintenanceModeSetter for a tenant.
type DynamicMaintenanceModeSetterLookup func(ctx context.Context, tenantID string) (func(context.Context, bool, string) error, error)

// NewTenantMuxResolver adapts a dynamic mux builder to request-scoped tenant routing.
func NewTenantMuxResolver(builder DynamicHTTPMuxBuilder) router.TenantMuxResolver {
	return func(r *http.Request) (*http.ServeMux, error) {
		tenantID := router.TenantValueFromRequest(r)
		if tenantID == "" {
			return nil, nil
		}
		return builder(r.Context(), tenantID)
	}
}

// NewCachedDynamicHTTPMuxBuilder caches route registration by stable config identity.
// It also returns a DynamicMaintenanceModeSetterLookup for retrieving per-tenant setters.
func NewCachedDynamicHTTPMuxBuilder(logger *slog.Logger, getter DynamicConfigGetter, infra ModuleInfra, opts ...DynamicDefinitionOption) (DynamicHTTPMuxBuilder, DynamicMaintenanceModeSetterLookup) {
	cache := configrefcache.New[*dynamicMuxCacheEntry]()
	parsedOpts := parseDynamicDefinitionOptions(opts...)
	skips := parsedOpts.skipReporterOrDefault(logger)

	build := func(ctx context.Context, tenantID string) (*dynamicMuxCacheEntry, error) {
		snapshot, err := getter.GetDynamicConfigSnapshot(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		tenantInfra := infra
		tenantInfra.tenantID = tenantID
		metricTenant := tenantcontext.ResolveMetricTenant(identity.TenantIdentity{TenantID: tenantID})

		var skipped []skippedModule
		entry, built, err := cache.Get(tenantID, snapshot.ConfigRef, func() (*dynamicMuxCacheEntry, error) {
			result, buildErr := BuildHTTPMuxFromTOML(logger, snapshot.ConfigTOML, tenantInfra, opts...)
			if buildErr != nil {
				return nil, buildErr
			}
			skipped = result.skipped
			return &dynamicMuxCacheEntry{mux: result.Mux, setter: result.MaintenanceModeSetter}, nil
		})
		if err != nil {
			return nil, err
		}
		// Only the build that lands in the cache reports, so a config version
		// counts once however many first requests race to build it.
		if built {
			skips.report(ctx, metricTenant, skipSourceHTTPMux, skipped)
		}
		return entry, nil
	}

	muxBuilder := DynamicHTTPMuxBuilder(func(ctx context.Context, tenantID string) (*http.ServeMux, error) {
		entry, err := build(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		return entry.mux, nil
	})

	setterLookup := DynamicMaintenanceModeSetterLookup(func(ctx context.Context, tenantID string) (func(context.Context, bool, string) error, error) {
		entry, err := build(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		return entry.setter, nil
	})

	return muxBuilder, setterLookup
}
