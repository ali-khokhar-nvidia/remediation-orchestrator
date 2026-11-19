// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// TestScreentestMT_LoadsPerTenant is the DCA-8672 phase-1 smoke test: it proves
// two tenants can each independently construct the screentest module through
// the dynamic loader using config round-tripped through the tenant store.
//
// This complements the unit-level NoopModuleInfra test in moduleloader
// (DCA-8309) by exercising the real per-tenant config path: each tenant's TOML
// is fetched from the tenant manager exactly as the worker's dynamic-load path
// fetches it at runtime, then fed through the same ConstructRuntimeFromTOML
// entrypoint.
func TestScreentestMT_LoadsPerTenant(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	tenantA := registerScreentestTenant(t, env, "tenant-a", screentestTenantTOML)
	tenantB := registerScreentestTenant(t, env, "tenant-b", screentestTenantTOML)

	for _, tc := range []struct {
		name   string
		tenant uuid.UUID
	}{
		{"tenant-a", tenantA},
		{"tenant-b", tenantB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configTOML, err := env.TenantManager.GetDynamicConfig(env.ctx, tc.tenant.String())
			if err != nil {
				t.Fatalf("GetDynamicConfig(%s): %v", tc.tenant, err)
			}

			// Prove the config genuinely round-tripped through the tenant store:
			// it must carry the screentest section we registered and this
			// tenant's own datacenter, not a sibling's. Without these the test
			// would pass on any non-empty config and silently re-cover the
			// loader path the DCA-8309 unit test already owns.
			if !strings.Contains(configTOML, "[modules.screentest]") {
				t.Fatalf("%s config missing [modules.screentest]; got:\n%s", tc.name, configTOML)
			}
			if !strings.Contains(configTOML, tc.name) {
				t.Fatalf("%s config missing its own datacenter %q; got:\n%s", tc.name, tc.name, configTOML)
			}

			rt, err := moduleloader.ConstructRuntimeFromTOML(slogt.New(t), configTOML, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
			if err != nil {
				t.Fatalf("ConstructRuntimeFromTOML for %s: %v", tc.name, err)
			}

			if _, ok := rt.StarModules()["screentest"]; !ok {
				t.Fatalf("screentest module not loaded for %s; loaded modules: %v", tc.name, moduleNames(rt.StarModules()))
			}
		})
	}
}

// moduleNames extracts the module-name keys for a readable failure message.
func moduleNames(mods map[string]*scriptrt.StarModule) []string {
	names := make([]string, 0, len(mods))
	for name := range mods {
		if name == "" {
			continue // the builtins pseudo-module
		}
		names = append(names, name)
	}
	return names
}

// TestScreentestMT_SchedulesAreTenantScoped proves the module schedule reconciler
// creates a distinct, tenant-scoped node-lock-cleanup schedule for each tenant —
// i.e. the scheduled path carries the tenant, so when a schedule fires its
// workflow runs under its own tenant rather than the default one (DCA-8316).
//
// CleanUpNodeLocksScheduleID is created unconditionally by ScreenTest.ScheduleSpecs,
// so it is the stable per-tenant marker. The reconciler also injects the tenant
// into each schedule's action-workflow memo (verified at the moduleloader unit
// level); here we assert the tenant-scoped schedule IDs exist per tenant, which
// only happens if the per-tenant sync ran and scoped the ID.
func TestScreentestMT_SchedulesAreTenantScoped(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	tenants := []struct {
		id   string
		uuid uuid.UUID
	}{
		{id: "tenant-a"},
		{id: "tenant-b"},
	}
	for i := range tenants {
		tenants[i].uuid = registerScreentestTenant(t, env, tenants[i].id, screentestTenantTOML)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("schedule sync errors = %v, want none", syncRes.Errors)
	}

	seen := make(map[string]string, len(tenants))
	for _, tn := range tenants {
		schedID := core.TenantScopedScheduleID(tn.uuid.String(), tn.id, screentest.CleanUpNodeLocksScheduleID)
		// A tenant-scoped ID must differ from the bare constant — proves the
		// reconciler actually scoped it rather than creating one shared schedule.
		if schedID == screentest.CleanUpNodeLocksScheduleID {
			t.Fatalf("%s: schedule ID not tenant-scoped (%q)", tn.id, schedID)
		}
		assertScheduleIDExists(t, env, schedID)
		if other, dup := seen[schedID]; dup {
			t.Fatalf("tenants %s and %s share schedule ID %q; per-tenant scoping failed", tn.id, other, schedID)
		}
		seen[schedID] = tn.id
	}
}
