// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// TestScreentestMT_OnboardingConfigLoadsPerTenant is the DCA-8317 end-to-end
// check for ModuleRegistration onboarding: it drives the exact server calls that
// turn a screentest onboarding-form submission into a persisted tenant config
// (modules.ParseModuleInput -> modules.EncodeModuleConfigSectionToTOML), stores
// it through the tenant manager, and proves the real dynamic loader reconstructs
// the screentest module from it -- per tenant, without cross-tenant bleed.
//
// This is distinct from TestScreentestMT_LoadsPerTenant, which hand-writes the
// screentest TOML and never exercises the ParseConfig/encode contract the
// onboarding form depends on. The defaults are placeholder hints and are not
// submitted, so a tenant accepting them sends an empty section (its config
// persists the zero value, and applyRuntimeDefaults fills the default at load);
// the override tenant sends an explicit value. This proves the parse+encode+load
// path is per-tenant with no cross-tenant bleed.
func TestScreentestMT_OnboardingConfigLoadsPerTenant(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	// The dependency blocks the onboarding form also collects; the screentest
	// section is generated per tenant below, so drop the fixture's empty one.
	// Guarded so a fixture reshuffle fails here, naming the broken assumption,
	// instead of as a duplicate-table TOML decode error downstream.
	depsTOML, ok := strings.CutSuffix(strings.TrimSpace(screentestTenantTOML), "[modules.screentest]")
	if !ok {
		t.Fatal("screentestTenantTOML no longer ends with [modules.screentest]; this test assumes it is the last section")
	}

	// Defaults are placeholders, so accepting them submits nothing (empty
	// section persists max_parallel_tests = 0, resolved to the default at load).
	defaultsTOML := depsTOML + onboardingScreentestSection(t, json.RawMessage(`{}`))
	overrideTOML := depsTOML + onboardingScreentestSection(t, json.RawMessage(`{"max_parallel_tests":25}`))

	tenantDefaults := registerScreentestTenant(t, env, "tenant-defaults", defaultsTOML)
	tenantOverride := registerScreentestTenant(t, env, "tenant-override", overrideTOML)

	for _, tc := range []struct {
		name       string
		tenant     uuid.UUID
		wantMax    string // the max_parallel_tests line the persisted config must carry
		notWantMax string // the sibling's value, which must not leak in
	}{
		{"tenant-defaults", tenantDefaults, "max_parallel_tests = 0", "max_parallel_tests = 25"},
		{"tenant-override", tenantOverride, "max_parallel_tests = 25", "max_parallel_tests = 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configTOML, err := env.TenantManager.GetDynamicConfig(env.ctx, tc.tenant.String())
			if err != nil {
				t.Fatalf("GetDynamicConfig(%s): %v", tc.tenant, err)
			}

			// The onboarding-generated section must carry this tenant's own value
			// and not the sibling's, proving the parse->encode->persist path is
			// per-tenant rather than a shared baked-in shape.
			if !strings.Contains(configTOML, tc.wantMax) {
				t.Errorf("%s config missing %q; got:\n%s", tc.name, tc.wantMax, configTOML)
			}
			if strings.Contains(configTOML, tc.notWantMax) {
				t.Errorf("%s config leaked sibling value %q; got:\n%s", tc.name, tc.notWantMax, configTOML)
			}

			rt, err := moduleloader.ConstructRuntimeFromTOML(slogt.New(t), configTOML, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
			if err != nil {
				t.Fatalf("ConstructRuntimeFromTOML for %s: %v", tc.name, err)
			}
			if _, ok := rt.StarModules()["screentest"]; !ok {
				loaded := make([]string, 0, len(rt.StarModules()))
				for name := range rt.StarModules() {
					if name != "" { // skip the builtins pseudo-module
						loaded = append(loaded, name)
					}
				}
				t.Fatalf("screentest module not loaded for %s; loaded modules: %v", tc.name, loaded)
			}
		})
	}
}

// screentestNoSlurmTOML enables screentest's other dependencies but omits
// [modules.slurm]. Kept separate from screentestTenantTOML rather than derived
// by string surgery so the omission is explicit.
const screentestNoSlurmTOML = `
[modules.noderegistry]

[modules.ssh]
user = "test-user"

[modules.ssh.client_options.default]
known_hosts_file = ""

[modules.command]
default_timeout = "30s"
execution_method = "ssh"

[modules.history]
`

// TestScreentestMT_OnboardingMissingSlurmSkipsScreentest documents the failure
// Dependencies() exists to prevent: with [modules.slurm] absent, the dynamic
// loader treats screentest's hard slurm dependency as not configured and
// silently skips screentest — no load error, the module is just missing. That
// silent skip is why ModuleConfig.Dependencies declares slurm (and noderegistry),
// so onboarding can require them up front.
func TestScreentestMT_OnboardingMissingSlurmSkipsScreentest(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())
	toml := screentestNoSlurmTOML + onboardingScreentestSection(t, json.RawMessage(`{}`))
	tenantUUID := registerScreentestTenant(t, env, "tenant-no-slurm", toml)

	configTOML, err := env.TenantManager.GetDynamicConfig(env.ctx, tenantUUID.String())
	if err != nil {
		t.Fatalf("GetDynamicConfig(%s): %v", tenantUUID, err)
	}
	rt, err := moduleloader.ConstructRuntimeFromTOML(slogt.New(t), configTOML, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	if err != nil {
		t.Fatalf("ConstructRuntimeFromTOML: %v", err)
	}
	if _, loaded := rt.StarModules()["screentest"]; loaded {
		t.Fatal("screentest loaded without [modules.slurm]; slurm is expected to be a hard dependency — if it became optional, update ModuleConfig.Dependencies")
	}
}

// onboardingScreentestSection runs the onboarding server's parse+encode contract
// for a screentest form payload and returns the [modules.screentest] TOML
// section it would persist.
func onboardingScreentestSection(t *testing.T, payload json.RawMessage) string {
	t.Helper()

	cfg, err := modules.ParseModuleInput(screentest.ModuleName, payload)
	if err != nil {
		t.Fatalf("ParseModuleInput(screentest): %v", err)
	}
	section, err := modules.EncodeModuleConfigSectionToTOML(screentest.ModuleName, cfg)
	if err != nil {
		t.Fatalf("EncodeModuleConfigSectionToTOML(screentest): %v", err)
	}
	return "\n" + section + "\n"
}
