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
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// TestMT_OnboardingConfigLoadsPerTenant_NonScreentestModules broadens the
// per-tenant config-isolation guarantee beyond screentest. For each module it runs
// the onboarding form's section codec (modules.ParseModuleInput ->
// modules.EncodeModuleConfigSectionToTOML) with a DIFFERENT per-module value per
// tenant, persists the two configs through the tenant store, then reads each back
// and proves it carries only its own values (no cross-tenant bleed) and that the real
// dynamic loader reconstructs its runtime. It exercises the codec + store +
// reconstruction path, not the HTTP create handler -- the create handler's
// dependency-closure validation is covered separately by the
// TestHandleCreateNewTenant_* cases in sdk/onboarding. The screentest module has
// its own sibling in TestScreentestMT_OnboardingConfigLoadsPerTenant; this locks the
// same isolation for ssh, command, history, and noderegistry, so a future storage or
// retrieval regression cannot leak one tenant's module config into another's.
func TestMT_OnboardingConfigLoadsPerTenant_NonScreentestModules(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	// Each module differs per tenant on one scalar, so the persisted TOML carries a
	// tenant-distinct, assertable line. The section set (noderegistry, history, ssh,
	// command) is a self-consistent construct closure so ConstructRuntimeFromTOML loads
	// it without a silent dependency skip. slurm is intentionally excluded: its Validate
	// still requires a cluster_id, and the cluster_id sunset rule disallows new fixtures.
	type modulePayload struct {
		module   string
		payloadA json.RawMessage
		payloadB json.RawMessage
		wantA    string // TOML substring tenant-a's persisted config must carry
		wantB    string // TOML substring tenant-b's persisted config must carry
	}
	mods := []modulePayload{
		{
			module:   "noderegistry",
			payloadA: json.RawMessage(`{"enable_knowledge_graph_sync":true}`),
			payloadB: json.RawMessage(`{"enable_atomic_sync":true}`),
			wantA:    `enable_knowledge_graph_sync = true`,
			wantB:    `enable_atomic_sync = true`,
		},
		{
			module:   "history",
			payloadA: json.RawMessage(`{"jira_issue_base_url":"https://jira-a.example.com/browse/"}`),
			payloadB: json.RawMessage(`{"jira_issue_base_url":"https://jira-b.example.com/browse/"}`),
			wantA:    `jira_issue_base_url = "https://jira-a.example.com/browse/"`,
			wantB:    `jira_issue_base_url = "https://jira-b.example.com/browse/"`,
		},
		{
			module:   "ssh",
			payloadA: json.RawMessage(`{"user":"tenant-a-ssh","allow_insecure_host_key":true}`),
			payloadB: json.RawMessage(`{"user":"tenant-b-ssh","allow_insecure_host_key":true}`),
			wantA:    `user = "tenant-a-ssh"`,
			wantB:    `user = "tenant-b-ssh"`,
		},
		{
			module:   "command",
			payloadA: json.RawMessage(`{"default_timeout":"30s","execution_method":"ssh"}`),
			payloadB: json.RawMessage(`{"default_timeout":"45s","execution_method":"ssh"}`),
			wantA:    `default_timeout = "30s"`,
			wantB:    `default_timeout = "45s"`,
		},
	}

	buildConfig := func(pick func(modulePayload) json.RawMessage) string {
		var b strings.Builder
		for _, m := range mods {
			b.WriteString(onboardingModuleSection(t, m.module, pick(m)))
		}
		return b.String()
	}
	configA := buildConfig(func(m modulePayload) json.RawMessage { return m.payloadA })
	configB := buildConfig(func(m modulePayload) json.RawMessage { return m.payloadB })

	tenantA := uuid.New()
	RegisterTestTenantWithConfig(t, env, tenantA, "tenant-cfg-a", configA)
	tenantB := uuid.New()
	RegisterTestTenantWithConfig(t, env, tenantB, "tenant-cfg-b", configB)

	for _, tc := range []struct {
		name   string
		tenant uuid.UUID
		self   func(modulePayload) string // this tenant's expected substrings
		other  func(modulePayload) string // the sibling's substrings, which must not leak
	}{
		{"tenant-cfg-a", tenantA, func(m modulePayload) string { return m.wantA }, func(m modulePayload) string { return m.wantB }},
		{"tenant-cfg-b", tenantB, func(m modulePayload) string { return m.wantB }, func(m modulePayload) string { return m.wantA }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configTOML, err := env.TenantManager.GetDynamicConfig(env.ctx, tc.tenant.String())
			if err != nil {
				t.Fatalf("GetDynamicConfig(%s): %v", tc.tenant, err)
			}

			for _, m := range mods {
				self := tc.self(m)
				other := tc.other(m)
				if !strings.Contains(configTOML, self) {
					t.Errorf("%s: module %q missing own value %q; got:\n%s", tc.name, m.module, self, configTOML)
				}
				// noderegistry varies a different field per tenant, so other == self
				// never holds there; for the modules that vary the same field, the
				// sibling's distinct value appearing is a real cross-tenant bleed.
				if other != self && strings.Contains(configTOML, other) {
					t.Errorf("%s: module %q leaked sibling value %q; got:\n%s", tc.name, m.module, other, configTOML)
				}
			}

			// The persisted onboarding config must also load: a successful
			// reconstruction with command present (which depends on ssh) proves the
			// closure loaded per tenant rather than being silently skipped.
			rt, err := moduleloader.ConstructRuntimeFromTOML(slogt.New(t), configTOML, workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
			if err != nil {
				t.Fatalf("ConstructRuntimeFromTOML for %s: %v", tc.name, err)
			}
			if _, ok := rt.StarModules()["command"]; !ok {
				t.Errorf("%s: command module not loaded from persisted config", tc.name)
			}
		})
	}
}

// onboardingModuleSection runs the onboarding server's parse+encode contract for a
// module's form payload and returns the [modules.<name>] TOML section it would
// persist, the same transform the wizard applies per module
// (modules.ParseModuleInput -> modules.EncodeModuleConfigSectionToTOML).
func onboardingModuleSection(t *testing.T, moduleName string, payload json.RawMessage) string {
	t.Helper()

	cfg, err := modules.ParseModuleInput(moduleName, payload)
	if err != nil {
		t.Fatalf("ParseModuleInput(%s): %v", moduleName, err)
	}
	section, err := modules.EncodeModuleConfigSectionToTOML(moduleName, cfg)
	if err != nil {
		t.Fatalf("EncodeModuleConfigSectionToTOML(%s): %v", moduleName, err)
	}
	return "\n" + section + "\n"
}
