// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers llm in onboarding.
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
	// The plain table registers on its own so that every tenant has an llm
	// spec. A dependent on a tenant without the table then reads llm as not
	// configured, which LoadAll skips, instead of failing the lookup.
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return newModuleFromConfig(cfg, ModuleName, l, infra, w)
	})
	// The prefix has no separator by history, so it matches the plain table
	// too. The exact registration above keeps that table out of the family.
	modules.RegisterFamily("llm", newModuleFromConfig)
	modules.OnboardFamily("llm")
}

// newModuleFromConfig is shared by the plain table and the family so a named
// client such as llm_fast cannot drift from "llm" in how it is built.
func newModuleFromConfig(cfg *ModuleConfig, name string, _ *modules.Loader, _ modules.Infra, w worker.Worker) (scriptrt.Module, error) {
	return NewModule(*cfg, name, w)
}
