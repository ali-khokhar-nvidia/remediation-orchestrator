// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"fmt"
	"slices"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// registryConfig decodes the module's table for a registered constructor the
// way getConfig does for NewModuleSpec: PrimitiveDecode into the
// registered type, then Validate. The loading shape decides what an absent
// table means.
func registryConfig(parsed *ParsedTOMLConfig, r modules.Registered) (modules.ModuleConfig, error) {
	cfg := r.NewConfig()
	prim, ok := parsed.modules[r.Name]
	switch {
	case ok:
		if err := parsed.metadata.PrimitiveDecode(prim, cfg); err != nil {
			return nil, fmt.Errorf("failed to decode config for module %s: %w", r.Name, err)
		}
	case r.AutoLoad:
		// Loads on every tenant, so the zero config is the config.
	case r.Parent != "":
		// Loads with its parent, which registryModuleSpec checks, so the zero
		// config is the config.
	default:
		return nil, fmt.Errorf("%w: %q", modules.ErrDependencyNotConfigured, r.Name)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validation failed for module %s: %w", r.Name, err)
	}
	return cfg, nil
}

// registryModuleSpec adapts one registered constructor to the spec shape, so
// it goes through the same worker handling as an additional spec.
func registryModuleSpec(r modules.Registered) ModuleSpecConstructor {
	return newModuleSpec(r.Name, r.Builtin, r.AutoLoad, func(parsed *ParsedTOMLConfig, infra ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		// A submodule loads with its parent even when it has a table of its
		// own. Validation still decodes that table, so this check stays out
		// of registryConfig.
		if _, parentPresent := parsed.modules[r.Parent]; r.Parent != "" && !parentPresent {
			return nil, fmt.Errorf("%w: %q", modules.ErrDependencyNotConfigured, r.Name)
		}
		cfg, err := registryConfig(parsed, r)
		if err != nil {
			return nil, err
		}
		// The gate follows registryConfig, so a tenant whose table is invalid
		// hears about the table and not about the loader mode.
		if r.SingleTenantOnly {
			if err := infra.RequireCore(r.Name); err != nil {
				return nil, err
			}
		}
		platform := infra.Infra
		platform.Config = parsed.moduleConfig
		return r.Construct(cfg, l, platform, w)
	})
}

// registrySpecs returns a spec per registered constructor, in registration
// order. A constructor from WithConstructorForTest replaces the registered one.
func registrySpecs(parsed *ParsedTOMLConfig, infra ModuleInfra) []modules.ModuleSpec {
	regs := modules.RegisteredConstructs()
	specs := make([]modules.ModuleSpec, 0, len(regs))
	for _, r := range regs {
		if construct, ok := infra.constructors[r.Name]; ok {
			r.Construct = construct
		}
		specs = append(specs, registryModuleSpec(r)(parsed, infra))
	}
	return specs
}

// registeredFamilySpecs returns a spec per configured table that belongs to a
// registered family, in name order. A table with an exact spec is never a
// member, so a plain table such as llm keeps its own spec although its
// family's prefix matches it. WithConstructorForTest does not reach a member.
func registeredFamilySpecs(parsed *ParsedTOMLConfig, infra ModuleInfra, specIndexByName map[string]int) []modules.ModuleSpec {
	names := make([]string, 0, len(parsed.modules))
	for name := range parsed.modules {
		if _, isExact := specIndexByName[name]; !isExact {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	var specs []modules.ModuleSpec
	for _, name := range names {
		if family, ok := modules.FamilyFor(name); ok {
			specs = append(specs, registryModuleSpec(family.Instance(name))(parsed, infra))
		}
	}
	return specs
}
