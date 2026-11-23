// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"fmt"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/recidivism"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/hostinventory"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers insights in onboarding.
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		historyMod, err := modules.LoadDependency[*history.Module](l, "history")
		if err != nil {
			return nil, err
		}
		metricsMod, err := modules.LoadDependency[*metrics.Module](l, "metrics")
		if err != nil {
			return nil, err
		}
		slurmMod, _, err := modules.LoadOptionalDependency[*slurm.Module](l, "slurm")
		if err != nil {
			return nil, err
		}
		hostSummaries, err := loadHostInventoryProvider(l, hostinventory.Providers())
		if err != nil {
			return nil, err
		}
		recidivismMod, _, err := modules.LoadOptionalDependency[*recidivism.Module](l, "recidivism")
		if err != nil {
			return nil, err
		}
		return NewModule(cfg, infra.Pool, slurmMod, hostSummaries, historyMod, metricsMod, recidivismMod, w, infra.Logger)
	})
}

// loadHostInventoryProvider loads the named hostinventory providers and
// returns the one that is configured, or nil when none is. Two configured
// providers are an error because host determination reads one inventory.
func loadHostInventoryProvider(l *modules.Loader, names []string) (hostinventory.Provider, error) {
	var provider hostinventory.Provider
	var loaded []string
	for _, name := range names {
		mod, ok, err := modules.LoadOptionalNamed[scriptrt.Module](l, name)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		p, isProvider := mod.(hostinventory.Provider)
		if !isProvider {
			return nil, fmt.Errorf("module %q is registered as a host inventory provider but %T does not implement it", name, mod)
		}
		provider = p
		loaded = append(loaded, name)
	}
	if len(loaded) > 1 {
		return nil, fmt.Errorf("modules %s all implement hostinventory.Provider; load only one", strings.Join(loaded, ", "))
	}
	return provider, nil
}
