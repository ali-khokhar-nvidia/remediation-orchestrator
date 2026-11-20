// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package monitor

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers monitor in onboarding.
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, _ worker.Worker) (scriptrt.Module, error) {
		historyMod, err := modules.LoadDependency[*history.Module](l, "history")
		if err != nil {
			return nil, err
		}
		slurmMod, _, err := modules.LoadOptionalDependency[*slurm.Module](l, "slurm")
		if err != nil {
			return nil, err
		}
		nrMod, _, err := modules.LoadOptionalDependency[*noderegistry.Module](l, "noderegistry")
		if err != nil {
			return nil, err
		}
		return NewModule(cfg, infra.Config.Datacenter, historyMod, slurmMod, nrMod, infra.Config.TemporalUIBaseURL, infra.Config.WorkflowLogsBaseURL, infra.Logger)
	})
}
