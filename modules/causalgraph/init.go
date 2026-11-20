// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package causalgraph

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers causalgraph in onboarding.
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, _ worker.Worker) (scriptrt.Module, error) {
		llmMod, err := modules.LoadDependency[*llm.Module](l, llm.ModuleName)
		if err != nil {
			return nil, err
		}
		return NewModule(cfg.WithDefaults(), llmMod, infra.Pool, infra.Logger)
	})
}
