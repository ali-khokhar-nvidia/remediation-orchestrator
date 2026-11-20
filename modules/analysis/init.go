// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package analysis

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/causalgraph"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers analysis in onboarding.
	modules.RegisterModuleDescriptor("analysis", modules.ModuleRegistration{})
	modules.RegisterConstruct("analysis", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		llmMod, err := modules.LoadDependency[*llm.Module](l, llm.ModuleName)
		if err != nil {
			return nil, err
		}
		causalGraphMod, causalGraphLoaded, err := modules.LoadOptionalDependency[*causalgraph.Module](l, causalgraph.ModuleName)
		if err != nil {
			return nil, err
		}
		options := []ModuleOption{WithDBPool(infra.Pool)}
		if causalGraphLoaded {
			options = append(options, WithCausalGraphBuilder(causalGraphMod.Builder()))
		}
		return NewModule(cfg.WithDefaults(), llmMod, infra.Runtime, infra.Logger, w, options...)
	})
}
