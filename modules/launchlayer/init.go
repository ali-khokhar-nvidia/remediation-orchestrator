// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package launchlayer

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, _ *modules.Loader, _ modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		api, err := newConfiguredClient(*cfg)
		if err != nil {
			return nil, err
		}
		return newModule(w, api), nil
	})
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
}
