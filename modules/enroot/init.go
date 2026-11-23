// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enroot

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers enroot in onboarding.
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, l *modules.Loader, _ modules.Infra, _ worker.Worker) (scriptrt.Module, error) {
		commandModule, err := modules.LoadDependency[*command.Module](l, "command")
		if err != nil {
			return nil, fmt.Errorf("enroot module requires command: %w", err)
		}
		filetransferModule, _, err := modules.LoadOptionalDependency[*filetransfer.Module](l, filetransfer.ModuleName)
		if err != nil {
			return nil, fmt.Errorf("enroot module optional filetransfer dependency: %w", err)
		}
		return NewModule(cfg, commandModule, filetransferModule)
	})
}
