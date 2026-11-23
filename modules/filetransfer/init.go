// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package filetransfer

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers filetransfer in onboarding.
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, l *modules.Loader, _ modules.Infra, _ worker.Worker) (scriptrt.Module, error) {
		commandModule, err := modules.LoadDependency[*command.Module](l, "command")
		if err != nil {
			return nil, fmt.Errorf("filetransfer module requires command: %w", err)
		}
		objectstoreModuleName := cfg.objectStoreModuleName()
		objectstoreModule, err := modules.LoadDependency[*objectstore.Module](l, objectstoreModuleName)
		if err != nil {
			return nil, fmt.Errorf("filetransfer module requires %s: %w", objectstoreModuleName, err)
		}
		return NewModule(cfg, commandModule, objectstoreModule)
	})
}
