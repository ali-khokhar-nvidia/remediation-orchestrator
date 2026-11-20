// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package validation

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers validation in onboarding.
	modules.RegisterModuleDescriptor(validationModuleName, modules.ModuleRegistration{})
	modules.RegisterConstruct(validationModuleName, func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		objectstoreMod, _, err := modules.LoadOptionalDependency[*objectstore.Module](l, "objectstore")
		if err != nil {
			return nil, err
		}
		return NewModule(cfg, w, objectstoreMod, infra.Logger)
	})
}
