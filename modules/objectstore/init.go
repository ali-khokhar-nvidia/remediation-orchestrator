// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers objectstore in onboarding.
	modules.RegisterModuleDescriptor("objectstore", modules.ModuleRegistration{})
	modules.RegisterConstruct("objectstore", func(cfg *ModuleConfig, _ *modules.Loader, _ modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return NewModule("objectstore", cfg, w)
	})
	modules.RegisterFamily("objectstore_", func(cfg *ModuleConfig, name string, _ *modules.Loader, _ modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return NewModule(name, cfg, w)
	})
	modules.OnboardFamily("objectstore_")
}
