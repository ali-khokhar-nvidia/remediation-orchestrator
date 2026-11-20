// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers http in onboarding.
	modules.RegisterModuleDescriptor("http", modules.ModuleRegistration{})
	modules.RegisterConstruct("http", func(cfg *ModuleConfig, _ *modules.Loader, _ modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return NewModule(cfg, w)
	})
}
