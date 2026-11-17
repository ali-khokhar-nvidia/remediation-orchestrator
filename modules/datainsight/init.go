// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package datainsight

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers datainsight in onboarding. The form comes from
	// ModuleConfig and the parser from the constructor below.
	modules.RegisterModuleDescriptor("datainsight", modules.ModuleRegistration{})
	modules.RegisterConstruct("datainsight", func(cfg *ModuleConfig, _ *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return NewModule(cfg, w, infra.Pool, infra.Logger)
	})
}
