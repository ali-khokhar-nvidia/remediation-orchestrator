// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package claim

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers claim in onboarding.
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, _ *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		// A metadata-only build never runs a claim activity and may have no
		// pool, so it skips New's pool check on a copy that leaves the
		// tenant's config as written.
		if infra.MetadataOnly {
			metadataConfig := *cfg
			metadataConfig.EnableDurableClaims = false
			cfg = &metadataConfig
		}
		return New(cfg, w, infra.Pool, infra.Logger)
	})
}
