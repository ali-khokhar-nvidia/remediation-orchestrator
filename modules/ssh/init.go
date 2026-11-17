// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ssh

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// command cannot import ssh, so it loads ssh through an interface. This line
// makes the build check that ssh satisfies it.
var _ command.CommandExecutor = (*Module)(nil)

func init() {
	modules.RegisterConstruct("ssh", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		nr, err := modules.LoadDependency[*noderegistry.Module](l, "noderegistry")
		if err != nil {
			return nil, err
		}
		// featureflags is a hard dependency because both loaders auto-load it
		// and ExecuteCommand calls IsEnabled on it without a nil check.
		ff, err := modules.LoadDependency[*featureflags.Module](l, "featureflags")
		if err != nil {
			return nil, err
		}
		return NewModule(cfg, w, nr, ff, infra.Config.Datacenter)
	})
	// An empty registration offers ssh in onboarding. The form comes
	// from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor("ssh", modules.ModuleRegistration{})
}
