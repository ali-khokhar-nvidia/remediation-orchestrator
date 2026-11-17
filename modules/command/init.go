// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// executorModule is how command loads ssh, its one executor: ssh imports
// command, so this package cannot name *ssh.Module.
type executorModule interface {
	scriptrt.Module
	CommandExecutor
}

func init() {
	modules.RegisterConstruct("command", func(cfg *ModuleConfig, l *modules.Loader, _ modules.Infra, _ worker.Worker) (scriptrt.Module, error) {
		executors := map[string]CommandExecutor{}
		sshMod, ok, err := modules.LoadOptionalDependency[executorModule](l, "ssh")
		if err != nil {
			return nil, err
		}
		if ok {
			executors["ssh"] = sshMod
		}
		if len(executors) == 0 {
			return nil, fmt.Errorf("no command executors available, at least one must be loaded")
		}
		// Hard: featureflags is always loaded and command calls it unguarded.
		ffMod, err := modules.LoadDependency[*featureflags.Module](l, "featureflags")
		if err != nil {
			return nil, err
		}
		return NewModule(cfg, executors, ffMod)
	})
	// An empty registration offers command in onboarding. The form comes
	// from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor("command", modules.ModuleRegistration{})
}
