// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		signalstoreModule, _, err := modules.LoadOptionalDependency[*signalstore.Module](l, signalstore.ModuleName)
		if err != nil {
			return nil, err
		}
		m := infra.Maestro(w)
		return New(infra.Store, w, *cfg, signalstoreModule, infra.Config.Datacenter, m.GetEntrypoints, m.ExecuteWorkflowFromWorkflow)
	})
}
