// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package gcp

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/bcm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/cspdiscovereddomainsstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers gcp in onboarding.
	modules.RegisterModuleDescriptor("gcp", modules.ModuleRegistration{})
	modules.RegisterConstruct("gcp", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		var bcmModule *bcm.Module
		if cfg.BCMModuleName != "" {
			var err error
			bcmModule, _, err = modules.LoadConfiguredNamed[*bcm.Module](l, infra, "modules.gcp.bcm_module_name", cfg.BCMModuleName)
			if err != nil {
				return nil, err
			}
		}

		m := infra.Maestro(w)
		cspStore := cspdiscovereddomainsstore.NewPgxCSPDiscoveredDomainsStore(infra.Pool)
		var kg knowledge.Graph
		if infra.Pool != nil {
			kg = knowledge.New(infra.Pool)
		}
		return NewModule(cfg, w, m.GetEntrypoints, m.ExecuteWorkflowFromWorkflow, bcmModule, cspStore, kg)
	})
}
