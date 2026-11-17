// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package syncnoderegistry

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/kubernetes"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nautobot"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry/scriptnoderegistrypopulator"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct("syncnoderegistry", func(cfg *ModuleConfig, l *modules.Loader, _ modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		nrMod, err := modules.LoadDependency[*noderegistry.Module](l, "noderegistry")
		if err != nil {
			return nil, err
		}
		metricsMod, err := modules.LoadDependency[*metrics.Module](l, "metrics")
		if err != nil {
			return nil, err
		}

		var scriptPopMod *scriptnoderegistrypopulator.Module
		if mod, ok, err := modules.LoadOptionalDependency[*scriptnoderegistrypopulator.Module](l, "scriptnoderegistrypopulator"); err != nil {
			return nil, err
		} else if ok {
			scriptPopMod = mod
		}

		var k8sMod *kubernetes.Module
		if mod, ok, err := modules.LoadOptionalDependency[*kubernetes.Module](l, kubernetes.ModuleName); err != nil {
			return nil, err
		} else if ok {
			k8sMod = mod
		}

		var nautobotMod *nautobot.Module
		if mod, ok, err := modules.LoadOptionalDependency[*nautobot.Module](l, "nautobot"); err != nil {
			return nil, err
		} else if ok {
			nautobotMod = mod
		}

		return NewModule(
			cfg,
			w,
			nrMod,
			scriptPopMod,
			k8sMod,
			nautobotMod,
			metricsMod,
		)
	})
	// An empty registration offers syncnoderegistry in onboarding. The form
	// comes from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor("syncnoderegistry", modules.ModuleRegistration{})
}
