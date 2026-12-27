// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bcm

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci/ocicompute"
	sshmod "github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/cspdiscovereddomainsstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/entrypointpoller"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	// An empty registration offers bcm in onboarding.
	modules.RegisterModuleDescriptor("bcm", modules.ModuleRegistration{})
	modules.RegisterConstruct("bcm", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return newModuleFromConfig(cfg, "bcm", l, infra, w)
	})
	modules.RegisterFamily("bcm_", newModuleFromConfig)
	modules.OnboardFamily("bcm_")
}

// newModuleFromConfig is shared by the plain table and the family so a named
// instance such as bcm_primary cannot drift from "bcm" in how it is built.
func newModuleFromConfig(cfg *ModuleConfig, name string, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
	// Assign only when loaded: a nil *ocicompute.Module stored in the
	// interface would pass bcm's nil checks and panic on first use.
	var ociComputeModule OciComputeProvider
	if cfg.EnableOciBCM {
		ociMod, loaded, err := modules.LoadOptionalDependency[*ocicompute.Module](l, "ocicompute")
		if err != nil {
			return nil, err
		}
		if loaded {
			ociComputeModule = ociMod
		}
	}

	featureFlagsModule, err := modules.LoadDependency[*featureflags.Module](l, "featureflags")
	if err != nil {
		return nil, err
	}
	commandModule, _, err := modules.LoadOptionalDependency[*command.Module](l, "command")
	if err != nil {
		return nil, err
	}
	sshModule, _, err := modules.LoadOptionalDependency[*sshmod.Module](l, "ssh")
	if err != nil {
		return nil, err
	}

	var getEntrypoints entrypointpoller.GetEntrypointsFunc
	var executeWorkflow entrypointpoller.ExecuteWorkflowFunc
	if infra.HasRuntime() {
		m := infra.Maestro(w)
		getEntrypoints, executeWorkflow = m.GetEntrypoints, m.ExecuteWorkflowFromWorkflow
	}
	cspStore := cspdiscovereddomainsstore.NewPgxCSPDiscoveredDomainsStore(infra.Pool)
	var kg knowledge.Graph
	if infra.Pool != nil {
		kg = knowledge.New(infra.Pool)
	}
	return NewModule(
		name,
		cfg,
		w,
		infra.Store,
		getEntrypoints,
		executeWorkflow,
		ociComputeModule,
		featureFlagsModule,
		commandModule,
		sshModule,
		infra.Config.Datacenter,
		cspStore,
		kg,
	)
}
