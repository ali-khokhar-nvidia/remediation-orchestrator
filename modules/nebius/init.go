// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebius

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct("nebius", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return construct(cfg, l, infra, w)
	})
	// An empty registration offers nebius in onboarding. The form comes
	// from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor("nebius", modules.ModuleRegistration{})
}

// construct builds the module for the loader. opts carry what the config
// rejects, such as an endpoint override, and only tests pass them.
func construct(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker, opts ...ModuleOption) (scriptrt.Module, error) {
	sig, err := modules.LoadDependency[*signalstore.Module](l, signalstore.ModuleName)
	if err != nil {
		return nil, err
	}
	m := infra.Maestro(w)
	return NewModule(cfg, infra.Store, infra.Runtime, w, sig, knowledge.New(infra.Pool), m.GetEntrypoints, m.ExecuteWorkflowFromWorkflow, opts...)
}

// ConstructForTest returns the registered constructor with opts applied, for
// moduleloader.WithConstructorForTest.
func ConstructForTest(opts ...ModuleOption) func(*ModuleConfig, *modules.Loader, modules.Infra, worker.Worker) (scriptrt.Module, error) {
	return func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		return construct(cfg, l, infra, w, opts...)
	}
}
