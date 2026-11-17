// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct(ModuleName, func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		ssMod, _, err := modules.LoadOptionalDependency[*signalstore.Module](l, signalstore.ModuleName)
		if err != nil {
			return nil, err
		}
		executeWorkflow := func(ctx context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
			return infra.MaestroCtx(ctx, w).ExecuteWorkflow(ctx, req)
		}
		return NewModule(cfg, w, infra.Store, executeWorkflow, infra.Pool, ssMod, infra.TenantWorkflowExecutor)
	})
	// An empty registration offers kubernetes in onboarding. The form comes
	// from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor(ModuleName, modules.ModuleRegistration{})
}
