// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func init() {
	modules.RegisterConstruct("slurm", func(cfg *ModuleConfig, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		historyMod, err := modules.LoadDependency[*history.Module](l, "history")
		if err != nil {
			return nil, err
		}
		metricsMod, err := modules.LoadDependency[*metrics.Module](l, "metrics")
		if err != nil {
			return nil, err
		}
		commandMod, err := modules.LoadDependency[*command.Module](l, "command")
		if err != nil {
			return nil, err
		}
		nrMod, err := modules.LoadDependency[*noderegistry.Module](l, "noderegistry")
		if err != nil {
			return nil, err
		}
		sshMod, err := modules.LoadDependency[*ssh.Module](l, "ssh")
		if err != nil {
			return nil, err
		}
		executeWorkflow := func(ctx context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
			return infra.MaestroCtx(ctx, w).ExecuteWorkflow(ctx, req)
		}
		executeFn := func(ctx context.Context, fn *starlark.Function, args map[string]any) (*scriptrt.ExecuteHandle, error) {
			return infra.MaestroCtx(ctx, w).ExecuteFn(ctx, fn, args)
		}
		return NewModule(
			cfg,
			w,
			infra.Store,
			executeWorkflow,
			executeFn,
			infra.Pool,
			historyMod, metricsMod, commandMod, nrMod,
			knowledge.New(infra.Pool),
			sshMod,
		)
	})
	// An empty registration offers slurm in onboarding. The form comes
	// from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor("slurm", modules.ModuleRegistration{})
}
