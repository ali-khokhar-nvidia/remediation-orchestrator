// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptnoderegistrypopulator

import (
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func init() {
	modules.RegisterConstruct("scriptnoderegistrypopulator", func(cfg *ModuleConfig, _ *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		m := infra.Maestro(w)
		executeChildWorkflow := func(ctx workflow.Context, req core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error) {
			return m.ExecuteChildWorkflow(ctx, req)
		}
		queryWorkflowResult := func(ctx workflow.Context, workflowID, runID, workflowName, queryName string, failOnUnknownQueryError bool) (any, error) {
			return m.QueryWorkflowResult(ctx, workflowID, runID, workflowName, queryName, failOnUnknownQueryError)
		}
		getEntrypoints := func(ctx workflow.Context, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
			return m.GetEntrypoints(ctx, et)
		}

		return NewModule(
			cfg,
			w.TaskQueue(),
			executeChildWorkflow,
			queryWorkflowResult,
			getEntrypoints,
			core.RegisterEntrypoint,
		)
	})
	// An empty registration offers scriptnoderegistrypopulator in onboarding.
	// The form comes from ModuleConfig and the parser from the constructor.
	modules.RegisterModuleDescriptor("scriptnoderegistrypopulator", modules.ModuleRegistration{})
}
