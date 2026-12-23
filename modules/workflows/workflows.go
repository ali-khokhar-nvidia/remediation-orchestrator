// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package workflows

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
)

type workflowsModule struct {
	s store.Store
}

func NewModule(s store.Store) *workflowsModule {
	return &workflowsModule{
		s: s,
	}
}

func (wm *workflowsModule) Doc() string {
	return "This module provides functionality for registering workflows."
}

func (wm *workflowsModule) Bindings() scriptrt.StarDict {
	return scriptrt.StarDict{
		"register_workflow": scriptrt.MakeStarFn(
			"Register a workflow.",
			[]scriptrt.Param{
				{Name: "workflow_function", Doc: "The Starlark function to register as a workflow. The function must have a docstring with argument and return types."},
				{Name: "workflow_id", Doc: "The Starlark function used to generate a logical, tenant-local workflow execution ID. This should accept the same arguments as the workflow function. Tenant prefixes are applied by Remediation Orchestrator and must not be returned by this function.", Optional: true, Default: nil},
				{Name: "on_failure", Doc: "The Starlark function to call if the workflow fails, not if it is canceled. A cancel while it runs stops its retries. This should accept the same arguments as the workflow function. An additional argument, `errors` of type `list[string]` or `string` can be specified for the error history to be passed in.", Optional: true, Default: nil},
				{Name: "on_cancel", Doc: "The Starlark function to call if the workflow is canceled. This should accept the same arguments as the workflow function.", Optional: true, Default: nil},
				{Name: "query", Doc: "The Starlark function to call to query the workflow. This should accept the same arguments as the workflow function.", Optional: true, Default: nil},
				{Name: "max_concurrency", Doc: "The maximum number of concurrent workflow executions. Defaults to infinite. This is best-effort enforced due to Temporal Count queries lack of strong consistency.", Optional: true, Default: 0},
				{Name: "circuit_breaker", Doc: "DEPRECATED: Circuit breakers are now managed through the web UI, not during registration", Optional: true, Default: make(map[string]any)},
			},
			[]scriptrt.Return{
				{Name: "workflow", Doc: "The workflow object."},
			},
			func(d *scriptrt.Declarer,
				mainFn *starlark.Function,
				workflowIDFunc *starlark.Function,
				onErrorFunc *starlark.Function,
				onCancelFunc *starlark.Function,
				queryFunc *starlark.Function,
				maxConcurrency int,
				circuitBreaker map[string]any,
			) (*scriptrt.Workflow, error) {
				// Circuit breakers are now managed through the web UI, not during registration
				return d.Workflow(mainFn, workflowIDFunc, onErrorFunc, onCancelFunc, queryFunc, maxConcurrency)
			},
			scriptrt.AllowDuringValidation(),
		),
	}
}
