// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
)

// WorkflowOps is a convenience implementation of WorkflowOperations using function fields.
type WorkflowOps struct {
	GetLatestScriptFn      func(workflow.Context, string) (*scriptrt.Script, error)
	GetWorkflowArgsFn      func(context.Context, string, string, any) error
	ExecuteChildWorkflowFn func(workflow.Context, core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error)
	QueryWorkflowResultFn  func(workflow.Context, string, string, string, string, bool) (any, error)
	HasEntrypointFn        func(workflow.Context, scriptrt.EntrypointType, string, string) (bool, error)
	GetEntrypointsFn       func(workflow.Context, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error)
	GetEntrypointFn        func(workflow.Context, scriptrt.EntrypointType, string, string) (*scriptrt.Entrypoint, error)

	GetEntrypointsByScriptIDFn func(workflow.Context, uuid.UUID, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error)
	LoadEntrypointFn           func(context.Context, *store.Entrypoint) (*scriptrt.Entrypoint, error)
}

func (o WorkflowOps) GetLatestScript(ctx workflow.Context, name string) (*scriptrt.Script, error) {
	return o.GetLatestScriptFn(ctx, name)
}

func (o WorkflowOps) GetWorkflowArgs(ctx context.Context, wfID, runID string, out any) error {
	return o.GetWorkflowArgsFn(ctx, wfID, runID, out)
}

func (o WorkflowOps) ExecuteChildWorkflow(ctx workflow.Context, req core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error) {
	return o.ExecuteChildWorkflowFn(ctx, req)
}

func (o WorkflowOps) QueryWorkflowResult(ctx workflow.Context, wfID, runID, wfName, queryName string, fail bool) (any, error) {
	return o.QueryWorkflowResultFn(ctx, wfID, runID, wfName, queryName, fail)
}

func (o WorkflowOps) HasEntrypoint(ctx workflow.Context, et scriptrt.EntrypointType, scriptName, entrypointName string) (bool, error) {
	return o.HasEntrypointFn(ctx, et, scriptName, entrypointName)
}

func (o WorkflowOps) GetEntrypoints(ctx workflow.Context, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	return o.GetEntrypointsFn(ctx, et)
}

func (o WorkflowOps) GetEntrypoint(ctx workflow.Context, et scriptrt.EntrypointType, scriptName, entrypointName string) (*scriptrt.Entrypoint, error) {
	return o.GetEntrypointFn(ctx, et, scriptName, entrypointName)
}

func (o WorkflowOps) GetEntrypointsByScriptID(ctx workflow.Context, id uuid.UUID, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	return o.GetEntrypointsByScriptIDFn(ctx, id, et)
}

func (o WorkflowOps) LoadEntrypoint(ctx context.Context, e *store.Entrypoint) (*scriptrt.Entrypoint, error) {
	return o.LoadEntrypointFn(ctx, e)
}
