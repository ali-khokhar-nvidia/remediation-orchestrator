// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Callback is a Starlark function registered for later execution. A MakeStarFn
// binding can receive a *Callback during file evaluation. If an imported helper
// registers the function, the file calling the helper owns the registration.
type Callback struct {
	fn    *starlark.Function
	owner callbackOwner
}

type callbackOwner struct {
	rt   *Runtime
	name string
}

// Name returns the Starlark function's name.
func (c *Callback) Name() string {
	return c.fn.Name()
}

// Execute calls the function in a workflow using the runtime that loaded it.
func (c *Callback) Execute(ctx workflow.Context, args map[string]any) (*ExecuteHandle, error) {
	logger := temporalScriptLogger(workflow.GetLogger(ctx), c.owner.name)
	return c.executeFn(logger, workflow.GetMetricsHandler(ctx), args, WithTemporalThreadModifier(ctx))
}

// ExecuteInActivity calls the function on a fresh activity thread.
func (c *Callback) ExecuteInActivity(ctx context.Context, args map[string]any, modifiers ...ThreadModifier) (*ExecuteHandle, error) {
	logger := temporalScriptLogger(activity.GetLogger(ctx), c.owner.name)
	return c.executeFn(logger, activity.GetMetricsHandler(ctx), args, modifiers...)
}

// ExecuteWithArgs uses arguments already prepared against the main workflow's signature.
func (c *Callback) ExecuteWithArgs(ctx context.Context, args *Args) (*ExecuteHandle, error) {
	name := c.owner.name
	if activity.IsActivity(ctx) {
		return c.callFn(temporalScriptLogger(activity.GetLogger(ctx), name), activity.GetMetricsHandler(ctx), args)
	}
	return c.callFn(c.owner.rt.logger.With("script_name", name), client.MetricsNopHandler, args)
}
