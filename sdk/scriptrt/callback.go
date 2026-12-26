// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Callback is a Starlark function registered for later execution. A MakeStarFn
// binding can receive a *Callback during file evaluation. If the function of an
// imported helper registers it, the file being evaluated owns the registration.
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

// Execute calls the function in a workflow using the runtime that loaded it. The function hooks of
// ctx don't run: they are for the script that runs there, and the callback can be another script's.
func (c *Callback) Execute(ctx workflow.Context, args map[string]any) (*ExecuteHandle, error) {
	return executeFn(starlark.Call, workflow.GetMetricsHandler(ctx), c.owner.rt, c.fn, args,
		execution{ctx: ctx, logger: newScriptLogger(workflow.GetLogger(ctx), c.owner.name)})
}

// ExecuteInActivity calls the function on a fresh activity thread. The call stops when ctx ends.
func (c *Callback) ExecuteInActivity(ctx context.Context, args map[string]any) (*ExecuteHandle, error) {
	return executeFn(callUntilDone(ctx), activity.GetMetricsHandler(ctx), c.owner.rt, c.fn, args,
		execution{logger: newScriptLogger(activity.GetLogger(ctx), c.owner.name)})
}
