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

func (c *Callback) scriptName(t *starlark.Thread) string {
	if c.owner.name != "" {
		return c.owner.name
	}
	if storage, ok := GetThreadLocalStorage(t); ok {
		if running, ok := storage.RunningWorkflow(); ok {
			return running.ScriptName
		}
	}
	return c.fn.Position().Filename()
}

// Execute calls the function in a workflow using the runtime that loaded it.
func (c *Callback) Execute(ctx workflow.Context, args map[string]any) (*ExecuteHandle, error) {
	return c.executeFn(workflow.GetLogger(ctx), workflow.GetMetricsHandler(ctx), args, WithTemporalThreadModifier(ctx))
}

// ExecuteInActivity calls the function on a fresh activity thread.
func (c *Callback) ExecuteInActivity(ctx context.Context, args map[string]any, modifiers ...ThreadModifier) (*ExecuteHandle, error) {
	logger := activity.GetLogger(ctx)
	base := activityThreadModifier(logger, c.fn)
	return c.executeFn(logger, activity.GetMetricsHandler(ctx), args, func(t *starlark.Thread) {
		base(t)
		for _, modify := range modifiers {
			modify(t)
		}
	})
}

// ExecuteWithArgsInActivity preserves the argument types of the main workflow
// when its ID function accepts the same arguments without declaring their types.
func (c *Callback) ExecuteWithArgsInActivity(ctx context.Context, args *Args) (*ExecuteHandle, error) {
	logger := activity.GetLogger(ctx)
	return c.callFn(logger, activity.GetMetricsHandler(ctx), args, activityThreadModifier(logger, c.fn))
}
