// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// globalsModule makes the functions with which a script keeps values for its run. They are part of the run,
// so they live here and no module can reach them.
func globalsModule() Module {
	return ModuleFunc("Globals module allows setting and getting global variables within a workflow context."+
		" This is useful for storing state that is shared across multiple functions in a workflow which includes the failure & cancel handlers.",
		func() StarDict {
			return StarDict{
				"get": MakeStarFn(
					"Get a global variable from the current workflow context. Returns an empty string if the key does not exist.",
					[]Param{
						{Name: "key", Doc: "The key to get the value for."},
					},
					[]Return{
						{Name: "value", Doc: "The value of the key."},
					},
					getGlobal,
				),
				"set": MakeStarFn(
					"Set a global variable in the current workflow context. Returns the value of the key.",
					[]Param{
						{Name: "key", Doc: "The key to set the value for."},
						{Name: "value", Doc: "The value to set."},
					},
					[]Return{
						{Name: "value", Doc: "The value of the key."},
					},
					setGlobal,
				),
				"unset": MakeStarFn(
					"Unset a global variable in the current workflow context.",
					[]Param{
						{Name: "key", Doc: "The key to unset the value for."},
					},
					[]Return{},
					unsetGlobal,
				),
			}
		})
}

func getGlobal(ctx workflow.Context, key string) (starlark.Value, error) {
	run := runOf(ctx)
	if run == nil {
		return starlark.None, ErrNoRun
	}
	if value, ok := run.globals[key]; ok {
		return value, nil
	}
	return starlark.String(""), nil
}

func setGlobal(ctx workflow.Context, key string, value starlark.Value) (starlark.Value, error) {
	run := runOf(ctx)
	if run == nil {
		return starlark.None, ErrNoRun
	}
	run.globals[key] = value
	return value, nil
}

func unsetGlobal(ctx workflow.Context, key string) error {
	run := runOf(ctx)
	if run == nil {
		return ErrNoRun
	}
	delete(run.globals, key)
	return nil
}
