// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package globals

import (
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type globalsModule struct{}

func NewModule() *globalsModule {
	m := &globalsModule{}
	return m
}

func (m *globalsModule) Doc() string {
	return "Globals module allows setting and getting global variables within a workflow context." +
		" This is useful for storing state that is shared across multiple functions in a workflow which includes the failure & cancel handlers."
}

func (m *globalsModule) Bindings() scriptrt.StarDict {
	return scriptrt.StarDict{
		"get": scriptrt.MakeStarFn(
			"Get a global variable from the current workflow context. Returns an empty string if the key does not exist.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key to get the value for."},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The value of the key."},
			},
			getGlobal,
		),
		"set": scriptrt.MakeStarFn(
			"Set a global variable in the current workflow context. Returns the value of the key.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key to set the value for."},
				{Name: "value", Doc: "The value to set."},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The value of the key."},
			},
			setGlobal,
		),
		"unset": scriptrt.MakeStarFn(
			"Unset a global variable in the current workflow context.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key to unset the value for."},
			},
			[]scriptrt.Return{},
			unsetGlobal,
		),
	}
}

// runGlobals are the global variables of one run.
type runGlobals map[string]starlark.Value

func globalsOf(ctx workflow.Context) (runGlobals, error) {
	return scriptrt.RunState(ctx, func() runGlobals { return runGlobals{} })
}

func getGlobal(ctx workflow.Context, key string) (starlark.Value, error) {
	values, err := globalsOf(ctx)
	if err != nil {
		return starlark.None, err
	}
	if value, ok := values[key]; ok {
		return value, nil
	}
	return starlark.String(""), nil
}

func setGlobal(ctx workflow.Context, key string, value starlark.Value) (starlark.Value, error) {
	values, err := globalsOf(ctx)
	if err != nil {
		return starlark.None, err
	}
	values[key] = value
	return value, nil
}

func unsetGlobal(ctx workflow.Context, key string) error {
	values, err := globalsOf(ctx)
	delete(values, key)
	return err
}
