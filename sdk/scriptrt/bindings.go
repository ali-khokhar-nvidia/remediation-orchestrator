// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"maps"
	"reflect"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// loadedModule is a module in a runtime. Its functions and constants are built
// when it loads, and nothing changes them afterwards.
type loadedModule struct {
	module   Module
	bindings StarDict
	values   starlark.StringDict
}

// loadModule returns an error for a function or constant that scripts cannot
// use.
func (rt *Runtime) loadModule(name string, m Module) (*loadedModule, error) {
	// The module can keep its map and change it later.
	loaded := &loadedModule{module: m, bindings: maps.Clone(m.Bindings())}
	values, err := rt.toStarValues(name, loaded.bindings)
	if err != nil {
		return nil, err
	}
	//workflowcheck:ignore freezing the values does not depend on their order
	values.Freeze()
	loaded.values = values
	return loaded, nil
}

// ArgsFn reads its own arguments from the script. ScriptRT converts its result.
type ArgsFn func(args starlark.Tuple, kwargs []starlark.Tuple) (any, error)

// MakeArgsFn makes a function that reads its own arguments, such as an extra builtin of a REPL
// session. MakeStarFn reads them from a Go function. Unlike those, fn also runs while a script
// is only validated, so it may do no more than build a value.
func MakeArgsFn(rt *Runtime, name string, fn ArgsFn) starlark.Value {
	return starlark.NewBuiltin(name, func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		value, err := fn(args, kwargs)
		if err != nil {
			return starlark.None, err
		}
		return toStarValue(rt, reflect.ValueOf(value))
	})
}

// toStarValues converts a module's functions and constants to script values. A
// builtin module has no name.
func (rt *Runtime) toStarValues(moduleName string, dict StarDict) (starlark.StringDict, error) {
	prefix := ""
	if moduleName != "" {
		prefix = moduleName + "."
	}
	values := make(starlark.StringDict, len(dict))
	for name, val := range wfutil.Iterate(dict) {
		value, err := val.ToStarValue(rt, prefix+name)
		if err != nil {
			return nil, fmt.Errorf("error in %s: %w", name, err)
		}
		values[name] = value
	}
	return values, nil
}
