// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"log/slog"
	"maps"
	"reflect"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// sharedModule is a module whose functions are built once per runtime.
type sharedModule interface {
	Bindings() StarDict
}

// sessionModule is a module whose functions are built again for each session.
// TODO: Delete it when the last module that has ToStarDict moved to Bindings.
type sessionModule interface {
	ToStarDict(s *Session, l *slog.Logger) StarDict
}

// loadedModule is a module in a runtime. A shared module's functions and
// constants are built when it loads, and nothing changes them afterwards.
type loadedModule struct {
	Module
	name     string
	bindings StarDict
	values   starlark.StringDict
}

// loadModule returns an error for a function or constant that scripts cannot
// use. Session modules report theirs when a script loads.
func (rt *Runtime) loadModule(name string, m Module) (*loadedModule, error) {
	loaded := &loadedModule{Module: m, name: name}
	switch m := m.(type) {
	case interface {
		sessionModule
		sharedModule
	}:
		return nil, fmt.Errorf("%T has both Bindings and ToStarDict", m)
	case sessionModule:
		return loaded, nil
	case sharedModule:
		// The module can keep its map and change it later.
		loaded.bindings = maps.Clone(m.Bindings())
	default:
		return nil, fmt.Errorf("%T has neither Bindings nor ToStarDict", m)
	}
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

func (m *loadedModule) starDict(s *Session, l *slog.Logger) StarDict {
	if module, ok := m.Module.(sessionModule); ok {
		return module.ToStarDict(s, l)
	}
	return m.bindings
}

func (m *loadedModule) starValues(rt *Runtime, s *Session, l *slog.Logger) (starlark.StringDict, error) {
	if module, ok := m.Module.(sessionModule); ok {
		return rt.toStarValues(m.name, module.ToStarDict(s, l))
	}
	return m.values, nil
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
