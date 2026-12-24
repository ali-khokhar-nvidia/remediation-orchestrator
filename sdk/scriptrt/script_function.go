// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"reflect"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Function calls a function that a script passed, with Go or Starlark values, and returns what the
// script's function returned. FromStarValue turns that into a Go value. The script's function gets all the
// arguments, and the call fails if it can't take them.
//
// ctx is the context that the module's function got, one derived from it, or that of a coroutine it
// started. Every module function that the script's function calls gets it, with its values.
// A Function works only in the workflow run that passed it. Use *Callback for one that runs later.
type Function func(ctx workflow.Context, args ...any) (starlark.Value, error)

// FuncOrValue is an argument for which a script can pass a function or a plain value. It
// holds a Function or the value.
type FuncOrValue any

// Dict is a dict that a script passed, in the order the script wrote it.
type Dict []DictItem

// DictItem is one entry of a Dict.
type DictItem struct{ Key, Value FuncOrValue }

// convertFunctions converts an argument that is a function or can hold one. It reports false
// for any other target.
func convertFunctions(rt *Runtime, thread *starlark.Thread, value starlark.Value, target reflect.Type) (any, bool, error) {
	switch target {
	case reflect.TypeFor[Function]():
		fn, ok := value.(starlark.Callable)
		if !ok {
			return nil, true, fmt.Errorf("expected function, got %s", value.Type())
		}
		return newFunction(rt, thread, fn), true, nil
	case reflect.TypeFor[FuncOrValue]():
		if fn, ok := value.(starlark.Callable); ok {
			return newFunction(rt, thread, fn), true, nil
		}
		plain, err := FromStarValue(value)
		return plain, true, err
	case reflect.TypeFor[Dict]():
		mapping, ok := value.(starlark.IterableMapping)
		if !ok {
			return nil, true, fmt.Errorf("expected dict, got %s", value.Type())
		}
		var dict Dict
		for _, item := range mapping.Items() {
			var parts [2]any
			for i := range parts {
				var err error
				if parts[i], _, err = convertFunctions(rt, thread, item[i], reflect.TypeFor[FuncOrValue]()); err != nil {
					return nil, true, fmt.Errorf("dict entry %s: %w", item[0], err)
				}
			}
			dict = append(dict, DictItem{Key: parts[0], Value: parts[1]})
		}
		return dict, true, nil
	}
	return nil, false, nil
}

// scriptParamType returns the type that the docs show for a parameter of Go type t. The types
// above are Go parameter types. Scripts pass a function, any value or a dict.
func scriptParamType(t reflect.Type) reflect.Type {
	switch {
	case t == reflect.TypeFor[*Callback](), t == reflect.TypeFor[Function]():
		return reflect.TypeFor[*starlark.Function]()
	case t == reflect.TypeFor[FuncOrValue]():
		return reflect.TypeFor[any]()
	case t == reflect.TypeFor[Dict]():
		return reflect.TypeFor[starlark.IterableMapping]()
	}
	return t
}

func newFunction(rt *Runtime, thread *starlark.Thread, fn starlark.Callable) Function {
	return func(ctx workflow.Context, args ...any) (starlark.Value, error) {
		own, ok := TemporalWorkflowContextFromThread(thread)
		if !ok || ctx == nil || workflow.GetInfo(own).WorkflowExecution != workflow.GetInfo(ctx).WorkflowExecution {
			return nil, fmt.Errorf("function %s can only be called in the workflow run that passed it", fn.Name())
		}
		starArgs := make(starlark.Tuple, len(args))
		for i, arg := range args {
			value, ok := arg.(starlark.Value)
			if !ok {
				var err error
				if value, err = toStarValue(rt, reflect.ValueOf(arg)); err != nil {
					return nil, fmt.Errorf("failed to convert argument %d of function %s: %w", i+1, fn.Name(), err)
				}
			}
			starArgs[i] = value
		}
		// A thread has one context, so every call gets a thread of its own.
		// TODO: Build the thread instead of cloning one, once ScriptRT has one description of a run
		// (context, logger, output and hooks) that every caller uses.
		running := thread.Clone()
		WithTemporalThreadModifier(ctx)(running)
		return starlark.Call(running, fn, starArgs, nil)
	}
}
