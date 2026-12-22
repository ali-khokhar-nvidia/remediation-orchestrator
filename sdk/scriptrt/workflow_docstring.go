// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// ValidateWorkflowDocstring checks that a registered workflow describes its inputs
// and any explicit return value before the script can be activated.
func (s *Session) ValidateWorkflowDocstring(fn *starlark.Function) error {
	_, err := workflowArgTypes(s.rt, fn, s.validation, s.script, s.depScriptLoader)
	return err
}

func workflowArgTypes(rt *Runtime, fn *starlark.Function, validation bool, script *Script, deps *dependencyScriptLoader) (ArgTypes, error) {
	args, err := NewArgTypes(rt, fn)
	// Previously accepted scripts must remain loadable for execution and replay.
	if err != nil || !validation {
		return args, err
	}
	return args, validateWorkflowDocstring(fn, args, script, deps)
}

func validateWorkflowDocstring(fn *starlark.Function, args ArgTypes, script *Script, deps *dependencyScriptLoader) error {
	count := fn.NumParams()
	if fn.HasVarargs() {
		count--
	}
	if fn.HasKwargs() {
		count--
	}
	for i := 0; i < count; i++ {
		name, _ := fn.Param(i)
		if _, ok := args.Args[name]; !ok {
			return fmt.Errorf("workflow %s: parameter %q is missing from the Args or Kwargs docstring section", fn.Name(), name)
		}
	}
	if ParseReturnType(fn) != "" {
		return nil
	}
	filename := fn.Position().Filename()
	if filename != script.Name {
		deps.mu.Lock()
		script = deps.cache[filename].script
		deps.mu.Unlock()
		if script == nil {
			return fmt.Errorf("workflow %s: source %q is unavailable for docstring validation", fn.Name(), filename)
		}
	}
	file, err := fileOptions.Parse(script.Name, script.Contents, 0)
	if err != nil {
		return err
	}
	var returnsValue bool
	syntax.Walk(file, func(node syntax.Node) bool {
		def, ok := node.(*syntax.DefStmt)
		if !ok {
			return true
		}
		if def.Name.Name != fn.Name() || def.Def.Line != fn.Position().Line {
			return true
		}
		for _, stmt := range def.Body {
			syntax.Walk(stmt, func(node syntax.Node) bool {
				if _, nested := node.(*syntax.DefStmt); nested {
					return false
				}
				if ret, ok := node.(*syntax.ReturnStmt); ok && ret.Result != nil {
					if id, ok := ret.Result.(*syntax.Ident); !ok || id.Name != "None" {
						returnsValue = true
					}
				}
				return true
			})
		}
		return false
	})
	if returnsValue {
		return fmt.Errorf("workflow %s: a function returning a value requires a Returns docstring section", fn.Name())
	}
	return nil
}
