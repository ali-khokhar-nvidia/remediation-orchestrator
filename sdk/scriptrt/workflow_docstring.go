// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// validateWorkflowDocstring checks that a registered workflow describes its inputs
// and any explicit return value before the script can be activated.
func (s *Session) validateWorkflowDocstring(fn *starlark.Function) error {
	args, err := NewArgTypes(s.Runtime(), fn)
	if err != nil {
		return err
	}
	// Previously accepted scripts must remain loadable for execution and replay.
	if !s.IsValidationSession() {
		return nil
	}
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
	script, ok := s.scriptOf(fn)
	if !ok {
		return fmt.Errorf("workflow %s: source %q is unavailable for docstring validation", fn.Name(), fn.Position().Filename())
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
