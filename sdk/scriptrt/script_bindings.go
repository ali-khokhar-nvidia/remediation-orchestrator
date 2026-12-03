// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Every script gets its own module bindings, but most scripts use only a small
// part of the catalog. Building the whole catalog for each script wastes
// memory, especially when scripts load other scripts.
//
// Module setup runs before compilation. Once Starlark resolves the names in
// the file, execFile builds namespaces and Go function wrappers only for the
// named modules the file uses.

package scriptrt

import (
	"fmt"
	"maps"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
)

// A predeclared name is either a standalone value or a named module.
// For modules, converted holds values whose custom conversion ran during setup.
// Go function declarations stay in members until the script references the module.
type predeclaredBinding struct {
	value     starlark.Value
	members   StarDict
	converted starlark.StringDict
}

// execFile runs the script with its referenced bindings and freezes its globals
// so they can be safely shared with scripts that load it.
func (s *Session) execFile() (starlark.StringDict, error) {
	program, predeclared, err := s.compileScript()
	if err != nil {
		return nil, err
	}
	globals, err := program.Init(s.getThread(), predeclared)
	globals.Freeze()
	if err != nil {
		return nil, fmt.Errorf("couldn't exec file: %w", err)
	}
	return globals, nil
}

// compileScript prepares the available bindings and uses the resolver to
// select those the compiled script needs.
func (s *Session) compileScript() (*starlark.Program, starlark.StringDict, error) {
	available, err := s.prepareScriptBindings()
	if err != nil {
		return nil, nil, fmt.Errorf("error loading builtins: %w", err)
	}

	// The resolver also sees references in functions that run after initialization.
	predeclared := make(starlark.StringDict)
	_, program, err := starlark.SourceProgramOptions(fileOptions, s.script.Name, s.script.Contents, func(name string) bool {
		_, ok := available[name]
		if ok {
			predeclared[name] = nil
		}
		return ok
	})
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't exec file: %w", err)
	}
	for name := range wfutil.Iterate(predeclared) {
		value, err := available[name].toStarValue(s.rt, name)
		if err != nil {
			return nil, nil, fmt.Errorf("error loading builtins: %w", err)
		}
		predeclared[name] = value
	}
	return program, predeclared, nil
}

// prepareScriptBindings collects the names NRO supplies to the script.
// Setup and custom conversions can modify the script, so both must finish
// before the compiler reads its source.
func (s *Session) prepareScriptBindings() (map[string]predeclaredBinding, error) {
	s.rt.moduleMu.RLock()
	defer s.rt.moduleMu.RUnlock()

	bindings := make(map[string]predeclaredBinding)
	for _, modules := range [][]Module{s.rt.builtinModules, s.additionalBuiltinModules} {
		for _, module := range modules {
			for name, declaration := range wfutil.Iterate(module.ToStarDict(s, s.logger)) {
				value, err := declaration.ToStarValue(s.rt, name)
				if err != nil {
					return nil, fmt.Errorf("error in %s: %w", name, err)
				}
				bindings[name] = predeclaredBinding{value: value}
			}
		}
	}

	allNamedModules := maps.Clone(s.rt.namedModules)
	maps.Copy(allNamedModules, s.additionalNamedModules)

	for moduleName, module := range wfutil.Iterate(s.additionalNamedModules) {
		if hasStarTypes, ok := module.(HasStarTypes); ok {
			for _, starType := range hasStarTypes.StarTypes() {
				s.rt.registerStarType(moduleName, starType)
			}
		}
	}

	for name, module := range wfutil.Iterate(allNamedModules) {
		binding, err := prepareModule(s.rt, name, module.ToStarDict(s, s.logger))
		if err != nil {
			return nil, err
		}
		bindings[name] = binding
	}

	for name, value := range wfutil.Iterate(CoreStarlarkBuiltins()) {
		bindings[name] = predeclaredBinding{value: value}
	}
	bindings["result"] = predeclaredBinding{value: starlark.NewBuiltin("result", makeResult)}
	bindings["ok"] = predeclaredBinding{value: starlark.NewBuiltin("ok", makeOk)}
	bindings["err"] = predeclaredBinding{value: starlark.NewBuiltin("err", makeErr)}
	bindings["param"] = predeclaredBinding{value: MakeParamBuiltin()}
	return bindings, nil
}

// Custom conversions can run setup code even when the module is unused.
// MakeStarFn declarations only need conversion when we build the namespace.
func prepareModule(rt *Runtime, name string, members StarDict) (predeclaredBinding, error) {
	binding := predeclaredBinding{members: members}
	for member, declaration := range wfutil.Iterate(members) {
		if _, ok := declaration.(*starFn); ok {
			continue
		}
		value, err := declaration.ToStarValue(rt, name+"."+member)
		if err != nil {
			return predeclaredBinding{}, fmt.Errorf("error in %s.%s: %w", name, member, err)
		}
		if binding.converted == nil {
			binding.converted = make(starlark.StringDict)
		}
		binding.converted[member] = value
	}
	return binding, nil
}

// A reference to a module exposes all members, including ones accessed via getattr.
func (b predeclaredBinding) toStarValue(rt *Runtime, name string) (starlark.Value, error) {
	if b.value != nil {
		return b.value, nil
	}
	members := b.converted
	if members == nil {
		members = make(starlark.StringDict, len(b.members))
	}
	for member, declaration := range wfutil.Iterate(b.members) {
		if _, ok := members[member]; ok {
			continue
		}
		value, err := declaration.ToStarValue(rt, name+"."+member)
		if err != nil {
			return nil, fmt.Errorf("error in %s.%s: %w", name, member, err)
		}
		members[member] = value
	}
	return starlarkstruct.FromStringDict(starlarkstruct.Default, members), nil
}
