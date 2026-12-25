// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"log/slog"
	"maps"
	"slices"
)

// Module gives scripts a set of functions and constants. Besides Doc, a module
// has a Bindings() StarDict method that returns them. The runtime calls it once,
// when it loads the module, so the result cannot depend on a script. A function
// lists what it needs, as MakeStarFn describes.
//
// ToStarDict(*Session, *slog.Logger) StarDict is the old form, which the runtime
// calls for every session. Do not use it in a new module. A module cannot have both.
type Module interface {
	Doc() string
}

type HasStarTypes interface {
	StarTypes() []StarType
}

type Modules struct {
	namedModules   map[string]Module
	builtinModules []Module
}

type ModuleOptions func(m *Modules)

func WithModule(moduleName string, module Module) ModuleOptions {
	return func(m *Modules) {
		m.namedModules[moduleName] = module
	}
}

func WithBuiltin(module Module) ModuleOptions {
	return func(m *Modules) {
		m.builtinModules = append(m.builtinModules, module)
	}
}

func NewModules(moduleOptions ...ModuleOptions) *Modules {
	m := &Modules{
		namedModules:   map[string]Module{},
		builtinModules: []Module{},
	}
	for _, mo := range moduleOptions {
		mo(m)
	}

	return m
}

func (m *Modules) ModuleNames() []string {
	return slices.Collect(maps.Keys(m.namedModules))
}

func (m *Modules) ModuleLoaded(moduleName string) bool {
	_, ok := m.namedModules[moduleName]
	return ok
}

// GetModule returns the named module and true if it exists, or nil and false otherwise.
func (m *Modules) GetModule(moduleName string) (Module, bool) {
	mod, ok := m.namedModules[moduleName]
	return mod, ok
}

type moduleFunc struct {
	fn        func(s *Session, l *slog.Logger) StarDict
	doc       string
	starTypes []StarType
}

func (mf *moduleFunc) Doc() string {
	return mf.doc
}

func (mf *moduleFunc) StarTypes() []StarType {
	return mf.starTypes
}

func (mf *moduleFunc) ToStarDict(s *Session, l *slog.Logger) StarDict {
	return mf.fn(s, l)
}

// ModuleFunc makes a test module whose functions are built again for each session.
// TODO: Delete it together with sessionModule. A new test module has Bindings.
func ModuleFunc(doc string, fn func(s *Session, l *slog.Logger) StarDict, starTypes ...StarType) Module {
	return &moduleFunc{fn: fn, doc: doc, starTypes: starTypes}
}
