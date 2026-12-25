// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/neilotoole/slogt"
)

type countedModule struct {
	built atomic.Int32
}

func (*countedModule) Doc() string { return "A module that counts how often its functions are built." }

func (m *countedModule) Bindings() StarDict {
	m.built.Add(1)
	return StarDict{
		"items": MakeStarValue("A list.", []string{"a"}),
		"size": MakeStarFn("Count items.", []Param{{Name: "items", Doc: "Items."}}, []Return{{Name: "size", Doc: "Size."}},
			func(items []string) (int, error) { return len(items), nil }),
	}
}

func TestModuleFunctionsAreBuiltOnce(t *testing.T) {
	module := &countedModule{}
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("counted", module), WithBuiltin(module)))

	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			session, err := rt.LoadScript(&Script{
				Name:     fmt.Sprintf("script%d.star", i),
				Contents: "def main():\n    return str(counted.size(counted.items) + size(items))\n",
			})
			if err != nil {
				t.Error(err)
				return
			}
			main, err := session.GetGlobal("main")
			if err != nil {
				t.Error(err)
				return
			}
			handle, err := session.Execute(main, &Args{})
			if err != nil {
				t.Error(err)
				return
			}
			var got string
			if err := handle.Get(&got); err != nil || got != "2" {
				t.Errorf("main() = %q, %v, want 2", got, err)
			}
		})
	}
	wg.Wait()

	if err := NewREPLSession(rt, nil).initialize(); err != nil {
		t.Error(err)
	}
	if _, err := GenerateModuleDocs(rt, JSONDocGenerator()); err != nil {
		t.Error(err)
	}
	if err := rt.LoadModules(NewModules(WithModule("other", &countedModule{}))); err == nil {
		t.Error("the runtime took more modules after startup")
	}

	// Once under its name and once as a builtin.
	if got := module.built.Load(); got != 2 {
		t.Errorf("functions were built %d times, want 2", got)
	}
}

func TestScriptCannotChangeModuleConstant(t *testing.T) {
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("counted", &countedModule{})))
	_, err := rt.LoadScript(&Script{Name: "change.star", Contents: "counted.items.append('b')\n"})
	if err == nil || !strings.Contains(err.Error(), "frozen") {
		t.Errorf("changing a constant returned %v, want a frozen error", err)
	}
	if _, err := rt.LoadScript(&Script{Name: "read.star", Contents: "counted.items == ['a'] or fail(counted.items)\n"}); err != nil {
		t.Error(err)
	}
}

type structConstant struct{ items []string }

func (c *structConstant) Attrs() StarDict { return StarDict{"items": MakeStarValue("Items.", c.items)} }

type structModule struct{}

func (structModule) Doc() string { return "A module with a struct constant." }

func (structModule) StarTypes() []StarType {
	return []StarType{MakeStarType("A struct.", &structConstant{})}
}

func (structModule) Bindings() StarDict {
	return StarDict{
		"config": MakeStarValue("Config.", &structConstant{items: []string{"a"}}),
		"make": MakeStarFn("Make a struct.", nil, []Return{{Name: "config", Doc: "Struct."}},
			func() (*structConstant, error) { return &structConstant{items: []string{"a"}}, nil }),
	}
}

func TestScriptCannotChangeListInStructConstant(t *testing.T) {
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("m", structModule{})))
	_, err := rt.LoadScript(&Script{Name: "change.star", Contents: "m.config.items.append('b')\n"})
	if err == nil || !strings.Contains(err.Error(), "frozen") {
		t.Errorf("changing a list in a struct returned %v, want a frozen error", err)
	}
	if _, err := rt.LoadScript(&Script{Name: "read.star", Contents: "m.config.items == ['a'] or fail(m.config.items)\n"}); err != nil {
		t.Error(err)
	}
}

// A script can change its own struct while it loads, but not afterwards.
func TestStructInTopLevelVariableIsReadOnlyAfterLoad(t *testing.T) {
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("m", structModule{})))
	s, err := rt.LoadScript(&Script{Name: "main.star", Contents: `
config = m.make()
config.items.append("b")

def change():
    config.items.append("c")
`})
	if err != nil {
		t.Fatal(err)
	}
	fn, err := s.GetGlobal("change")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Execute(fn, &Args{}); err == nil || !strings.Contains(err.Error(), "frozen") {
		t.Errorf("changing a list in a loaded script's struct returned %v, want a frozen error", err)
	}
}

type brokenModule struct{ countedModule }

func (*brokenModule) Bindings() StarDict {
	return StarDict{
		"check": MakeStarFn("Check.", []Param{{Name: "value", Doc: "Value."}}, nil, func(*countedModule) error { return nil }),
	}
}

type emptyModule struct{}

func (emptyModule) Doc() string { return "A module without functions." }

type bothModule struct{ countedModule }

func (*bothModule) ToStarDict(*Session, *slog.Logger) StarDict { return StarDict{} }

func TestLoadModulesReportsUnusableModule(t *testing.T) {
	for name, tc := range map[string]struct {
		module Module
		want   []string
	}{
		"unknown parameter type": {&brokenModule{}, []string{"example", "check", "unregistered type"}},
		"no functions method":    {emptyModule{}, []string{"example", "neither Bindings nor ToStarDict"}},
		"both functions methods": {&bothModule{}, []string{"example", "both Bindings and ToStarDict"}},
	} {
		t.Run(name, func(t *testing.T) {
			rt := NewRuntime(slogt.New(t))
			err := rt.LoadModules(NewModules(WithModule("example", tc.module)))
			for _, want := range tc.want {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("LoadModules() = %v, want %q", err, want)
				}
			}
			if rt.ModuleLoaded("example") {
				t.Error("the module was loaded")
			}
		})
	}
}

// reentrantModule loads modules into its own runtime while that runtime loads it.
type reentrantModule struct {
	countedModule
	rt  *Runtime
	err error
}

func (m *reentrantModule) Bindings() StarDict {
	m.err = m.rt.LoadModules(NewModules(WithModule("other", &countedModule{})))
	return m.countedModule.Bindings()
}

func TestRuntimeTakesModulesOnce(t *testing.T) {
	t.Run("not again after an error", func(t *testing.T) {
		rt := NewRuntime(slogt.New(t))
		if err := rt.LoadModules(NewModules(WithModule("example", &brokenModule{}))); err == nil {
			t.Fatal("the broken module loaded")
		}
		if err := rt.LoadModules(NewModules(WithModule("example", &countedModule{}))); err == nil {
			t.Error("the runtime took modules again after a failed load")
		}
	})
	t.Run("not while it loads", func(t *testing.T) {
		rt := NewRuntime(slogt.New(t))
		module := &reentrantModule{rt: rt}
		if err := rt.LoadModules(NewModules(WithModule("example", module))); err != nil {
			t.Fatal(err)
		}
		if module.err == nil {
			t.Error("the runtime took modules from a module that it was loading")
		}
	})
}

// Scripts use a builtin module without a name, so the error gives its Go type.
func TestLoadModulesReportsUnusableBuiltinModule(t *testing.T) {
	err := NewRuntime(slogt.New(t)).LoadModules(NewModules(WithBuiltin(&brokenModule{})))
	if err == nil || !strings.Contains(err.Error(), "builtin module *scriptrt.brokenModule: error in check") {
		t.Errorf("LoadModules() = %v, want the module and the function", err)
	}
}

// keepingModule keeps the map that it gave to the runtime, and changes it later.
type keepingModule struct{ bindings StarDict }

func (*keepingModule) Doc() string { return "A module that changes its own functions." }

func (m *keepingModule) Bindings() StarDict { return m.bindings }

func TestModuleCannotChangeItsFunctionsAfterStartup(t *testing.T) {
	size := func(size int) *starFn {
		return MakeStarFn(fmt.Sprintf("Always %d.", size), nil, []Return{{Name: "size", Doc: "Size."}}, func() (int, error) { return size, nil })
	}
	module := &keepingModule{bindings: StarDict{"size": size(1)}}
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("m", module)))
	module.bindings["size"] = size(2)
	module.bindings["more"] = size(3)
	if _, err := rt.LoadScript(&Script{Name: "size.star", Contents: "(m.size() == 1 and not hasattr(m, 'more')) or fail('the functions changed')\n"}); err != nil {
		t.Error(err)
	}
	functions := rt.StarModules()["m"].Functions
	if len(functions) != 1 || functions["size"].Doc() != "Always 1." {
		t.Errorf("documented functions = %v, want the size of startup only", functions)
	}
}
