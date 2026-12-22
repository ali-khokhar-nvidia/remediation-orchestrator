// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"weak"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestWorkflowRegistrationBelongsToEvaluatingFile(t *testing.T) {
	shared := &Script{ID: uuid.New(), Name: "shared.star", Contents: `
def repair():
    """Repair a node."""
    pass

def declare():
    return register_workflow(repair)

own = declare()
binding = register_workflow
`}
	deps := WithDependencyScripts(map[string]*Script{shared.Name: shared})
	rt := NewRuntime(slogt.New(t))
	first, loadErr := rt.LoadScript(shared)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	binding, loadErr := first.GetGlobal("binding")
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	rt.LoadModules(NewModules())
	check := func(rt *Runtime, name string, reuse bool) {
		t.Helper()
		script := &Script{ID: uuid.New(), Name: name, Contents: `load("shared.star", "declare", "own", "binding")
imported = binding
local = register_workflow
own.script == "shared.star" or fail(own.script)
wf = declare()
wf.script != own.script or fail(wf.script)
`}
		s, err := rt.LoadScript(script, deps)
		if err != nil {
			t.Error(err)
			return
		}
		b, err := s.GetGlobal("imported")
		local, _ := s.GetGlobal("local")
		if err != nil || b != local || (b == binding) != reuse {
			t.Errorf("unexpected binding for %s, reuse=%t: %v", name, reuse, err)
		}
		w, err := s.GetWorkflow("repair")
		if err != nil {
			t.Error(err)
			return
		}
		e, err := s.GetEntrypoint(EntrypointTypeHTTP, "repair")
		if err != nil || e.Workflow() != w || e.ScriptID() != script.ID || e.ScriptName() != name || w.Script != name || w.MainFn.Position().Filename() != shared.Name {
			t.Errorf("workflow %v, HTTP %v, error %v for %s", w, e, err, name)
		}
	}
	for _, name := range []string{"breakfix.star", "other.star", "other.star", "breakfix.star"} {
		check(rt, name, true)
	}
	check(NewRuntime(slogt.New(t)), "breakfix.star", false)
	var wg sync.WaitGroup
	for _, name := range []string{"breakfix.star", "other.star"} {
		wg.Go(func() { check(rt, name, true) })
	}
	wg.Wait()
	s, err := rt.LoadScript(&Script{Name: "only.star", Contents: `load("shared.star","own")`}, deps)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetWorkflow("repair"); err == nil {
		t.Fatal("imported the dependency's workflow")
	}
	if entries, err := s.GetEntrypoints(); err != nil || len(entries) != 0 {
		t.Fatalf("imported entrypoints %v, %v", entries, err)
	}
}

func TestWorkflowRegistrationConflictAddsNothing(t *testing.T) {
	var original *Entrypoint
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(ModuleFunc("Seed a conflict.", func(s *Session, _ *slog.Logger) StarDict {
		return StarDict{"occupy": MakeStarFn("Reserve a name.", []Param{{Name: "workflow", Doc: "Target."}}, nil, func(w *Workflow) error {
			var err error
			original, err = s.RegisterEntrypoint(w, "repair", EntrypointTypeHTTP, nil, nil)
			if err != nil {
				return err
			}
			_, err = s.RegisterEntrypoint(w, "later", EntrypointTypeSchedule, nil, nil)
			return err
		})}
	}))))
	s, err := rt.LoadScript(&Script{Name: "conflict.star", Contents: `
def first():
    pass
def repair():
    pass
def later():
    pass
occupy(register_workflow(first))
register_workflow(repair, maestro={"use_result": True}).is_err() or fail("missed HTTP conflict")
register_workflow(first, maestro={"use_result": True}).is_err() or fail("missed duplicate workflow")
register_workflow(later)
`})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetWorkflow("repair"); err == nil {
		t.Fatal("failed registration left a workflow behind")
	}
	if got, err := s.GetEntrypoint(EntrypointTypeHTTP, "repair"); err != nil || got != original {
		t.Fatalf("original HTTP entrypoint changed: %v, %v", got, err)
	}
	if got, err := s.GetEntrypoint(EntrypointTypeHTTP, "later"); err != nil || got.WorkflowName() != "later" {
		t.Fatalf("later registration: %v, %v", got, err)
	}
}

func requireLoadError(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "active file evaluation") {
		t.Errorf("expected active file evaluation error, got %v", err)
	}
}

func TestWorkflowRegistrationExpires(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	s, err := rt.LoadScript(&Script{Name: "repair.star", Contents: `
saved = register_workflow
def target():
    pass
def late():
    saved(target, maestro={"use_result": True})
    fail("continued after registration")
def direct():
    register_workflow(target)
def repair():
    pass
register_workflow(repair, workflow_id=late)
`})
	if err != nil {
		t.Fatal(err)
	}
	wf, err := s.GetWorkflow("repair")
	if err != nil {
		t.Fatal(err)
	}
	direct, err := s.GetGlobal("direct")
	if err != nil {
		t.Fatal(err)
	}
	for _, fn := range []starlark.Value{wf.IDFn, direct} {
		_, err = s.Execute(fn, &Args{})
		requireLoadError(t, err)
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			_, callErr := s.Execute(fn, &Args{}, WithTemporalThreadModifier(ctx))
			return callErr
		})
		requireLoadError(t, env.GetWorkflowError())
	}
	if _, err = s.GetWorkflow("target"); err == nil {
		t.Fatal("late call added a workflow")
	}
	if _, err = s.GetEntrypoint(EntrypointTypeHTTP, "target"); err == nil {
		t.Fatal("late call added HTTP")
	}
}

func TestWorkflowRegistrationThreadLifetime(t *testing.T) {
	var thread *starlark.Thread
	var fn *starlark.Function
	var session weak.Pointer[Session]
	var reads int
	source := func(context.Context, string) (*Script, error) {
		reads++
		return &Script{Name: "shared.star", Contents: "x = 1"}, nil
	}
	rt := NewRuntime(slogt.New(t))
	observe := MakeStarFn("Inspect the evaluation.", []Param{{Name: "fn", Doc: "Function."}}, nil, func(th *starlark.Thread, f *starlark.Function) error {
		thread, fn = th, f
		clone := th.Clone()
		_, err := starlark.Call(clone, fn, nil, nil)
		requireLoadError(t, err)
		_, err = clone.Load(clone, "shared.star")
		requireLoadError(t, err)
		return nil
	})
	rt.LoadModules(NewModules(WithBuiltin(ModuleFunc("Observe.", func(s *Session, _ *slog.Logger) StarDict {
		if s != nil && s.Script() != nil && s.Script().Name == "root.star" {
			session = weak.Make(s)
		}
		return StarDict{"observe": observe}
	}))))
	for _, suffix := range []string{`fail("stop")`, ""} {
		s, err := rt.LoadScript(&Script{Name: "root.star", Contents: `
load("shared.star","x")
def target():
    pass
def late():
    register_workflow(target)
observe(late)
` + suffix}, WithScriptSource(source))
		if (err != nil) != (suffix != "") || (err != nil && !strings.Contains(err.Error(), "stop")) {
			t.Fatalf("load: %v", err)
		}
		if s != nil {
			if _, lookupErr := s.GetWorkflow("target"); lookupErr == nil {
				t.Fatal("clone added workflow")
			}
		}
		_, err = starlark.Call(thread, fn, nil, nil)
		requireLoadError(t, err)
		for _, name := range []string{"shared.star", "fresh.star"} {
			_, err = thread.Load(thread, name)
			requireLoadError(t, err)
		}
		runtime.GC()
		if session.Value() != nil {
			t.Fatal("saved function or thread retained a session")
		}
		runtime.KeepAlive(thread)
		runtime.KeepAlive(fn)
	}
	if reads != 2 {
		t.Fatalf("source reads = %d, want 2", reads)
	}
}

func TestRegisterWorkflowBuiltinAndREPL(t *testing.T) {
	conflict := ModuleFunc("Conflict.", func(*Session, *slog.Logger) StarDict {
		return StarDict{"register_workflow": MakeStarValue("Conflicting constant.", 42)}
	})
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(conflict), WithModule("register_workflow", conflict)))
	shared := &Script{Name: "shared.star", Contents: `
def repair():
    pass
wf = register_workflow(repair)
`}
	repl := NewREPLSession(rt, func(context.Context, string) (*Script, error) { return shared, nil })
	if _, _, err := repl.Execute(`load("shared.star","repair","wf")`); err != nil {
		t.Fatal(err)
	}
	if repl.globals["register_workflow"] != rt.registration.value {
		t.Fatal("REPL replaced the registration built-in")
	}
	_, _, callErr := repl.Execute("register_workflow(repair)")
	requireLoadError(t, callErr)
	for _, expr := range []string{`help("register_workflow")`, `help(register_workflow)`} {
		_, output, err := repl.Execute(expr)
		if err != nil || !strings.Contains(output, "workflow_function") {
			t.Fatalf("%s = %s, %v", expr, output, err)
		}
	}
}

func TestRegisteredIDDoesNotRetainSession(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	s, err := rt.LoadScript(&Script{Name: "owner.star", Contents: `
def identity():
    return "id"
def unrelated():
    pass
def repair():
    pass
register_workflow(repair, workflow_id=identity)
`})
	if err != nil {
		t.Fatal(err)
	}
	unrelated, err := s.GetGlobal("unrelated")
	if err != nil {
		t.Fatal(err)
	}
	w, err := s.GetWorkflow("repair")
	if err != nil {
		t.Fatal(err)
	}
	ref := weak.Make(s)
	runtime.GC()
	if ref.Value() != nil {
		t.Fatal("retained functions kept the session alive")
	}
	runtime.KeepAlive(unrelated)
	runtime.KeepAlive(w.IDFn)
	runtime.KeepAlive(rt)
}

func TestImportedWorkflowValidationUsesDefiningSource(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	root := &Script{Name: "root.star", Contents: `load("lib.star","repair")
register_workflow(repair)`}
	lib := &Script{Name: "lib.star", Contents: "def repair():\n    return 42"}
	for _, deps := range []SessionOption{
		WithScriptSource(func(context.Context, string) (*Script, error) { return lib, nil }),
		WithDependencyScripts(map[string]*Script{lib.Name: lib}),
	} {
		_, err := rt.LoadScript(root, deps, WithValidationSession())
		if err == nil || !strings.Contains(err.Error(), "requires a Returns") {
			t.Errorf("wrong source for return validation: %v", err)
		}
		if _, err = rt.LoadScript(root, deps); err != nil {
			t.Errorf("previous script failed to load: %v", err)
		}
	}
}

func TestREPLModuleHasEmptyDeclarations(t *testing.T) {
	for _, name := range []string{"global", "named"} {
		t.Run(name, func(t *testing.T) {
			var session *Session
			module := ModuleFunc("Observer.", func(s *Session, _ *slog.Logger) StarDict {
				session = s
				return StarDict{"observe": MakeStarValue("Observer.", 1)}
			})
			option, expr := WithBuiltin(module), "observe"
			if name == "named" {
				option, expr = WithModule("mod", module), "mod.observe"
			}
			rt := NewRuntimeWithModules(slogt.New(t), NewModules(option))
			if _, _, err := NewREPLSession(rt, nil).Execute(expr); err != nil {
				t.Fatal(err)
			}
			if session == nil {
				t.Fatal("module did not receive a REPL session")
			}
			if entries, err := session.GetEntrypoints(); err != nil || len(entries) != 0 {
				t.Fatalf("GetEntrypoints() = %v, %v", entries, err)
			}
			if wf, err := session.GetWorkflow("missing"); wf != nil || err == nil {
				t.Fatalf("GetWorkflow() = %v, %v", wf, err)
			}
			if ep, err := session.GetEntrypoint(EntrypointTypeHTTP, "missing"); ep != nil || err == nil {
				t.Fatalf("GetEntrypoint() = %v, %v", ep, err)
			}
		})
	}
}

func TestWorkflowDependencyNames(t *testing.T) {
	shared := &Script{Name: "shared.star", Contents: "def repair():\n    return 42"}
	other := &Script{Name: "shared.star", Contents: "def repair():\n    pass"}
	root := &Script{Name: "root.star", Contents: `load("shared.star", "repair")
load("alias.star", imported="repair")
register_workflow(imported)`}
	for name, source := range map[string]func(map[string]*Script) SessionOption{
		"pinned": WithDependencyScripts,
		"dynamic": func(files map[string]*Script) SessionOption {
			return WithScriptSource(func(_ context.Context, name string) (*Script, error) { return files[name], nil })
		},
	} {
		for validation, mode := range map[string]SessionOption{
			"validation": WithValidationSession(),
			"metadata":   WithMetadataValidationSession(),
		} {
			t.Run(name+"/"+validation, func(t *testing.T) {
				rt := NewRuntime(slogt.New(t))
				load := func(first, second *Script) error {
					_, err := rt.LoadScript(root, mode, source(map[string]*Script{
						"shared.star": first, "alias.star": second,
					}))
					return err
				}
				// The definitions have identical source positions. The second
				// must never borrow the first file's docstring validation.
				if err := load(other, shared); err == nil || !strings.Contains(err.Error(), "alias.star") || !strings.Contains(err.Error(), "shared.star") {
					t.Fatalf("duplicate source name error = %v", err)
				}
				wrong := &Script{Name: "other.star", Contents: other.Contents}
				if err := load(wrong, shared); err == nil || !strings.Contains(err.Error(), "other.star") || !strings.Contains(err.Error(), "shared.star") {
					t.Fatalf("misleading key error = %v", err)
				}
				if err := load(other, &Script{Name: "alias.star", Contents: shared.Contents}); err == nil || !strings.Contains(err.Error(), "Returns") {
					t.Fatalf("missing Returns error = %v", err)
				}
				if err := load(other, &Script{Name: "alias.star", Contents: other.Contents}); err != nil {
					t.Fatalf("symbol alias: %v", err)
				}
			})
		}
	}
}

func TestWorkflowTypeWithExtension(t *testing.T) {
	other := MakeStarTypeWithName("An extension's workflow.", &someStructType{}, "other.Workflow")
	module := ModuleFunc("Extension.", func(*Session, *slog.Logger) StarDict {
		return StarDict{"make_other": MakeStarFn("Make a workflow.", nil, []Return{{Name: "workflow", Doc: "The extension's workflow."}}, func() (*someStructType, error) {
			return &someStructType{}, nil
		})}
	}, other)
	for _, mode := range []string{"builtin", "later", "named"} {
		t.Run(mode, func(t *testing.T) {
			options, call := NewModules(WithBuiltin(module)), "make_other()"
			if mode == "named" {
				options, call = NewModules(WithModule("other", module)), "other.make_other()"
			}
			var rt *Runtime
			if mode == "later" {
				rt = NewRuntime(slogt.New(t))
				if _, err := rt.GetStarType("Workflow"); err != nil {
					t.Fatal(err)
				}
				rt.LoadModules(options)
			} else {
				rt = NewRuntimeWithModules(slogt.New(t), options)
			}
			_, err := rt.LoadScript(&Script{Name: "root.star", Contents: `def repair(): pass
type(register_workflow(repair)) == "workflows.Workflow" or fail("wrong workflow type")
type(` + call + `) == "other.Workflow" or fail("wrong extension type")`})
			if err != nil {
				t.Fatal(err)
			}
			wf, err := rt.GetStarType("workflows.Workflow")
			if err != nil {
				t.Fatal(err)
			}
			for key, want := range map[string]StarType{"Workflow": wf, "other.Workflow": other} {
				if got, err := rt.GetStarType(key); err != nil || got != want {
					t.Errorf("GetStarType(%q) = %v, %v, want %v", key, got, err, want)
				}
			}
			if rt.StarModules()[""].Types["Workflow"] != wf {
				t.Error("global help should document ScriptRT's Workflow")
			}
		})
	}
}
