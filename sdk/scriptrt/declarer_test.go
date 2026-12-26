// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// declaringModule declares workflows and triggers for scripts. kept is the
// Declarer of the last trigger call, and copied is a copy of it.
type declaringModule struct {
	kept   *Declarer
	copied Declarer
}

func (*declaringModule) Doc() string { return "A module that declares workflows and triggers." }

func (m *declaringModule) Bindings() StarDict {
	return StarDict{
		"workflow": MakeStarFn("Declare a workflow.", []Param{{Name: "fn", Doc: "Function."}}, []Return{{Name: "workflow", Doc: "Workflow."}},
			func(d *Declarer, fn *starlark.Function) (*Workflow, error) {
				return d.Workflow(fn, nil, nil, nil, nil, 0)
			}),
		"triggers": MakeStarFn("Declare a trigger for each name.", []Param{{Name: "wf", Doc: "Workflow."}, {Name: "names", Doc: "Names."}}, nil,
			func(d *Declarer, wf *Workflow, names []string) error {
				m.kept, m.copied = d, *d
				for _, name := range names {
					if err := d.Trigger(wf, name, EntrypointTypeOnDrainNode, nil, nil); err != nil {
						return err
					}
				}
				return nil
			}),
	}
}

func loadDeclaringScript(t *testing.T, m *declaringModule, name string, files map[string]string, options ...SessionOption) (*Session, error) {
	t.Helper()
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("declare", m)))
	source := func(_ context.Context, name string) (*Script, error) {
		return &Script{Name: name, Contents: files[name]}, nil
	}
	return rt.LoadScript(&Script{Name: name, Contents: files[name]}, append(options, WithScriptSource(source))...)
}

// declared returns the script's triggers and its workflows' own entrypoints.
func declared(t *testing.T, s *Session) (triggers, workflows []string) {
	t.Helper()
	entrypoints, err := s.GetEntrypoints()
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entrypoints {
		if e.Type() == EntrypointTypeHTTP {
			workflows = append(workflows, e.Name())
		} else {
			triggers = append(triggers, e.Name())
		}
	}
	slices.Sort(triggers)
	slices.Sort(workflows)
	return triggers, workflows
}

const helperScript = `
def repair():
    """Repair a node."""

def setup(name):
    declare.triggers(declare.workflow(repair), [name])
`

func TestLoadingScriptOwnsDeclarationsFromHelper(t *testing.T) {
	files := map[string]string{
		"helper.star": helperScript,
		"a.star":      "load('helper.star', 'setup')\nsetup('a')\n",
		"b.star":      "load('helper.star', 'setup')\nsetup('b')\n",
	}
	for _, name := range []string{"a", "b"} {
		s, err := loadDeclaringScript(t, &declaringModule{}, name+".star", files)
		if err != nil {
			t.Fatal(err)
		}
		triggers, workflows := declared(t, s)
		if !slices.Equal(triggers, []string{name}) || !slices.Equal(workflows, []string{"repair"}) {
			t.Errorf("%s.star declared triggers %v and workflows %v, want its own", name, triggers, workflows)
		}
		if wf, err := s.GetWorkflow("repair"); err != nil || wf.Script != name+".star" {
			t.Errorf("GetWorkflow() = %+v, %v, want a workflow of %s.star", wf, err, name)
		}
	}
}

// Checking a script before it is accepted reads the source of a workflow that does
// not document what it returns. That source can be in a file that the script loads.
func TestValidationReadsSourceOfHelper(t *testing.T) {
	for _, test := range []struct{ name, script string }{
		{name: "helper declares its function", script: "load('helper.star', 'setup')\nsetup()\n"},
		{name: "script declares helper's function", script: "load('helper.star', 'repair')\ndeclare.workflow(repair)\n"},
	} {
		for body, want := range map[string]string{"pass": "", "return 1": "requires a Returns docstring section"} {
			helper := "def repair():\n    \"\"\"Repair a node.\"\"\"\n    " + body + "\n\ndef setup():\n    declare.workflow(repair)\n"
			for from, options := range map[string][]SessionOption{
				"loaded by name": nil,
				"sent in bundle": {WithDependencyScripts(map[string]*Script{"helper.star": {Name: "helper.star", Contents: helper}})},
			} {
				t.Run(test.name+"/"+body+"/"+from, func(t *testing.T) {
					_, err := loadDeclaringScript(t, &declaringModule{}, "main.star", map[string]string{
						"main.star": test.script, "helper.star": helper,
					}, append(options, WithValidationSession())...)
					if want == "" && err != nil {
						t.Errorf("a documented workflow was refused: %v", err)
					}
					if want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
						t.Errorf("error = %v, want %q", err, want)
					}
				})
			}
		}
	}
}

func TestDeclareAfterLoadIsRefused(t *testing.T) {
	s, err := loadDeclaringScript(t, &declaringModule{}, "main.star", map[string]string{"main.star": `
def repair():
    """Repair a node."""

wf = declare.workflow(repair)

def late():
    declare.triggers(wf, ["late"])
`})
	if err != nil {
		t.Fatal(err)
	}
	fn, err := s.GetGlobal("late")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Execute(nil, fn, &Args{}); err == nil || !strings.Contains(err.Error(), "declare.triggers can only be called while a script loads") {
		t.Errorf("a late call returned %v", err)
	}
	if triggers, _ := declared(t, s); len(triggers) != 0 {
		t.Errorf("a late call declared %v", triggers)
	}
}

func TestTriggerNeedsWorkflowOfSameScript(t *testing.T) {
	_, err := loadDeclaringScript(t, &declaringModule{}, "main.star", map[string]string{
		"helper.star": "def repair():\n    \"\"\"Repair a node.\"\"\"\n\nwf = declare.workflow(repair)\n",
		"main.star":   "load('helper.star', 'wf')\ndeclare.triggers(wf, ['x'])\n",
	})
	if err == nil || !strings.Contains(err.Error(), "workflow repair was registered by helper.star, not by main.star") {
		t.Errorf("a trigger on another script's workflow returned %v", err)
	}
}

func TestTriggerRefusesNoWorkflow(t *testing.T) {
	_, err := loadDeclaringScript(t, &declaringModule{}, "main.star", map[string]string{"main.star": "declare.triggers(None, ['x'])\n"})
	if err == nil || !strings.Contains(err.Error(), "trigger x needs a workflow") {
		t.Errorf("a trigger without a workflow returned %v", err)
	}
}

// A script can receive an error as a value and go on loading.
func TestFailedCallDeclaresNothing(t *testing.T) {
	m := &declaringModule{}
	s, err := loadDeclaringScript(t, m, "main.star", map[string]string{"main.star": `
def repair():
    """Repair a node."""

def drain():
    """Drain a node."""

wf = declare.workflow(repair)
declare.triggers(wf, ["earlier", "taken"])
declare.triggers(wf, ["first", "second", "taken"], maestro = {"use_result": True})
declare.workflow(repair, maestro = {"use_result": True})
declare.triggers(wf, ["first"])
declare.workflow(drain)
`})
	if err != nil {
		t.Fatal(err)
	}
	triggers, workflows := declared(t, s)
	if want := []string{"earlier", "first", "taken"}; !slices.Equal(triggers, want) {
		t.Errorf("triggers = %v, want %v", triggers, want)
	}
	if want := []string{"drain", "repair"}; !slices.Equal(workflows, want) {
		t.Errorf("workflows = %v, want %v", workflows, want)
	}
	wf, err := s.GetWorkflow("repair")
	if err != nil {
		t.Fatal(err)
	}
	for name, d := range map[string]*Declarer{"kept": m.kept, "copied": &m.copied, "new": {}} {
		if err := d.Trigger(wf, "late", EntrypointTypeOnDrainNode, nil, nil); err == nil {
			t.Errorf("a %s Declarer declared a trigger after the call returned", name)
		}
		if _, err := d.Workflow(wf.MainFn, nil, nil, nil, nil, 0); !errors.Is(err, errDeclarerClosed) {
			t.Errorf("a %s Declarer declared a workflow after the call returned: %v", name, err)
		}
	}
}

// A load ends for everyone, also for Go code that still has the thread of the load.
func TestDeclarationIsRefusedAfterLoad(t *testing.T) {
	var loading *starlark.Thread
	keep := starlark.NewBuiltin("keep_thread", func(thread *starlark.Thread, _ *starlark.Builtin, _ starlark.Tuple, _ []starlark.Tuple) (starlark.Value, error) {
		loading = thread
		return starlark.None, nil
	})
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("declare", &declaringModule{}),
		WithBuiltin(ModuleFunc("Keeps the thread.", func() StarDict {
			return StarDict{"keep_thread": MakeStarValue("Keeps the thread.", keep)}
		})),
	))
	s, err := rt.LoadScript(&Script{Name: "late.star", Contents: "def late():\n    declare.workflow(late)\nkeep_thread()\n"})
	if err != nil {
		t.Fatal(err)
	}
	late, err := s.GetGlobal("late")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = starlark.Call(loading, late, nil, nil); err == nil || !strings.Contains(err.Error(), "can only be called while a script loads") {
		t.Errorf("error = %v, want the late declaration refused", err)
	}
	if _, workflows := declared(t, s); len(workflows) != 0 {
		t.Errorf("declared workflows %v after the load", workflows)
	}
}
