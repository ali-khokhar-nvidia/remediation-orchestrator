// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"log/slog"
	"runtime"
	"testing"
	"weak"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type bindingRetentionProbe struct {
	script string
	data   []byte
}

// TestSessionReleasesUnreferencedBindings checks that a retained imported
// function keeps only the module closures that its file references.
func TestSessionReleasesUnreferencedBindings(t *testing.T) {
	for _, test := range []struct {
		name   string
		body   string
		want   string
		retain bool
	}{
		{"unused", "    return \"tiny\"\n", `"tiny"`, false},
		{"nested_reference", "    def nested():\n        return probe.name()\n    return nested()\n", `"dep.star"`, true},
		{"dynamic_attribute", "    module = probe\n    return getattr(module, \"name\")()\n", `"dep.star"`, true},
		{"default_argument", "    def nested(value = probe.name()):\n        return value\n    return nested()\n", `"dep.star"`, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			probes := make(map[string]weak.Pointer[bindingRetentionProbe])
			mod := ModuleFunc("retention probe", func(s *Session, _ *slog.Logger) StarDict {
				state := &bindingRetentionProbe{script: s.script.Name, data: make([]byte, 1<<20)}
				probes[s.script.Name] = weak.Make(state)
				return StarDict{"name": MakeStarFn("script name", nil, nil, func(*starlark.Thread) string {
					// Keep a real, non-tiny allocation reachable from the closure.
					if len(state.data) != 1<<20 {
						panic("probe corrupted")
					}
					return state.script
				})}
			})
			rt := NewRuntimeWithModules(slog.Default(), NewModules(WithModule("probe", mod)))
			session, err := rt.LoadScript(&Script{
				Name: "root.star", Contents: "load(\"dep.star\", \"value\")\ndef main():\n    return value()\n",
			}, WithDependencyScripts(map[string]*Script{
				"dep.star": {Name: "dep.star", Contents: "def value():\n" + test.body},
			}))
			if err != nil {
				t.Fatal(err)
			}
			if len(probes) != 2 {
				t.Fatalf("module construction must still run for both sessions: got %d", len(probes))
			}
			runtime.GC()
			runtime.GC()
			if probes["root.star"].Value() != nil {
				t.Fatal("root retained a module referenced only by its dependency (or not at all)")
			}
			if live := probes["dep.star"].Value() != nil; live != test.retain {
				t.Fatalf("dependency binding alive = %v, want %v", live, test.retain)
			}
			handle, err := session.Execute(session.globals["main"], &Args{})
			if err != nil {
				t.Fatal(err)
			}
			if got := handle.res.String(); got != test.want {
				t.Fatalf("got %s, want %s", got, test.want)
			}
			runtime.KeepAlive(session)
		})
	}
}

// TestReferencedBindingsPreserveSessionIsolation guards against sharing closures
// or mutable Go defaults between an importer, its dependency and another run.
func TestReferencedBindingsPreserveSessionIsolation(t *testing.T) {
	mod := ModuleFunc("stateful bindings", func(s *Session, _ *slog.Logger) StarDict {
		return StarDict{
			"bump": MakeStarFn("increment a session-local default", []Param{
				{Name: "state", Doc: "Mutable counter state.", Optional: true, Default: map[string]int{}},
			}, nil, func(_ *starlark.Thread, state map[string]int) int {
				state["n"]++
				return state["n"]
			}),
			"name": MakeStarFn("script name", nil, nil, func(*starlark.Thread) string {
				return s.script.Name
			}),
		}
	})
	rt := NewRuntimeWithModules(slog.Default(), NewModules(WithModule("probe", mod)))
	for range 2 {
		session, err := rt.LoadScript(&Script{Name: "root.star", Contents: `
load("dep.star", "increment", "name", "binding")
def main():
    return [probe.bump(), increment(), probe.bump(), increment(), probe.name(), name(), probe.bump == binding()]
`}, WithDependencyScripts(map[string]*Script{
			"dep.star": {Name: "dep.star", Contents: `
def increment():
    return probe.bump()
def name():
    return probe.name()
def binding():
    return probe.bump
`},
		}))
		if err != nil {
			t.Fatal(err)
		}
		handle, err := session.Execute(session.globals["main"], &Args{})
		if err != nil {
			t.Fatal(err)
		}
		const want = `[1, 1, 2, 2, "root.star", "dep.star", False]`
		if got := handle.res.String(); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}
