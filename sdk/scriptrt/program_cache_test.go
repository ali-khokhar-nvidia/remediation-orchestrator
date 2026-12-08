// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"log/slog"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// The program cache is process-wide, so every test script carries the test
// name in its text to stay out of the entries of other tests.
func programCacheText(t *testing.T, body string) string {
	return "# " + t.Name() + "\n" + body
}

// sessionIDRuntime returns a Runtime whose probe.id() returns a number unique
// to the session that built the probe module.
func sessionIDRuntime(names ...string) *Runtime {
	var built atomic.Int64
	mod := ModuleFunc("session id probe", func(*Session, *slog.Logger) StarDict {
		id := int(built.Add(1))
		return StarDict{"id": MakeStarFn("session id", nil, nil, func(*starlark.Thread) int { return id })}
	})
	options := []ModuleOptions{WithModule("probe", mod)}
	for _, name := range names {
		options = append(options, WithModule(name, mod))
	}
	return NewRuntimeWithModules(slog.Default(), NewModules(options...))
}

func loadProgramCacheScript(t *testing.T, rt *Runtime, script *Script, opts ...SessionOption) *Session {
	t.Helper()
	session, err := rt.LoadScript(script, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if session.program == nil {
		t.Fatal("session holds no compiled program")
	}
	return session
}

func callMain(t *testing.T, session *Session) string {
	t.Helper()
	handle, err := session.Execute(session.globals["main"], &Args{})
	if err != nil {
		t.Fatal(err)
	}
	return handle.res.String()
}

// TestProgramCacheSharesProgramAcrossSessions checks that two sessions of one
// script share one compiled program and still get their own globals and
// bindings.
func TestProgramCacheSharesProgramAcrossSessions(t *testing.T) {
	rt := sessionIDRuntime()
	text := programCacheText(t, "def main():\n    return probe.id()\n")
	first := loadProgramCacheScript(t, rt, &Script{Name: "shared.star", Contents: text})
	second := loadProgramCacheScript(t, rt, &Script{Name: "shared.star", Contents: text})

	if first.program != second.program {
		t.Fatal("the second session compiled the script again")
	}
	if first.globals["main"] == second.globals["main"] {
		t.Fatal("the sessions share globals")
	}
	if got := callMain(t, first); got != "1" {
		t.Fatalf("first session: got %s, want 1", got)
	}
	if got := callMain(t, second); got != "2" {
		t.Fatalf("second session: got %s, want its own binding 2", got)
	}
}

// TestProgramCacheSharesAcrossTenants checks that the Runtimes of two tenants
// with the same script and the same module names share one compiled program.
func TestProgramCacheSharesAcrossTenants(t *testing.T) {
	text := programCacheText(t, "def main():\n    return probe.id()\n")
	first := loadProgramCacheScript(t, sessionIDRuntime(), &Script{Name: "tenant.star", Contents: text, TenantUUID: uuid.New()})
	second := loadProgramCacheScript(t, sessionIDRuntime(), &Script{Name: "tenant.star", Contents: text, TenantUUID: uuid.New()})

	if first.program != second.program {
		t.Fatal("the second tenant compiled the script again")
	}
	if got := callMain(t, second); got != "1" {
		t.Fatalf("second tenant: got %s, want its own binding 1", got)
	}
}

// TestProgramCacheKeyDifferences checks that a change to any compile input
// compiles the script again.
func TestProgramCacheKeyDifferences(t *testing.T) {
	text := programCacheText(t, "def main():\n    return probe.id()\n")
	rt := sessionIDRuntime()
	base := loadProgramCacheScript(t, rt, &Script{Name: "key.star", Contents: text})

	for _, test := range []struct {
		name   string
		rt     *Runtime
		script *Script
	}{
		{"name", rt, &Script{Name: "other.star", Contents: text}},
		{"text with no hash", rt, &Script{Name: "key.star", Contents: text + "\n"}},
		{"module names", sessionIDRuntime("extra"), &Script{Name: "key.star", Contents: text}},
	} {
		t.Run(test.name, func(t *testing.T) {
			session := loadProgramCacheScript(t, test.rt, test.script)
			if session.program == base.program {
				t.Fatal("a load with a different compile input reused the program")
			}
			if got := callMain(t, session); got == "" {
				t.Fatal("main returned nothing")
			}
		})
	}
}

// TestProgramCacheSkipsCompileErrors checks that a failed compile stores no
// entry, so the next load compiles again and fails again.
func TestProgramCacheSkipsCompileErrors(t *testing.T) {
	rt := sessionIDRuntime()
	text := programCacheText(t, "def main():\n    return missing_name\n")
	for range 2 {
		_, err := rt.LoadScript(&Script{Name: "broken.star", Contents: text})
		if err == nil || !strings.Contains(err.Error(), "missing_name") {
			t.Fatalf("got %v, want the compile error for missing_name", err)
		}
	}

	script := &Script{Name: "broken.star", Contents: text}
	probe := &Session{
		rt:              rt,
		script:          script,
		logger:          slog.Default(),
		entrypoints:     make(map[string]*Entrypoint),
		workflows:       make(map[string]*Workflow),
		depScriptLoader: newDependencyScriptLoader(),
	}
	available, err := probe.prepareScriptBindings()
	if err != nil {
		t.Fatal(err)
	}
	built := false
	if _, err := programs.Get(newProgramKey(script, available), func() (*compiledScript, error) {
		built = true
		return compileProgram(script, available)
	}); err == nil {
		t.Fatal("the broken script compiled")
	}
	if !built {
		t.Fatal("the cache stored an entry for a failed compile")
	}
}

// TestProgramCacheFunctionKeepsEntry checks that a function that outlives its
// session keeps the entry, so the next load of the script does not compile.
func TestProgramCacheFunctionKeepsEntry(t *testing.T) {
	rt := sessionIDRuntime()
	// main refers to no module, so nothing reachable from it holds the session.
	text := programCacheText(t, "def main():\n    return 7\n")
	script := func() *Script { return &Script{Name: "function.star", Contents: text} }
	main, entry := func() (starlark.Value, weak.Pointer[compiledScript]) {
		session := loadProgramCacheScript(t, rt, script())
		return session.globals["main"], weak.Make(session.program)
	}()

	runtime.GC()
	runtime.GC()
	if entry.Value() == nil {
		t.Fatal("the entry died while a function of the script lived")
	}
	if loaded := loadProgramCacheScript(t, rt, script()); loaded.program != entry.Value() {
		t.Fatal("the next load compiled the script again")
	}
	runtime.KeepAlive(main)
}

// TestProgramCacheLoaderKeepsEntry checks that a loaded script's program stays
// cached while a live session's loader keeps its globals, even when those
// globals hold no function of the script.
func TestProgramCacheLoaderKeepsEntry(t *testing.T) {
	rt := sessionIDRuntime()
	deps := map[string]*Script{
		"dep.star": {Name: "dep.star", Contents: programCacheText(t, "value = 1\n")},
	}
	root := &Script{Name: "root.star", Contents: programCacheText(t, "load(\"dep.star\", \"value\")\ndef main():\n    return value\n")}
	first := loadProgramCacheScript(t, rt, root, WithDependencyScripts(deps))

	runtime.GC()
	runtime.GC()
	second := loadProgramCacheScript(t, rt, root, WithDependencyScripts(deps))

	firstDep := first.depScriptLoader.cache["dep.star"].program
	if firstDep == nil {
		t.Fatal("the loader holds no program for dep.star")
	}
	if second.depScriptLoader.cache["dep.star"].program != firstDep {
		t.Fatal("the second session compiled dep.star again")
	}
	if got := callMain(t, second); got != "1" {
		t.Fatalf("got %s, want 1", got)
	}
	runtime.KeepAlive(first)
}
