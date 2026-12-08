// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// countCompiles counts the scripts compiled while the test runs.
func countCompiles(t *testing.T) *int {
	t.Helper()
	compiles := 0
	original := sourceProgram
	sourceProgram = func(opts *syntax.FileOptions, filename string, src any, isPredeclared func(string) bool) (*syntax.File, *starlark.Program, error) {
		compiles++
		return original(opts, filename, src, isPredeclared)
	}
	t.Cleanup(func() { sourceProgram = original })
	return &compiles
}

// nameModule gives each session a module value of its own.
func nameModule() Module {
	return ModuleFunc("session name", func(s *Session, _ *slog.Logger) StarDict {
		return StarDict{"name": MakeStarFn("script name", nil, nil, func(*starlark.Thread) string {
			return s.script.Name
		})}
	})
}

func loadScript(t *testing.T, rt *Runtime, name, contents string, opts ...SessionOption) *Session {
	t.Helper()
	s, err := rt.LoadScript(&Script{Name: name, Contents: contents}, opts...)
	if err != nil {
		t.Fatalf("load %s: %v", name, err)
	}
	return s
}

func cachedProgram(rt *Runtime, name string) *starlark.Program {
	rt.programs.mu.Lock()
	defer rt.programs.mu.Unlock()
	return rt.programs.entries[name].program
}

func TestProgramCacheHit(t *testing.T) {
	compiles := countCompiles(t)
	rt := NewRuntimeWithModules(slog.Default(), NewModules(WithModule("probe", nameModule())))
	const contents = "module = probe\nname = probe.name()\n"

	first := loadScript(t, rt, "root.star", contents)
	second := loadScript(t, rt, "root.star", contents)
	if *compiles != 1 {
		t.Errorf("compiles = %d, want 1", *compiles)
	}
	if first.globals["module"] == second.globals["module"] {
		t.Error("a second session got the first session's module value")
	}
}

func TestProgramCacheTextChange(t *testing.T) {
	compiles := countCompiles(t)
	rt := NewRuntimeWithModules(slog.Default(), NewModules(WithModule("probe", nameModule())))

	loadScript(t, rt, "root.star", "value = 1\n")
	before := cachedProgram(rt, "root.star")
	changed := loadScript(t, rt, "root.star", "value = 2\n")
	if *compiles != 2 {
		t.Errorf("compiles = %d, want 2", *compiles)
	}
	if got := changed.globals["value"]; got == nil || got.String() != "2" {
		t.Errorf("value = %v, want the changed text's 2", got)
	}
	if after := cachedProgram(rt, "root.star"); after == before || after == nil {
		t.Error("the changed text did not replace the entry")
	}
	loadScript(t, rt, "root.star", "value = 2\n")
	if *compiles != 2 {
		t.Errorf("compiles after reloading the changed text = %d, want 2", *compiles)
	}
}

// TestProgramCacheMissingNameRecompiles offers a name to the first session
// only. A program that bound it must not run in a session without it.
func TestProgramCacheMissingNameRecompiles(t *testing.T) {
	compiles := countCompiles(t)
	offered := true
	rt := NewRuntimeWithModules(slog.Default(), NewModules(WithBuiltin(ModuleFunc("sometimes offered", func(*Session, *slog.Logger) StarDict {
		if !offered {
			return StarDict{}
		}
		return StarDict{"extra": MakeStarValue("offered", "offered")}
	}))))
	const contents = "value = extra\n"

	loadScript(t, rt, "root.star", contents)
	offered = false
	_, err := rt.LoadScript(&Script{Name: "root.star", Contents: contents})
	if err == nil || !strings.Contains(err.Error(), "undefined: extra") {
		t.Fatalf("load without the name error = %v, want undefined: extra", err)
	}
	if *compiles != 2 {
		t.Errorf("compiles = %d, want 2", *compiles)
	}
}

// TestProgramCacheSkipsAdditionalModules uses a name that the runtime leaves
// to Starlark's universe and a session module supplies.
func TestProgramCacheSkipsAdditionalModules(t *testing.T) {
	rt := NewRuntimeWithModules(slog.Default(), NewModules())
	const contents = "value = print\n"
	loadScript(t, rt, "root.star", contents)
	stored := cachedProgram(rt, "root.star")

	session := loadScript(t, rt, "root.star", contents, WithAdditionalNamedModules(map[string]Module{"print": nameModule()}))
	if _, ok := session.globals["value"].(*starlark.Builtin); ok {
		t.Error("a session with additional modules reused a program that bound print to the universe")
	}
	if cachedProgram(rt, "root.star") != stored {
		t.Error("a session with additional modules replaced the entry")
	}
	loadScript(t, rt, "other.star", "value = 1\n", WithAdditionalNamedModules(map[string]Module{"print": nameModule()}))
	if cachedProgram(rt, "other.star") != nil {
		t.Error("a session with additional modules stored a program")
	}
}

func TestProgramCacheSkipsValidation(t *testing.T) {
	for _, option := range []struct {
		name string
		opt  SessionOption
	}{
		{"validation", WithValidationSession()},
		{"metadata validation", WithMetadataValidationSession()},
	} {
		t.Run(option.name, func(t *testing.T) {
			compiles := countCompiles(t)
			rt := NewRuntimeWithModules(slog.Default(), NewModules())
			loadScript(t, rt, "root.star", "value = 1\n")
			stored := cachedProgram(rt, "root.star")

			loadScript(t, rt, "root.star", "value = 1\n", option.opt)
			loadScript(t, rt, "root.star", "value = 2\n", option.opt)
			loadScript(t, rt, "other.star", "value = 1\n", option.opt)
			if *compiles != 4 {
				t.Errorf("compiles = %d, want 4", *compiles)
			}
			if cachedProgram(rt, "root.star") != stored || cachedProgram(rt, "other.star") != nil {
				t.Error("a validation load stored a program")
			}
		})
	}
}

// TestLoadModulesClearsPrograms adds a module under a universal name. A
// program compiled before it binds print to the Starlark built-in.
func TestLoadModulesClearsPrograms(t *testing.T) {
	rt := NewRuntimeWithModules(slog.Default(), NewModules())
	const contents = "value = print\n"
	if _, ok := loadScript(t, rt, "root.star", contents).globals["value"].(*starlark.Builtin); !ok {
		t.Fatal("print did not bind the Starlark built-in before the module was added")
	}

	rt.LoadModules(NewModules(WithModule("print", nameModule())))
	if _, ok := loadScript(t, rt, "root.star", contents).globals["value"].(*starlark.Builtin); ok {
		t.Error("print still bound the Starlark built-in after LoadModules added a print module")
	}
}

// TestProgramCacheDropsStoreAcrossClear stores a program compiled before
// LoadModules, as a compile racing LoadModules would.
func TestProgramCacheDropsStoreAcrossClear(t *testing.T) {
	rt := NewRuntimeWithModules(slog.Default(), NewModules())
	generation := rt.programs.currentGeneration()
	program := cachedProgramFor(t, "value = 1\n")

	rt.LoadModules(NewModules(WithModule("probe", nameModule())))
	rt.programs.store("root.star", programEntry{contents: "value = 1\n", program: program}, generation)
	if cachedProgram(rt, "root.star") != nil {
		t.Error("a program compiled before LoadModules was stored after it")
	}

	rt.programs.store("root.star", programEntry{contents: "value = 1\n", program: program}, rt.programs.currentGeneration())
	if cachedProgram(rt, "root.star") != program {
		t.Error("a program compiled after LoadModules was not stored")
	}
}

func cachedProgramFor(t *testing.T, contents string) *starlark.Program {
	t.Helper()
	_, program, err := starlark.SourceProgramOptions(fileOptions, "root.star", contents, func(string) bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	return program
}
