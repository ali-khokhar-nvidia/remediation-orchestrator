// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// enableImports returns the cleanup for the evaluating file or REPL command.
// Clones share Load, so clearing the field on the original thread is insufficient.
func (s *Session) enableImports(thread *starlark.Thread) func() {
	var active atomic.Pointer[Session]
	active.Store(s)
	thread.Load = func(caller *starlark.Thread, name string) (starlark.StringDict, error) {
		current := active.Load()
		if current == nil || caller != thread {
			return nil, errors.New("load() requires active file evaluation or a REPL command")
		}
		return current.depScriptLoader.Load(current, caller, name)
	}
	return func() { active.Store(nil) }
}

type loadedDependency struct {
	script  *Script
	globals starlark.StringDict
}

type dependencyScriptLoader struct {
	mu sync.Mutex

	// Key is the script name passed to load(), like "tool.star".
	dependencyScripts map[string]*Script

	// Used for non-workflow sessions (HTTP, tests) to fetch scripts on-demand.
	source ScriptSource

	// cache and stack are mutated during Load() and must be accessed under mu.
	cache map[string]loadedDependency
	stack []string
}

func newDependencyScriptLoader() *dependencyScriptLoader {
	return &dependencyScriptLoader{
		cache: make(map[string]loadedDependency),
	}
}

func (sl *dependencyScriptLoader) Load(s *Session, thread *starlark.Thread, scriptName string) (starlark.StringDict, error) {
	scriptName = strings.TrimSpace(scriptName)
	if err := validateLoadScriptName(scriptName); err != nil {
		return nil, fmt.Errorf("%w %q: %w", ErrInvalidLoadScriptName, scriptName, err)
	}

	sl.mu.Lock()
	if env, ok := sl.cache[scriptName]; ok {
		sl.mu.Unlock()
		return env.globals, nil
	}
	if idx := indexOf(sl.stack, scriptName); idx >= 0 {
		// cycle: stack[idx:] + scriptName
		path := append(append([]string{}, sl.stack[idx:]...), scriptName)
		sl.mu.Unlock()
		return nil, fmt.Errorf("circular dependency detected: %s", strings.Join(path, " -> "))
	}
	sl.stack = append(sl.stack, scriptName)
	sl.mu.Unlock()

	// Ensure we pop the stack and cache results consistently.
	defer func() {
		sl.mu.Lock()
		if len(sl.stack) > 0 {
			sl.stack = sl.stack[:len(sl.stack)-1]
		}
		sl.mu.Unlock()
	}()

	loadedScript, err := sl.resolveScript(s, scriptName)
	if err != nil {
		return nil, err
	}

	if loadedScript.Name != scriptName {
		return nil, fmt.Errorf("dependency key %q does not match script name %q", scriptName, loadedScript.Name)
	}

	// Execute the script in an isolated session so it can't mutate the importer session state.
	loadedSession := &Session{
		rt:                 s.rt,
		script:             loadedScript,
		declarations:       newDeclarations(),
		validation:         s.validation,
		metadataValidation: s.metadataValidation,
		wctx:               s.wctx,
		depScriptLoader:    sl,
	}

	if loadedSession.InWorkflow() {
		loadedSession.logger = s.logger.With("loaded_script", scriptName)
	} else {
		loadedSession.logger = s.rt.logger.With("loaded_script", scriptName)
	}

	if err := loadedSession.executeGlobal(); err != nil {
		return nil, err
	}

	sl.mu.Lock()
	sl.cache[scriptName] = loadedDependency{script: loadedScript, globals: loadedSession.globals}
	sl.mu.Unlock()

	return loadedSession.globals, nil
}

func (sl *dependencyScriptLoader) resolveScript(s *Session, scriptName string) (*Script, error) {
	deps := sl.dependencyScripts
	source := sl.source

	if deps != nil {
		if sc, ok := deps[scriptName]; ok && sc != nil {
			return sc, nil
		}
		return nil, fmt.Errorf("script %q not found in dependency script set", scriptName)
	}

	if s.InWorkflow() {
		return nil, errors.New("cannot load scripts dynamically inside a workflow; dependency scripts must be provided at workflow start")
	}
	if source == nil {
		return nil, errors.New("load() is not configured for this session (no script source or dependency scripts provided)")
	}

	sc, err := source(s.rtContext(), scriptName)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve script %q: %w", scriptName, err)
	}
	if sc == nil {
		return nil, fmt.Errorf("failed to resolve script %q: %w", scriptName, errNilScriptSourceReturn)
	}
	return sc, nil
}

func (s *Session) rtContext() context.Context {
	// script source is only used outside workflows.
	// Use Background to avoid leaking request contexts into caches.
	return context.Background()
}

var errNilScriptSourceReturn = errors.New("script source returned nil")

func indexOf(stack []string, v string) int {
	for i := range stack {
		if stack[i] == v {
			return i
		}
	}
	return -1
}

// ScriptSourceFromFolder returns a ScriptSource that resolves load() names by
// reading scripts from the same fs (e.g. the scripts directory at startup).
// Used by loadScriptsIntoStore so scripts that load() other scripts succeed.
func ScriptSourceFromFolder(scriptsFolder fs.FS) ScriptSource {
	return func(ctx context.Context, scriptName string) (*Script, error) {
		contents, err := fs.ReadFile(scriptsFolder, scriptName)
		if err != nil {
			return nil, err
		}
		return &Script{
			Name:           scriptName,
			Contents:       string(contents),
			ContentsSHA256: ContentsToHash(string(contents)),
		}, nil
	}
}
