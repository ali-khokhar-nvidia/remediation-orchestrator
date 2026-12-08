// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"sync"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// sourceProgram compiles a script. Tests replace it to count compiles.
var sourceProgram = starlark.SourceProgramOptions

// A program contains no Starlark values, so every session that loads the
// same script text with the same names on offer can run the same program.
type programEntry struct {
	contents string
	program  *starlark.Program
	// names are the predeclared names the resolver bound, sorted.
	names []string
}

// programMap holds the latest compiled program for each script name a
// Runtime loads. LoadModules clears it and advances its generation, so a
// compile that started before the clear never stores its result after it.
type programMap struct {
	mu         sync.Mutex
	generation uint64
	entries    map[string]programEntry
}

// lookup returns the entry for the script if it was compiled from contents.
func (m *programMap) lookup(name, contents string) (programEntry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.entries[name]
	if !ok || entry.contents != contents {
		return programEntry{}, false
	}
	return entry, true
}

// store keeps the entry unless the map was cleared after generation was read.
func (m *programMap) store(name string, entry programEntry, generation uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if generation != m.generation {
		return
	}
	if m.entries == nil {
		m.entries = make(map[string]programEntry)
	}
	m.entries[name] = entry
}

// clear drops every entry. The caller holds the Runtime's module write lock.
func (m *programMap) clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.generation++
	m.entries = nil
}

// currentGeneration is read under the Runtime's module read lock, together
// with the names the session is offered.
func (m *programMap) currentGeneration() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.generation
}
