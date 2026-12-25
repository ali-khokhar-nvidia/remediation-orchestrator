// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"container/list"
	"strings"
	"sync"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const defaultProgramCacheMaxEntries = 256

// sharedPrograms shares compiled *starlark.Program instances across LoadScript
// root and dependency sessions so repeated runs reuse immutable bytecode.
// Both total cached source bytes and entry count are bounded (mirroring
// sharedTexts); keys reuse sharedTexts.intern backing when within its cap.
var sharedPrograms = newProgramCache(sharedTexts.maxBytes, defaultProgramCacheMaxEntries, sharedTexts)

type programCacheKey struct {
	name     string
	contents string
}

type compiledProgram struct {
	key             programCacheKey
	program         *starlark.Program
	predeclaredRefs []string // free identifiers resolved as predeclared bindings
	universalRefs   []string // free identifiers resolved to Universe (absent from predeclared)
	lruElem         *list.Element
}

func (cp *compiledProgram) matches(predeclared starlark.StringDict) bool {
	for _, name := range cp.predeclaredRefs {
		if !predeclared.Has(name) {
			return false
		}
	}
	for _, name := range cp.universalRefs {
		if predeclared.Has(name) {
			return false
		}
	}
	return true
}

type programCache struct {
	mu         sync.Mutex
	maxBytes   int
	maxEntries int
	texts      *textPool
	bytes      int
	buckets    map[programCacheKey][]*compiledProgram
	lru        list.List
}

func newProgramCache(maxBytes, maxEntries int, texts *textPool) *programCache {
	return &programCache{
		maxBytes:   maxBytes,
		maxEntries: maxEntries,
		texts:      texts,
		buckets:    make(map[programCacheKey][]*compiledProgram),
	}
}

func (c *programCache) canAdmit(name, contents string) bool {
	return c.maxEntries > 0 && len(name)+len(contents) <= c.maxBytes
}

func (c *programCache) hasKey(name, contents string) bool {
	if !c.canAdmit(name, contents) {
		return false
	}
	c.mu.Lock()
	ok := len(c.buckets[programCacheKey{name: name, contents: contents}]) > 0
	c.mu.Unlock()
	return ok
}

func (c *programCache) getOrCompile(name, contents string, predeclared starlark.StringDict, admit bool) (*starlark.Program, error) {
	key := programCacheKey{name: name, contents: contents}
	if cp := c.lookup(key, predeclared, admit); cp != nil {
		return cp.program, nil
	}

	if admit && c.canAdmit(name, contents) {
		contents = c.internContents(contents) // the program keeps its text
	}
	cp, err := compileProgram(name, contents, predeclared)
	if err != nil {
		return nil, err
	}
	if !admit {
		return cp.program, nil
	}
	return c.store(contents, cp, predeclared).program, nil
}

func (c *programCache) lookup(key programCacheKey, predeclared starlark.StringDict, admit bool) *compiledProgram {
	if !c.canAdmit(key.name, key.contents) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, cp := range c.buckets[key] {
		if cp.matches(predeclared) {
			if admit {
				c.lru.MoveToFront(cp.lruElem)
			}
			return cp
		}
	}
	return nil
}

func (c *programCache) internContents(contents string) string {
	if contents == "" {
		// Return the empty literal rather than contents so an empty slice of a
		// larger string (big[:0]) cannot keep its backing array alive.
		return ""
	}
	if c.texts != nil && len(contents) <= c.texts.maxBytes {
		return c.texts.intern(contents)
	}
	return strings.Clone(contents)
}

func (c *programCache) store(contents string, cp *compiledProgram, predeclared starlark.StringDict) *compiledProgram {
	name := cp.program.Filename()
	if !c.canAdmit(name, contents) {
		return cp
	}

	// Intern outside c.mu so c.texts.mu and c.mu are never nested.
	storedKey := programCacheKey{
		name:     name,
		contents: c.internContents(contents),
	}
	entryBytes := len(storedKey.name) + len(storedKey.contents)

	c.mu.Lock()
	defer c.mu.Unlock()

	bucket := c.buckets[storedKey]
	for _, existing := range bucket {
		if existing.matches(predeclared) {
			c.lru.MoveToFront(existing.lruElem)
			return existing
		}
	}
	if len(bucket) > 0 {
		// Share one key backing across variants of the same (name, contents).
		storedKey = bucket[0].key
	}

	for c.lru.Len() > 0 && (c.bytes+entryBytes > c.maxBytes || c.lru.Len() >= c.maxEntries) {
		oldest := c.lru.Back()
		evicted := oldest.Value.(*compiledProgram)
		c.lru.Remove(oldest)
		c.bytes -= len(evicted.key.name) + len(evicted.key.contents)
		c.removeFromBucketLocked(evicted)
	}

	cp.key = storedKey
	cp.lruElem = c.lru.PushFront(cp)
	c.bytes += entryBytes
	c.buckets[storedKey] = append(c.buckets[storedKey], cp)
	return cp
}

func (c *programCache) removeFromBucketLocked(evicted *compiledProgram) {
	bucket := c.buckets[evicted.key]
	for i, item := range bucket {
		if item == evicted {
			last := len(bucket) - 1
			bucket[i] = bucket[last]
			bucket[last] = nil
			bucket = bucket[:last]
			break
		}
	}
	if len(bucket) == 0 {
		delete(c.buckets, evicted.key)
	} else {
		// Write back with a surviving variant's key so Go's map key update
		// cannot retain a distinct string backing from the evicted entry.
		c.buckets[bucket[0].key] = bucket
	}
}

func compileProgram(name, contents string, predeclared starlark.StringDict) (*compiledProgram, error) {
	var predeclaredRefs, universalRefs []string
	// resolve.File memoizes each resolved name in r.predeclared, so isPredeclared
	// runs once per unique free identifier on valid compiles. Recording both
	// outcomes prevents reusing a universe-bound variant when a later session
	// shadows a universal name in predeclared.
	isPredeclared := func(id string) bool {
		if predeclared.Has(id) {
			predeclaredRefs = append(predeclaredRefs, id)
			return true
		}
		universalRefs = append(universalRefs, id)
		return false
	}

	// Clone name so syntax.Position filenames never pin a larger backing string.
	_, prog, err := starlark.SourceProgramOptions(fileOptions, strings.Clone(name), contents, isPredeclared)
	if err != nil {
		return nil, err
	}
	return &compiledProgram{
		program:         prog,
		predeclaredRefs: predeclaredRefs,
		universalRefs:   universalRefs,
	}, nil
}
