// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/neilotoole/slogt"
)

type rootRecorderModule struct {
	mu       sync.Mutex
	sessions []*Session
	values   []int
	counter  atomic.Int64
}

func (m *rootRecorderModule) Doc() string { return "records root session identity for tests" }

type (
	rootRecorderKey       struct{}
	rootRecorderNestedKey struct{}
)

func (m *rootRecorderModule) ToStarDict(s *Session, _ *slog.Logger) StarDict {
	if s != nil {
		root := s.Root()
		val := s.LoadOrStoreRootValue(rootRecorderKey{}, func() any {
			// Call LoadOrStoreRootValue re-entrantly for a distinct key inside
			// init to prove rootMu is not held while init runs.
			_ = s.LoadOrStoreRootValue(rootRecorderNestedKey{}, func() any {
				return "nested"
			})
			return int(m.counter.Add(1))
		}).(int)

		m.mu.Lock()
		m.sessions = append(m.sessions, root)
		m.values = append(m.values, val)
		m.mu.Unlock()
	}

	return StarDict{
		"token": MakeStarFn(
			"Returns the root session token.",
			nil,
			[]Return{{Name: "token", Doc: "Root token."}},
			func(_ *starlark.Thread) (int, error) {
				if s == nil {
					return 0, nil
				}
				return s.LoadOrStoreRootValue(rootRecorderKey{}, func() any {
					return int(m.counter.Add(1))
				}).(int), nil
			},
		),
	}
}

func TestSessionRootAndLoadOrStoreRootValue(t *testing.T) {
	logger := slogt.New(t)
	rec := &rootRecorderModule{}
	rt := NewRuntimeWithModules(logger, NewModules(WithModule("rec", rec)))

	source := func(_ context.Context, name string) (*Script, error) {
		switch name {
		case "mid.star":
			return &Script{
				Name: name,
				Contents: `
load("leaf.star", "leaf_token")
def mid_token():
    return [rec.token(), leaf_token()]
`,
			}, nil
		case "leaf.star":
			return &Script{
				Name: name,
				Contents: `
def leaf_token():
    return rec.token()
`,
			}, nil
		default:
			t.Fatalf("unexpected script %q", name)
			return nil, nil
		}
	}

	rootScript := &Script{
		Name: "root.star",
		Contents: `
load("mid.star", "mid_token")
tokens = [rec.token()] + mid_token()
`,
	}

	s1, err := rt.LoadScript(rootScript, WithScriptSource(source))
	if err != nil {
		t.Fatalf("LoadScript s1: %v", err)
	}
	s2, err := rt.LoadScript(rootScript, WithScriptSource(source))
	if err != nil {
		t.Fatalf("LoadScript s2: %v", err)
	}

	if s1.Root() != s1 || s2.Root() != s2 || s1.Root() == s2.Root() {
		t.Fatalf("root sessions not distinct: s1=%p s2=%p", s1.Root(), s2.Root())
	}

	tokens1, err := s1.GetGlobal("tokens")
	if err != nil {
		t.Fatalf("s1 GetGlobal(tokens): %v", err)
	}
	if tokens1.String() != "[1, 1, 1]" {
		t.Errorf("s1 tokens = %s, want [1, 1, 1]", tokens1.String())
	}
	tokens2, err := s2.GetGlobal("tokens")
	if err != nil {
		t.Fatalf("s2 GetGlobal(tokens): %v", err)
	}
	if tokens2.String() != "[2, 2, 2]" {
		t.Errorf("s2 tokens = %s, want [2, 2, 2]", tokens2.String())
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.sessions) != 6 {
		t.Fatalf("recorded %d ToStarDict calls, want 6", len(rec.sessions))
	}
	for i := 0; i < 3; i++ {
		if rec.sessions[i] != s1 {
			t.Errorf("s1 load chain call %d root = %p, want %p", i, rec.sessions[i], s1)
		}
		if rec.values[i] != rec.values[0] {
			t.Errorf("s1 load chain call %d token = %d, want %d", i, rec.values[i], rec.values[0])
		}
	}
	for i := 3; i < 6; i++ {
		if rec.sessions[i] != s2 {
			t.Errorf("s2 load chain call %d root = %p, want %p", i, rec.sessions[i], s2)
		}
		if rec.values[i] != rec.values[3] {
			t.Errorf("s2 load chain call %d token = %d, want %d", i, rec.values[i], rec.values[3])
		}
	}
	if rec.values[0] == rec.values[3] {
		t.Fatalf("distinct root sessions shared token %d", rec.values[0])
	}

	// Concurrent LoadOrStoreRootValue on one root returns a single winner and does not race.
	type concurrentKey struct{}
	const goroutines = 16
	results := make([]*int, goroutines)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			v := s1.LoadOrStoreRootValue(concurrentKey{}, func() any {
				n := idx
				return &n
			})
			results[idx] = v.(*int)
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 1; i < goroutines; i++ {
		if results[i] != results[0] {
			t.Fatalf("concurrent LoadOrStoreRootValue returned %p and %p, want single shared pointer", results[0], results[i])
		}
	}

	// Nil receiver invokes init without caching.
	var nilSession *Session
	if nilSession.Root() != nil {
		t.Fatal("nil session Root() != nil")
	}
	nilCalls := 0
	for range 2 {
		v := nilSession.LoadOrStoreRootValue(concurrentKey{}, func() any {
			nilCalls++
			return nilCalls
		})
		if v.(int) != nilCalls {
			t.Fatalf("nil session LoadOrStoreRootValue = %v, want %d", v, nilCalls)
		}
	}

	// A panic from an uncomparable key must release rootMu so subsequent calls succeed.
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		_ = s1.LoadOrStoreRootValue([]int{1}, func() any { return "never" })
	}()
	if !panicked {
		t.Fatal("expected uncomparable key to panic")
	}
	if got := s1.LoadOrStoreRootValue(concurrentKey{}, func() any { return nil }); got.(*int) != results[0] {
		t.Fatalf("LoadOrStoreRootValue after panic returned %v, want %p", got, results[0])
	}
}

func TestREPLSessionRootSessionAndReset(t *testing.T) {
	logger := slogt.New(t)
	rec := &rootRecorderModule{}
	rt := NewRuntimeWithModules(logger, NewModules(
		WithBuiltin(rec),
		WithModule("rec", rec),
	))

	var sourceLoads atomic.Int64
	source := func(_ context.Context, name string) (*Script, error) {
		if name != "helper.star" {
			t.Fatalf("unexpected script %q", name)
		}
		sourceLoads.Add(1)
		return &Script{
			Name: name,
			Contents: `
def helper_token():
    return rec.token()
`,
		}, nil
	}

	repl := NewREPLSession(rt, source)
	if _, _, err := repl.Execute(`load("helper.star", "helper_token")`); err != nil {
		t.Fatalf("load before Reset: %v", err)
	}
	val1, _, err := repl.Execute(`[token(), rec.token(), helper_token()]`)
	if err != nil {
		t.Fatalf("Execute before Reset: %v", err)
	}

	if resetErr := repl.Reset(); resetErr != nil {
		t.Fatalf("Reset: %v", resetErr)
	}

	if _, _, loadErr := repl.Execute(`load("helper.star", "helper_token")`); loadErr != nil {
		t.Fatalf("load after Reset: %v", loadErr)
	}
	val2, _, err := repl.Execute(`[token(), rec.token(), helper_token()]`)
	if err != nil {
		t.Fatalf("Execute after Reset: %v", err)
	}

	if got := sourceLoads.Load(); got != 2 {
		t.Fatalf("helper.star loaded %d times across Reset, want 2 (depScriptLoader cache must clear on Reset)", got)
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.sessions) != 8 {
		t.Fatalf("recorded %d ToStarDict calls across init+load+reset+load, want 8", len(rec.sessions))
	}
	firstRoot := rec.sessions[0]
	if firstRoot.GetScript() != nil || firstRoot.entrypoints != nil || firstRoot.workflows != nil {
		t.Fatalf("REPL rootSession before Reset must keep script/entrypoints/workflows nil, got script=%v entrypoints=%v workflows=%v",
			firstRoot.GetScript(), firstRoot.entrypoints, firstRoot.workflows)
	}
	for i := 0; i < 4; i++ {
		if rec.sessions[i] != firstRoot {
			t.Errorf("before Reset call %d root = %p, want %p", i, rec.sessions[i], firstRoot)
		}
	}
	secondRoot := rec.sessions[4]
	if secondRoot == firstRoot {
		t.Fatalf("Reset did not allocate a fresh root session (%p)", secondRoot)
	}
	if secondRoot.GetScript() != nil || secondRoot.entrypoints != nil || secondRoot.workflows != nil {
		t.Fatalf("REPL rootSession after Reset must keep script/entrypoints/workflows nil, got script=%v entrypoints=%v workflows=%v",
			secondRoot.GetScript(), secondRoot.entrypoints, secondRoot.workflows)
	}
	for i := 4; i < 8; i++ {
		if rec.sessions[i] != secondRoot {
			t.Errorf("after Reset call %d root = %p, want %p", i, rec.sessions[i], secondRoot)
		}
	}
	if val1.String() != "[1, 1, 1]" {
		t.Errorf("before Reset tokens = %s, want [1, 1, 1]", val1.String())
	}
	if val2.String() != "[2, 2, 2]" {
		t.Errorf("after Reset tokens = %s, want [2, 2, 2]", val2.String())
	}
}
