// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

func TestProgramCache_ReuseZeroAllocLookupAndBackingIsolation(t *testing.T) {
	cache := newProgramCache(1<<20, 8, nil)
	contents := strings.Repeat("# padding\n", 1024) + "X = 42\n"

	// nil and empty StringDict both hit and deduplicate cleanly.
	p1, err := cache.getOrCompile("a.star", contents, nil, true)
	if err != nil {
		t.Fatalf("getOrCompile(nil) error = %v", err)
	}
	if p1.Filename() != "a.star" {
		t.Fatalf("p1.Filename() = %q, want a.star", p1.Filename())
	}
	p2, err := cache.getOrCompile("a.star", contents, starlark.StringDict{}, true)
	if err != nil {
		t.Fatalf("second getOrCompile error = %v", err)
	}
	if p1 != p2 {
		t.Fatal("expected identical *starlark.Program pointer on warm hit")
	}

	// Extra unused predeclared bindings share the same variant.
	p3, err := cache.getOrCompile("a.star", contents, starlark.StringDict{
		"unused_mod": starlark.None,
	}, true)
	if err != nil {
		t.Fatalf("getOrCompile(extra predeclared) error = %v", err)
	}
	if p1 != p3 {
		t.Fatal("expected extra unused predeclared binding to reuse cached program")
	}

	// Distinct filenames with identical contents get distinct entries and filenames.
	pOtherName, err := cache.getOrCompile("b.star", contents, nil, true)
	if err != nil {
		t.Fatalf("getOrCompile(other name) error = %v", err)
	}
	if pOtherName == p1 {
		t.Fatal("expected distinct *starlark.Program for distinct filename")
	}
	if pOtherName.Filename() != "b.star" {
		t.Fatalf("pOtherName.Filename() = %q, want b.star", pOtherName.Filename())
	}

	// Warm lookups must not allocate on the heap.
	if allocs := testing.AllocsPerRun(50, func() {
		if !cache.hasKey("a.star", contents) {
			t.Fatal("expected warm hasKey hit")
		}
	}); allocs != 0 {
		t.Fatalf("warm hasKey allocated %.1f times/op, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		got, err := cache.getOrCompile("a.star", contents, nil, true)
		if err != nil || got != p1 {
			t.Fatalf("warm getOrCompile = %v, %v", got, err)
		}
	}); allocs != 0 {
		t.Fatalf("warm getOrCompile allocated %.1f times/op, want 0", allocs)
	}

	// Stored keys and compiled filenames must not retain a caller's larger
	// backing string, both with nil textPool (strings.Clone) and a local pool,
	// including empty substrings sliced from a large buffer (big[:0]).
	for _, tc := range []struct {
		name string
		pool *textPool
	}{
		{name: "without_text_pool", pool: nil},
		{name: "with_text_pool", pool: newTextPool(1<<20, 64)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			iso := newProgramCache(1<<20, 8, tc.pool)
			bigName := strings.Repeat("n", 64<<10) + "sub.star"
			subName := bigName[len(bigName)-len("sub.star"):]
			bigSrc := strings.Repeat("#", 64<<10) + "\nY = 1\n"
			subSrc := bigSrc[len(bigSrc)-len("Y = 1\n"):]

			prog, err := iso.getOrCompile(subName, subSrc, nil, true)
			if err != nil {
				t.Fatalf("getOrCompile(substring) error = %v", err)
			}
			stored := iso.buckets[programCacheKey{name: subName, contents: subSrc}][0]
			if unsafe.StringData(stored.key.name) == unsafe.StringData(subName) {
				t.Fatal("stored key name retained caller substring backing buffer")
			}
			if unsafe.StringData(stored.program.Filename()) == unsafe.StringData(subName) {
				t.Fatal("compiled program Filename() retained caller substring backing buffer")
			}
			if unsafe.StringData(stored.key.contents) == unsafe.StringData(subSrc) {
				t.Fatal("stored key contents retained caller substring backing buffer")
			}
			if prog.Filename() != "sub.star" {
				t.Fatalf("prog.Filename() = %q, want sub.star", prog.Filename())
			}

			// Empty substring big[:0] retains big's data pointer in Go; stored
			// key must normalize it to literal "" instead of pinning big.
			emptySrc := bigSrc[:0]
			if _, err := iso.getOrCompile("empty.star", emptySrc, nil, true); err != nil {
				t.Fatalf("getOrCompile(empty) error = %v", err)
			}
			emptyStored := iso.buckets[programCacheKey{name: "empty.star", contents: ""}][0]
			if unsafe.StringData(emptyStored.key.contents) == unsafe.StringData(bigSrc) {
				t.Fatal("empty substring retained caller backing buffer")
			}
			if unsafe.StringData(emptyStored.key.contents) != nil {
				t.Fatal("expected normalized empty string literal with nil data pointer")
			}
		})
	}
}

func TestProgramCache_UniversalShadowingCreatesDistinctVariant(t *testing.T) {
	src := "def run():\n    return len('abc')\n"
	shadowLen := starlark.NewBuiltin("len", func(_ *starlark.Thread, _ *starlark.Builtin, _ starlark.Tuple, _ []starlark.Tuple) (starlark.Value, error) {
		return starlark.MakeInt(99), nil
	})

	execRun := func(t *testing.T, prog *starlark.Program, predeclared starlark.StringDict) string {
		t.Helper()
		thread := &starlark.Thread{Name: "test"}
		globals, err := prog.Init(thread, predeclared)
		if err != nil {
			t.Fatalf("prog.Init error = %v", err)
		}
		res, err := starlark.Call(thread, globals["run"], nil, nil)
		if err != nil {
			t.Fatalf("starlark.Call error = %v", err)
		}
		return res.String()
	}

	t.Run("universe_then_shadowed", func(t *testing.T) {
		cache := newProgramCache(1<<20, 8, nil)
		pUniv, err := cache.getOrCompile("shadow.star", src, starlark.StringDict{}, true)
		if err != nil {
			t.Fatalf("universe compile error = %v", err)
		}
		pShad, err := cache.getOrCompile("shadow.star", src, starlark.StringDict{"len": shadowLen}, true)
		if err != nil {
			t.Fatalf("shadowed compile error = %v", err)
		}
		if pUniv == pShad {
			t.Fatal("shadowed predeclared len reused universe-bound program")
		}
		if got := execRun(t, pUniv, starlark.StringDict{}); got != "3" {
			t.Fatalf("universe run() = %s, want 3", got)
		}
		if got := execRun(t, pShad, starlark.StringDict{"len": shadowLen}); got != "99" {
			t.Fatalf("shadowed run() = %s, want 99", got)
		}
	})

	t.Run("shadowed_then_universe", func(t *testing.T) {
		cache := newProgramCache(1<<20, 8, nil)
		pShad, err := cache.getOrCompile("shadow.star", src, starlark.StringDict{"len": shadowLen}, true)
		if err != nil {
			t.Fatalf("shadowed compile error = %v", err)
		}
		pUniv, err := cache.getOrCompile("shadow.star", src, starlark.StringDict{}, true)
		if err != nil {
			t.Fatalf("universe compile error = %v", err)
		}
		if pShad == pUniv {
			t.Fatal("universe session reused shadowed-len program")
		}
		if got := execRun(t, pShad, starlark.StringDict{"len": shadowLen}); got != "99" {
			t.Fatalf("shadowed run() = %s, want 99", got)
		}
		if got := execRun(t, pUniv, starlark.StringDict{}); got != "3" {
			t.Fatalf("universe run() = %s, want 3", got)
		}
	})

	t.Run("warm_key_missing_predeclared_module_rejects_with_undefined", func(t *testing.T) {
		logger := slogt.New(t)
		cache := newProgramCache(1<<20, 8, nil)
		modSrc := "def run():\n    return privmod.val()\n"

		rtWith := newTestRuntime(t, logger, NewModules(WithModule("privmod", ModuleFunc("private mod", func(_ *Session, _ *slog.Logger) StarDict {
			return StarDict{"val": MakeStarFn("returns 7", nil, nil, func(_ *starlark.Thread) (int, error) { return 7, nil })}
		}))))
		rtWith.programCache = cache

		if _, err := rtWith.LoadScript(&Script{Name: "mod.star", Contents: modSrc}); err != nil {
			t.Fatalf("rtWith LoadScript error = %v", err)
		}
		if !cache.hasKey("mod.star", modSrc) {
			t.Fatal("expected mod.star to be cached")
		}

		// A second runtime lacking privmod sees warm hasKey == true but must
		// miss variant matching and reject with undefined: privmod.
		rtWithout := NewRuntime(logger)
		rtWithout.programCache = cache
		_, err := rtWithout.LoadScript(&Script{Name: "mod.star", Contents: modSrc})
		if err == nil || !strings.Contains(err.Error(), "undefined: privmod") {
			t.Fatalf("rtWithout LoadScript error = %v, want undefined: privmod", err)
		}
	})
}

func TestProgramCache_LRUEvictionOversizedAndValidation(t *testing.T) {
	t.Run("true_lru_eviction_and_bucket_cleanup", func(t *testing.T) {
		cache := newProgramCache(1<<20, 2, nil)
		pA, err := cache.getOrCompile("a.star", "A = 1\n", nil, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cache.getOrCompile("b.star", "B = 2\n", nil, true); err != nil {
			t.Fatal(err)
		}
		// Touch A so B becomes least recently used.
		if got, err := cache.getOrCompile("a.star", "A = 1\n", nil, true); err != nil || got != pA {
			t.Fatalf("re-lookup A = %v, %v", got, err)
		}
		if _, err := cache.getOrCompile("c.star", "C = 3\n", nil, true); err != nil {
			t.Fatal(err)
		}
		if !cache.hasKey("a.star", "A = 1\n") || !cache.hasKey("c.star", "C = 3\n") {
			t.Fatal("expected A and C to remain in LRU")
		}
		if cache.hasKey("b.star", "B = 2\n") {
			t.Fatal("expected least-recently-used B to be evicted")
		}
		if len(cache.buckets) != 2 || cache.lru.Len() != 2 {
			t.Fatalf("buckets=%d lru=%d, want 2/2", len(cache.buckets), cache.lru.Len())
		}
	})

	t.Run("multi_variant_partial_bucket_eviction_and_key_sharing", func(t *testing.T) {
		pool := newTextPool(64, 4)
		cache := newProgramCache(1<<20, 2, pool)
		src := "X = len('a')\n"
		shadowLen := starlark.NewBuiltin("len", func(_ *starlark.Thread, _ *starlark.Builtin, _ starlark.Tuple, _ []starlark.Tuple) (starlark.Value, error) {
			return starlark.MakeInt(1), nil
		})

		if _, err := cache.getOrCompile("v.star", src, nil, true); err != nil {
			t.Fatal(err)
		}
		// Evict src from pool so a second intern produces a fresh allocation.
		pool.intern(strings.Repeat("z", 64))

		p2, err := cache.getOrCompile("v.star", src, starlark.StringDict{"len": shadowLen}, true)
		if err != nil {
			t.Fatal(err)
		}
		bucket := cache.buckets[programCacheKey{name: "v.star", contents: src}]
		if len(bucket) != 2 {
			t.Fatalf("bucket len = %d, want 2", len(bucket))
		}
		if unsafe.StringData(bucket[0].key.contents) != unsafe.StringData(bucket[1].key.contents) {
			t.Fatal("expected variants in the same bucket to share one key backing string")
		}

		// Inserting a distinct script evicts only variant 1, exercising the
		// non-empty bucket retention branch in removeFromBucketLocked.
		if _, err := cache.getOrCompile("other.star", "Y = 2\n", nil, true); err != nil {
			t.Fatal(err)
		}
		if cache.lru.Len() != 2 || len(cache.buckets) != 2 {
			t.Fatalf("buckets=%d lru=%d, want 2/2", len(cache.buckets), cache.lru.Len())
		}
		surviving := cache.buckets[programCacheKey{name: "v.star", contents: src}]
		if len(surviving) != 1 || surviving[0].program != p2 {
			t.Fatalf("expected only second variant to remain in bucket, got %d", len(surviving))
		}
		for k := range cache.buckets {
			if k.name == "v.star" && unsafe.StringData(k.contents) != unsafe.StringData(surviving[0].key.contents) {
				t.Fatal("map key does not match surviving variant backing string")
			}
		}
		if got, err := cache.getOrCompile("v.star", src, starlark.StringDict{"len": shadowLen}, true); err != nil || got != p2 {
			t.Fatalf("expected second variant to remain cached, got %v, %v", got, err)
		}
	})

	t.Run("oversized_and_disabled_skip_cache_without_mutating_pool", func(t *testing.T) {
		pool := newTextPool(1<<20, 16)
		cache := newProgramCache(32, 2, pool)
		if _, err := cache.getOrCompile("small.star", "X = 1\n", nil, true); err != nil {
			t.Fatal(err)
		}
		poolBytesBefore := pool.bytes

		bigSrc := strings.Repeat("#x\n", 20) + "Y = 2\n"
		if cache.hasKey("big.star", bigSrc) {
			t.Fatal("oversized hasKey returned true")
		}
		if _, err := cache.getOrCompile("big.star", bigSrc, nil, true); err != nil {
			t.Fatal(err)
		}
		// Direct store on an oversized entry must also short-circuit before pool.intern.
		bigProg, err := compileProgram("big.star", bigSrc, nil)
		if err != nil {
			t.Fatal(err)
		}
		cache.store(bigSrc, bigProg, nil)
		if cache.hasKey("big.star", bigSrc) {
			t.Fatal("oversized source was cached")
		}
		if !cache.hasKey("small.star", "X = 1\n") {
			t.Fatal("oversized source evicted existing entry")
		}
		if pool.bytes != poolBytesBefore {
			t.Fatalf("pool.bytes changed from %d to %d on oversized store", poolBytesBefore, pool.bytes)
		}

		// Disabled cache (maxEntries == 0) never admits or touches pool.
		disabledPool := newTextPool(1<<20, 16)
		disabled := newProgramCache(1<<20, 0, disabledPool)
		if disabled.hasKey("a.star", "A = 1\n") {
			t.Fatal("disabled cache hasKey returned true")
		}
		if _, err := disabled.getOrCompile("a.star", "A = 1\n", nil, true); err != nil {
			t.Fatal(err)
		}
		if disabled.lru.Len() != 0 || disabledPool.bytes != 0 {
			t.Fatalf("disabled cache admitted entry: lru=%d pool=%d", disabled.lru.Len(), disabledPool.bytes)
		}
	})

	t.Run("byte_budget_evicts_lru_entries", func(t *testing.T) {
		// Each entry is len("a.star") + len(src) = 6 + 35 = 41 bytes.
		// Budget 82 fits exactly 2 entries (82 <= 82) and rejects a 3rd (123 > 82),
		// proving both filename and contents bytes are charged.
		cache := newProgramCache(82, 10, nil)
		srcA := strings.Repeat("#a", 14) + "\nA = 1\n"
		srcB := strings.Repeat("#b", 14) + "\nB = 2\n"
		srcC := strings.Repeat("#c", 14) + "\nC = 3\n"
		if _, err := cache.getOrCompile("a.star", srcA, nil, true); err != nil {
			t.Fatal(err)
		}
		if _, err := cache.getOrCompile("b.star", srcB, nil, true); err != nil {
			t.Fatal(err)
		}
		if cache.bytes != 82 || cache.lru.Len() != 2 {
			t.Fatalf("after 2 entries: bytes=%d lru=%d, want 82/2", cache.bytes, cache.lru.Len())
		}
		if _, err := cache.getOrCompile("c.star", srcC, nil, true); err != nil {
			t.Fatal(err)
		}
		if cache.hasKey("a.star", srcA) {
			t.Fatal("expected oldest entry to be evicted by byte budget")
		}
		if !cache.hasKey("b.star", srcB) || !cache.hasKey("c.star", srcC) {
			t.Fatal("expected newer entries to remain cached")
		}
		if cache.bytes != 82 || cache.lru.Len() != 2 {
			t.Fatalf("after 3rd entry: bytes=%d lru=%d, want 82/2", cache.bytes, cache.lru.Len())
		}
	})

	t.Run("validation_sessions_never_insert_or_promote_root_or_deps", func(t *testing.T) {
		logger := slogt.New(t)
		cache := newProgramCache(1<<20, 2, nil)
		rt := NewRuntime(logger)
		rt.programCache = cache

		if _, err := rt.LoadScript(&Script{Name: "live1.star", Contents: "X = 1\n"}); err != nil {
			t.Fatal(err)
		}
		if _, err := rt.LoadScript(&Script{Name: "live2.star", Contents: "X = 2\n"}); err != nil {
			t.Fatal(err)
		}

		// Validation miss (both root and dependency) must not enter cache or evict live entries.
		deps := WithDependencyScripts(map[string]*Script{
			"val_dep.star": {Name: "val_dep.star", Contents: "D = 7\n"},
		})
		for _, opt := range []SessionOption{WithValidationSession(), WithMetadataValidationSession()} {
			if _, err := rt.LoadScript(&Script{Name: "val.star", Contents: "load(\"val_dep.star\", \"D\")\nX = D\n"}, opt, deps); err != nil {
				t.Fatalf("validation LoadScript error = %v", err)
			}
		}
		if cache.hasKey("val.star", "load(\"val_dep.star\", \"D\")\nX = D\n") || cache.hasKey("val_dep.star", "D = 7\n") {
			t.Fatal("validation session inserted root or dependency into cache")
		}

		// Validation hit on live1 (root) or live1 (as a dependency) must not promote live1 ahead of live2.
		if _, err := rt.LoadScript(&Script{Name: "live1.star", Contents: "X = 1\n"}, WithValidationSession()); err != nil {
			t.Fatal(err)
		}
		if _, err := rt.LoadScript(
			&Script{Name: "val_loader.star", Contents: "load(\"live1.star\", \"X\")\nY = X\n"},
			WithValidationSession(),
			WithDependencyScripts(map[string]*Script{"live1.star": {Name: "live1.star", Contents: "X = 1\n"}}),
		); err != nil {
			t.Fatal(err)
		}
		if _, err := rt.LoadScript(&Script{Name: "live3.star", Contents: "X = 4\n"}); err != nil {
			t.Fatal(err)
		}
		if cache.hasKey("live1.star", "X = 1\n") {
			t.Fatal("validation hit promoted live1 ahead of live2")
		}
		if !cache.hasKey("live2.star", "X = 2\n") || !cache.hasKey("live3.star", "X = 4\n") {
			t.Fatal("expected live2 and live3 to remain cached")
		}
	})
}

func TestProgramCache_LoadScriptParseSkipErrorsFreezeAndMutation(t *testing.T) {
	t.Run("warm_hit_skips_parseScript", func(t *testing.T) {
		cache := newProgramCache(1<<20, 4, nil)
		validProg, err := compileProgram("warm.star", "X = 7\n", nil)
		if err != nil {
			t.Fatal(err)
		}
		// Seed a valid program under syntactically invalid source. If LoadScript
		// ran parseScript on a warm hit, this would fail before executeGlobal.
		cache.store("def broken(", validProg, nil)

		rt := NewRuntime(slogt.New(t))
		rt.programCache = cache
		s, err := rt.LoadScript(&Script{Name: "warm.star", Contents: "def broken("})
		if err != nil {
			t.Fatalf("warm LoadScript error = %v", err)
		}
		val, err := s.GetGlobal("X")
		if err != nil || val.String() != "7" {
			t.Fatalf("X = %v, %v, want 7", val, err)
		}
	})

	t.Run("globals_are_frozen_after_load", func(t *testing.T) {
		rt := NewRuntime(slogt.New(t))
		rt.programCache = newProgramCache(1<<20, 4, nil)

		s, err := rt.LoadScript(&Script{
			Name:     "freeze.star",
			Contents: "ITEMS = []\ndef mutate():\n    ITEMS.append(1)\n",
		})
		if err != nil {
			t.Fatalf("LoadScript error = %v", err)
		}
		fn, err := s.GetGlobal("mutate")
		if err != nil {
			t.Fatalf("GetGlobal error = %v", err)
		}
		_, err = s.Execute(fn, &Args{})
		if err == nil || !strings.Contains(err.Error(), "cannot append to frozen list") {
			t.Fatalf("Execute(mutate) error = %v, want frozen list error", err)
		}
	})

	t.Run("cold_root_syntax_error_precedes_session_setup", func(t *testing.T) {
		// NewRuntime(nil) panics if LoadScript reaches rt.logger.With(...)
		// before rejecting a root syntax error.
		rt := NewRuntime(nil)
		rt.programCache = newProgramCache(1<<20, 4, nil)

		optRan := false
		_, err := rt.LoadScript(&Script{Name: "bad.star", Contents: "def broken(\n"}, func(_ *Session) {
			optRan = true
		})
		if err == nil {
			t.Fatal("expected syntax error")
		}
		if optRan {
			t.Fatal("SessionOption ran despite root syntax error")
		}
		if !strings.Contains(err.Error(), `error loading script: error parsing script on line 2 : "", bad.star:2:1:`) {
			t.Fatalf("unexpected error format: %v", err)
		}
		var synErr syntax.Error
		if !errors.As(err, &synErr) {
			t.Fatalf("expected wrapped syntax.Error, got %T: %v", err, err)
		}
	})

	t.Run("dependency_errors_preserve_load_wrapping", func(t *testing.T) {
		logger := slogt.New(t)
		rt := NewRuntime(logger)
		rt.programCache = newProgramCache(1<<20, 8, nil)

		cases := []struct {
			name    string
			depSrc  string
			wantSub string
		}{
			{name: "syntax", depSrc: "def broken(\n", wantSub: "cannot load bad_dep.star: couldn't exec file:"},
			{name: "resolve", depSrc: "X = undefined_symbol\n", wantSub: "cannot load bad_dep.star: couldn't exec file: bad_dep.star:1:5: undefined: undefined_symbol"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := rt.LoadScript(
					&Script{Name: "root.star", Contents: `load("bad_dep.star", "X")`},
					WithDependencyScripts(map[string]*Script{
						"bad_dep.star": {Name: "bad_dep.star", Contents: tc.depSrc},
					}),
				)
				if err == nil {
					t.Fatal("expected dependency error")
				}
				if !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantSub)
				}
			})
		}
	})

	t.Run("callback_mutating_script_name_or_contents_does_not_poison_cache", func(t *testing.T) {
		logger := slogt.New(t)
		cache := newProgramCache(1<<20, 8, nil)
		rt := NewRuntime(logger)
		rt.programCache = cache

		// Warm cache under orig.star first so LoadScript skips parseScript.
		if _, err := rt.LoadScript(&Script{Name: "orig.star", Contents: "def f():\n    return 1\n"}); err != nil {
			t.Fatal(err)
		}

		// SessionOption mutates both Name and Contents after hasKey.
		sMut, err := rt.LoadScript(
			&Script{Name: "orig.star", Contents: "def f():\n    return 1\n"},
			func(s *Session) {
				s.script.Name = "mut.star"
				s.script.Contents = "def f():\n    return 2\n"
			},
		)
		if err != nil {
			t.Fatalf("mutated LoadScript error = %v", err)
		}
		fnMut, err := sMut.GetGlobal("f")
		if err != nil {
			t.Fatal(err)
		}
		if got := fnMut.(*starlark.Function).Position().Filename(); got != "mut.star" {
			t.Fatalf("mutated filename = %q, want mut.star", got)
		}
		res, err := sMut.Execute(fnMut, &Args{})
		if err != nil || res.res.String() != "2" {
			t.Fatalf("mutated f() = %v, %v, want 2", res, err)
		}

		// Original cache key must still return 1 with filename orig.star.
		sOrig, err := rt.LoadScript(&Script{Name: "orig.star", Contents: "def f():\n    return 1\n"})
		if err != nil {
			t.Fatal(err)
		}
		fnOrig, err := sOrig.GetGlobal("f")
		if err != nil {
			t.Fatal(err)
		}
		if got := fnOrig.(*starlark.Function).Position().Filename(); got != "orig.star" {
			t.Fatalf("original filename = %q, want orig.star", got)
		}
		res, err = sOrig.Execute(fnOrig, &Args{})
		if err != nil || res.res.String() != "1" {
			t.Fatalf("original f() = %v, %v, want 1", res, err)
		}

		// Dependency ToStarDict mutating only dep.star's Contents must execute
		// the mutated text without poisoning ("dep.star", "VAL = 1\n").
		depMutated := false
		rtDep := newTestRuntime(t, logger, NewModules(WithModule("mut", ModuleFunc("mutates dep script", func(s *Session, _ *slog.Logger) StarDict {
			if s.GetScript().Name == "dep.star" {
				depMutated = true
				s.GetScript().Contents = "VAL = 99\n"
			}
			return StarDict{}
		}))))
		rtDep.programCache = cache
		sRoot, err := rtDep.LoadScript(
			&Script{Name: "root_mut.star", Contents: "load(\"dep.star\", \"VAL\")\nOUT = VAL\n"},
			WithDependencyScripts(map[string]*Script{
				"dep.star": {Name: "dep.star", Contents: "VAL = 1\n"},
			}),
		)
		if err != nil {
			t.Fatalf("root_mut LoadScript error = %v", err)
		}
		if !depMutated {
			t.Fatal("expected dependency ToStarDict callback to run on dep.star")
		}
		val, err := sRoot.GetGlobal("OUT")
		if err != nil || val.String() != "99" {
			t.Fatalf("OUT = %v, %v, want 99", val, err)
		}
		if cache.hasKey("dep.star", "VAL = 1\n") {
			t.Fatal("cache was poisoned under unmutated dependency key")
		}
		if !cache.hasKey("dep.star", "VAL = 99\n") {
			t.Fatal("expected mutated dependency program to be cached under mutated key")
		}

		// A clean runtime loading dep.star with VAL = 1 must still observe 1.
		sClean, err := rt.LoadScript(
			&Script{Name: "root_clean.star", Contents: "load(\"dep.star\", \"VAL\")\nOUT = VAL\n"},
			WithDependencyScripts(map[string]*Script{
				"dep.star": {Name: "dep.star", Contents: "VAL = 1\n"},
			}),
		)
		if err != nil {
			t.Fatalf("root_clean LoadScript error = %v", err)
		}
		val, err = sClean.GetGlobal("OUT")
		if err != nil || val.String() != "1" {
			t.Fatalf("clean OUT = %v, %v, want 1", val, err)
		}
	})
}

func TestProgramCache_ConcurrentRevisionsSharedProgramsAndREPLLoad(t *testing.T) {
	t.Run("concurrent_revisions_and_per_session_module_isolation", func(t *testing.T) {
		logger := slogt.New(t)
		cache := newProgramCache(1<<20, 16, nil)

		const numSessions = 16
		start := make(chan struct{})
		errs := make(chan error, numSessions)
		var wg sync.WaitGroup

		for i := range numSessions {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start

				rev := id % 2
				src := fmt.Sprintf("def run():\n    return valmod.get() * 10 + %d\n", rev)
				rt, err := NewRuntimeWithModules(logger, NewModules(WithModule("valmod", ModuleFunc("fixed value", func(_ *Session, _ *slog.Logger) StarDict {
					return StarDict{
						"get": MakeStarFn("returns fixed value", nil, nil, func(_ *starlark.Thread) (int, error) {
							return id, nil
						}),
					}
				}))))
				if err != nil {
					errs <- err
					return
				}
				rt.programCache = cache

				s, err := rt.LoadScript(&Script{Name: "shared.star", Contents: src})
				if err != nil {
					errs <- err
					return
				}
				fn, err := s.GetGlobal("run")
				if err != nil {
					errs <- err
					return
				}
				res, err := s.Execute(fn, &Args{})
				if err != nil {
					errs <- err
					return
				}
				want := fmt.Sprintf("%d", id*10+rev)
				if res.res.String() != want {
					errs <- fmt.Errorf("session %d got %s, want %s", id, res.res.String(), want)
				}
			}(i)
		}

		close(start)
		wg.Wait()
		close(errs)

		var joined error
		for err := range errs {
			joined = errors.Join(joined, err)
		}
		if joined != nil {
			t.Fatalf("concurrent LoadScript errors: %v", joined)
		}
		if cache.lru.Len() != 2 {
			t.Fatalf("cache.lru.Len() = %d, want 2 (one per revision)", cache.lru.Len())
		}

		// Concurrent cold misses on the same key must all receive the single
		// winning *starlark.Program pointer from store().
		dedupCache := newProgramCache(1<<20, 8, nil)
		progs := make([]*starlark.Program, numSessions)
		dedupStart := make(chan struct{})
		dedupErrs := make(chan error, numSessions)
		var dedupWG sync.WaitGroup
		for i := range numSessions {
			dedupWG.Add(1)
			go func(idx int) {
				defer dedupWG.Done()
				<-dedupStart
				p, err := dedupCache.getOrCompile("race.star", "X = 1\n", nil, true)
				if err != nil {
					dedupErrs <- err
					return
				}
				progs[idx] = p
			}(i)
		}
		close(dedupStart)
		dedupWG.Wait()
		close(dedupErrs)
		for err := range dedupErrs {
			t.Fatalf("concurrent getOrCompile error = %v", err)
		}
		for i := 1; i < numSessions; i++ {
			if progs[i] != progs[0] {
				t.Fatalf("goroutine %d got distinct *starlark.Program pointer", i)
			}
		}
	})

	t.Run("default_sharedPrograms_shared_across_independent_runtimes", func(t *testing.T) {
		logger := slogt.New(t)
		scriptName := "default_shared_programs_test.star"
		scriptSrc := "def compute():\n    return vmod.v() + 1\n"

		makeRT := func(v int) *Runtime {
			return newTestRuntime(t, logger, NewModules(WithModule("vmod", ModuleFunc("value", func(_ *Session, _ *slog.Logger) StarDict {
				return StarDict{"v": MakeStarFn("val", nil, nil, func(_ *starlark.Thread) (int, error) { return v, nil })}
			}))))
		}

		rt1 := makeRT(10)
		rt2 := makeRT(20)
		if rt1.programs() != sharedPrograms || rt2.programs() != sharedPrograms {
			t.Fatal("expected production runtimes to share process-wide sharedPrograms")
		}

		s1, err := rt1.LoadScript(&Script{Name: scriptName, Contents: scriptSrc})
		if err != nil {
			t.Fatalf("rt1 LoadScript error = %v", err)
		}
		if !sharedPrograms.hasKey(scriptName, scriptSrc) {
			t.Fatal("expected rt1 LoadScript to populate sharedPrograms")
		}
		s2, err := rt2.LoadScript(&Script{Name: scriptName, Contents: scriptSrc})
		if err != nil {
			t.Fatalf("rt2 LoadScript error = %v", err)
		}

		fn1, err := s1.GetGlobal("compute")
		if err != nil {
			t.Fatal(err)
		}
		fn2, err := s2.GetGlobal("compute")
		if err != nil {
			t.Fatal(err)
		}
		r1, err := s1.Execute(fn1, &Args{})
		if err != nil || r1.res.String() != "11" {
			t.Fatalf("rt1 compute() = %v, %v, want 11", r1, err)
		}
		r2, err := s2.Execute(fn2, &Args{})
		if err != nil || r2.res.String() != "21" {
			t.Fatalf("rt2 compute() = %v, %v, want 21", r2, err)
		}
	})

	t.Run("repl_load_uses_cache_while_interactive_chunks_stay_uncached", func(t *testing.T) {
		logger := slogt.New(t)
		cache := newProgramCache(1<<20, 8, nil)
		depSrc := "def answer():\n    return 42\n"
		source := func(_ context.Context, name string) (*Script, error) {
			if name == "helper.star" {
				return &Script{Name: name, Contents: depSrc}, nil
			}
			return nil, fmt.Errorf("unknown script %q", name)
		}
		rt := NewRuntime(logger)
		rt.programCache = cache

		repl := NewREPLSession(rt, source)
		if _, _, err := repl.Execute(`load("helper.star", "answer")`); err != nil {
			t.Fatalf("repl load error = %v", err)
		}
		if !cache.hasKey("helper.star", depSrc) {
			t.Fatal("expected REPL load() dependency to populate programCache")
		}
		val, _, err := repl.Execute(`answer()`)
		if err != nil || val.String() != "42" {
			t.Fatalf("repl answer() = %v, %v, want 42", val, err)
		}
		if cache.lru.Len() != 1 {
			t.Fatalf("cache.lru.Len() = %d, want 1 (interactive REPL chunks must not be cached)", cache.lru.Len())
		}
	})
}
