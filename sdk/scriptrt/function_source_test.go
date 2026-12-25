// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestFunctionSources(t *testing.T) {
	const (
		first  = "def first():\n    \"\"\"Doc é.\"\"\"\n    return 'é→x'  # trailing"
		outer  = "def outer():\n    def inner():\n        return 1\n    return inner"
		quoted = "def quoted(): return \"\"\"\nA = 1\n\"\"\""
	)
	contents := strings.Join([]string{
		"A = 1", first, "", outer, quoted,
		"def one(): return 1", "def index(d): return d[0]", "def cut(d): return d[:1]", "def empty(): return ()", "def make(): return lambda: 42",
		"def maker():\n    \\\ndef held(): return 1\n    return held",
		"\\\n  def shifted():\n    return 1", "HELD = maker()", "NESTED = outer()", "LAMBDA = lambda: 1", "MADE = make()", "ALIAS = first",
	}, "\n")
	want := map[string]string{
		"first":   first,
		"ALIAS":   first,
		"outer":   outer,
		"quoted":  quoted,
		"one":     "def one(): return 1",
		"index":   "def index(d): return d[0]",
		"cut":     "def cut(d): return d[:1]",
		"empty":   "def empty(): return ()",
		"make":    "def make(): return lambda: 42",
		"shifted": "def shifted():\n    return 1",
		"HELD":    "", // starts in the first column, but belongs to maker
		"NESTED":  "",
		"LAMBDA":  "",
		"MADE":    "",
	}
	for name, lineEnd := range map[string]string{"LF": "\n", "CRLF": "\r\n", "CR": "\r"} {
		t.Run(name, func(t *testing.T) {
			rt := NewRuntimeWithModules(slogt.New(t), NewModules())
			s, err := rt.LoadScript(&Script{Name: "main.star", Contents: strings.ReplaceAll(contents, "\n", lineEnd)})
			if err != nil {
				t.Fatal(err)
			}
			var fns []*starlark.Function
			var wants []string
			for name, want := range want {
				fn := s.globals[name].(*starlark.Function)
				got, err := FunctionSources([]*starlark.Function{fn})
				if want == "" {
					if err == nil {
						t.Errorf("FunctionSources(%s) = %q, want an error", name, got)
					}
					continue
				}
				if err != nil || got[0] != want {
					t.Errorf("FunctionSources(%s) = %q, %v, want %q", name, got, err, want)
				}
				fns, wants = append(fns, fn), append(wants, want)
			}
			if got, err := FunctionSources(fns); err != nil || !slices.Equal(got, wants) {
				t.Errorf("FunctionSources of all = %q, %v, want %q", got, err, wants)
			}
		})
	}
}

func TestCachedProgramSharesItsText(t *testing.T) {
	texts := newTextPool(1<<20, 8)
	cache := newProgramCache(1<<20, 8, texts)
	big := "x = 1\ndef f(): pass\n# rest"
	prog, err := cache.getOrCompile("main.star", big[:20], nil, true)
	if err != nil {
		t.Fatal(err)
	}
	globals, err := prog.Init(&starlark.Thread{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	text := globals["f"].(*starlark.Function).FileSource()
	if unsafe.StringData(text) != unsafe.StringData(texts.intern(big[:20])) {
		t.Error("the program keeps its own copy of the text")
	}
}
