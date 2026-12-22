// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cycletracker

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func newTestRuntime(t *testing.T, modules *scriptrt.Modules) *scriptrt.Runtime {
	t.Helper()
	rt, err := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

func TestCycleTrackerModule_Increment(t *testing.T) {
	script := `
def test():
    cycletracker.increment()
    cycletracker.increment()
    cycletracker.fail_if(1)
`

	modules := scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule()))
	s, err := newTestRuntime(t, modules).
		LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	testValue, err := s.GetGlobal("test")
	if err != nil {
		t.Fatal(err)
	}

	var test *starlark.Function
	if fn, ok := testValue.(*starlark.Function); ok {
		test = fn
	} else {
		t.Fatal("Expected test to be a starlark function")
	}

	_, err = s.Execute(test, &scriptrt.Args{})
	if err == nil {
		t.Errorf("Expected error, got: %v", err)
	}
}

func TestCycleTrackerModule_Reset(t *testing.T) {
	script := `
def test():
    cycletracker.increment()
    cycletracker.reset()
    return cycletracker.fail_if(0)
`

	modules := scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule()))
	s, err := newTestRuntime(t, modules).
		LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	testValue, err := s.GetGlobal("test")
	if err != nil {
		t.Fatal(err)
	}

	var test *starlark.Function
	if fn, ok := testValue.(*starlark.Function); ok {
		test = fn
	} else {
		t.Fatal("Expected test to be a starlark function")
	}

	_, err = s.Execute(test, &scriptrt.Args{})
	if err != nil {
		t.Errorf("Expected no error, got: %v", err)
	}
}

func TestCycleTrackerModuleRecursion(t *testing.T) {
	script := `
# this script is kind of goofy but it's just to test that the cycle tracker and script runtime
# can handle recursion without blowing up the stack
def main_fn():
	print("main_fn")
	cycletracker.increment()
	if cycletracker.get() > 200:
		return
	if cycletracker.get() > 100:
		fn2()

	main_fn()

def fn2():
	print("fn2")
	cycletracker.increment()
	main_fn()
`

	s, err := newTestRuntime(t, scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule()))).
		LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	testValue, err := s.GetGlobal("main_fn")
	if err != nil {
		t.Fatal(err)
	}

	var test *starlark.Function
	if fn, ok := testValue.(*starlark.Function); ok {
		test = fn
	} else {
		t.Fatal("Expected test to be a starlark function")
	}

	// this should be allowed to recurse without crashing or blowing up the stack
	_, err = s.Execute(test, &scriptrt.Args{})
	if err != nil {
		t.Errorf("Expected no error, got: %v", err)
	}
}

func TestCycleTrackerModule_FailIf(t *testing.T) {
	script := `
def test():
    return cycletracker.fail_if(0)
`

	modules := scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule()))
	s, err := newTestRuntime(t, modules).
		LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	testValue, err := s.GetGlobal("test")
	if err != nil {
		t.Fatal(err)
	}

	var test *starlark.Function
	if fn, ok := testValue.(*starlark.Function); ok {
		test = fn
	} else {
		t.Fatal("Expected test to be a starlark function")
	}

	_, err = s.Execute(test, &scriptrt.Args{})
	if err != nil {
		t.Errorf("Expected no error, got: %v", err)
	}
}
