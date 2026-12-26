// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"weak"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func callbackRuntime(t *testing.T, save StarFn) *Runtime {
	t.Helper()
	return NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(ModuleFunc("Save a callback.", func() StarDict {
		return StarDict{"save": save}
	}))))
}

func TestCallbackRegisteringFile(t *testing.T) {
	var saved []*Callback
	rt := callbackRuntime(t, MakeStarFn("Save a callback.", []Param{{Name: "fn", Doc: "Filter."}}, nil, func(cb *Callback) error {
		saved = append(saved, cb)
		return nil
	}))
	shared := &Script{Name: "shared.star", Contents: `
def check():
    return True

def declare():
    save(check)

declare()
`}
	root := &Script{Name: "repair.star", Contents: `load("shared.star", "declare")
declare()`}
	_, err := rt.LoadScript(root, WithDependencyScripts(map[string]*Script{shared.Name: shared}))
	if err != nil {
		t.Fatal(err)
	}
	if len(saved) != 2 || saved[0].fn != saved[1].fn {
		t.Fatalf("expected two registrations of the same function, got %v", saved)
	}
	for i, name := range []string{shared.Name, root.Name} {
		cb := saved[i]
		if cb.owner.name != name || cb.owner.rt != rt {
			t.Errorf("registration %d has owner %q and runtime %p, want %q and %p", i, cb.owner.name, cb.owner.rt, name, rt)
		}
		if cb.Name() != "check" || cb.fn.Position().Filename() != shared.Name {
			t.Errorf("function = %s at %v, want check in %s", cb.Name(), cb.fn.Position(), shared.Name)
		}
	}
}

func TestCallbackArguments(t *testing.T) {
	var calls [][2]*Callback
	save := MakeStarFn("Save callbacks.", []Param{
		{Name: "fn", Doc: "Filter."},
		{Name: "other", Doc: "Optional filter.", Optional: true},
	}, nil, func(fn, other *Callback) error {
		calls = append(calls, [2]*Callback{fn, other})
		return nil
	})
	rt := callbackRuntime(t, save)
	params, err := save.Params(rt)
	if err != nil || len(params) != 2 || params[0].Name != "fn" || params[0].Type != "function" || params[0].Optional ||
		params[1].Name != "other" || params[1].Type != "function" || !params[1].Optional || params[1].Default != (*Callback)(nil) {
		t.Fatalf("Params() = %v, %v, want save(fn, other=None)", params, err)
	}

	const check = "def check():\n    return True\n"
	_, err = rt.LoadScript(&Script{Name: "options.star", Contents: check + `
save(check)
save(fn=check, other=None)
save(check, other=check)
`})
	if err != nil {
		t.Fatal(err)
	}
	if len(calls) != 3 || calls[0][1] != nil || calls[1][1] != nil || calls[2][1] == nil {
		t.Fatalf("unexpected optional callbacks %v", calls)
	}
	for _, cb := range []*Callback{calls[0][0], calls[1][0], calls[2][0], calls[2][1]} {
		if cb == nil || cb.Name() != "check" || cb.owner.name != "options.star" {
			t.Errorf("unexpected callback %v", cb)
		}
	}
	for _, call := range []string{"save()", "save(None)", "save(1)", "save(len)", "save(check, other=1)"} {
		if _, loadErr := rt.LoadScript(&Script{Name: "bad.star", Contents: check + call}); loadErr == nil || len(calls) != 3 {
			t.Fatalf("%s: got %v and %d calls, want error before entering Go", call, loadErr, len(calls))
		}
	}

	ep := &Entrypoint{opts: map[string]any{"filter": calls[0][0], "empty": calls[0][1], "wrong": "check"}}
	for _, key := range []string{"filter", "empty"} {
		if got, getErr := ep.Callback(key); getErr != nil || got != ep.opts[key] {
			t.Errorf("Callback(%q) = %v, %v, want %v", key, got, getErr, ep.opts[key])
		}
	}
	for _, key := range []string{"wrong", "missing"} {
		if _, getErr := ep.Callback(key); getErr == nil {
			t.Errorf("Callback(%q) succeeded", key)
		}
	}
}

func TestCallbackRejectsNilFunction(t *testing.T) {
	calls := 0
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(ModuleFunc("Callbacks.", func() StarDict {
		return StarDict{
			"source": MakeStarFn("Return a nil function.", nil, []Return{{Name: "fn", Doc: "Filter."}}, func() (*starlark.Function, error) {
				return nil, nil
			}),
			"save": MakeStarFn("Save callbacks.", []Param{{Name: "fn", Doc: "Filter."}, {Name: "other", Doc: "Second filter.", Optional: true}}, nil, func(*Callback, *Callback) error {
				calls++
				return nil
			}),
		}
	}))))
	for _, call := range []string{"save(source())", "save(check, other=source())"} {
		_, err := rt.LoadScript(&Script{Name: "nil.star", Contents: "def check():\n    pass\n" + call})
		if err == nil || !strings.Contains(err.Error(), "expected function") || calls != 0 {
			t.Errorf("%s: got %v, %d calls, want rejection before entering Go", call, err, calls)
		}
	}
}

func TestCallbackDefault(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	params := []Param{{Name: "fn", Doc: "Filter.", Optional: true, Default: (*Callback)(nil)}}
	save := func(*Callback) error { return nil }
	if _, err := MakeStarFn("Save.", params, nil, save).Params(rt); err != nil {
		t.Fatalf("typed nil default: %v", err)
	}
	// A callback supplied by a Go default would bypass the active file check.
	params[0].Default = &Callback{}
	if _, err := MakeStarFn("Save.", params, nil, save).Params(rt); err == nil {
		t.Fatal("accepted a callback bound outside the current file")
	}
}

func TestCallbackRequiresActiveFile(t *testing.T) {
	var saved []*Callback
	save := func(cb *Callback) error {
		saved = append(saved, cb)
		return nil
	}
	params := []Param{{Name: "fn", Doc: "Function."}}
	rt := callbackRuntime(t, MakeStarFn("Save.", params, nil, save, AllowDuringValidation()))
	script := &Script{Name: "shared.star", Contents: `
def declare():
    save(declare)
declare()
`}
	for _, opt := range []SessionOption{WithValidationSession(), WithMetadataValidationSession()} {
		if _, err := rt.LoadScript(script, opt); err != nil {
			t.Fatal(err)
		}
	}
	blocked := callbackRuntime(t, MakeStarFn("Save.", params, nil, save))
	if _, err := blocked.LoadScript(script, WithMetadataValidationSession()); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("metadata validation allowed unmarked save: %v", err)
	}

	repl := NewREPLSession(rt, func(context.Context, string) (*Script, error) { return script, nil })
	if _, _, err := repl.Execute(nil, `load("shared.star", "declare")`); err != nil {
		t.Fatal(err)
	}
	if len(saved) != 3 || saved[2].owner.name != script.Name {
		t.Fatalf("unexpected registrations from validation and REPL import: %v", saved)
	}
	assertInactive := func(err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "active file evaluation") || len(saved) != 3 {
			t.Errorf("got error %v and %d registrations, want rejection before entering Go", err, len(saved))
		}
	}
	_, _, err := repl.Execute(nil, "declare()")
	assertInactive(err)

	s, err := rt.LoadScript(&Script{Name: "repair.star", Contents: "def run():\n    save(run)\n"})
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.GetGlobal("run")
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Execute(nil, run, &Args{})
	assertInactive(err)

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, callErr := saved[2].Execute(ctx, nil)
		return callErr
	})
	assertInactive(env.GetWorkflowError())
}

func TestCallbackOutlivesLoad(t *testing.T) {
	for _, tc := range []struct {
		name       string
		files      [2]string
		concurrent bool
	}{
		{"forward", [2]string{"repair.star", "inspect.star"}, false},
		{"reverse", [2]string{"inspect.star", "repair.star"}, false},
		{"concurrent", [2]string{"repair.star", "inspect.star"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			captured := make(chan *Callback, 2)
			rt := callbackRuntime(t, MakeStarFn("Save.", []Param{{Name: "fn", Doc: "Filter."}}, nil, func(cb *Callback) error {
				captured <- cb
				return nil
			}))
			// Only the callbacks and the runtime survive these loads. The binding
			// deliberately captures no session or session-specific logger.
			var refs [2]weak.Pointer[Session]
			load := func(i int) {
				s, err := rt.LoadScript(&Script{Name: tc.files[i], Contents: `
def check(value):
    """Check a target.

    Args:
        value: string, An event.
    """
    return value
save(check)
`})
				if err != nil {
					t.Error(err)
					return
				}
				refs[i] = weak.Make(s)
			}
			if tc.concurrent {
				var wg sync.WaitGroup
				wg.Go(func() { load(0) })
				wg.Go(func() { load(1) })
				wg.Wait()
			} else {
				load(0)
				load(1)
			}
			if len(captured) != 2 {
				t.Fatalf("got %d registrations, want 2", len(captured))
			}
			a, b := <-captured, <-captured
			runtime.GC()
			for _, ref := range refs {
				if ref.Value() != nil {
					t.Fatal("callback kept a load session alive")
				}
			}
			if a.owner.name == b.owner.name {
				t.Fatalf("both callbacks registered by %s", a.owner.name)
			}
			for i, cb := range []*Callback{a, b, b, a} {
				cb := cb
				value := fmt.Sprintf("event-%d", i)
				t.Run(value, func(t *testing.T) {
					t.Parallel()
					if cb.owner.name != cb.fn.Position().Filename() || cb.owner.rt != rt {
						t.Fatalf("wrong owner for %s: %v", cb.fn.Position(), cb.owner)
					}
					testCallbackExecution(t, cb, value)
				})
			}
		})
	}
}

func testCallbackExecution(t *testing.T, cb *Callback, value string) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	args := map[string]any{"value": value}
	activity := suite.NewTestActivityEnvironment()
	run := func(ctx context.Context) error {
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		_, err := cb.ExecuteInActivity(stopped, args)
		if !errors.Is(err, context.Canceled) {
			return fmt.Errorf("expected cancellation, got %v", err)
		}
		h, err := cb.ExecuteInActivity(ctx, args)
		if err != nil {
			return err
		}
		if h.Value() != value {
			return fmt.Errorf("activity returned %v, want %q", h.Value(), value)
		}
		return nil
	}
	activity.RegisterActivity(run)
	if _, err := activity.ExecuteActivity(run); err != nil {
		t.Fatal(err)
	}

	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		h, err := cb.Execute(ctx, args)
		if err != nil {
			return err
		}
		if h.Value() != value {
			return fmt.Errorf("workflow returned %v, want %q", h.Value(), value)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// callCounter counts the function calls that ScriptRT reports itself.
type callCounter struct {
	client.MetricsHandler
	calls *int64
}

func (c callCounter) WithTags(map[string]string) client.MetricsHandler { return c }
func (c callCounter) Inc(n int64)                                      { *c.calls += n }
func (c callCounter) Counter(name string) client.MetricsCounter {
	if name != MetricStarlarkFunctionCallsTotal {
		return c.MetricsHandler.Counter(name)
	}
	return c
}

// A run counts its calls with its hooks, so ScriptRT counts a callback only outside a run.
func TestCallbackRunsWithoutTheHooksOfTheCaller(t *testing.T) {
	session, err := NewRuntime(slogt.New(t)).LoadScript(&Script{Name: "child.star", Contents: "def workflow_id():\n    return \"id\"\n"})
	if err != nil {
		t.Fatal(err)
	}
	id, err := session.GetGlobal("workflow_id")
	if err != nil {
		t.Fatal(err)
	}
	wf := &Workflow{Script: "child.star", IDFn: id.(*starlark.Function), rt: session.Runtime()}
	var reported, hooked int64
	var suite testsuite.WorkflowTestSuite
	suite.SetMetricsHandler(callCounter{MetricsHandler: client.MetricsNopHandler, calls: &reported})
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = WithFunctionHooks(ctx, func(workflow.Context, string, starlark.Tuple, []starlark.Tuple, string) error {
			hooked++
			return nil
		})
		_, err := wf.ExecuteIDFn(ctx, nil)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if reported != 1 || hooked != 0 {
		t.Errorf("counted the call %d times and ran %d hooks, want 1 and 0", reported, hooked)
	}
}
