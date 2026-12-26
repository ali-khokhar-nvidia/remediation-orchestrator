// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

var errModuleBug = errors.New("module bug")

type tagKey struct{}

type functionModule struct{}

func (functionModule) Doc() string           { return "Calls script functions." }
func (functionModule) StarTypes() []StarType { return nil }
func (functionModule) Bindings() StarDict {
	return StarDict{
		"retry": MakeStarFn("Call a retry function.",
			[]Param{{Name: "fn", Doc: "The function.", Optional: true, Default: nil}},
			[]Return{{Name: "again", Doc: "Its result."}},
			func(ctx workflow.Context, fn Function) (string, error) {
				if fn == nil {
					return "no function", nil
				}
				again, err := fn(ctx, "node-1")
				return fmt.Sprint(again), err
			}),
		"both": MakeStarFn("Call two functions in coroutines of their own.",
			[]Param{{Name: "fns", Doc: "The functions."}},
			[]Return{{Name: "names", Doc: "Their results."}},
			func(ctx workflow.Context, fns Dict) (string, error) {
				got := make([]string, len(fns))
				wg := workflow.NewWaitGroup(ctx)
				var failed error
				for i, item := range fns {
					fn, ok := item.Value.(Function)
					if !ok {
						got[i] = fmt.Sprintf("%s=%v", item.Key, item.Value)
						continue
					}
					wg.Add(1)
					workflow.Go(ctx, func(ctx workflow.Context) {
						defer wg.Done()
						value, err := fn(ctx)
						if err != nil {
							failed = err
						}
						got[i] = fmt.Sprintf("%s=%v", item.Key, value)
					})
				}
				wg.Wait(ctx)
				return strings.Join(got, " "), failed
			}),
		"change": MakeStarFn("Call a function with two arguments.",
			[]Param{{Name: "fn", Doc: "The function."}},
			[]Return{{Name: "seen", Doc: "Its result."}},
			func(ctx workflow.Context, fn Function) (string, error) {
				seen, err := fn(ctx, "before", "after")
				return fmt.Sprint(seen), err
			}),
		"tagged": MakeStarFn("Call a function with a tag.",
			[]Param{{Name: "tag", Doc: "The tag."}, {Name: "fn", Doc: "The function."}},
			[]Return{{Name: "result", Doc: "Its result."}},
			func(ctx workflow.Context, tag string, fn Function) (string, error) {
				result, err := fn(workflow.WithValue(ctx, tagKey{}, tag))
				text, _ := starlark.AsString(result)
				return text, err
			}),
		"tag": MakeStarFn("Get the tag of the call.", nil,
			[]Return{{Name: "tag", Doc: "The tag."}},
			func(ctx workflow.Context) (string, error) { return fmt.Sprint(ctx.Value(tagKey{})), nil }),
		"boom": MakeStarFn("Panic.", nil, nil, func() error { panic(errModuleBug) }),
		"pause": MakeStarFn("Let the other coroutines run.", nil, nil,
			func(ctx workflow.Context) error { return workflow.Sleep(ctx, 1) }),
	}
}

func TestModuleCallsScriptFunction(t *testing.T) {
	tests := map[string]struct {
		body, want, wantErr string
	}{
		"gets the arguments": {body: `return m.retry(fn = lambda node: node == "node-1")`, want: "True"},
		"must take them":     {body: `return m.change(lambda: "none")`, wantErr: "accepts no arguments (2 given)"},
		"must take them all": {body: `return m.change(lambda after: after)`, wantErr: "accepts 1 positional argument (2 given)"},
		"is optional":        {body: `return m.retry()`, want: "no function"},
		"accepts None":       {body: `return m.retry(fn = None)`, want: "no function"},
		"too many arguments": {body: `return m.retry(fn = lambda a, b: True)`, wantErr: "missing 1 argument (b)"},
		"not a function":     {body: `return m.retry(fn = "yes")`, wantErr: "expected function, got string"},
		"fails":              {body: `return m.retry(fn = lambda node: fail("broken"))`, wantErr: "broken"},
		"any value":          {body: `return m.retry(fn = lambda node: {(node, 1): set([2])})`, want: `{("node-1", 1): set([2])}`},
		"in coroutines, dict in order": {
			body: "def slow():\n        m.pause()\n        return 1\n    return m.both({'z': slow, 'b': 2, 'a': lambda: slow() + 2})",
			want: "z=1 b=2 a=3",
		},
		"value of the call": {
			body: `return " ".join([m.tagged("a", lambda: " ".join([m.tag(), m.tagged("b", m.tag), m.tag()])), m.tag()])`,
			want: "a b a <nil>",
		},
		"value of the call, in coroutines": {
			body: "def slow():\n        m.pause()\n        return m.tag()\n" +
				`    return m.tagged("a", lambda: m.both({"x": lambda: m.tagged("b", slow), "y": lambda: m.tagged("c", slow), "z": slow}))`,
			want: `x="b" y="c" z="a"`,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("m", functionModule{})))
			session, err := rt.LoadScript(&Script{Name: "main.star", Contents: "def main():\n    " + tt.body + "\n"})
			if err != nil {
				t.Fatal(err)
			}
			main, err := session.GetGlobal("main")
			if err != nil {
				t.Fatal(err)
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
				handle, runErr := session.Execute(ctx, main, &Args{})
				if runErr != nil {
					return "", runErr
				}
				return handle.Value().(string), nil
			})
			err = env.GetWorkflowError()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got error %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var got string
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

// runFunctionScript runs body as the main function of a script, in a workflow that logs to the
// returned buffer.
func runFunctionScript(t *testing.T, body string, before FunctionHook, after FunctionReturnHook) (*bytes.Buffer, error) {
	t.Helper()
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("m", functionModule{})))
	session, err := rt.LoadScript(&Script{Name: "main.star", Contents: "def main():\n    " + body + "\n"})
	if err != nil {
		t.Fatal(err)
	}
	main, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(log.NewStructuredLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	env := suite.NewTestWorkflowEnvironment()
	var runErr error
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, runErr = session.Execute(WithFunctionReturnHooks(WithFunctionHooks(ctx, before), after), main, &Args{})
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		return &logs, err
	}
	return &logs, runErr
}

// Temporal panics when a worker cannot continue a run, and retries the task when it gets that
// panic itself.
func TestPanicInCoroutineReachesTemporal(t *testing.T) {
	_, err := runFunctionScript(t, `m.both({"a": lambda: m.boom()})`, nil, nil)
	if panicked := (*temporal.PanicError)(nil); !errors.As(err, &panicked) {
		t.Errorf("got error %v, want Temporal to get the panic", err)
	}
}

func TestFunctionInCoroutineRunsUnderTheHooks(t *testing.T) {
	var called, returned []string
	_, err := runFunctionScript(t, `m.both({"a": lambda: m.pause()})`,
		func(_ workflow.Context, name string, _ starlark.Tuple, _ []starlark.Tuple, _ string) error {
			called = append(called, name)
			return nil
		},
		func(_ workflow.Context, name string, _ starlark.Value, _ error) { returned = append(returned, name) })
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"main", "m.both", "lambda", "m.pause"}; !slices.Equal(called, want) {
		t.Errorf("called = %q, want %q", called, want)
	}
	if want := []string{"m.pause", "lambda", "m.both", "main"}; !slices.Equal(returned, want) {
		t.Errorf("returned = %q, want %q", returned, want)
	}
}

// Traces find the function that made a call by the context of the two.
func TestFunctionKeepsTheContextOfTheCall(t *testing.T) {
	contexts := map[string]workflow.Context{}
	_, err := runFunctionScript(t, `m.retry(fn = lambda node: m.tag())`,
		func(ctx workflow.Context, name string, _ starlark.Tuple, _ []starlark.Tuple, _ string) error {
			contexts[name] = ctx
			return nil
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if contexts["m.tag"] == nil || contexts["m.tag"] != contexts["m.retry"] {
		t.Errorf("m.tag has the context %v, m.retry has %v, want the same", contexts["m.tag"], contexts["m.retry"])
	}
}

func TestREPLKnowsPrintBeforeACommand(t *testing.T) {
	repl := NewREPLSession(NewRuntimeWithModules(slogt.New(t), NewModules()), nil)
	repl.Reset()
	if names := repl.GetGlobalNames(); !slices.Contains(names, "print") {
		t.Errorf("names = %q, want print too", names)
	}
}

// recordingModule has a print that shows the text in the workflow's history.
type recordingModule struct{ recorded []string }

func (*recordingModule) Doc() string { return "Records prints." }
func (m *recordingModule) Bindings() StarDict {
	return StarDict{"print": MakeStarFn("Record a text.", []Param{{Name: "text", Doc: "The text."}}, nil,
		func(_ workflow.Context, text string) error { m.recorded = append(m.recorded, text); return nil })}
}

type takesFunction struct {
	fn       any
	defaults any
}

func (takesFunction) Doc() string           { return "Takes a function." }
func (takesFunction) StarTypes() []StarType { return nil }
func (m takesFunction) Bindings() StarDict {
	return StarDict{"take": MakeStarFn("Take a function.", []Param{{Name: "fn", Doc: "The function.", Optional: m.defaults != nil, Default: m.defaults}}, nil, m.fn)}
}

// fieldFunction is a value that takes its function from a field, which is empty in the registered type.
type fieldFunction[F any] struct{ fn F }

func (v *fieldFunction[F]) Attrs() StarDict {
	return StarDict{"stop": MakeStarFn("Stop the script.", nil, nil, v.fn)}
}

// Startup also looks at the functions of the types that a module registers.
func TestFunctionOfAValueIsChecked(t *testing.T) {
	for name, tt := range map[string]struct {
		value any
		want  string
	}{
		"thread":       {&fieldFunction[func(*starlark.Thread) error]{fn: func(*starlark.Thread) error { return nil }}, "only ScriptRT uses *starlark.Thread"},
		"empty thread": {&fieldFunction[func(*starlark.Thread) error]{}, "only ScriptRT uses *starlark.Thread"},
		"empty":        {value: &fieldFunction[func(workflow.Context) error]{}},
	} {
		t.Run(name, func(t *testing.T) {
			module := ModuleFunc("Has a type.", func() StarDict { return StarDict{} }, MakeStarTypeWithName("A value.", tt.value, "m.Value"))
			err := NewRuntime(slogt.New(t)).LoadModules(NewModules(WithModule("m", module)))
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Errorf("LoadModules() = %v, want %q", err, tt.want)
			}
		})
	}
}

// ScriptRT hands a script's function over as a Go function of this one type.
func TestScriptFunctionParamTypes(t *testing.T) {
	for name, tt := range map[string]struct {
		fn   any
		want string
	}{
		"function":            {fn: func(workflow.Context, Function) error { return nil }},
		"function or value":   {fn: func(workflow.Context, FuncOrValue) error { return nil }},
		"dict":                {fn: func(workflow.Context, Dict) error { return nil }},
		"other function type": {func(func(workflow.Context) error) error { return nil }, "unknown"},
		"Starlark callable":   {func(workflow.Context, starlark.Callable) error { return nil }, "unknown"},
	} {
		t.Run(name, func(t *testing.T) {
			err := NewRuntime(slogt.New(t)).LoadModules(NewModules(WithModule("m", takesFunction{fn: tt.fn})))
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Errorf("LoadModules() = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestScriptFunctionDefault(t *testing.T) {
	err := NewRuntime(slogt.New(t)).LoadModules(NewModules(WithModule("m", takesFunction{
		fn:       func(workflow.Context, Function) error { return nil },
		defaults: Function(func(workflow.Context, ...any) (starlark.Value, error) { return nil, nil }),
	})))
	if want := "function param fn can only default to nil"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("LoadModules() = %v, want %q", err, want)
	}
}

func TestScriptFunctionBelongsToOneWorkflowRun(t *testing.T) {
	var kept Function
	var keptCtx workflow.Context
	module := ModuleFunc("Keeps a function.", func() StarDict {
		return StarDict{"keep": MakeStarFn("Keep a function.", []Param{{Name: "fn", Doc: "The function."}}, nil,
			func(ctx workflow.Context, fn Function) error {
				kept, keptCtx = fn, ctx
				return nil
			})}
	})
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("m", module)))
	session, err := rt.LoadScript(&Script{Name: "main.star", Contents: "def answer():\n    return 42\ndef main():\n    m.keep(answer)\n"})
	if err != nil {
		t.Fatal(err)
	}
	main, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}
	const want = "function answer can only be called in the run that passed it"
	run := func(id string, fn func(workflow.Context) error) {
		t.Helper()
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: id})
		env.ExecuteWorkflow(fn)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
	}
	run("first", func(ctx workflow.Context) error {
		if _, err := session.Execute(WithRun(ctx, Run{ClusterID: "c"}), main, &Args{}); err != nil {
			return err
		}
		if got, err := kept(keptCtx); err != nil || fmt.Sprint(got) != "42" {
			t.Errorf("in its own run: got %v, %v", got, err)
		}
		if _, err := kept(WithRun(keptCtx, RunOf(keptCtx))); err == nil || err.Error() != want {
			t.Errorf("with a run that the module made up: got %v, want %q", err, want)
		}
		if _, err := kept(nil); err == nil || err.Error() != want { //nolint:staticcheck // A module's mistake must not panic.
			t.Errorf("without a context: got %v, want %q", err, want)
		}
		return nil
	})
	first := kept
	run("second", func(ctx workflow.Context) error {
		if _, err := session.Execute(ctx, main, &Args{}); err != nil {
			return err
		}
		if _, err := first(keptCtx); err == nil || err.Error() != want {
			t.Errorf("in another run: got %v, want %q", err, want)
		}
		return nil
	})
}

// passingModule keeps a function that one REPL command passes until another command calls it.
type passingModule struct {
	kept Function
	// id is the workflow_id function that "start" runs.
	id *Workflow
}

func (*passingModule) Doc() string { return "Keeps a function." }
func (m *passingModule) Bindings() StarDict {
	return StarDict{
		"keep": MakeStarFn("Keep a function.", []Param{{Name: "fn", Doc: "The function."}}, nil,
			func(_ workflow.Context, fn Function) error { m.kept = fn; return nil }),
		"call": MakeStarFn("Call it in a coroutine of its own.", nil, nil, func(ctx workflow.Context) error {
			future, done := workflow.NewFuture(ctx)
			workflow.Go(ctx, func(ctx workflow.Context) {
				_, err := m.kept(ctx)
				done.SetError(err)
			})
			return future.Get(ctx, nil)
		}),
		"start": MakeStarFn("Compute the ID of a new run.", nil, nil, func(ctx workflow.Context) error {
			_, err := m.id.ExecuteIDFn(ctx, nil)
			return err
		}),
	}
}

// A function keeps the hooks of the command that passed it, whoever calls it. What it prints goes to the
// command that is running. Neither may depend on a workflow_id function in between, which has no hooks.
func TestPassedFunctionKeepsItsHooks(t *testing.T) {
	history, m := &recordingModule{}, &passingModule{}
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(history), WithModule("m", m)))
	child, err := rt.LoadScript(&Script{Name: "child.star", Contents: "def workflow_id():\n    m.call()\n    return \"id\"\n"})
	if err != nil {
		t.Fatal(err)
	}
	id, err := child.GetGlobal("workflow_id")
	if err != nil {
		t.Fatal(err)
	}
	m.id = &Workflow{Script: "child.star", IDFn: id.(*starlark.Function), rt: rt}
	helper := func(_ context.Context, name string) (*Script, error) {
		return &Script{Name: name, Contents: "def say():\n    print(\"kept\")\n"}, nil
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		repl := NewREPLSession(rt, helper)
		var called []string
		run := func(command, code, want string) {
			_, output, err := repl.Execute(WithFunctionHooks(ctx, func(_ workflow.Context, name string, _ starlark.Tuple, _ []starlark.Tuple, _ string) error {
				called = append(called, command+" "+name)
				return nil
			}), code)
			if err != nil || output != want {
				t.Errorf("%s: output %q, error %v, want output %q", code, output, err, want)
			}
		}
		run("load", `load("helper.star", "say")`, "")
		run("keep", "m.keep(say)", "None")
		run("call", "m.call()", "kept\n")
		run("start", "m.start()", "kept\n")
		want := []string{"keep <expr>", "keep m.keep", "call <expr>", "call m.call", "keep say", "keep print", "start <expr>", "start m.start", "keep say", "keep print"}
		if called = slices.DeleteFunc(called, func(call string) bool { return strings.HasPrefix(call, "load ") }); !slices.Equal(called, want) {
			t.Errorf("called = %q, want %q", called, want)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if len(history.recorded) > 0 {
		t.Errorf("recorded = %q, want nothing, because the REPL shows it", history.recorded)
	}
}
