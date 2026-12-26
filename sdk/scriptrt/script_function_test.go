// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"bytes"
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
				handle, runErr := session.Execute(main, &Args{}, WithTemporalThreadModifier(ctx))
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
func runFunctionScript(t *testing.T, body string, modifiers ...ThreadModifier) (*bytes.Buffer, error) {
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
		_, runErr = session.Execute(main, &Args{}, append(modifiers, WithTemporalThreadModifier(ctx))...)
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
	_, err := runFunctionScript(t, `m.both({"a": lambda: m.boom()})`)
	if panicked := (*temporal.PanicError)(nil); !errors.As(err, &panicked) {
		t.Errorf("got error %v, want Temporal to get the panic", err)
	}
}

func TestFunctionInCoroutineRunsUnderTheHooks(t *testing.T) {
	var called, returned []string
	_, err := runFunctionScript(t, `m.both({"a": lambda: m.pause()})`,
		WithFunctionHooks(func(name string, _ *starlark.Thread, _ starlark.Tuple, _ []starlark.Tuple, _ string) error {
			called = append(called, name)
			return nil
		}),
		WithFunctionReturnHooks(func(name string, _ *starlark.Thread, _ starlark.Value, _ error) {
			returned = append(returned, name)
		}))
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

func TestREPLKnowsPrintBeforeACommand(t *testing.T) {
	repl := NewREPLSession(NewRuntimeWithModules(slogt.New(t), NewModules()), nil)
	repl.Reset()
	if names := repl.GetGlobalNames(); !slices.Contains(names, "print") {
		t.Errorf("names = %q, want print too", names)
	}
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

// A script function has one Go type, so any other function type stops startup.
func TestScriptFunctionParamTypes(t *testing.T) {
	for name, tt := range map[string]struct {
		fn   any
		want string
	}{
		"function":            {fn: func(workflow.Context, Function) error { return nil }},
		"function or value":   {fn: func(workflow.Context, FuncOrValue) error { return nil }},
		"dict":                {fn: func(workflow.Context, Dict) error { return nil }},
		"other function type": {func(func(workflow.Context) error) error { return nil }, "unknown"},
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
	module := ModuleFunc("Keeps a function.", func() StarDict {
		return StarDict{"keep": MakeStarFn("Keep a function.", []Param{{Name: "fn", Doc: "The function."}}, nil,
			func(_ workflow.Context, fn Function) error {
				kept = fn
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
	const want = "function answer can only be called in the workflow run that passed it"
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
		if _, err := session.Execute(main, &Args{}, WithTemporalThreadModifier(ctx)); err != nil {
			return err
		}
		if got, err := kept(ctx); err != nil || fmt.Sprint(got) != "42" {
			t.Errorf("in its own run: got %v, %v", got, err)
		}
		if _, err := kept(nil); err == nil || err.Error() != want { //nolint:staticcheck // A module's mistake must not panic.
			t.Errorf("without a context: got %v, want %q", err, want)
		}
		return nil
	})
	run("second", func(ctx workflow.Context) error {
		if _, err := kept(ctx); err == nil || err.Error() != want {
			t.Errorf("in another run: got %v, want %q", err, want)
		}
		return nil
	})
}
