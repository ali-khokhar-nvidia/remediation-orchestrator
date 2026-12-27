// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const replayScript = `
def main():
    """Use every pattern that calls a function of the script."""
    spawned = patterns.spawn(lambda p: step("spawned"))
    return patterns.sequence("replay", {
        "first": lambda p: patterns.switch("", lambda p: p.scenario, {"replay": lambda p: step("second")}),
        "second": lambda p: patterns.select("", {
            spawned: lambda p: step("got " + p.value),
            patterns.timeout("1h"): "late",
        }),
        "got spawned": lambda p: patterns.wait("", patterns.spawn(lambda p: step("third"))),
        "third": lambda p: ",".join(sorted(patterns.pool("pool", ["a", "b", "c"], lambda item: patterns.spawn(lambda p: step(item)), concurrency = 2))),
    }, start = "first")
`

// scriptWorkflow runs the script's main. Each step is an activity that returns its name.
func scriptWorkflow(t *testing.T, script string) func(workflow.Context) (any, error) {
	t.Helper()
	step := scriptrt.MakeStarFn("Run a step.",
		[]scriptrt.Param{{Name: "name", Doc: "The step."}}, []scriptrt.Return{{Name: "name", Doc: "The step."}},
		func(ctx workflow.Context, name string) (string, error) {
			ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
			var ran string
			if err := workflow.ExecuteActivity(ctx, "step", name).Get(ctx, &ran); err != nil {
				return "", err
			}
			// Temporal doesn't compare the arguments of an activity with those of the recorded run.
			if ran != name {
				return "", fmt.Errorf("step %q got the result of step %q", name, ran)
			}
			return name, nil
		})
	pause := scriptrt.MakeStarFn("Pause.",
		[]scriptrt.Param{{Name: "seconds", Doc: "How long."}}, []scriptrt.Return{},
		func(ctx workflow.Context, seconds int) error {
			return workflow.Sleep(ctx, time.Duration(seconds)*time.Second)
		})
	crash := scriptrt.MakeStarFn("Panic.", []scriptrt.Param{}, []scriptrt.Return{},
		func(workflow.Context) error { panic("crash") })
	both := scriptrt.MakeStarFn("Call a function twice, each in a coroutine that the module starts itself.",
		[]scriptrt.Param{{Name: "fn", Doc: "The function."}}, []scriptrt.Return{{Name: "got", Doc: "What it returned."}},
		func(ctx workflow.Context, fn scriptrt.Function) (string, error) {
			got, errs := make([]string, 2), make([]error, 2)
			wg := workflow.NewWaitGroup(ctx)
			for i, name := range []string{"A", "B"} {
				wg.Add(1)
				workflow.Go(ctx, func(ctx workflow.Context) {
					defer wg.Done()
					value, err := fn(ctx, name)
					got[i], errs[i] = strings.Trim(fmt.Sprint(value), `"`), err
				})
			}
			wg.Wait(ctx)
			return strings.Join(got, ","), errors.Join(errs...)
		})
	wait := scriptrt.MakeStarFn("Wait for a spawned function from Go.",
		[]scriptrt.Param{{Name: "source", Doc: "The spawned function."}}, []scriptrt.Return{{Name: "got", Doc: "What it returned."}},
		func(ctx workflow.Context, source *SpawnEventSource) (any, error) {
			return Wait(ctx, "wait in Go", source).Value(ctx, nil)
		})
	handle := scriptrt.MakeStarFn("Call a function in a handler of a sequence that the module makes.",
		[]scriptrt.Param{{Name: "fn", Doc: "The function."}}, []scriptrt.Return{{Name: "got", Doc: "What it returned."}},
		func(ctx workflow.Context, fn scriptrt.Function) (any, error) {
			handler := ExpressionFunc(func(ctx workflow.Context, _ *Precursor) (any, error) { return callFunction(ctx, fn, nil) })
			return Sequence(ctx, []*Conditional{{When: NewConstant(nil), Then: handler}}, nil, &Options{Scenario: "sequence in Go"}).Value(ctx, nil)
		})
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithModule("patterns", New()),
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("Steps.", func() scriptrt.StarDict {
			return scriptrt.StarDict{"step": step, "pause": pause, "crash": crash, "both": both, "wait": wait, "handle": handle}
		})),
	))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "replay.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}
	main, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}
	return func(ctx workflow.Context) (any, error) {
		ctx = scriptrt.WithRun(ctx, scriptrt.Run{})
		handle, err := session.Execute(ctx, main, &scriptrt.Args{})
		if err != nil {
			return nil, err
		}
		return handle.Value(), nil
	}
}

// scriptCallsHistory is a run of replayScript, recorded on a Temporal server while
// this module still held the runtime to call the script's functions itself.
//
//go:embed testdata/script_calls_history.json
var scriptCallsHistory []byte

func TestScriptCallsReplay(t *testing.T) {
	history, err := temporalclient.HistoryFromJSON(bytes.NewReader(scriptCallsHistory), temporalclient.HistoryJSONOptions{})
	if err != nil {
		t.Fatal(err)
	}
	run := scriptWorkflow(t, replayScript)
	var got any // Temporal compares the commands of a replay, but not its result.
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) (result any, err error) {
		got, err = run(ctx)
		return got, err
	}, workflow.RegisterOptions{Name: "replay"})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
		t.Fatal(err)
	}
	if got != "a,b,c" {
		t.Errorf("result = %v, want a,b,c", got)
	}
}

// Temporal drops a waiting run from memory by ending its goroutines. The workflow must not
// go on then, as if the script had failed.
func TestDroppedRunStopsInPool(t *testing.T) {
	// The pool waits for its first two items at event 38.
	history, err := temporalclient.HistoryFromJSON(bytes.NewReader(scriptCallsHistory), temporalclient.HistoryJSONOptions{LastEventID: 38})
	if err != nil {
		t.Fatal(err)
	}
	run := scriptWorkflow(t, replayScript)
	ended, wentOn := make(chan struct{}), false
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) (result any, err error) {
		defer close(ended)
		result, err = run(ctx)
		wentOn = true
		return result, err
	}, workflow.RegisterOptions{Name: "replay"})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
		t.Fatal(err)
	}
	<-ended // The replay drops the run when it is over, and doesn't wait for that.
	if wentOn {
		t.Error("the workflow went on")
	}
}

// The workflow goes on after a panic, for example with on_failure. The items of the pool must
// not run next to that.
func TestPanicStopsPool(t *testing.T) {
	run := scriptWorkflow(t, `
def slow(p):
    pause(1)
    return step("went on")

def handle(item):
    if item == "crash":
        crash()
    return patterns.spawn(slow if item == "slow" else lambda p: item)

def main():
    return list(patterns.pool("pool", ["slow", "quick", "crash"], handle, concurrency = 2))
`)
	wentOn := false
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(name string) (string, error) {
		wentOn = true
		return name, nil
	}, activity.RegisterOptions{Name: "step"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if _, err := run(ctx); err == nil || !strings.Contains(err.Error(), "crash") {
			return fmt.Errorf("script error = %v, want the panic", err)
		}
		return workflow.Sleep(ctx, time.Minute)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if wentOn {
		t.Error("an item of the pool went on after the panic")
	}
}

// Each of the two functions waits while the other runs, and then names no scenario itself.
const scenarioScript = `
def nested(seconds):
    pause(seconds)
    return patterns.sequence("", {None: lambda p: p.scenario})

def task(name):
    return patterns.spawn(lambda p: patterns.sequence(name, {None: lambda p: nested(1 if name == "A" else 2)}))

def main():
    """Return the scenario that each function got."""
    return ",".join(list(patterns.pool("group", ["A", "B"], task)))
`

// The pool starts "c" while the loop runs a scenario of its own.
const poolLoopScript = `
def task(name):
    return patterns.spawn(lambda p: name + "=" + patterns.sequence("", {None: lambda p: p.scenario}))

def slow(p):
    pause(1)
    return "done"

def outer(p):
    got = []
    for scenario in patterns.pool("pool", ["a", "b", "c"], task, concurrency = 2):
        got.append(scenario)
        patterns.sequence("loop", {None: slow})
    return ",".join(got)

def main():
    """Return the scenario that each function got."""
    return patterns.sequence("outer", {None: outer})
`

// The pool is made in one scenario and used in another. Its functions belong to the first.
const storedPoolScript = `
def task(i):
    direct = patterns.sequence("", {None: lambda p: p.scenario})
    return patterns.spawn(lambda p: direct + "/" + patterns.sequence("", {None: lambda p: p.scenario}))

def main():
    """Return the scenario that the function and its spawned function got."""
    stored = []
    patterns.sequence("made", {None: lambda p: [stored.append(patterns.pool("items", [1], task)), "done"][-1]})
    return patterns.sequence("used", {None: lambda p: list(stored[0])[0]})
`

// The module starts the two coroutines itself, inside a scenario and outside one.
const moduleCoroutinesScript = `
def nested(name):
    pause(1 if name == "A" else 2)
    return patterns.sequence("", {None: lambda p: p.scenario})

def task(name):
    return patterns.sequence(name, {None: lambda p: nested(name)})

def main():
    """Return the scenario that each function got."""
    return both(task) + "/" + patterns.sequence("outer", {None: lambda p: both(nested)})
`

func TestSpawnedFunctionsKeepTheirScenario(t *testing.T) {
	for want, script := range map[string]string{
		"A,B":                     scenarioScript,
		"a=outer,b=outer,c=outer": poolLoopScript,
		"made/made":               storedPoolScript,
		"A,B/outer,outer":         moduleCoroutinesScript,
	} {
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(scriptWorkflow(t, script))
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
		var got string
		if err := env.GetWorkflowResult(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("scenarios = %q, want %q", got, want)
		}
	}
}

func TestFunctionResults(t *testing.T) {
	for name, tt := range map[string]struct{ script, want string }{
		"a start function changes its parent": {`
def change(p):
    p.metadata.set("key", "changed")
    return "seen"

def outer(p):
    patterns.sequence("inner", {"seen": "done"}, start = change)
    return p.metadata.value("key")

def main():
    return patterns.sequence("outer", {None: outer})
`, "changed"},
		"a function that reads its own pool gets nothing": {`
def main():
    pools = []
    read = lambda i: i + len(list(pools[0]))
    results = []
    for handle in [read, lambda i: patterns.spawn(lambda p: read(i))]:
        pools = [patterns.pool("pool", [1, 2], handle, concurrency = 1)]
        results.append(list(pools[0]))
    return str(results)
`, "[[1, 2], [1, 2]]"},
		"a loop that waits keeps its pool": {`
def main():
    pools = []
    def work(p):
        patterns.wait("work", patterns.timeout("1s"))
        return 2 + len(list(pools[0]))
    pools.append(patterns.pool("pool", [1, 2], lambda i: i if i == 1 else patterns.spawn(work)))
    results = []
    for result in pools[0]:
        patterns.wait("pause", patterns.timeout("5s"))
        results.append(result)
    return str(results)
`, "[1, 2]"},
		"a module that waits in Go keeps the parent": {`
def main():
    spawned = patterns.spawn(lambda p: patterns.sequence("", {None: lambda p: p.scenario}))
    return patterns.sequence("outer", {None: lambda p: wait(spawned)})
`, "outer"},
		"a handler in Go is the parent": {`
def main():
    return patterns.sequence("outer", {None: lambda p: handle(lambda p: patterns.sequence("", {None: lambda p: p.scenario}))})
`, "sequence in Go"},
		"a pool item reaches the function unchanged": {`
def main():
    return str(list(patterns.pool("pool", [ok(7)], lambda item: item.unwrap())))
`, "[7]"},
		"a result in what a function returns stays a result": {`
def main():
    items = patterns.pool("pool", [1, 2], lambda i: {"result": ok(i)}, concurrency = 1)
    switched = patterns.switch("switch", 1, {1: lambda p: err("down")})
    return str([i["result"].value for i in items] + [switched.error])
`, `[1, 2, "down"]`},
		"a pool stays in its coroutine": {`
def main():
    pool = patterns.wait("wait", patterns.spawn(lambda p: patterns.pool("pool", [1], lambda i: i)))
    return type(pool)
`, "string"},
	} {
		t.Run(name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(scriptWorkflow(t, tt.script))
			var got string
			if err := errors.Join(env.GetWorkflowError(), env.GetWorkflowResult(&got)); err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("result = %q, want %q", got, tt.want)
			}
		})
	}
}
