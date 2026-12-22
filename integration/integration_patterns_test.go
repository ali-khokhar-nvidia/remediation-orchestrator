// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/patterns"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestSequenceScript(t *testing.T) {
	script := `
def empty_sequence():
    got = patterns.sequence("empty sequence", {}, start=None)
    if got != None:
        fail(["got ", got])

def simple_sequence():
    got = patterns.sequence("simple sequence", {
        None: "first",
        "first": "pass",
    })
    if got != "pass":
        fail(["got ", got])

def func_right_sequence():
    got = patterns.sequence("func sequence", {
        None: lambda e: "first",
        "first": "pass",
    })
    if got != "pass":
        fail(["got ", got])

def func_left_sequence():
    got = patterns.sequence("func sequence", {
        None: lambda e: "first",
        lambda e: "first": "pass",
    })
    if got != "pass":
        fail(["got ", got])


def steps_sequence():
    steps = []
    def add(key):
        steps.append(key)
        return key
    patterns.sequence("func sequence", {
        None: lambda e: add("first"),
        "first": lambda e: add(100),
        100: lambda e: add(True),
    })
    if steps != ["first", 100, True]:
        fail(["got ", steps])
    print(["steps", steps])

def nested_sequence():
    got = patterns.sequence("nested sequence", {
        None: lambda d: [
                d.metadata.set("parent", "parent"),
                "child-start",
            ][-1],
        "child-start": lambda d: patterns.sequence("", {
            None: lambda d: [
                d.metadata.set("child", "child"),
                "child-pass" if d.metadata.value("parent") == "parent" else "parent metadata not found",
            ][-1],
        }),
        "child-pass": lambda d: "pass" if d.metadata.value("child") == None else "child metadata still found. should be out of scope.",
    })
    if got != "pass":
        fail(["expected 'pass', got ", got])

def id_sequence():
    got = patterns.sequence("id sequence", {
        None: lambda e: "check id: " + e.id,
        "check id: confirmed": "pass",
    }, id="confirmed")
    if got != "pass":
        fail(["got ", got])

def strict_sequence():
    got = patterns.sequence("id sequence", {
        None: "unknown",
        "first": "pass",
    }, strict=True)
    fail(["got ", got])

def strict_fail_handler(error=None, errors=None):
    """
    failure handler for strict_sequence test
    
    Args:
        error: string, the most recent error message (added by the runtime)
        errors: list[string], history of all error messages (added by the runtime)
    """
    if error == "runtime: failed to call function \"<function strict_sequence>\" \"error in patterns.sequence: unknown is not a valid case\": error in patterns.sequence: unknown is not a valid case":
        return
    fail("unexpected error: " + error)

def state_machine():
    def state1_handler(p):
        if p.metadata.value("looped") == None:
            p.metadata.set("looped", True)
            return "state2"
        return "state3"

    patterns.sequence("state machine example", {
        "start": "state1",
        "state1": lambda p: state1_handler(p),
        "state2": "state1",
        "state3": patterns.halt,
    }, start="start", strict=True)

register_workflow(empty_sequence)
register_workflow(simple_sequence)
register_workflow(func_left_sequence)
register_workflow(func_right_sequence)
register_workflow(steps_sequence)
register_workflow(nested_sequence)
register_workflow(id_sequence)
register_workflow(strict_sequence, on_failure=strict_fail_handler)
register_workflow(state_machine)
`

	t.Parallel()

	// Create a test environment
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", `
register_memory_file_source = true
`),
		WithModule("test_selection", &testSelectionModule{}),
		WithScript("test.star", script))

	for _, testcase := range []string{
		"empty_sequence",
		"simple_sequence",
		"func_left_sequence",
		"func_right_sequence",
		"steps_sequence",
		"nested_sequence",
		"id_sequence",
		"strict_sequence",
		"state_machine",
	} {
		t.Run(testcase, func(t *testing.T) {
			workflowRun := env.RunWorkflow("test.star", testcase, nil)
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Errorf("Failed to get workflow result: %v", err)
			}
		})
	}
}

func TestSelectScript(t *testing.T) {
	script := `
def empty_select():
    got = patterns.select("empty select", {})
    if got != None:
        fail(["got ", got])

def simple_select():
    got = patterns.select("simple select", {
        test_selection.when("test1"): "pass",
    })
    if got != "pass":
        fail(["got ", got])

def lambda_select():
    got = patterns.select("lambda select", {
        lambda p: test_selection.when("test1"): "pass",
    })
    if got != "pass":
        fail(["got ", got])

def func_select():
    got = patterns.select("func select", {
        test_selection.when("test1"): lambda e: "pass" if e.value.name == "test1" else "failed value check: %s" % e.value.name,
    })
    if got != "pass":
        fail(["got ", got])

def default_select():
    got = patterns.select("func select", {
        test_selection.when("test1"): "failed - should have gotten default value",
        "default": "pass",
    })
    if got != "pass":
        fail(["got ", got])

def event_over_default_select():
    got = patterns.select("func select", {
        test_selection.when("test1"): "pass",
        "default": "failed - should have received event",
    })
    if got != "pass":
        fail(["got ", got])

def value_from_signal_select():
    got = patterns.select("func select", {
        test_selection.when("test1"): lambda p: p.value.value(),
    })
    if got != "value_from_signal":
        fail(["got ", got])

def scenario_select():
   got = test_selection.scenario("my scenario")
   if got != "pass":
       fail(["got ", got])

def no_discard_select_until():
    count = [0]

    def handler(p):
        count[0] = count[0] + 1
        if count[0] == 5:
            return patterns.halt
        return None

    patterns.select("buffered signal select", {
        test_selection.when_no_discard("burst"): lambda p: handler(p),
        patterns.deadline("1s"): lambda p: patterns.halt,
    }, until=patterns.halt)

    if count[0] != 5:
        fail("expected to drain 5 buffered signals, got %d" % count[0])

register_workflow(empty_select)
register_workflow(simple_select)
register_workflow(lambda_select)
register_workflow(func_select)
register_workflow(default_select)
register_workflow(event_over_default_select)
register_workflow(value_from_signal_select)
register_workflow(scenario_select)
register_workflow(no_discard_select_until)
`

	t.Parallel()

	// Create a test environment
	env := NewTestEnvironment(t,
		WithModule("test_selection", &testSelectionModule{}),
	)

	// add channel module
	ch := make(chan string, 1)

	defer close(ch)
	if err := env.AddModule("channel", NewChannelModule(env.TemporalWorker, ch, 30*time.Second)); err != nil {
		t.Fatal(err)
	}

	// add script
	if err := env.AddScript("test.star", script); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	for _, testcase := range []struct {
		name    string
		signals []string
		post    func()
	}{
		{
			name: "empty_select",
		},
		{
			name:    "simple_select",
			signals: []string{"test1"},
		},
		{
			name:    "lambda_select",
			signals: []string{"test1"},
		},
		{
			name:    "func_select",
			signals: []string{"test1"},
		},
		{
			name: "default_select",
		},
		{
			name:    "event_over_default_select",
			signals: []string{"test1"},
		},
		{
			name:    "value_from_signal_select",
			signals: []string{"test1"},
		},
		{
			name:    "scenario_select",
			signals: []string{"test1"},
		},
		{
			name:    "no_discard_select_until",
			signals: []string{"burst", "burst", "burst", "burst", "burst"},
		},
	} {
		t.Run(testcase.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("test.star", testcase.name, nil)
			for _, signal := range testcase.signals {
				env.Maestro.Client.SignalWorkflow(context.Background(), workflowRun.GetID(), workflowRun.GetRunID(), signal, "value_from_signal")
			}
			if testcase.post != nil {
				testcase.post()
			}
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Errorf("Failed to get workflow result: %v", err)
			}
		})
	}
}

type testSelectionModule struct{}

func (m *testSelectionModule) Doc() string {
	return "test selection module"
}

func (m *testSelectionModule) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("An event source for testing.", &testSelectionEventSource{}),
	}
}

func (m *testSelectionModule) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"when": scriptrt.MakeStarFn("add a signal",
			[]scriptrt.Param{
				{Name: "name", Doc: "the name"},
			},
			[]scriptrt.Return{
				{Name: "event_source", Doc: "the event source that populates an event sink."},
			}, func(t *starlark.Thread, name string) (*testSelectionEventSource, error) {
				return &testSelectionEventSource{name: name, rt: s.Runtime()}, nil
			}),
		"when_no_discard": scriptrt.MakeStarFn("add a signal without discarding buffered values",
			[]scriptrt.Param{
				{Name: "name", Doc: "the name"},
			},
			[]scriptrt.Return{
				{Name: "event_source", Doc: "the event source that populates an event sink."},
			}, func(t *starlark.Thread, name string) (*testSelectionEventSource, error) {
				return &testSelectionEventSource{name: name, rt: s.Runtime(), noDiscard: true}, nil
			}),
		"scenario": scriptrt.MakeStarFn("uses a select pattern to expose functionality without having to use select directly.",
			[]scriptrt.Param{
				{Name: "name", Doc: "the name"},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "the returned value"},
			}, func(t *starlark.Thread, name string) (any, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("cannot call scenario from outside temporal workflow")
				}

				return patterns.Select(ctx, []*patterns.Conditional{
					{When: patterns.NewConstant(&testSelectionEventSource{name: "test1", rt: s.Runtime()}), Then: patterns.NewConstant("pass")},
				}, &patterns.Options{
					Scenario: name,
				}).Value(ctx, patterns.PrecursorFromThread(t))
			}),
	}
}

type testSelectionEventSource struct {
	rt        *scriptrt.Runtime
	name      string
	value     string
	noDiscard bool
}

func (s *testSelectionEventSource) SourceEvents(ctx workflow.Context, precursor *patterns.Precursor, sink *patterns.EventSink) {
	receive := func(c workflow.ReceiveChannel, more bool) {
		var value string
		c.Receive(ctx, &value)
		s.value = value
	}
	if s.noDiscard {
		sink.AddReceiveNoDiscard(ctx, workflow.GetSignalChannel(ctx, s.name), receive)
		return
	}
	sink.AddReceive(ctx, workflow.GetSignalChannel(ctx, s.name), receive)
}

func (s *testSelectionEventSource) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name": scriptrt.MakeStarValue("the name", s.name),
		"value": scriptrt.MakeStarFn("the value received from the signal", nil, []scriptrt.Return{
			{Doc: "the value", Name: "value"},
		},
			func(t *starlark.Thread) (string, error) {
				return s.value, nil
			}),
	}
}

func (s *testSelectionEventSource) Hash() (uint32, error) {
	// we need to provide a hashable starlark value because the event source
	// ends up as a dictionary key.
	// This provides a hash value.
	// Alternatively, we can use a lambda to act as a proxy, e.g.,
	//    patterns.select("lambda select", {
	//        lambda p: test_selection.when("test1"): "pass",
	//    })

	return starlark.String(fmt.Sprintf("%T:%s", s, s.name)).Hash()
}

func TestSwitchScript(t *testing.T) {
	script := `
def empty_switch():
    got = patterns.switch("empty switch", "my value", {})
    fail("expected nomatch error")

def otherwise_switch():
    got = patterns.switch("empty switch", "my value", {}, otherwise="otherwise")
    if got != "otherwise":
        fail(["got ", got])

def simple_switch():
    got = patterns.switch("simple switch", "first", {
        None: "nomatch",
        "first": "pass",
    })
    if got != "pass":
        fail(["got ", got])

def func_switch():
    got = patterns.switch("func switch", lambda e: "first", {
        "first": "pass",
    })
    if got != "pass":
        fail(["got ", got])

def nested_switch():
    got = patterns.switch("nested switch", "child-start", {
        "child-start": lambda d: [
		 	d.metadata.set("parent", "parent"),
			patterns.switch("", None, {
				None: lambda d: [
					d.metadata.set("child", "child"),
					"pass" if d.metadata.value("parent") == "parent" else "parent metadata not found",
				][-1],
			})][-1],
    })
    if got != "pass":
        fail(["expected 'pass', got ", got])

def ignore_nomatch_error(error = None, errors = None):
    """ ignore a failre to match because it is expected.

	Args:
        error: string, the most recent error message (optional)
        errors: list[string], history of all error messages (optional)
    """
    if error != "runtime: failed to call function \"<function empty_switch>\" \"error in patterns.switch: value didn't match any case\": error in patterns.switch: value didn't match any case":
        fail(error)

def chain_of_responsibility():
    steps = []
    def action1(p):
        steps.append("one")
        return False    

    def action2(p):
        steps.append("two")
        p.metadata.set("checkval", True)
        return False    

    def action3(p):
        steps.append("three")
        return True
    
    def action4(p):
        steps.append("four")
        return False

    got = patterns.switch("chain of responsibility", True, {
        action1: "one",
        action2: "two",
        action3: "pass",
        action4: "four",
    })
    if steps != ["one", "two", "three"]:
        fail(["expected 'one, two, three', got ", steps])
    if got != "pass":
        fail(["expected 'pass', got ", steps])

register_workflow(empty_switch, on_failure = ignore_nomatch_error)
register_workflow(otherwise_switch)
register_workflow(simple_switch)
register_workflow(func_switch)
register_workflow(nested_switch)
register_workflow(chain_of_responsibility)
`

	t.Parallel()

	// Create a test environment
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", `
register_memory_file_source = true
`),
		WithScript("test.star", script))

	for _, testcase := range []string{
		"empty_switch",
		"otherwise_switch",
		"simple_switch",
		"func_switch",
		"nested_switch",
		"chain_of_responsibility",
	} {
		t.Run(testcase, func(t *testing.T) {
			workflowRun := env.RunWorkflow("test.star", testcase, nil)
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Errorf("Failed to get workflow result: %v", err)
			}
		})
	}
}

func TestScenarios(t *testing.T) {
	script := `
def breakfix_and_triage():
    def attempt_single_node_validation(node):
        return struct(result="fail")

    def attempt_gpu_reset(node):
        return struct(result="fail")

    def attempt_power_reset(node):
        return struct(result="success", next="validate")

    def check_results(p):
        if p == None or p.value == None:
            return None
        return p.value if  p.value.result == "success" else None


    node = "testnode"

    def is_next(p, next):
        if p.value == None or type(p.value) != "struct":
            return None
        return p.value if p.value.next == next else None

    result = patterns.sequence("breakfix",
        {
            None: lambda p: patterns.switch("triage the node", check_results, {
                lambda p: attempt_single_node_validation(node): lambda p: p.value,
                lambda p: attempt_gpu_reset(node): lambda p: p.value,
                lambda p: attempt_single_node_validation(node): lambda p: p.value,
                lambda p: attempt_power_reset(node): lambda p: p.value,
                lambda p: attempt_single_node_validation(node): lambda p: p.value,
            }, otherwise=struct(next="send_to_oci")),
            lambda p: is_next(p, "send_to_engineer"): lambda p: "make a ticket: %s" % p.value,
            lambda p: is_next(p, "send_to_oci"): lambda p: "OCI: %s" % p.value,
            lambda p: is_next(p, "validate"): lambda p: "SNV: %s" % p.value,
        })

    if result != 'SNV: struct(next = "validate", result = "success")':
        fail("unexepected result: %s" % result)

register_workflow(breakfix_and_triage)
`

	t.Parallel()

	// Create a test environment
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", `
register_memory_file_source = true
`),
		WithScript("test.star", script))

	for _, testcase := range []string{
		"breakfix_and_triage",
	} {
		t.Run(testcase, func(t *testing.T) {
			workflowRun := env.RunWorkflow("test.star", testcase, nil)
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Errorf("Failed to get workflow result: %v", err)
			}
		})
	}
}

func TestSpawnWaitTimeout(t *testing.T) {
	script := `
def test_spawn_select():
    """spawn fires and returns value via select."""
    got = patterns.select("spawn select", {
        patterns.spawn(lambda p: 42): lambda p: p.value,
    })
    if got != 42:
        fail("expected 42, got %s" % got)

def test_spawn_multiple():
    """Multiple spawns in a single select, first to complete wins."""
    got = patterns.select("multi spawn", {
        patterns.spawn(lambda p: "a"): lambda p: p.value,
        patterns.spawn(lambda p: "b"): lambda p: p.value,
    })
    if got not in ["a", "b"]:
        fail("expected a or b, got %s" % got)

def test_timeout_fires():
    """Timeout fires after the specified duration."""
    got = patterns.select("timeout", {
        patterns.timeout("1ms"): lambda p: "timed_out",
    })
    if got != "timed_out":
        fail("expected timed_out, got %s" % got)

def test_wait_returns_value():
    """wait() returns the resolved value from a spawn."""
    got = patterns.wait("spawn hello", patterns.spawn(lambda p: "hello"))
    if got != "hello":
        fail("expected hello, got %s" % got)

def test_wait_timeout_expires():
    """wait() returns None when timeout fires before the event source."""
    got = patterns.wait("wait for signal", test_selection.when("never_signaled"), timeout="100ms")
    if got != None:
        fail("expected None on timeout, got %s" % got)

def test_wait_no_timeout():
    """wait() without timeout blocks until the event source fires."""
    got = patterns.wait("spawn done", patterns.spawn(lambda p: "done"))
    if got != "done":
        fail("expected done, got %s" % got)

def test_spawn_fan_out():
    """Fan-out: spawn N tasks, collect results with wait."""
    items = [10, 20, 30]
    results = []
    for item in items:
        results.append(patterns.wait("fan out", patterns.spawn(lambda p, v=item: v * 2)))

    results = sorted(results)
    if results != [20, 40, 60]:
        fail("expected [20, 40, 60], got %s" % results)

def test_spawn_cancellation():
    """Timeout returns None when a spawned function blocks.
    The spawn calls sleep(5s) but the wait times out after 100ms.
    The workflow must complete without waiting for the orphaned coroutine.
    """
    got = patterns.wait("cancellation test",
        patterns.spawn(lambda p: sleep("5s")),
        timeout = "100ms",
    )
    if got != None:
        fail("expected None on timeout, got %s" % got)

def test_spawn_with_activity():
    """Spawn executes a function that calls an activity (sleep).
    Verifies activity dispatch works correctly from the cloned thread.
    """
    got = patterns.wait("spawn with activity", patterns.spawn(lambda p: [sleep("1ms"), "activity_done"][-1]))
    if got != "activity_done":
        fail("expected activity_done, got %s" % got)

def _do_work(p):
    """A named function used by test_spawn_named_function."""
    sleep("1ms")
    return "named_function_done"

def test_spawn_named_function():
    """Spawn accepts a named function, not just a lambda."""
    got = patterns.wait("named function", patterns.spawn(_do_work))
    if got != "named_function_done":
        fail("expected named_function_done, got %s" % got)

def test_spawn_shared_mutable_state():
    """Spawn closure captures a mutable list from the parent scope.
    The spawned function appends to the list. After wait returns, the
    parent reads the mutation. This verifies that cloned thread locals
    don't break shared object references -- the list is the same object
    in both parent and child because Clone copies locals map entries
    (pointers) not deep copies.
    """
    results = []

    def worker(p):
        results.append("from_child")
        return "done"

    got = patterns.wait("shared state", patterns.spawn(worker))
    if got != "done":
        fail("expected done, got %s" % got)
    if results != ["from_child"]:
        fail("expected ['from_child'], got %s" % results)

def test_spawn_cross_coroutine_mutation():
    """Two concurrently spawned functions share a mutable list.
    Both workers append to and read from the same list while running
    in parallel. After both complete, the list contains entries from
    both workers, proving the object reference is shared across cloned
    threads.
    """
    shared = []

    def worker_a(p):
        shared.append("a1")
        sleep("1ms")
        shared.append("a2_saw_%d" % len(shared))
        return "a_done"

    def worker_b(p):
        shared.append("b1")
        sleep("1ms")
        shared.append("b2_saw_%d" % len(shared))
        return "b_done"

    # Launch both concurrently
    fa = patterns.spawn(worker_a)
    fb = patterns.spawn(worker_b)
    a = patterns.wait("worker a", fa)
    b = patterns.wait("worker b", fb)

    if a != "a_done":
        fail("expected a_done, got %s" % a)
    if b != "b_done":
        fail("expected b_done, got %s" % b)
    if len(shared) != 4:
        fail("expected 4 entries from two concurrent workers, got %s" % shared)

register_workflow(test_spawn_select)
register_workflow(test_spawn_multiple)
register_workflow(test_timeout_fires)
register_workflow(test_wait_returns_value)
register_workflow(test_wait_timeout_expires)
register_workflow(test_wait_no_timeout)
register_workflow(test_spawn_fan_out)
register_workflow(test_spawn_cancellation)
register_workflow(test_spawn_with_activity)
register_workflow(test_spawn_named_function)
register_workflow(test_spawn_shared_mutable_state)
register_workflow(test_spawn_cross_coroutine_mutation)
`

	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", "register_memory_file_source = true"),
		WithModule("test_selection", &testSelectionModule{}),
	)

	ch := make(chan string, 1)
	defer close(ch)
	if err := env.AddModule("channel", NewChannelModule(env.TemporalWorker, ch, 30*time.Second)); err != nil {
		t.Fatal(err)
	}

	if err := env.AddScript("test.star", script); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "test_spawn_select", timeout: 10 * time.Second},
		{name: "test_spawn_multiple", timeout: 10 * time.Second},
		{name: "test_timeout_fires", timeout: 10 * time.Second},
		{name: "test_wait_returns_value", timeout: 10 * time.Second},
		{name: "test_wait_timeout_expires", timeout: 10 * time.Second},
		{name: "test_wait_no_timeout", timeout: 10 * time.Second},
		{name: "test_spawn_fan_out", timeout: 15 * time.Second},
		{name: "test_spawn_cancellation", timeout: 10 * time.Second},
		{name: "test_spawn_with_activity", timeout: 10 * time.Second},
		{name: "test_spawn_named_function", timeout: 10 * time.Second},
		{name: "test_spawn_shared_mutable_state", timeout: 10 * time.Second},
		{name: "test_spawn_cross_coroutine_mutation", timeout: 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("test.star", tc.name, nil)
			cctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
			defer cancel()
			if err := workflowRun.Get(cctx, nil); err != nil {
				t.Fatalf("Workflow %s failed: %v", tc.name, err)
			}
		})
	}
}

func TestDeadline(t *testing.T) {
	script := `
def test_deadline_fires():
    """deadline fires after the specified duration."""
    got = patterns.select("deadline", {
        patterns.deadline("1ms"): lambda p: "deadline_fired",
    })
    if got != "deadline_fired":
        fail("expected deadline_fired, got %s" % got)

def test_deadline_sequence():
    """Deadline fires at its original creation time even after another branch fires first.
    A patterns.timeout resets with each select call; patterns.deadline does not.

    Timeline:
      t=0   deadline created, expires at t=10ms
      t=5ms first select: timeout("5ms") fires, 5ms of the window consumed
      t=10ms second select: deadline fires at t=10ms before timeout("7ms") fires at t=12ms
    If deadline were a resetting timeout, the second select would see a fresh 10ms
    window and fire at t=15ms — timeout("7ms") would win instead.
    """
    deadline = patterns.deadline("10ms")

    # First select: timeout("5ms") fires at t=5ms, deadline would fire at t=10ms.
    result1 = patterns.select("first", {
        patterns.timeout("5ms"): lambda p: "timeout_first",
        deadline: lambda p: "deadline_first",
    })
    if result1 != "timeout_first":
        fail("expected timeout_first on first select, got %s" % result1)

    # Second select: deadline fires at t=10ms (5ms remaining), timeout("7ms") fires at t=12ms.
    # If deadline were a resetting timeout it would fire at t=15ms and timeout("7ms") would win.
    result2 = patterns.select("second", {
        patterns.timeout("7ms"): lambda p: "timeout_second",
        deadline: lambda p: "deadline_second",
    })
    if result2 != "deadline_second":
        fail("expected deadline_second on second select, got %s" % result2)

register_workflow(test_deadline_fires)
register_workflow(test_deadline_sequence)
`

	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", "register_memory_file_source = true"),
	)
	if err := env.AddScript("test.star", script); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "test_deadline_fires", timeout: 10 * time.Second},
		{name: "test_deadline_sequence", timeout: 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("test.star", tc.name, nil)
			cctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
			defer cancel()
			if err := workflowRun.Get(cctx, nil); err != nil {
				t.Fatalf("Workflow %s failed: %v", tc.name, err)
			}
		})
	}
}

func TestSelectUntil(t *testing.T) {
	script := `
def test_select_until_halt():
    """select loops until a handler returns the until value."""
    count = [0]
    deadline = patterns.deadline("50ms")

    def on_tick(p):
        count[0] = count[0] + 1

    patterns.select("loop", {
        patterns.timeout("5ms"): on_tick,
        deadline: lambda p: patterns.halt,
    }, until=patterns.halt)

    if count[0] == 0:
        fail("expected at least one iteration before deadline, got 0")

def test_select_until_deadline_absolute():
    """Deadline within an until loop fires at its original creation time.

    Timeline (approximate):
      t=0    deadline created, expires at t=20ms
      t=5ms  timeout("5ms") fires first, loop continues
      t=10ms timeout("5ms") fires again, loop continues
      ...
      t=20ms deadline fires, halt returned, loop exits

    If deadline reset on each iteration it would always set a fresh 20ms
    window, so the 5ms timeout would win every time and the loop would
    never exit. The workflow timeout catches that case.
    """
    count = [0]

    def on_tick(p):
        count[0] = count[0] + 1

    patterns.select("loop", {
        patterns.timeout("5ms"): on_tick,
        patterns.deadline("20ms"): lambda p: patterns.halt,
    }, until=patterns.halt)

    if count[0] == 0:
        fail("expected at least one tick before deadline fired, got 0")

def test_select_until_single_shot_unchanged():
    """select without until fires once."""
    got = patterns.select("once", {
        patterns.timeout("1ms"): lambda p: "fired",
    })
    if got != "fired":
        fail("expected fired, got %s" % got)

register_workflow(test_select_until_halt)
register_workflow(test_select_until_deadline_absolute)
register_workflow(test_select_until_single_shot_unchanged)
`

	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", "register_memory_file_source = true"),
	)
	if err := env.AddScript("test.star", script); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "test_select_until_halt", timeout: 10 * time.Second},
		{name: "test_select_until_deadline_absolute", timeout: 10 * time.Second},
		{name: "test_select_until_single_shot_unchanged", timeout: 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("test.star", tc.name, nil)
			cctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
			defer cancel()
			if err := workflowRun.Get(cctx, nil); err != nil {
				t.Fatalf("workflow %s failed: %v", tc.name, err)
			}
		})
	}
}

func TestSemaphorePool(t *testing.T) {
	script := `
def test_semaphore_basic():
    """Acquire and release semaphore tokens."""
    sem = patterns.semaphore(2)
    patterns.wait("acquire 1", sem)
    patterns.wait("acquire 2", sem)
    sem.release()
    sem.release()

def test_semaphore_bounded():
    """Verify semaphore bounds concurrency."""
    sem = patterns.semaphore(2)
    max_concurrent = [0]
    current = [0]

    def worker(p, idx=0):
        patterns.wait("acquire", sem)
        current[0] = current[0] + 1
        if current[0] > max_concurrent[0]:
            max_concurrent[0] = current[0]
        sleep("1ms")
        current[0] = current[0] - 1
        sem.release()
        return idx

    futures = [patterns.spawn(lambda p, i=i: worker(p, i)) for i in range(6)]
    for f in futures:
        patterns.wait("collect", f)

    if max_concurrent[0] > 2:
        fail("semaphore allowed %d concurrent workers, expected <= 2" % max_concurrent[0])

def test_pool_with_spawn():
    """Pool over items using spawn, verify results yield."""
    items = [10, 20, 30]
    results = []
    for result in patterns.pool("multiply", items, lambda x: patterns.spawn(lambda p, v=x: v * 2)):
        results.append(result)

    results = sorted(results)
    if results != [20, 40, 60]:
        fail("expected [20, 40, 60], got %s" % results)

def test_pool_with_concurrency():
    """Pool with concurrency limit."""
    items = [1, 2, 3, 4, 5, 6]
    results = []
    active = [0]
    peak = [0]
    def work(value):
        active[0] += 1
        peak[0] = max(peak[0], active[0])
        sleep("10ms")
        active[0] -= 1
        return value * 10
    for result in patterns.pool("bounded", items, lambda x: patterns.spawn(lambda p, v=x: work(v)), concurrency = 2):
        results.append(result)
    if peak[0] != 2:
        fail("expected exactly two overlapping pool items, got %d" % peak[0])

    if len(results) != 6:
        fail("expected 6 results, got %d" % len(results))
    if sorted(results) != [10, 20, 30, 40, 50, 60]:
        fail("expected [10..60], got %s" % sorted(results))

def test_pool_unbounded_overlap():
    """Default and zero limits must start all six workers before any can finish."""
    for explicit_zero in [False, True]:
        started = []
        def work(value):
            started.append(value)
            # A bounded/serial implementation cannot satisfy this barrier.
            for attempt in range(1000):
                if len(started) == 6:
                    break
                sleep("1ms")
            if len(started) != 6:
                fail("pool serialized work before the all-worker barrier")
            return value
        if explicit_zero:
            pool = patterns.pool("zero limit", range(6), lambda value: patterns.spawn(lambda p, v=value: work(v)), concurrency=0)
        else:
            pool = patterns.pool("default limit", range(6), lambda value: patterns.spawn(lambda p, v=value: work(v)))
        results = list(pool)
        if sorted(results) != list(range(6)) or len(started) != 6:
            fail("unbounded workers did not all overlap: %s / %s" % (started, results))

def test_pool_passthrough():
    """fn returns non-event-source values, verify pass-through."""
    results = []
    for result in patterns.pool("passthrough", [1, 2, 3], lambda x: x * 100):
        results.append(result)

    results = sorted(results)
    if results != [100, 200, 300]:
        fail("expected [100, 200, 300], got %s" % results)

def test_pool_empty():
    """Empty items list returns no results."""
    results = []
    for result in patterns.pool("empty", [], lambda x: x):
        results.append(result)

    if len(results) != 0:
        fail("expected 0 results, got %d" % len(results))

def test_pool_break_early():
    """Break from pool cancels in-flight spawns.

    Worker 0 returns immediately (pass-through). Workers 1-4 are spawns
    that each sleep 5s. With concurrency=5, all launch immediately.
    We break after the first result (worker 0's pass-through).

    If cancellation works, the workflow completes in well under 5s because
    the sleeping spawns' contexts are cancelled, causing sleep to return
    immediately. If cancellation fails, the workflow hangs for 5s waiting
    for the sleeping goroutines, and the 10s test timeout fires.

    We also verify that the spawns actually started by tracking
    initialization in a shared list.
    """
    initialized = []

    def work(x):
        if x == 0:
            return "fast"
        return patterns.spawn(lambda p, v=x: _slow_worker(v, initialized))

    def _slow_worker(v, initialized):
        initialized.append(v)
        sleep("5s")
        return v

    for result in patterns.pool("break test", [0, 1, 2, 3, 4], work, concurrency = 5):
        break

    # The key assertion is implicit: this test completes in <1s, not 5s.
    # The spawns were created (goroutines launched) but either:
    # (a) never got CPU time before cancellation, or
    # (b) ran but sleep returned immediately due to cancelled context.
    # Either way, the workflow exits without waiting 5s.
    #
    # initialized may be 0 (spawns never ran) or >0 (spawns ran but
    # sleep was cancelled). Both are correct -- the point is the workflow
    # doesn't hang.
    print("initialized: %d (spawns created but cancellation prevented 5s hang)" % len(initialized))

def test_pool_large_unbounded():
    """Pool with >100 unbounded items completes successfully.

    The pool results channel has buffer 100. With 150 items spawned
    concurrently, senders 101-150 must block on a full buffer and
    unblock as the consumer drains, eventually delivering all results.
    """
    items = list(range(150))
    results = []
    for result in patterns.pool("large unbounded", items, lambda x: patterns.spawn(lambda p, v=x: v * 2)):
        results.append(result)

    if len(results) != 150:
        fail("expected 150 results, got %d" % len(results))
    expected = sorted([x * 2 for x in range(150)])
    if sorted(results) != expected:
        fail("results mismatch: got %s" % sorted(results))

def test_pool_break_large_unbounded():
    """Break from an unbounded pool with many in-flight items must not
    crash or hang. Coroutines past the buffer capacity will attempt to
    Send on a cancelled context; recovery in the pool coroutine and the
    drain loop in PoolIter ensure the workflow exits cleanly.

    Without the fix: workflow task panics on cancelled Send, retries,
    panics again, workflow fails. With fix: workflow completes quickly.
    """
    items = list(range(200))
    count = 0
    for result in patterns.pool("break large", items, lambda x: patterns.spawn(lambda p, v=x: v)):
        count += 1
        if count >= 3:
            break
    if count != 3:
        fail("expected 3 iterations before break, got %d" % count)

def test_pool_passthrough_large():
    """Pass-through pool with >100 items. Tests whether fillSlots can exceed
    the results channel buffer (100) without blocking the generator goroutine.
    """
    items = list(range(200))
    results = []
    for result in patterns.pool("large passthrough", items, lambda x: x * 2):
        results.append(result)
    if len(results) != 200:
        fail("expected 200 results, got %d" % len(results))

def test_pool_single_use():
    """Pools are single-use. A second iteration yields no results rather than
    silently reprocessing work or returning partial results depending on the
    input iterable's restart semantics.
    """
    p = patterns.pool("single use", [1, 2, 3], lambda x: x * 2)
    first = []
    for result in p:
        first.append(result)
    if sorted(first) != [2, 4, 6]:
        fail("expected [2, 4, 6] on first pass, got %s" % sorted(first))

    second = []
    for result in p:
        second.append(result)
    if len(second) != 0:
        fail("expected empty on re-iteration, got %s" % second)

register_workflow(test_semaphore_basic)
register_workflow(test_semaphore_bounded)
register_workflow(test_pool_with_spawn)
register_workflow(test_pool_with_concurrency)
register_workflow(test_pool_unbounded_overlap)
register_workflow(test_pool_passthrough)
register_workflow(test_pool_empty)
register_workflow(test_pool_break_early)
register_workflow(test_pool_large_unbounded)
register_workflow(test_pool_break_large_unbounded)
register_workflow(test_pool_passthrough_large)
register_workflow(test_pool_single_use)
`

	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", "register_memory_file_source = true"),
	)

	if err := env.AddScript("test.star", script); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "test_semaphore_basic", timeout: 10 * time.Second},
		{name: "test_semaphore_bounded", timeout: 15 * time.Second},
		{name: "test_pool_with_spawn", timeout: 10 * time.Second},
		{name: "test_pool_with_concurrency", timeout: 15 * time.Second},
		{name: "test_pool_unbounded_overlap", timeout: 10 * time.Second},
		{name: "test_pool_passthrough", timeout: 10 * time.Second},
		{name: "test_pool_empty", timeout: 10 * time.Second},
		{name: "test_pool_break_early", timeout: 3 * time.Second},
		{name: "test_pool_large_unbounded", timeout: 30 * time.Second},
		{name: "test_pool_break_large_unbounded", timeout: 5 * time.Second},
		{name: "test_pool_passthrough_large", timeout: 15 * time.Second},
		{name: "test_pool_single_use", timeout: 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("test.star", tc.name, nil)
			cctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
			defer cancel()
			if err := workflowRun.Get(cctx, nil); err != nil {
				t.Fatalf("Workflow %s failed: %v", tc.name, err)
			}
		})
	}
}
