// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Functional tests (feel free to change the name) that spin up an in-process Remediation Orchestrator environment.
// They test the orchestrator while allowing internal details to be adjusted,
// such as providing custom modules.

type testArgs struct {
	scriptName   string
	scriptBody   string
	functionName string

	testOptions []TestOption

	workflowStartArgs map[string]any

	duringWorkflowTest func(t *testing.T, c client.Client, wr client.WorkflowRun)
	expectError        bool

	skip        bool
	skipMessage string
}

func runFunctionalTest(t *testing.T, testArgs testArgs) {
	if testArgs.skip {
		t.Skip(testArgs.skipMessage)
	}

	env := NewTestEnvironment(t,
		append(testArgs.testOptions,
			WithScript(testArgs.scriptName, testArgs.scriptBody),
		)...,
	)

	workflowRun := env.RunWorkflow(testArgs.scriptName, testArgs.functionName, testArgs.workflowStartArgs)

	if testArgs.duringWorkflowTest != nil {
		testArgs.duringWorkflowTest(t, env.TemporalService.GetClient(), workflowRun)
	}

	err := workflowRun.Get(context.TODO(), nil)
	if testArgs.expectError {
		if err == nil {
			t.Fatalf("expected error but got none")
		}
	} else {
		if err != nil {
			t.Fatalf("workflow failed with error: %s", err.Error())
		}
	}
}

func TestMaestroFunctionalTests(t *testing.T) {
	// TODO tests would run faster if they didn't tear down and start up Remediation Orchestrator every time, maybe
	// do a similar pattern as is seen in store tests...

	allTestArgs := map[string]testArgs{
		"testTemporalModuleSimple":    testTemporalModuleSimple(t),
		"all":                         testAll(),
		"allWithError":                testAllWithError(),
		"temporalSignalsInStarlark":   testTemporalSignalsInStarlark(t),
		"print":                       testPrint(t),
		"onFailureHandling":           testOnFailureHandling(t),
		"onFailureWithoutErrorParams": testOnFailureWithoutErrorParams(t),
		"onCancelHandling":            testOnCancelHandling(t),
		"onCancelDuringFailureRetry":  testOnCancelDuringFailureRetry(t),
		"onCancelBeforeFailureRetry":  testOnCancelBeforeFailureRetry(t),
		"cancelSkipsOnFailure":        testCancelWithoutOnCancel("wait"),
		"cancelStopsOnFailure":        testCancelWithoutOnCancel("fail_now"),
		"cancelAsPlainFailure":        testCancelWithoutOnCancel("swallow"),
	}

	for testName, testArgs := range allTestArgs {
		t.Run(testName, func(t *testing.T) { runFunctionalTest(t, testArgs) })
	}
}

type SomeStruct struct {
	Name string
}

func (s *SomeStruct) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{"name": scriptrt.MakeStarValue("The name of the struct.", s.Name)}
}

func testPrint(t *testing.T) testArgs {
	structsModule := scriptrt.ModuleFunc("some module", func(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"get_struct": scriptrt.MakeStarFn(
				"Get a struct.",
				[]scriptrt.Param{},
				[]scriptrt.Return{
					{Name: "something", Doc: "Some struct."},
				},
				func(t *starlark.Thread) (*SomeStruct, error) {
					return &SomeStruct{Name: "test"}, nil
				}),
		}
	},
		scriptrt.MakeStarType("A struct.", &SomeStruct{}),
	)

	return testArgs{
		scriptName: "test.star",
		scriptBody: `
def print_all():
  print("hello")
  print(123)
  print([1, 2, 3])
  print({"a": 1, "b": 2})
  print(True)
  print(structs.get_struct())
  print(structs.get_struct().name)

register_workflow(print_all)
`,
		functionName: "print_all",
		testOptions: []TestOption{
			WithModule("structs", structsModule),
		},
	}
}

func testTemporalModuleSimple(t *testing.T) testArgs {
	return testArgs{
		scriptName: "test.star",
		scriptBody: `
def doSomeCoolThings():
  testing.assert(temporal.workflow_id() != "", True)

register_workflow(doSomeCoolThings)
`,
		functionName: "doSomeCoolThings",
		testOptions: []TestOption{
			WithModuleConfig("testing", ""),
		},
	}
}

func testAll() testArgs {
	return testArgs{
		scriptName: "test.star",
		scriptBody: `
def doSomeCoolThings():
	vr = testing.valueRecorder()
	def thing1():
		vr.Record("thing1")
	def thing2():
		vr.Record("thing2")
	def thing3():
		vr.Record("thing3")
	all(thing1, thing2, thing3)

register_workflow(doSomeCoolThings)
`,
		functionName: "doSomeCoolThings",
		skip:         true,
		skipMessage:  "all() causes temporal deadlocks in several scenarios",
	}
}

func testAllWithError() testArgs {
	return testArgs{
		scriptName: "test.star",
		scriptBody: `
def doSomeCoolThings():
	def thing1():
		pass
	def thing2():
		fail("oh no!")
	def thing3():
		pass
	all(thing1, thing2, thing3)

register_workflow(doSomeCoolThings)
`,
		functionName: "doSomeCoolThings",

		skip:        true,
		skipMessage: "all() causes temporal deadlocks in several scenarios",
	}
}

func testTemporalSignalsInStarlark(t *testing.T) testArgs {
	return testArgs{
		scriptName: "test.star",
		scriptBody: `
vr = testing.valueRecorder()

def mainEntrypoint():
	signal_watcher = signaltest.watch_signals()

	signal_watcher.on_update(onSignal)

	signal_watcher.wait()

def onSignal(updateName):
	if updateName != "stop":
		vr.Record(updateName)
		return

	return signaltest.END

register_workflow(mainEntrypoint)
`,
		functionName: "mainEntrypoint",
		testOptions: []TestOption{
			WithModule("signaltest", signalTestModuleConstructor(t)),
			WithModuleConfig("testing", ""),
		},
		duringWorkflowTest: func(t *testing.T, c client.Client, wr client.WorkflowRun) {
			err := c.SignalWorkflow(context.TODO(), wr.GetID(), wr.GetRunID(), "updates", "keep-going")
			if err != nil {
				t.Fatal(err)
			}

			err = c.SignalWorkflow(context.TODO(), wr.GetID(), wr.GetRunID(), "updates", "keep-going-2")
			if err != nil {
				t.Fatal(err)
			}

			// signal it to end
			err = c.SignalWorkflow(context.TODO(), wr.GetID(), wr.GetRunID(), "updates", "stop")
			if err != nil {
				t.Fatal(err)
			}
		},
	}
}

type SignalTestModuleConfig struct{}

type SignalWatcher struct {
	onUpdateFn func(t *starlark.Thread, fn *starlark.Function) error
	waitFn     func(t *starlark.Thread) error
}

func (s *SignalWatcher) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"on_update": scriptrt.MakeStarFn(
			"Call a function on update.",
			[]scriptrt.Param{
				{Name: "fn", Doc: "The function to call on update."},
			},
			[]scriptrt.Return{},
			s.onUpdateFn,
		),
		"wait": scriptrt.MakeStarFn(
			"Wait for the signal watcher to finish.",
			[]scriptrt.Param{},
			[]scriptrt.Return{},
			s.waitFn,
		),
	}
}

var errDone = errors.New("done")

func signalTestModuleConstructor(t *testing.T) scriptrt.Module {
	return scriptrt.ModuleFunc("some module", func(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"watch_signals": scriptrt.MakeStarFn(
				"Watch signals.",
				[]scriptrt.Param{},
				[]scriptrt.Return{
					{Name: "watcher", Doc: "A watcher for signals."},
				},
				func(t *starlark.Thread) (*SignalWatcher, error) {
					ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
					if !ok {
						return nil, errors.New("cannot call create_issue from outside temporal workflow")
					}

					doneCh := workflow.NewChannel(ctx)
					return &SignalWatcher{
						onUpdateFn: func(t *starlark.Thread, fn *starlark.Function) error {
							signalSelectorChan := workflow.GetSignalChannel(ctx, "updates")

							workflow.Go(ctx, func(ctx workflow.Context) {
								for {
									var signalValue string
									signalSelectorChan.Receive(ctx, &signalValue)

									l.Info("selected a signal within wait_for_signals", slog.String("signal_value", signalValue))

									args, err := scriptrt.MakeTuple(s.Runtime(), []any{signalValue})
									if err != nil {
										doneCh.Send(ctx, err)
										return
									}

									res, err := starlark.Call(t, fn, args, nil)
									if err != nil {
										doneCh.Send(ctx, err)
										return
									}

									if res.String() == `"END"` {
										doneCh.Send(ctx, errDone)
										return
									}
								}
							})

							return nil
						},
						waitFn: func(t *starlark.Thread) error {
							var err error
							doneCh.Receive(ctx, &err)

							if errors.Is(err, errDone) {
								return nil
							}

							return err
						},
					}, nil
				}),
			"END": scriptrt.MakeStarValue("Constant string END", "END"),
		}
	},
		scriptrt.MakeStarType("A watcher for signals.", &SignalWatcher{}),
	)
}

func queryHandlerResult(t *testing.T, c client.Client, wr client.WorkflowRun, handler string, result any) {
	t.Helper()
	value, err := c.QueryWorkflow(t.Context(), wr.GetID(), wr.GetRunID(), handler+":"+scriptrt.WorkFlowQueryName, nil)
	if err != nil {
		t.Fatalf("query %s: %v", handler, err)
	}
	if err := value.Get(result); err != nil {
		t.Fatalf("decode %s result: %v", handler, err)
	}
}

func testOnFailureHandling(t *testing.T) testArgs {
	cleaner := &testSessionCleaner{t: t}
	return testArgs{
		scriptName: "on_failure_test.star",
		scriptBody: `
# This script tests the on_failure handler functionality

def main_workflow(node_id, reason):
    """Main workflow that will fail and trigger the on_failure handler.
	
	Args:
		node_id: string, parameter passed to the main function
		reason: string, parameter passed to the main function
	"""
    print("Main workflow executing")
    
    # Intentionally fail the workflow
    fail("Intentional failure to trigger on_failure handler")

def recovery_handler(node_id, reason, error=None, errors=None):
    """
    On_failure handler that will be called when the main workflow fails.
    
    Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function
        error: string, the most recent error message (added by the runtime)
        errors: list[string], history of all error messages (added by the runtime)
    """
    print("On_failure handler called")
    
    # Track how many times this handler has been called
    count = (globals.get("recovery_attempts") or 0) + 1
    globals.set("recovery_attempts", count)
    print("Handler called %s times" % (count))
    
    # Verify we have the basic error parameters
    if error == None:
        fail("Error message should not be None")
    
    if errors == None or len(errors) == 0:
        fail("Error history should not be empty")
    
    # Print error info for debugging
    print("Error history length: %s" % (len(errors)))
    for i in range(len(errors)):
        print("  Error #%s: %s" % ((i+1), errors[i]))
    
    # Simulate different behavior based on call count
    if count == 1:
        # First time: verify we have the original error and fail
        if "Intentional failure" not in error:
            fail("Expected original error message to contain 'Intentional failure'")
        fail("First recovery attempt failed, will retry")
    elif count == 2:
        # Second time: verify we have the first failure error and fail again
        if "First recovery attempt" not in errors[1]:
            # This is more lenient - we're just checking that the error from the first retry is somewhere in the history
            has_first_error = False
            for err in errors:
                if "First recovery attempt" in err:
                    has_first_error = True
                    break
            if not has_first_error:
                fail("Expected to find first retry error in history")
        fail("Second recovery attempt also failed, will retry with a different message")
    elif count == 3:
        # Third time: verify second error message and succeed
        # Check that we have at least some error history
        print("Recovery succeeded on attempt #3")
        
        # Store info about what we received for verification
        error_summary = {
            "recovery_attempts": count,
            "final_error": error,
            "received_history_length": len(errors)
        }
        
        # Get some sample errors from the history if available
        if len(errors) > 0:
            error_summary["first_error_message"] = errors[0]
        if len(errors) > 1:
            error_summary["second_error_message"] = errors[1]
        
        return error_summary

def workflow_id_func(node_id, reason):
    """Function to generate a custom workflow ID."""
    return "on-failure-test-%s" % (node_id)

# Register the workflow with the on_failure handler
wf = register_workflow(main_workflow, workflow_id=workflow_id_func, on_failure=recovery_handler)
`,
		functionName: "main_workflow",
		workflowStartArgs: map[string]any{
			"node_id": "test-node",
			"reason":  "testing on_failure",
		},
		testOptions: []TestOption{
			WithModule("cleaner", cleaner),
		},
		duringWorkflowTest: func(t *testing.T, c client.Client, wr client.WorkflowRun) {
			if err := wr.Get(t.Context(), nil); err != nil {
				t.Fatalf("wait for recovery: %v", err)
			}
			var result map[string]any
			queryHandlerResult(t, c, wr, "recovery_handler", &result)
			if got := result["recovery_attempts"]; got != float64(3) {
				t.Errorf("expected 3 recovery attempts, got %v", got)
			}
			if length, ok := result["received_history_length"].(float64); !ok || length < 1 {
				t.Errorf("expected nonempty error history, got %v", result["received_history_length"])
			}
			if message, _ := result["first_error_message"].(string); !strings.Contains(message, "Intentional failure") {
				t.Errorf("expected the original failure in the first error message, got %q", message)
			}
			checkCleanupOpportunities(t, cleaner.wfcounts[fmt.Sprintf("%s/%s", wr.GetID(), wr.GetRunID())], 3)
		},
		expectError: false,
	}
}

func testOnFailureWithoutErrorParams(t *testing.T) testArgs {
	cleaner := &testSessionCleaner{t: t}
	return testArgs{
		scriptName: "on_failure_no_error_params.star",
		scriptBody: `
# This script tests that an on_failure handler works without explicitly 
# declaring error and errors parameters

def main_workflow(node_id, reason):
    """Main workflow that will fail and trigger the on_failure handler.
	
	Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function
	"""
    print("Main workflow executing")
    
    # Intentionally fail the workflow
    fail("Intentional failure to trigger basic on_failure handler")

def basic_recovery_handler(node_id, reason):
    """
    On_failure handler that doesn't explicitly declare error and errors params.
    The runtime should still be able to call this function correctly.
    
    Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function
    """
    print("Basic on_failure handler called")
    
    # Track how many times this handler has been called
    count = (globals.get("recovery_attempts") or 0) + 1
    globals.set("recovery_attempts", count)
    print("Handler called %s times" % (count))
    
    # Just return success after the second attempt
    if count >= 2:
        print("Basic recovery succeeded on attempt #%s" % (count))
        return {
            "recovery_attempts": count,
            "received_node_id": node_id,
            "received_reason": reason,
            "success": True
        }
    
    # Fail on the first attempt to test retry
    fail("Basic recovery attempt #%s failed, will retry" % (count))

def workflow_id_func(node_id, reason):
    """Function to generate a custom workflow ID."""
    return "basic-failure-test-%s" % (node_id)

# Register the workflow with the on_failure handler
wf = register_workflow(main_workflow, workflow_id=workflow_id_func, on_failure=basic_recovery_handler)
`,
		functionName: "main_workflow",
		workflowStartArgs: map[string]any{
			"node_id": "basic-test-node",
			"reason":  "testing basic on_failure",
		},
		testOptions: []TestOption{
			WithModule("cleaner", cleaner),
		},
		duringWorkflowTest: func(t *testing.T, c client.Client, wr client.WorkflowRun) {
			if err := wr.Get(t.Context(), nil); err != nil {
				t.Fatalf("wait for recovery: %v", err)
			}
			var result map[string]any
			queryHandlerResult(t, c, wr, "basic_recovery_handler", &result)
			if got := result["recovery_attempts"]; got != float64(2) {
				t.Errorf("expected 2 recovery attempts, got %v", got)
			}
			if got := result["received_node_id"]; got != "basic-test-node" {
				t.Errorf("expected node_id basic-test-node, got %v", got)
			}
			if got := result["received_reason"]; got != "testing basic on_failure" {
				t.Errorf("expected original failure reason, got %v", got)
			}
			if result["success"] != true {
				t.Errorf("expected successful recovery, got %v", result["success"])
			}
			checkCleanupOpportunities(t, cleaner.wfcounts[fmt.Sprintf("%s/%s", wr.GetID(), wr.GetRunID())], 2)
		},
		expectError: false,
	}
}

func testOnCancelHandling(t *testing.T) testArgs {
	cleaner := &testSessionCleaner{t: t}
	return testArgs{
		scriptName: "on_cancel_test.star",
		scriptBody: `
# This script tests the on_cancel handler functionality

def main_workflow(node_id, reason):
    """Main workflow that will be cancelled during execution.
	
	Args:
		node_id: string, parameter passed to the main function
		reason: string, parameter passed to the main function
	"""
    print("main workflow executing")
    
    # Long-running operation that can be cancelled
    sleep("30s")  # Sleep for 30 seconds to allow time for cancellation
    
    print("this should not be printed due to cancellation")

def cancellation_handler(node_id, reason):
    """
    On_cancel handler that will be called when the main workflow is cancelled.
    
    Args:
        node_id: string, parameter passed to the main function
        reason: string, parameter passed to the main function

    Returns:
        int: number of times the handler has been called
    """
    print("On_cancel handler called for node_id=%s, reason=%s" % (node_id, reason))
    
    count = (globals.get("cancel_handler_calls") or 0) + 1
    globals.set("cancel_handler_calls", count)
    print("cancel handler called %s times" % (count))

    return count

def workflow_id_func(node_id, reason):
    """Function to generate a custom workflow ID."""
    return "on-cancel-test-%s" % (node_id)

# Register the workflow with the on_cancel handler
wf = register_workflow(main_workflow, workflow_id=workflow_id_func, on_cancel=cancellation_handler)
`,
		functionName: "main_workflow",
		workflowStartArgs: map[string]any{
			"node_id": "test-node",
			"reason":  "testing on_cancel",
		},
		testOptions: []TestOption{
			WithModule("cleaner", cleaner),
		},
		duringWorkflowTest: func(t *testing.T, c client.Client, wr client.WorkflowRun) {
			waitForTimerStarted(t, c, wr)
			if err := c.CancelWorkflow(t.Context(), wr.GetID(), wr.GetRunID()); err != nil {
				t.Fatalf("cancel workflow: %v", err)
			}
			if event := waitForWorkflowClosed(t, c, wr); event != enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED {
				t.Fatalf("expected workflow Canceled, got close event: %v", event)
			}
			var count int
			queryHandlerResult(t, c, wr, "cancellation_handler", &count)
			if count != 1 {
				t.Errorf("expected exactly one call to cancellation_handler, got %d", count)
			}
		},
		expectError: true,
	}
}

func testOnCancelDuringFailureRetry(t *testing.T) testArgs {
	return testArgs{
		scriptName: "on_cancel_during_failure_test.star",
		scriptBody: `
def main_workflow(node_id):
    """Main workflow that fails immediately.
    
    Args:
        node_id: string, test node identifier
    """
    fail("intentional failure to trigger on_failure handler")

def failure_handler(node_id, error=None, errors=None):
    """Failure handler that sleeps, allowing time to cancel.
    
    Args:
        node_id: string, test node identifier
        error: string, most recent error
        errors: list[string], error history
    """
    retry_count = len(errors) if errors else 1
    print("failure handler retry #%d" % retry_count)
    
    # Sleep to allow cancellation
    sleep("10s")
    
    # Keep failing to trigger retry
    fail("retry failed")

def cancel_handler(node_id):
    """Cancel handler that should be called during failure retry.
    
    Args:
        node_id: string, test node identifier
    
    Returns:
        dict: result with call count
    """
    print("on_cancel handler called!")
    count = (globals.get("cancel_handler_calls") or 0) + 1
    globals.set("cancel_handler_calls", count)
    return {"cancelled_during_failure": True, "cancel_handler_calls": count}

register_workflow(main_workflow, on_failure=failure_handler, on_cancel=cancel_handler)
`,
		functionName: "main_workflow",
		workflowStartArgs: map[string]any{
			"node_id": "test-node",
		},
		duringWorkflowTest: func(t *testing.T, c client.Client, wr client.WorkflowRun) {
			// A fixed delay can cancel before the script has registered its handlers.
			// main_workflow fails immediately, so its first timer is the failure handler's sleep.
			waitForTimerStarted(t, c, wr)

			// Cancel the workflow while in failure handler
			err := c.CancelWorkflow(t.Context(), wr.GetID(), wr.GetRunID())
			if err != nil {
				t.Fatalf("Failed to cancel workflow: %v", err)
			}

			if event := waitForWorkflowClosed(t, c, wr); event != enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
				t.Fatalf("expected workflow Completed after on_cancel, got close event: %v", event)
			}

			var result map[string]any
			queryHandlerResult(t, c, wr, "cancel_handler", &result)
			if result["cancelled_during_failure"] != true {
				t.Errorf("expected cancellation during failure, got %v", result)
			}
			if count := result["cancel_handler_calls"]; count != float64(1) {
				t.Errorf("expected exactly one call to cancel_handler, got %v", count)
			}
		},
		expectError: false, // on_cancel ran successfully, so workflow completes without error
	}
}

// waitForTimerStarted blocks until a TIMER_STARTED event appears in the workflow
// history, meaning a script sleep() is executing and a cancel will land
// while it is pending. Uses a blocking history iterator (waitNewEvent=true) so
// no polling sleep is needed.
func waitForTimerStarted(t *testing.T, c client.Client, wr client.WorkflowRun) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	iter := c.GetWorkflowHistory(ctx, wr.GetID(), wr.GetRunID(),
		true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			if ctx.Err() != nil {
				t.Fatalf("timed out waiting for script sleep timer to start")
			}
			t.Fatalf("failed to read workflow history: %v", err)
		}
		if ev.GetEventType() == enums.EVENT_TYPE_TIMER_STARTED {
			return
		}
	}
	t.Fatalf("workflow history ended without a timer event")
}

// waitForWorkflowClosed blocks until the workflow reaches a terminal state and
// returns the close event type. Uses a blocking history iterator
// (waitNewEvent=true) so no polling sleep is needed.
func waitForWorkflowClosed(t *testing.T, c client.Client, wr client.WorkflowRun) enums.EventType {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	iter := c.GetWorkflowHistory(ctx, wr.GetID(), wr.GetRunID(),
		true, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	ev, err := iter.Next()
	if err != nil {
		if ctx.Err() != nil {
			t.Fatalf("timed out waiting for workflow to close")
		}
		t.Fatalf("failed to read close event: %v", err)
	}
	return ev.GetEventType()
}

// testOnCancelBeforeFailureRetry covers the scenario where the workflow is cancelled while
// main_workflow itself is sleeping, so cancel is already pending by the time error handling
// runs. Without versioning the on_cancel handler would fire twice: once from the pre-on_failure
// block and again from inside the on_failure retry loop. The version marker
// "script-workflow-cancel-skips-failure" gates the early exit so on_cancel runs exactly once.
func testOnCancelBeforeFailureRetry(t *testing.T) testArgs {
	return testArgs{
		scriptName: "on_cancel_before_failure_test.star",
		scriptBody: `
def main_workflow(node_id):
    """Main workflow that sleeps, allowing cancellation before it exits.

    Args:
        node_id: string, test node identifier
    """
    sleep("30s")
    fail("main workflow continued after sleep")

def failure_handler(node_id, error=None, errors=None):
    """Failure handler registered alongside on_cancel.

    Never expected to run: the versioned early return skips on_failure when cancel
    was already pending. Fails immediately so a regression shows up as a second
    on_cancel call rather than a long hang.

    Args:
        node_id: string, test node identifier
        error: string, most recent error
        errors: list[string], error history
    """
    fail("failure handler must not run when cancel was already pending")

def cancel_handler(node_id):
    """Cancel handler that counts invocations.

    Args:
        node_id: string, test node identifier

    Returns:
        dict: result with invocation count
    """
    count = (globals.get("cancel_handler_calls") or 0) + 1
    globals.set("cancel_handler_calls", count)
    return {"cancel_handler_calls": count}

register_workflow(main_workflow, on_failure=failure_handler, on_cancel=cancel_handler)
`,
		functionName: "main_workflow",
		workflowStartArgs: map[string]any{
			"node_id": "test-node",
		},
		duringWorkflowTest: func(t *testing.T, c client.Client, wr client.WorkflowRun) {
			// Wait until main_workflow's sleep() timer exists in history before
			// cancelling. A fixed sleep races workflow startup (script fetch,
			// module-config activities) and can cancel before on_cancel is reachable.
			waitForTimerStarted(t, c, wr)

			if err := c.CancelWorkflow(t.Context(), wr.GetID(), wr.GetRunID()); err != nil {
				t.Fatalf("failed to cancel workflow: %v", err)
			}

			if closeEvent := waitForWorkflowClosed(t, c, wr); closeEvent != enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
				t.Fatalf("expected workflow Completed after on_cancel, got close event: %v", closeEvent)
			}

			var result map[string]any
			queryHandlerResult(t, c, wr, "cancel_handler", &result)
			if count := result["cancel_handler_calls"]; count != float64(1) {
				t.Errorf("expected exactly one call to cancel_handler, got %v", count)
			}
		},
		expectError: false,
	}
}

// cancelSkipsFailureScript has on_failure handlers that can complete on a canceled
// context, so running either one after cancellation would complete the workflow
// instead of canceling it.
const cancelSkipsFailureScript = `
def wait():
    '''Wait to be canceled.'''
    sleep("1h")

def fail_now():
    '''Fail before cancellation.'''
    fail("expected failure")

def swallow():
    '''Turn the cancellation into a plain failure.'''
    result = sleep("1h", maestro = {"use_result": True})
    fail("sleep returned %s" % result)

def ignore(error=None, errors=None):
    '''Return without calling a module.

    Args:
        error: string, most recent error.
        errors: list[string], error history.
    '''
    return

def retry(error=None, errors=None):
    '''Turn the cancellation into a plain failure on the first attempt, and return on any retry.

    Args:
        error: string, most recent error.
        errors: list[string], error history.
    '''
    if len(errors) > 1:
        return
    result = sleep("1h", maestro = {"use_result": True})
    fail("sleep returned %s" % result)

register_workflow(wait, on_failure = ignore)
register_workflow(fail_now, on_failure = retry)
register_workflow(swallow, on_failure = ignore)
`

// testCancelWithoutOnCancel cancels functionName once its first timer starts. Without
// on_cancel the run must close canceled, never through a completed on_failure.
func testCancelWithoutOnCancel(functionName string) testArgs {
	return testArgs{
		scriptName:   "cancel_skips_failure_test.star",
		scriptBody:   cancelSkipsFailureScript,
		functionName: functionName,
		duringWorkflowTest: func(t *testing.T, c client.Client, wr client.WorkflowRun) {
			waitForTimerStarted(t, c, wr)
			if err := c.CancelWorkflow(t.Context(), wr.GetID(), wr.GetRunID()); err != nil {
				t.Fatalf("failed to cancel workflow: %v", err)
			}
			if closeEvent := waitForWorkflowClosed(t, c, wr); closeEvent != enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED {
				t.Fatalf("expected workflow Canceled, got close event: %v", closeEvent)
			}
		},
		expectError: true,
	}
}

// checkCleanupOpportunities expects the run plus at least one replay. Every query
// replays the workflow and reaches the cleaner again. The test's own query is one,
// and the featureflags consistency check, which queries running workflows every
// five minutes, can add another.
func checkCleanupOpportunities(t *testing.T, got, handlerAttempts int) {
	t.Helper()
	// Each run cleans up after script initialization, the main function and each handler attempt.
	cleanupOpportunitiesPerRun := 2 + handlerAttempts
	if got < 2*cleanupOpportunitiesPerRun || got%cleanupOpportunitiesPerRun != 0 {
		t.Errorf("Expected a multiple of %d cleanup opportunities, at least %d, got: %d",
			cleanupOpportunitiesPerRun, 2*cleanupOpportunitiesPerRun, got)
		return
	}
	t.Logf("Cleanup occurred %d times as expected", got)
}

type testSessionCleaner struct {
	t        *testing.T
	wfcounts map[string]int
}

func (fn *testSessionCleaner) CleanupWorkflow(ctx workflow.Context) error {
	if ctx == nil {
		return errors.New("context is nil")
	}
	if fn.wfcounts == nil {
		fn.wfcounts = make(map[string]int)
	}
	info := workflow.GetInfo(ctx)
	key := fmt.Sprintf("%s/%s", info.WorkflowExecution.ID, info.WorkflowExecution.RunID)
	fn.wfcounts[key] += 1
	workflow.GetLogger(ctx).Debug("cleanup opportunity", "instance", fn.wfcounts[key], "key", key)
	fn.t.Logf("cleanup opportunity #%d for %s - logger: %v (%T)", fn.wfcounts[key], key, workflow.GetLogger(ctx), workflow.GetLogger(ctx))
	return nil
}

func (fn *testSessionCleaner) Doc() string {
	return "doc"
}

func (fn *testSessionCleaner) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return make(scriptrt.StarDict)
}
