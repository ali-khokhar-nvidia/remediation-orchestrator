// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func cleanupIntegrationAnalysisLog(t *testing.T, analysisLog *scriptworkflow.AnalysisLog) {
	t.Helper()
	if analysisLog == nil {
		return
	}
	t.Cleanup(func() {
		if err := analysisLog.Close(); err != nil {
			t.Errorf("close analysis log: %v", err)
		}
	})
}

const starlarkFunctionTestScript = `
def succeed():
    return 7

def fail():
    return 1 // 0
`

func TestEnvironmentContextSurvivesTestCleanup(t *testing.T) {
	var env *TestEnvironment
	t.Run("owner", func(t *testing.T) {
		env = NewTestEnvironment(t, WithMockDB())
		t.Cleanup(func() {
			if err := env.Context().Err(); err != nil {
				t.Errorf("environment canceled before its cleanup: %v", err)
			}
		})
	})
	if err := env.Context().Err(); !errors.Is(err, context.Canceled) {
		t.Errorf("environment context after cleanup = %v, want canceled", err)
	}
}

func TestMiniSlurmStopsAfterCoreShutdown(t *testing.T) {
	stopped := false
	t.Run("owner", func(t *testing.T) {
		env := NewTestEnvironment(t, WithMockDB())
		address, err := url.Parse(env.ServerURL)
		if err != nil {
			t.Fatal(err)
		}
		env.MiniSlurm = &cleanupMiniSlurm{onStop: func() {
			stopped = true
			if !errors.Is(env.Context().Err(), context.Canceled) {
				t.Error("MiniSlurm stopped before environment cancellation")
			}
			connection, err := net.DialTimeout("tcp", address.Host, time.Second)
			if err == nil {
				connection.Close()
				t.Error("MiniSlurm stopped while the core HTTP listener was still open")
			}
		}}
	})
	if !stopped {
		t.Error("MiniSlurm was not stopped")
	}
}

type cleanupMiniSlurm struct {
	miniSlurm
	onStop func()
}

func (s *cleanupMiniSlurm) Stop() { s.onStop() }

func TestExecuteStarlarkFunctionSetupFailure(t *testing.T) {
	if os.Getenv("MAESTRO_SCRIPT_SETUP_FAILURE_HELPER") == "1" {
		env := NewTestEnvironment(t, WithMockDB(), WithScript("function_test.star", starlarkFunctionTestScript))
		_, _ = ExecuteStarlarkFunction[int](t, env, "function_test.star", "missing_function", nil)
		t.Log("continued after setup failure")
		return
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, executable, "-test.run=^TestExecuteStarlarkFunctionSetupFailure$", "-test.v")
	command.Env = append(os.Environ(), "MAESTRO_SCRIPT_SETUP_FAILURE_HELPER=1")
	output, err := command.CombinedOutput()
	var exitErr *exec.ExitError
	if ctx.Err() != nil || !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("setup failure did not fail the helper test: %v\n%s", err, output)
	}
	if !strings.Contains(string(output), "function missing_function not found") || strings.Contains(string(output), "continued after setup failure") {
		t.Fatalf("setup failure did not stop the test at the missing function:\n%s", output)
	}
}

func TestExecuteStarlarkFunction(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("function_test.star", starlarkFunctionTestScript),
	)

	got, err := ExecuteStarlarkFunction[int](t, env, "function_test.star", "succeed", nil)
	if err != nil {
		t.Fatalf("execute successful function: %v", err)
	}
	if got != 7 {
		t.Fatalf("execute successful function = %d, want 7", got)
	}

	if _, err := ExecuteStarlarkFunction[int](t, env, "function_test.star", "fail", nil); err == nil {
		t.Fatal("execute failing function returned nil error")
	} else if !strings.Contains(err.Error(), "floored division by zero") {
		t.Fatalf("execute failing function error = %v, want division failure", err)
	}
}

func TestExecuteStarlarkFunctionAndReplay(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("function_test.star", starlarkFunctionTestScript),
	)

	t.Run("replays successful workflow", func(t *testing.T) {
		got, err := ExecuteStarlarkFunctionAndReplay[int](t, env, "function_test.star", "succeed", nil)
		if err != nil {
			t.Fatalf("execute and replay successful function: %v", err)
		}
		if got != 7 {
			t.Fatalf("execute and replay successful function = %d, want 7", got)
		}
	})

	t.Run("skips replay after workflow failure", func(t *testing.T) {
		replayed := false
		_, err := executeStarlarkFunctionAndReplay[int](
			t,
			env,
			"function_test.star",
			"fail",
			nil,
			func(client.WorkflowRun) error {
				replayed = true
				return nil
			},
		)
		if err == nil {
			t.Fatal("execute failing function returned nil error")
		}
		if !strings.Contains(err.Error(), "floored division by zero") {
			t.Fatalf("execute failing function error = %v, want division failure", err)
		}
		if replayed {
			t.Fatal("replayed a failed workflow")
		}
	})

	t.Run("returns replay failure", func(t *testing.T) {
		replayErr := errors.New("replay failed")
		got, err := executeStarlarkFunctionAndReplay[int](
			t,
			env,
			"function_test.star",
			"succeed",
			nil,
			func(client.WorkflowRun) error { return replayErr },
		)
		if !errors.Is(err, replayErr) {
			t.Fatalf("execute with replay failure = %v, want %v", err, replayErr)
		}
		if got != 7 {
			t.Fatalf("execute with replay failure = %d, want 7", got)
		}
	})
}

// TestStarlarkAnalysis runs a simple workflow and then analyzes its replay.
func TestStarlarkAnalysis(t *testing.T) {
	t.Parallel()

	// Create a test environment
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		WithScript("analysis_test.star", `
# A simple helper function that will be captured by the hook
def helper_func(val):
  print("Helper called with: " + str(val))
  return val * 2

# The main workflow function
def main_workflow(input_val):
  """
  This is the main workflow function that will be captured by the hook.

  Args:
    input_val: int, The value to pass to the helper function
  """
  print("Main workflow started")
  result = helper_func(input_val)
  testing.assert(result, input_val * 2) # Another hooked call
  print("Main workflow finished")

register_workflow(main_workflow)
`),
	)

	// Prepare arguments for the workflow
	args := map[string]interface{}{
		"input_val": 10,
	}

	// 1. Run the workflow
	workflowRun := env.RunWorkflow("analysis_test.star", "main_workflow", args)

	// Wait for completion
	ctx := t.Context() // Use test context
	err := workflowRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Workflow execution failed: %v", err)
	}

	env.DebugWorkflow(workflowRun)

	// 2. Analyze the replay
	// Store the original replay error, if any, to check later
	analysisLog, analysisErr := scriptworkflow.ReplayAndAnalyze(
		ctx,
		env.TemporalService.GetClient(),
		log.NewStructuredLogger(env.logger),
		env.Runtime,
		workflowRun.GetID(),
		workflowRun.GetRunID(),
	)
	cleanupIntegrationAnalysisLog(t, analysisLog)

	// 3. Validate the analysis results (including timing)
	// Check the main analysis error first
	if analysisErr != nil {
		// If replay failed, fail the test
		t.Fatalf("ReplayAndAnalyze failed: %v (original workflow error: %v)", analysisErr, err)
	}

	if analysisLog == nil {
		t.Fatal("analysisLog should not be nil after successful ReplayAndAnalyze")
	}

	if analysisLog.ScriptID == "" {
		t.Error("expected ScriptID to be populated")
	}
	if analysisLog.ScriptName != "analysis_test.star" {
		t.Errorf("expected ScriptName to be 'analysis_test.star', got %q", analysisLog.ScriptName)
	}
	if !strings.Contains(analysisLog.ScriptBody, "def main_workflow(input_val):") {
		t.Errorf("ScriptBody does not seem to be correct: %s", analysisLog.ScriptBody)
	}

	events, readErr := analysisLog.ReadEvents()
	if readErr != nil {
		t.Fatalf("ReadEvents failed: %v", readErr)
	}
	if len(events) != 32 {
		t.Fatalf("Expected exactly 32 events in the log, but got %d", len(events))
	}

	// Define expected event sequence details including function returns
	// and timing checks for ActivityStart events.
	expectedSequence := []struct {
		seqID        int
		eType        scriptworkflow.EventType
		activityType string // Only for activity/workflow events
		funcName     string // Only for Starlark function call/return
		detailsCheck string // Simplified check for args/result/error etc.
	}{
		{1, scriptworkflow.EventTypeActivityStart, "scriptserver/self_insert_workflow_run", "", "WorkflowID"},
		{2, scriptworkflow.EventTypeActivityComplete, "scriptserver/self_insert_workflow_run", "", ""},
		{3, scriptworkflow.EventTypeActivityStart, "scriptserver/get_workflow_logs_url", "", workflowRun.GetID()},
		{4, scriptworkflow.EventTypeActivityComplete, "scriptserver/get_workflow_logs_url", "", "WorkflowLogsURL"},
		{5, scriptworkflow.EventTypeActivityStart, "scriptserver/select_script_version", "", ""},
		{6, scriptworkflow.EventTypeActivityComplete, "scriptserver/select_script_version", "", "analysis_test.star"}, // Check result contains script name
		{7, scriptworkflow.EventTypeActivityStart, "scriptserver/update_workflow_run_script_id", "", ""},
		{8, scriptworkflow.EventTypeActivityComplete, "scriptserver/update_workflow_run_script_id", "", ""},
		{9, scriptworkflow.EventTypeActivityStart, "scriptserver/resolve_dependency_scripts", "", ""},
		{10, scriptworkflow.EventTypeActivityComplete, "scriptserver/resolve_dependency_scripts", "", "DependencyScripts"},
		{11, scriptworkflow.EventTypeActivityStart, "scriptserver/get_all_feature_flags", "", ""},
		{12, scriptworkflow.EventTypeActivityComplete, "scriptserver/get_all_feature_flags", "", "Flags"},
		{13, scriptworkflow.EventTypeFunctionCall, "", "main_workflow", "10"},
		{14, scriptworkflow.EventTypeFunctionCall, "", "print", "Main workflow started"},
		{15, scriptworkflow.EventTypeActivityStart, "builtins/print", "", "Main workflow started"},
		{16, scriptworkflow.EventTypeActivityComplete, "builtins/print", "", "Main workflow started"},
		{17, scriptworkflow.EventTypeFunctionReturn, "", "print", "nil"},
		{18, scriptworkflow.EventTypeFunctionCall, "", "helper_func", "10"},
		{19, scriptworkflow.EventTypeFunctionCall, "", "str", "10"},
		{20, scriptworkflow.EventTypeFunctionReturn, "", "str", "10"},
		{21, scriptworkflow.EventTypeFunctionCall, "", "print", "Helper called with: 10"},
		{22, scriptworkflow.EventTypeActivityStart, "builtins/print", "", "Helper called with: 10"},
		{23, scriptworkflow.EventTypeActivityComplete, "builtins/print", "", "Helper called with: 10"},
		{24, scriptworkflow.EventTypeFunctionReturn, "", "print", "nil"},
		{25, scriptworkflow.EventTypeFunctionReturn, "", "helper_func", "20"},
		{26, scriptworkflow.EventTypeFunctionCall, "", "assert", "20"},
		{27, scriptworkflow.EventTypeFunctionReturn, "", "assert", "nil"},
		{28, scriptworkflow.EventTypeFunctionCall, "", "print", "Main workflow finished"},
		{29, scriptworkflow.EventTypeActivityStart, "builtins/print", "", "Main workflow finished"},
		{30, scriptworkflow.EventTypeActivityComplete, "builtins/print", "", "Main workflow finished"},
		{31, scriptworkflow.EventTypeFunctionReturn, "", "print", "nil"},
		{32, scriptworkflow.EventTypeFunctionReturn, "", "main_workflow", "nil"},
	}

	for i, expected := range expectedSequence {
		if i >= len(events) {
			t.Errorf("Event %d: Missing event, expected %+v", i, expected)
			continue
		}
		actualEvent := events[i]
		if actualEvent.GetSequenceID() != expected.seqID {
			t.Errorf("Event %d: Expected SequenceID %d, got %d (%+v)", i, expected.seqID, actualEvent.GetSequenceID(), actualEvent)
		}
		if actualEvent.GetType() != expected.eType {
			t.Errorf("Event %d: Expected Type %s, got %s (%+v)", i, expected.eType, actualEvent.GetType(), actualEvent)
		}

		// Convert event to map for testing details
		// This is a test helper to avoid refactoring the entire test right now
		eventData, _ := json.Marshal(actualEvent)
		var eventMap map[string]any
		json.Unmarshal(eventData, &eventMap)

		var details map[string]any
		if d, ok := eventMap["details"].(map[string]any); ok {
			details = d
		}

		// Updated check details function to handle both string and structured formats
		checkDetails := func(key, containVal string) {
			if val, ok := details[key]; ok {
				// Handle different data types for structured JSON
				switch v := val.(type) {
				case string:
					// Direct string comparison
					if !strings.Contains(v, containVal) {
						t.Errorf("Event %d (%s): Detail %q %q does not contain expected substring %q",
							i, actualEvent.GetType(), key, v, containVal)
					}
				case []interface{}:
					// For array/slice types (like args)
					foundMatch := false
					for _, item := range v {
						itemStr := fmt.Sprintf("%v", item)
						if strings.Contains(itemStr, containVal) {
							foundMatch = true
							break
						}
					}
					if !foundMatch {
						t.Errorf("Event %d (%s): Detail %q %v does not contain expected substring %q in any element",
							i, actualEvent.GetType(), key, v, containVal)
					}
				case map[string]interface{}:
					// For map types (like kwargs)
					valStr := fmt.Sprintf("%v", v)
					if !strings.Contains(valStr, containVal) {
						t.Errorf("Event %d (%s): Detail %q %v does not contain expected substring %q",
							i, actualEvent.GetType(), key, valStr, containVal)
					}
				default:
					// For any other type, convert to string
					valStr := fmt.Sprintf("%v", v)
					if !strings.Contains(valStr, containVal) {
						t.Errorf("Event %d (%s): Detail %q %v does not contain expected substring %q",
							i, actualEvent.GetType(), key, valStr, containVal)
					}
				}
			} else {
				t.Errorf("Event %d (%s): Missing expected detail key %q", i, actualEvent.GetType(), key)
			}
		}

		switch actualEvent.GetType() {
		case scriptworkflow.EventTypeFunctionCall:
			checkDetails("functionName", expected.funcName)
			if expected.detailsCheck != "" {
				checkDetails("args", expected.detailsCheck)
			}

		case scriptworkflow.EventTypeFunctionReturn:
			checkDetails("functionName", expected.funcName)
			if expected.detailsCheck != "" {
				checkDetails("result", expected.detailsCheck)
			}

		case scriptworkflow.EventTypeActivityStart:
			checkDetails("activityType", expected.activityType)
			if expected.detailsCheck != "" {
				checkDetails("args", expected.detailsCheck)
			}

		case scriptworkflow.EventTypeActivityComplete:
			checkDetails("activityType", expected.activityType)
			if expected.detailsCheck != "" {
				checkDetails("result", expected.detailsCheck)
			}

		case scriptworkflow.EventTypeActivityFail:
			checkDetails("activityType", expected.activityType)
			if expected.detailsCheck != "" {
				checkDetails("error", expected.detailsCheck)
			}
		}
	}
}

// TestStarlarkAnalysis_OnFailure tests the analysis of a workflow that fails and executes an on_failure handler.
func TestStarlarkAnalysis_OnFailure(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("failure_test.star", `
def inner_func():
  fail("this is expected to fail")

def outer_func():
  inner_func()

def on_failure_handler(error = "none"):
  """
  Args:
    error: string, the error that caused the failure
  """
  print("on_failure_handler called with error: " + error)

def main_workflow():
  outer_func()

register_workflow(main_workflow, on_failure=on_failure_handler)
`),
	)

	workflowRun := env.RunWorkflow("failure_test.star", "main_workflow", nil)

	ctx := t.Context()
	err := workflowRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Workflow execution failed unexpectedly: %v", err)
	}

	analysisLog, analysisErr := scriptworkflow.ReplayAndAnalyze(
		ctx,
		env.TemporalService.GetClient(),
		log.NewStructuredLogger(env.logger),
		env.Runtime,
		workflowRun.GetID(),
		workflowRun.GetRunID(),
	)
	cleanupIntegrationAnalysisLog(t, analysisLog)

	if analysisErr != nil {
		t.Fatalf("ReplayAndAnalyze failed: %v", analysisErr)
	}

	if analysisLog == nil {
		t.Fatal("analysisLog should not be nil")
	}

	// Debug: Print all events with timing info
	events, readErr := analysisLog.ReadEvents()
	if readErr != nil {
		t.Fatalf("ReadEvents failed: %v", readErr)
	}
	t.Logf("Total events: %d", len(events))
	for i, event := range events {
		timingInfo := ""
		if event.GetTiming() != nil {
			timingInfo = fmt.Sprintf(", Timing={Timestamp:%v}", event.GetTiming().Timestamp)
		} else {
			timingInfo = ", Timing=<nil>"
		}
		// For display, show the type and a simple string representation
		t.Logf("Event %d: Type=%s, Event=%+v%s", i, event.GetType(), event, timingInfo)
	}

	calls, callsErr := analysisLog.FunctionCalls()
	if callsErr != nil {
		t.Fatalf("FunctionCalls failed: %v", callsErr)
	}

	// Debug: Print all function calls with timing
	for i, call := range calls {
		t.Logf("Call %d: %s, Error: %v, Timestamp: %v", i, call.FunctionName, call.Error, call.Timestamp)
	}

	// Find the bailout time from OnFailureHandlerStarted event
	var bailoutTime time.Time
	for _, event := range events {
		if event.GetType() == scriptworkflow.OnFailureHandlerStarted {
			// Type assert to OnFailureHandlerStartedEvent
			if onFailureEvent, ok := event.(*scriptworkflow.OnFailureHandlerStartedEvent); ok {
				bailoutTime = onFailureEvent.Details.BailoutTime
			}
			break
		}
	}

	if len(calls) < 4 {
		t.Fatalf("expected at least 4 function calls, got %d", len(calls))
	}

	// All functions in the call chain should have the error (propagated)
	// This is how Starlark works - errors bubble up through the call chain
	mainWorkflowCall := findCall(t, calls, "main_workflow")
	if mainWorkflowCall.Error == nil {
		t.Errorf("expected main_workflow to have the error (propagated), but got nil")
	} else if !strings.Contains(mainWorkflowCall.Error.Error, "this is expected to fail") {
		t.Errorf("main_workflow error should contain 'this is expected to fail', got %v", mainWorkflowCall.Error)
	}

	outerFuncCall := findCall(t, calls, "outer_func")
	if outerFuncCall.Error == nil {
		t.Errorf("expected outer_func to have the error (propagated), but got nil")
	} else if !strings.Contains(outerFuncCall.Error.Error, "this is expected to fail") {
		t.Errorf("outer_func error should contain 'this is expected to fail', got %v", outerFuncCall.Error)
	}

	innerFuncCall := findCall(t, calls, "inner_func")
	if innerFuncCall.Error == nil {
		t.Errorf("expected inner_func to have the error (propagated), but got nil")
	} else if !strings.Contains(innerFuncCall.Error.Error, "this is expected to fail") {
		t.Errorf("inner_func error should contain 'this is expected to fail', got %v", innerFuncCall.Error)
	}

	// The actual failed function should be "fail"
	failCall := findCall(t, calls, "fail")
	if failCall.Error == nil {
		t.Error("expected fail to have an error")
	} else if !strings.Contains(failCall.Error.Error, "this is expected to fail") {
		t.Errorf("fail error mismatch: got %q", failCall.Error.Error)
	}

	onFailureHandlerCall := findCall(t, calls, "on_failure_handler")
	if onFailureHandlerCall.Error != nil {
		t.Errorf("expected on_failure_handler to not have an error, got %v", onFailureHandlerCall.Error)
	}

	// Verify that errored functions have proper timing that matches bailout time
	if !bailoutTime.IsZero() {
		// Check that the errored functions have timing info
		erroredFuncs := []string{"main_workflow", "outer_func", "inner_func", "fail"}
		for _, fnName := range erroredFuncs {
			// Find the corresponding FunctionCall event in the analysis events
			for _, event := range events {
				if event.GetType() == scriptworkflow.EventTypeFunctionCall {
					// Type assert to FunctionCallEvent
					if fcEvent, ok := event.(*scriptworkflow.FunctionCallEvent); ok {
						if fcEvent.Details.FunctionName == fnName {
							if event.GetTiming() == nil {
								t.Errorf("Function %s should have timing info but has none", fnName)
							}
							// Note: With simplified timing, each event just has its own timestamp
							// The timeline can determine incomplete functions by checking for matching returns
						}
					}
				}
			}
		}
	}
}

// TimingCheck defines expected timing attributes for validation.
type TimingCheck struct {
	ScheduledEventID int64
	Attempt          int32
}

// Define custom struct types for testing serialization
type SimpleStruct struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

func (s SimpleStruct) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name": scriptrt.MakeStarValue("The name of the struct.", s.Name),
		"age":  scriptrt.MakeStarValue("The age of the struct.", s.Age),
		"function": scriptrt.MakeStarFn("The function of the struct.", []scriptrt.Param{}, []scriptrt.Return{
			{Name: "result", Doc: "The result of the function."},
		}, func(_ *starlark.Thread) (any, error) { return "hello", nil }),
	}
}

type StructWithUnexported struct {
	Exported   string `json:"exported"`
	unexported string // Should be ignored by JSON marshaller
	Number     int    `json:"number"`
}

func (s StructWithUnexported) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"exported": scriptrt.MakeStarValue("The exported field of the struct.", s.Exported),
		"number":   scriptrt.MakeStarValue("The number field of the struct.", s.Number),
	}
}

type CustomStarlarkValue struct {
	Value string
}

func (c CustomStarlarkValue) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{"value": scriptrt.MakeStarValue("The value of the struct.", c.Value)}
}

func (c CustomStarlarkValue) String() string {
	return c.Value
}

func (c CustomStarlarkValue) Type() string {
	return "custom"
}

func (c CustomStarlarkValue) Truth() starlark.Bool {
	return starlark.Bool(c.Value != "")
}

func (c CustomStarlarkValue) Hash() (uint32, error) {
	return 0, nil
}

func (c CustomStarlarkValue) Freeze() {}

// TestStarlarkAnalysisComplexTypes tests ReplayAndAnalyze with various complex data types
// returned from Starlark functions or used as arguments, ensuring the custom JSON marshaller
// handles them gracefully.
func TestStarlarkAnalysisComplexTypes(t *testing.T) {
	t.Parallel()

	mockData := map[string]interface{}{
		"custom":     starlark.Value(CustomStarlarkValue{Value: "custom"}),
		"simple":     SimpleStruct{Name: "Simple", Age: 30},
		"unexported": StructWithUnexported{Exported: "visible", unexported: "hidden", Number: 42},
		"unserializable": map[string]any{
			"StringField": "hello",
			"ChanField":   make(chan int), // Unserializable
			"FuncField":   func() {},      // Unserializable
		},
	}

	mockTestingModule := scriptrt.ModuleFunc("analysis_test",
		func(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
			return scriptrt.StarDict{
				"get_custom_struct": scriptrt.MakeStarFn(
					"Returns a mock Go struct based on name.",
					[]scriptrt.Param{{Name: "name", Doc: "The name of the struct to return."}},
					[]scriptrt.Return{{Name: "struct_val", Doc: "A mock Go struct."}},
					func(_ *starlark.Thread, name string) (any, error) {
						if data, ok := mockData[name]; ok {
							return data, nil
						}
						return nil, fmt.Errorf("no mock data found for struct name: %s", name)
					},
				),
				"get_map_with_unserializable": scriptrt.MakeStarFn(
					"Returns a map containing unserializable Go types.",
					[]scriptrt.Param{},
					[]scriptrt.Return{{Name: "map_val", Doc: "A map containing unserializable Go types."}},
					func(_ *starlark.Thread) (any, error) {
						if data, ok := mockData["unserializable"]; ok {
							return data, nil
						}
						return nil, fmt.Errorf("no mock data found for 'unserializable'")
					},
				),
			}
		},
		scriptrt.MakeStarType("SimpleStruct", SimpleStruct{}),
		scriptrt.MakeStarType("StructWithUnexported", StructWithUnexported{}),
	)

	testCases := []struct {
		name              string
		scriptContent     string
		workflowArgs      map[string]interface{}
		expectWorkflowErr bool // Whether ReplayAndAnalyze itself is expected to error (e.g., correlation)
	}{
		{
			name: "return_simple_struct",
			scriptContent: `
def main_workflow():
  """Run the workflow.

  Returns:
      any: workflow result.
  """
  s = analysis_test.get_custom_struct("simple") # Use testing module to get Go struct
  print("Got struct: " + str(s))
  print(s.function())
  print(None)
  print(analysis_test.get_custom_struct("custom"))
  print(starFn)

  return s

def starFn():
  return "hello"

register_workflow(main_workflow)
`,
			workflowArgs: map[string]interface{}{},
		},
		{
			name: "return_struct_with_unexported",
			scriptContent: `
def main_workflow():
  """Run the workflow.

  Returns:
      any: workflow result.
  """
  s = analysis_test.get_custom_struct("unexported")
  print("Got struct: " + str(s))
  return s

register_workflow(main_workflow)
`,
			workflowArgs: map[string]interface{}{},
		},
		{
			name: "nested_map_list",
			scriptContent: `
def main_workflow():
  """Run the workflow.

  Returns:
      dict: workflow result.
  """
  data = {
    "key1": "value1",
    "list": [1, "two", 3.0, True, None, {"nested_key": "nested_val"}],
    "map": {
      "a": 10,
      "b": [False, None],
    }
  }
  print("Returning complex data")
  return data

register_workflow(main_workflow)
`,
			workflowArgs: map[string]interface{}{},
		},
		{
			name: "return_map_with_unserializable",
			scriptContent: `
def main_workflow():
  # this should not even be allowed to load into scriptrt. Let's ensure it is banned.
  """Run the workflow.

  Returns:
      dict: workflow result.
  """
  data = analysis_test.get_map_with_unserializable()
  print("Got map with potentially unserializable Go types: " + str(data))
  # Starlark's str() might handle these types differently, but they exist in the Go map
  return data

register_workflow(main_workflow)
`,
			workflowArgs:      map[string]interface{}{},
			expectWorkflowErr: true,
		},
	}

	for _, tc := range testCases {
		tc := tc // Capture range variable
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env := NewTestEnvironment(t,
				WithMockDB(),
			)
			// Load the defined mock module into the runtime
			if err := env.Runtime.LoadModules(scriptrt.NewModules(scriptrt.WithModule("analysis_test", mockTestingModule))); err != nil {
				t.Fatal(err)
			}

			err := env.AddScript(tc.name+".star", tc.scriptContent)
			if err != nil {
				t.Fatalf("Failed to add script: %v", err)
			}

			workflowRun := env.RunWorkflow(tc.name+".star", "main_workflow", tc.workflowArgs)
			ctx := t.Context()
			err = workflowRun.Get(ctx, nil) // Wait for completion
			if err != nil && !tc.expectWorkflowErr {
				t.Fatalf("Workflow execution failed unexpectedly: %v", err)
			}

			analysisLog, analysisErr := scriptworkflow.ReplayAndAnalyze(
				ctx,
				env.TemporalService.GetClient(),
				log.NewStructuredLogger(env.logger),
				env.Runtime,
				workflowRun.GetID(),
				workflowRun.GetRunID(),
			)
			cleanupIntegrationAnalysisLog(t, analysisLog)

			if analysisErr != nil {
				// If replay failed, fail the test
				t.Fatalf("ReplayAndAnalyze failed unexpectedly: %v (original workflow error: %v)", analysisErr, err)
			}

			if analysisLog == nil {
				t.Fatal("analysisLog should not be nil after ReplayAndAnalyze")
			}

			t.Run("VerifyHTTPEndpoint", func(t *testing.T) {
				verifyAnalysisEndpoint(t, env, workflowRun.GetID(), workflowRun.GetRunID())
			})
		})
	}
}

// Helper to verify the /script/debug/data endpoint for a given workflow run
func verifyAnalysisEndpoint(t *testing.T, env *TestEnvironment, workflowID, runID string) {
	reqUrl := fmt.Sprintf("%s/api/v1/script/debug?workflow_id=%s&run_id=%s", env.ServerURL, workflowID, runID)
	req, err := http.NewRequestWithContext(env.ctx, "GET", reqUrl, nil)
	if err != nil {
		t.Fatalf("Failed to create http request: %v", err)
	}

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("Failed to call analysis endpoint: %v", err)
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("Failed to read response body: %v", err)
	}

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Expected status %d from analysis endpoint, got %d. Body: %s", http.StatusOK, resp.StatusCode, string(bodyBytes))
	}

	// Try to unmarshal the response to ensure it's valid JSON
	var log scriptworkflow.AnalysisLog
	defer log.Close()
	if err := json.Unmarshal(bodyBytes, &log); err != nil {
		t.Fatalf("Failed to unmarshal JSON response from analysis endpoint: %v\nBody: %s", err, string(bodyBytes))
	}

	// Basic check on the unmarshalled log
	if log.EventCount() == 0 {
		t.Error("Analysis log from HTTP endpoint has no events")
	}
}

func findCall(t *testing.T, calls []scriptworkflow.FunctionCall, name string) scriptworkflow.FunctionCall {
	for _, call := range calls {
		if call.FunctionName == name {
			return call
		}
	}
	t.Fatalf("could not find function call with name %s", name)
	return scriptworkflow.FunctionCall{}
}

// TestStarlarkAnalysis_WithSleep tests that sleep (timer) events are properly captured
func TestStarlarkAnalysis_WithSleep(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("sleep_test.star", `
def main_workflow():
	"""Test workflow with sleep to verify timer events are captured.

	Returns:
	    string: workflow result.
	"""
	print("Starting workflow")
	sleep("100ms")  # Sleep for 100 milliseconds
	print("After sleep")
	return "completed"

register_workflow(main_workflow)
`),
	)

	workflowRun := env.RunWorkflow("sleep_test.star", "main_workflow", nil)

	ctx := t.Context()
	err := workflowRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("Workflow execution failed: %v", err)
	}

	analysisLog, analysisErr := scriptworkflow.ReplayAndAnalyze(
		ctx,
		env.TemporalService.GetClient(),
		log.NewStructuredLogger(env.logger),
		env.Runtime,
		workflowRun.GetID(),
		workflowRun.GetRunID(),
	)
	cleanupIntegrationAnalysisLog(t, analysisLog)

	if analysisErr != nil {
		t.Fatalf("ReplayAndAnalyze failed: %v", analysisErr)
	}

	if analysisLog == nil {
		t.Fatal("analysisLog should not be nil")
	}

	// Debug: print all events
	events, readErr := analysisLog.ReadEvents()
	if readErr != nil {
		t.Fatalf("ReadEvents failed: %v", readErr)
	}
	t.Logf("Total events: %d", len(events))
	for i, event := range events {
		t.Logf("Event %d: Type=%s", i, event.GetType())
	}

	// Timer events would be nice to have but aren't critical since we have
	// accurate timestamps on function calls from workflow.Now()
	// The important part is that function calls have proper timestamps

	// Check that sleep function call has proper timestamp from workflow.Now()
	calls, callsErr := analysisLog.FunctionCalls()
	if callsErr != nil {
		t.Fatalf("FunctionCalls failed: %v", callsErr)
	}
	sleepCall := findCall(t, calls, "sleep")
	if sleepCall.Timestamp.IsZero() {
		t.Error("sleep function call should have a timestamp from workflow.Now()")
	}
}

func assertChildWorkflowCorrelations(t *testing.T, events []scriptworkflow.Event, want int) {
	t.Helper()
	starts := make(map[int]*scriptworkflow.ChildWorkflowStartEvent)
	completions := make(map[int]*scriptworkflow.ChildWorkflowCompleteEvent)
	for _, event := range events {
		switch event := event.(type) {
		case *scriptworkflow.ChildWorkflowStartEvent:
			starts[event.GetSequenceID()] = event
		case *scriptworkflow.ChildWorkflowCompleteEvent:
			completions[event.Details.ChildWorkflowStartSequenceID] = event
		}
	}
	if len(starts) != want {
		t.Errorf("child workflow starts = %d, want %d", len(starts), want)
	}
	if len(completions) != want {
		t.Errorf("child workflow completions = %d, want %d", len(completions), want)
	}
	for sequenceID, start := range starts {
		if start.Details.WorkflowID == "" || start.Details.RunID == "" {
			t.Errorf("child start %d has empty execution IDs: workflow=%q run=%q", sequenceID, start.Details.WorkflowID, start.Details.RunID)
		}
		complete, ok := completions[sequenceID]
		if !ok {
			t.Errorf("child start %d has no completion", sequenceID)
			continue
		}
		if complete.Details.WorkflowID == "" || complete.Details.RunID == "" {
			t.Errorf("child completion for start %d has empty execution IDs: workflow=%q run=%q", sequenceID, complete.Details.WorkflowID, complete.Details.RunID)
		}
		if start.Details.WorkflowID != complete.Details.WorkflowID || start.Details.RunID != complete.Details.RunID {
			t.Errorf(
				"child start %d execution = %s/%s, completion = %s/%s",
				sequenceID,
				start.Details.WorkflowID,
				start.Details.RunID,
				complete.Details.WorkflowID,
				complete.Details.RunID,
			)
		}
	}
}

// TestStarlarkAnalysis_WithChildWorkflows tests that analysis replay works for
// parent workflows that launch child workflows, including the concurrent case
// using patterns.select() which requires the SDK's internal future types.
func TestStarlarkAnalysis_WithChildWorkflows(t *testing.T) {
	t.Parallel()

	t.Run("single child with get", func(t *testing.T) {
		t.Parallel()

		env := NewTestEnvironment(t,
			WithMockDB(),
			WithModuleConfig("testing", ``),
			WithScript("analysis_child.star", `
def child_workflow(val):
  """A child that doubles a value.

  Args:
    val: int, input value.

  Returns:
      dict: workflow result.
  """
  return {"doubled": val * 2}

register_workflow(child_workflow)
`),
			WithScript("analysis_parent_single.star", `
def parent_workflow():
  """Launch one child and wait for the result."""
  handle = childworkflow.run_workflow("analysis_child.star", "child_workflow", {"val": 5})
  result = handle.get()
  testing.assert(result.status, "passed")

register_workflow(parent_workflow)
`),
		)

		workflowRun := env.RunWorkflow("analysis_parent_single.star", "parent_workflow", nil)
		ctx := t.Context()
		if err := workflowRun.Get(ctx, nil); err != nil {
			t.Fatalf("workflow execution failed: %v", err)
		}

		analysisLog, analysisErr := scriptworkflow.ReplayAndAnalyze(
			ctx,
			env.TemporalService.GetClient(),
			log.NewStructuredLogger(env.logger),
			env.Runtime,
			workflowRun.GetID(),
			workflowRun.GetRunID(),
		)
		cleanupIntegrationAnalysisLog(t, analysisLog)
		if analysisErr != nil {
			t.Fatalf("ReplayAndAnalyze failed: %v", analysisErr)
		}
		if analysisLog == nil {
			t.Fatal("analysisLog should not be nil")
		}

		events, readErr := analysisLog.ReadEvents()
		if readErr != nil {
			t.Fatalf("ReadEvents failed: %v", readErr)
		}
		assertChildWorkflowCorrelations(t, events, 1)
	})

	t.Run("concurrent children with patterns.select", func(t *testing.T) {
		t.Parallel()

		env := NewTestEnvironment(t,
			WithMockDB(),
			WithModuleConfig("testing", ``),
			WithScript("analysis_select_child.star", `
def fast_child():
  """A child workflow.


  Returns:
      dict: workflow result.
  """
  return {"winner": "fast"}

def slow_child():
  """Another child workflow.


  Returns:
      dict: workflow result.
  """
  return {"winner": "slow"}

register_workflow(fast_child)
register_workflow(slow_child)
`),
			WithScript("analysis_select_parent.star", `
def parent_workflow():
  """Launch two children and use patterns.select to wait for one."""
  child_a = childworkflow.run_workflow("analysis_select_child.star", "fast_child", {})
  child_b = childworkflow.run_workflow("analysis_select_child.star", "slow_child", {})

  selected = patterns.select("wait for child", {
    child_a: lambda p: "a",
    child_b: lambda p: "b",
  })
  testing.assert(selected in ["a", "b"], True)

  result_a = child_a.get()
  result_b = child_b.get()
  testing.assert(result_a.status, "passed")
  testing.assert(result_b.status, "passed")

register_workflow(parent_workflow)
`),
		)

		workflowRun := env.RunWorkflow("analysis_select_parent.star", "parent_workflow", nil)
		ctx := t.Context()
		if err := workflowRun.Get(ctx, nil); err != nil {
			t.Fatalf("workflow execution failed: %v", err)
		}

		analysisLog, analysisErr := scriptworkflow.ReplayAndAnalyze(
			ctx,
			env.TemporalService.GetClient(),
			log.NewStructuredLogger(env.logger),
			env.Runtime,
			workflowRun.GetID(),
			workflowRun.GetRunID(),
		)
		cleanupIntegrationAnalysisLog(t, analysisLog)
		if analysisErr != nil {
			t.Fatalf("ReplayAndAnalyze failed: %v", analysisErr)
		}
		if analysisLog == nil {
			t.Fatal("analysisLog should not be nil")
		}

		events, readErr := analysisLog.ReadEvents()
		if readErr != nil {
			t.Fatalf("ReadEvents failed: %v", readErr)
		}
		assertChildWorkflowCorrelations(t, events, 2)
	})
}
