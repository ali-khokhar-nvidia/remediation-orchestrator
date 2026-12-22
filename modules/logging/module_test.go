// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"weak"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestLoggingLevelsAndFields(t *testing.T) {
	for _, name := range []string{"debug", "info", "warn", "error"} {
		t.Run(name, func(t *testing.T) {
			var output bytes.Buffer
			logger := captureLogger(t, &output, slog.LevelDebug)
			runtime := newRuntime(logger)
			_, err := runtime.LoadScript(&scriptrt.Script{
				Name: "inventory.star",
				Contents: `logging.` + name + `("Inventory collected", fields={
    "devices": 42, "ready": True, "source": "inventory",
    "duration": 1.5, "details": {"missing": None},
})`,
			})
			if err != nil {
				t.Fatal(err)
			}

			var record map[string]any
			if err := json.Unmarshal(output.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			delete(record, "time")
			want := map[string]any{
				"level":       map[string]string{"debug": "DEBUG", "info": "INFO", "warn": "WARN", "error": "ERROR"}[name],
				"msg":         "Inventory collected",
				"component":   "script",
				"script_name": "inventory.star",
				"devices":     float64(42),
				"ready":       true,
				"source":      "inventory",
				"duration":    1.5,
				"details":     map[string]any{"missing": nil},
			}
			if !reflect.DeepEqual(record, want) {
				t.Errorf("log = %#v, want %#v", record, want)
			}
		})
	}
}

func TestLoggingDefaultsAndSuppression(t *testing.T) {
	for _, test := range []struct {
		name    string
		script  string
		options []scriptrt.SessionOption
		wantLog bool
	}{
		{name: "default fields", script: `logging.info("message")`, wantLog: true},
		{name: "level filtering", script: `logging.debug("message")`},
		{name: "validation", script: `logging.info("message")`, options: []scriptrt.SessionOption{scriptrt.WithValidationSession()}},
		{name: "metadata validation", script: `logging.info("message")`, options: []scriptrt.SessionOption{scriptrt.WithMetadataValidationSession()}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			runtime := newRuntime(captureLogger(t, &output, slog.LevelInfo))
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "logging.star", Contents: test.script}, test.options...)
			if err != nil {
				t.Fatal(err)
			}
			if got := output.Len() > 0; got != test.wantLog {
				t.Errorf("emitted log = %v, want %v; output: %s", got, test.wantLog, &output)
			}
		})
	}
}

func TestImportedLoggingUsesCaller(t *testing.T) {
	var output bytes.Buffer
	rt := newRuntime(captureLogger(t, &output, slog.LevelInfo))
	deps := scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{
		"shared.star": {Name: "shared.star", Contents: `
write = logging.info
write("import")
def report(message):
    write(message)
`},
	})
	for _, name := range []string{"breakfix.star", "other.star"} {
		root := &scriptrt.Script{Name: name, Contents: `
load("shared.star", "report")
report("load")
def main():
    report("run")
`}
		if _, err := rt.LoadScript(root, deps, scriptrt.WithMetadataValidationSession()); err != nil {
			t.Fatal(err)
		}
		if output.Len() != 0 {
			t.Fatalf("validation logged %s", &output)
		}
		session, err := rt.LoadScript(root, deps)
		if err != nil {
			t.Fatal(err)
		}
		main, err := session.GetGlobal("main")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := session.Execute(main, &scriptrt.Args{}); err != nil {
			t.Fatal(err)
		}
		decoder := json.NewDecoder(&output)
		for _, message := range []string{"import", "load", "run"} {
			var record map[string]any
			if err := decoder.Decode(&record); err != nil {
				t.Fatal(err)
			}
			if record["msg"] != message {
				t.Fatalf("expected %q, got %v", message, record)
			}
			if message == "import" {
				if record["loaded_script"] != "shared.star" {
					t.Errorf("lost dependency attribution: %v", record)
				}
			} else if record["script_name"] != name || record["loaded_script"] != nil {
				t.Errorf("wanted caller %q, got %v", name, record)
			}
		}
	}
}

func TestLoggingUsesREPLLogger(t *testing.T) {
	var output bytes.Buffer
	rt := newRuntime(captureLogger(t, &output, slog.LevelInfo))
	repl := scriptrt.NewREPLSession(rt, nil)
	_, printed, err := repl.Execute(`logging.info("from REPL")`)
	if err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record["session"] != "repl" || record["msg"] != "from REPL" || printed != "None" {
		t.Fatalf("REPL log = %v, printed = %q", record, printed)
	}
}

func TestLoggingUsesActivityLogger(t *testing.T) {
	var output bytes.Buffer
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(captureLogger(t, &output, slog.LevelInfo)))
	env := suite.NewTestActivityEnvironment()
	rt := newRuntime(slogt.New(t))
	session, err := rt.LoadScript(&scriptrt.Script{
		Name:     "activity.star",
		Contents: "def report():\n    print(\"captured\")\n    logging.info(\"callback\")\n",
	})
	if err != nil {
		t.Fatal(err)
	}
	fn, err := session.GetGlobal("report")
	if err != nil {
		t.Fatal(err)
	}
	var captured string
	task := func(ctx context.Context) error {
		_, err := scriptrt.ExecuteFnInActivity(ctx, rt, fn.(*starlark.Function), nil, func(thread *starlark.Thread) {
			thread.Print(thread, "setting up capture")
			thread.Print = func(_ *starlark.Thread, msg string) { captured = msg }
		})
		return err
	}
	env.RegisterActivity(task)
	if _, err := env.ExecuteActivity(task); err != nil {
		t.Fatal(err)
	}
	if captured != "captured" {
		t.Errorf("custom print got %q", captured)
	}
	decoder := json.NewDecoder(&output)
	for _, msg := range []string{"setting up capture", "callback"} {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] != msg || record["ActivityID"] == nil {
			t.Errorf("unexpected activity log: %v", record)
		}
		if msg == "callback" && record["script_name"] != "activity.star" {
			t.Errorf("missing caller: %v", record)
		}
	}
}

// Reuse one Starlark value across loads, even though the current loader
// still asks the module for bindings on each load.
type sharedLogBinding struct {
	scriptrt.StarValue
	value starlark.Value
}

func (b sharedLogBinding) ToStarValue(*scriptrt.Runtime, string) (starlark.Value, error) {
	return b.value, nil
}

func TestDirectCallbacksUseCallingScript(t *testing.T) {
	rt := scriptrt.NewRuntime(slogt.New(t))
	info := NewModule().ToStarDict(nil, nil)["info"]
	value, err := info.ToStarValue(rt, "logging.info")
	if err != nil {
		t.Fatal(err)
	}
	var loads []weak.Pointer[scriptrt.Session]
	var saved *scriptrt.Callback
	rt.LoadModules(scriptrt.NewModules(
		scriptrt.WithModule("logging", scriptrt.ModuleFunc("Shared binding.", func(s *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
			loads = append(loads, weak.Make(s))
			return scriptrt.StarDict{"info": sharedLogBinding{info, value}}
		})),
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("Save the test callback.", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
			return scriptrt.StarDict{
				"save": scriptrt.MakeStarFn("Save a callback.", []scriptrt.Param{{Name: "fn", Doc: "Function to save."}}, nil, func(fn *scriptrt.Callback) error {
					saved = fn
					return nil
				}),
			}
		})),
	))
	helper := &scriptrt.Script{Name: "shared.star", Contents: `
def report():
    logging.info("callback")
    print("source")
`}
	for _, name := range []string{"breakfix.star", "other.star"} {
		name := name
		saved = nil
		session, err := rt.LoadScript(&scriptrt.Script{
			Name:     name,
			Contents: "load(\"shared.star\", \"report\")\ncallback = report\nsave(report)\n",
		}, scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{helper.Name: helper}))
		if err != nil || saved == nil {
			t.Fatalf("registration for %s: %v", name, err)
		}
		report, err := session.GetGlobal("callback")
		if err != nil {
			t.Fatal(err)
		}
		fn, cb := report.(*starlark.Function), saved
		t.Run(name, func(t *testing.T) {
			t.Parallel() // Run only after both roots and imports have been collected.
			var output bytes.Buffer
			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(captureLogger(t, &output, slog.LevelInfo)))
			wf := suite.NewTestWorkflowEnvironment()
			wf.ExecuteWorkflow(func(ctx workflow.Context) error {
				storage := scriptrt.NewThreadLocalStorage("", "")
				storage.SetRunningWorkflow(scriptrt.RunningWorkflow{ScriptID: uuid.UUID{1}, ScriptName: "parent.star", Workflow: "main"})
				ctx = scriptrt.WithThreadLocalStorageInContext(ctx, storage)
				if _, err := scriptrt.ExecuteFn(ctx, rt, fn, nil); err != nil {
					return err
				}
				_, err := cb.Execute(ctx, nil)
				return err
			})
			if err := wf.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			env := suite.NewTestActivityEnvironment()
			task := func(ctx context.Context) error {
				if _, err := cb.ExecuteInActivity(ctx, nil); err != nil {
					return err
				}
				_, err := cb.ExecuteWithArgs(ctx, &scriptrt.Args{})
				return err
			}
			env.RegisterActivity(task)
			if _, err := env.ExecuteActivity(task); err != nil {
				t.Fatal(err)
			}
			decoder := json.NewDecoder(&output)
			for _, tc := range []struct{ path, want string }{
				{"running workflow", "parent.star"},
				{"registered callback", name},
				{"activity", name},
				{"activity with args", name},
			} {
				for _, msg := range []string{"callback", "source"} {
					var record map[string]any
					if err := decoder.Decode(&record); err != nil {
						t.Fatalf("%s: %v", tc.path, err)
					}
					if record["msg"] != msg || record["script_name"] != tc.want {
						t.Errorf("%s: wanted %q for %q, got %v", tc.path, msg, tc.want, record)
					}
					if msg == "source" && record["script_filename"] != helper.Name {
						t.Errorf("%s: lost source file: %v", tc.path, record)
					}
				}
			}
		})
	}
	runtime.GC()
	if len(loads) != 4 {
		t.Fatalf("got %d loads, want two roots and two imports", len(loads))
	}
	for i, ref := range loads {
		if ref.Value() != nil {
			t.Errorf("callback retained session %d", i)
		}
	}
}

func TestDiagnosticsUseInvocationLogger(t *testing.T) {
	var load, plain, run bytes.Buffer
	rt := newRuntime(captureLogger(t, &plain, slog.LevelInfo))
	diagnostics := temporallog.NewStructuredLogger(captureLogger(t, &load, slog.LevelInfo))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "breakfix.star", Contents: `
def report():
    logging.info("structured")
    print("printed")
    fail("rejected")
`}, scriptrt.WithLoadLogger(diagnostics))
	if err != nil {
		t.Fatal(err)
	}
	fn, err := session.GetGlobal("report")
	if err != nil {
		t.Fatal(err)
	}
	report := func(modifiers ...scriptrt.ThreadModifier) error {
		_, err := session.Execute(fn, &scriptrt.Args{}, modifiers...)
		if err == nil || !strings.Contains(err.Error(), "rejected") {
			return errors.New("expected rejection from report")
		}
		return nil
	}
	if err := report(); err != nil {
		t.Fatal(err)
	}
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(captureLogger(t, &run, slog.LevelInfo)))
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error { return report(scriptrt.WithTemporalThreadModifier(ctx)) })
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if load.Len() != 0 {
		t.Errorf("invocation wrote to the load logger: %s", &load)
	}
	for _, out := range []*bytes.Buffer{&plain, &run} {
		decoder := json.NewDecoder(out)
		for _, msg := range []string{"structured", "printed", "error in script"} {
			var record map[string]any
			if err := decoder.Decode(&record); err != nil {
				t.Fatalf("missing %s: %v", msg, err)
			}
			if record["msg"] != msg || record["script_name"] != "breakfix.star" {
				t.Errorf("wanted %q for breakfix.star, got %v", msg, record)
			}
		}
		if decoder.More() {
			t.Error("duplicate diagnostic")
		}
	}
}

func TestLoggingFollowsReplayPolicy(t *testing.T) {
	// A completed workflow with a single task and no activities.
	const history = `{"events":[
		{"eventId":"1","eventType":"WorkflowExecutionStarted","workflowExecutionStartedEventAttributes":{"workflowType":{"name":"report"},"taskQueue":{"name":"test"}}},
		{"eventId":"2","eventType":"WorkflowTaskScheduled","workflowTaskScheduledEventAttributes":{}},
		{"eventId":"3","eventType":"WorkflowTaskStarted","workflowTaskStartedEventAttributes":{"scheduledEventId":"2"}},
		{"eventId":"4","eventType":"WorkflowTaskCompleted","workflowTaskCompletedEventAttributes":{"scheduledEventId":"2","startedEventId":"3"}},
		{"eventId":"5","eventType":"WorkflowExecutionCompleted","workflowExecutionCompletedEventAttributes":{"workflowTaskCompletedEventId":"4"}}
	]}`
	events, err := client.HistoryFromJSON(bytes.NewBufferString(history), client.HistoryJSONOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Reuse the same function across replays with different logging policies.
	var loaderOutput bytes.Buffer
	rt := scriptrt.NewRuntimeWithModules(captureLogger(t, &loaderOutput, slog.LevelInfo), scriptrt.NewModules(
		scriptrt.WithModule("logging", NewModule()),
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("Test load permissions.", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
			return scriptrt.StarDict{
				"check_load": scriptrt.MakeStarFn("Check load permissions.", nil, nil, func(thread *starlark.Thread) error {
					if _, ok := scriptrt.TemporalWorkflowContextFromThread(thread); ok {
						return errors.New("logging granted access to workflow operations")
					}
					return nil
				}),
			}
		})),
	))
	session, err := rt.LoadScript(&scriptrt.Script{
		Name:     "report.star",
		Contents: "def report():\n    logging.info(\"replay message\")\n",
	})
	if err != nil {
		t.Fatal(err)
	}
	fn, err := session.GetGlobal("report")
	if err != nil {
		t.Fatal(err)
	}
	for _, enabled := range []bool{false, true} {
		var output bytes.Buffer
		replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{EnableLoggingInReplay: enabled})
		if err != nil {
			t.Fatal(err)
		}
		replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
			if _, err := session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx)); err != nil {
				return err
			}
			dep := &scriptrt.Script{Name: "shared.star", Contents: "check_load()\nlogging.info(\"dependency\")\nVALUE = 1\n"}
			repl := scriptrt.NewREPLSession(rt, func(context.Context, string) (*scriptrt.Script, error) {
				return dep, nil
			})
			if _, _, err := repl.Execute(`load("shared.star", "VALUE")`, scriptrt.WithREPLThreadModifiers(scriptrt.WithTemporalThreadModifier(ctx))); err != nil {
				return err
			}
			_, err := rt.LoadScript(&scriptrt.Script{
				Name:     "child.star",
				Contents: "load(\"shared.star\", \"VALUE\")\ncheck_load()\nlogging.info(\"child load\")\n",
			}, scriptrt.WithLoadLogger(workflow.GetLogger(ctx)), scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{dep.Name: dep}))
			return err
		}, workflow.RegisterOptions{Name: "report"})
		logger := temporallog.NewStructuredLogger(captureLogger(t, &output, slog.LevelInfo))
		if err := replayer.ReplayWorkflowHistory(logger, events); err != nil {
			t.Fatal(err)
		}
		if loaderOutput.Len() != 0 {
			t.Errorf("logging in replay = %t, runtime logger received %s", enabled, &loaderOutput)
			loaderOutput.Reset()
		}
		var messages []string
		decoder := json.NewDecoder(&output)
		for decoder.More() {
			var record map[string]any
			if err := decoder.Decode(&record); err != nil {
				t.Fatal(err)
			}
			if record["component"] != "script" {
				continue
			}
			if record["msg"] == "dependency" {
				if record["loaded_script"] != "shared.star" {
					t.Errorf("lost dependency name: %v", record)
				}
				if record["session"] != "repl" && record["script_name"] != "child.star" {
					t.Errorf("lost dependency caller: %v", record)
				}
			}
			messages = append(messages, record["msg"].(string))
		}
		var want []string
		if enabled {
			want = []string{"replay message", "dependency", "dependency", "child load"}
		}
		if !reflect.DeepEqual(messages, want) {
			t.Errorf("logging in replay = %t, messages = %v, want %v", enabled, messages, want)
		}
	}
}

func TestLoggingUsesWorkflowLoggerWithoutActivities(t *testing.T) {
	var output bytes.Buffer
	logger := captureLogger(t, &output, slog.LevelInfo).With("WorkflowID", "test-workflow")
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(logger))
	env := suite.NewTestWorkflowEnvironment()
	runtime := newRuntime(slogt.New(t))

	// No activities are registered: a logging activity would fail this workflow.
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		session, err := runtime.LoadScript(&scriptrt.Script{
			Name:     "workflow.star",
			Contents: "def main():\n    logging.info(\"workflow message\", fields={\"devices\": 42})\n",
		}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		main, err := session.GetGlobal("main")
		if err != nil {
			return err
		}
		_, err = session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]any{
		"WorkflowID": "test-workflow", "script_name": "workflow.star",
		"component": "script", "msg": "workflow message", "devices": float64(42),
	} {
		if record[key] != want {
			t.Errorf("log[%q] = %v, want %v", key, record[key], want)
		}
	}
}

func captureLogger(t *testing.T, output *bytes.Buffer, level slog.Level) *slog.Logger {
	t.Helper()
	return slogt.New(t, slogt.Factory(func(w io.Writer) slog.Handler {
		return slog.NewJSONHandler(io.MultiWriter(w, output), &slog.HandlerOptions{Level: level})
	}))
}

func newRuntime(logger *slog.Logger) *scriptrt.Runtime {
	return scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("logging", NewModule())))
}
