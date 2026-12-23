// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"reflect"
	"testing"

	"github.com/neilotoole/slogt"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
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

// A saved function logs for the workflow or activity that runs it, under the script
// that registered it. The load that registered it is over by then.
func TestSavedCallbackLogsWhereItRuns(t *testing.T) {
	for _, test := range []struct {
		name string
		run  func(suite *testsuite.WorkflowTestSuite, check *scriptrt.Callback) error
	}{
		{name: "workflow", run: func(suite *testsuite.WorkflowTestSuite, check *scriptrt.Callback) error {
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := check.Execute(ctx, nil)
				return err
			})
			return env.GetWorkflowError()
		}},
		{name: "activity", run: func(suite *testsuite.WorkflowTestSuite, check *scriptrt.Callback) error {
			env := suite.NewTestActivityEnvironment()
			runCheck := func(ctx context.Context) error {
				_, err := check.ExecuteInActivity(ctx, nil)
				return err
			}
			env.RegisterActivity(runCheck)
			_, err := env.ExecuteActivity(runCheck)
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var loadOutput, runOutput bytes.Buffer
			var saved *scriptrt.Callback
			callbacks := scriptrt.ModuleFunc("Save a callback.", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
				return scriptrt.StarDict{"save": scriptrt.MakeStarFn("Save a callback.", []scriptrt.Param{{Name: "fn", Doc: "Function."}}, nil,
					func(fn *scriptrt.Callback) error {
						saved = fn
						return nil
					})}
			})
			runtime := scriptrt.NewRuntimeWithModules(captureLogger(t, &loadOutput, slog.LevelInfo),
				scriptrt.NewModules(scriptrt.WithModule("logging", NewModule()), scriptrt.WithBuiltin(callbacks)))
			shared := &scriptrt.Script{Name: "shared.star", Contents: "def check():\n    logging.info(\"checked\")\n"}
			if _, err := runtime.LoadScript(&scriptrt.Script{Name: "repair.star", Contents: "load(\"shared.star\", \"check\")\nsave(check)\n"},
				scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{shared.Name: shared})); err != nil {
				t.Fatal(err)
			}

			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(captureLogger(t, &runOutput, slog.LevelInfo).With("run", "poller")))
			if err := test.run(&suite, saved); err != nil {
				t.Fatal(err)
			}
			if loadOutput.Len() > 0 {
				t.Errorf("logged for the load: %s", &loadOutput)
			}
			var record map[string]any
			if err := json.Unmarshal(runOutput.Bytes(), &record); err != nil {
				t.Fatalf("%v in the output of the run: %q", err, &runOutput)
			}
			for key, want := range map[string]any{"run": "poller", "script_name": "repair.star", "msg": "checked"} {
				if record[key] != want {
					t.Errorf("log[%q] = %v, want %v", key, record[key], want)
				}
			}
		})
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
