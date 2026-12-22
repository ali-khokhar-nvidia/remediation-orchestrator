// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"bytes"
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
			runtime := newRuntime(t, logger)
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
			runtime := newRuntime(t, captureLogger(t, &output, slog.LevelInfo))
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
	runtime := newRuntime(t, slogt.New(t))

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

func newRuntime(t *testing.T, logger *slog.Logger) *scriptrt.Runtime {
	t.Helper()
	rt, err := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("logging", NewModule())))
	if err != nil {
		t.Fatal(err)
	}
	return rt
}
