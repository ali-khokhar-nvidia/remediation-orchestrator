// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// loggingModule has one set of functions for every script, so a logger can only
// reach them with a call.
type loggingModule struct{}

func (loggingModule) Doc() string { return "A module that logs." }

func (loggingModule) Bindings() StarDict {
	params := []Param{{Name: "message", Doc: "Message."}}
	return StarDict{
		"note": MakeStarFn("Log a message.", params, nil, func(l *slog.Logger, message string) error {
			l.Info(message)
			return nil
		}, AllowDuringValidation()),
		"note_in_workflow": MakeStarFn("Log a message from a workflow.", params, nil,
			func(ctx workflow.Context, thread *starlark.Thread, l *slog.Logger, message string) error {
				if fromThread, ok := TemporalWorkflowContextFromThread(thread); !ok || fromThread != ctx {
					return errors.New("the thread belongs to another workflow")
				}
				l.Info(message)
				return nil
			}),
	}
}

func loggingRuntime(t *testing.T) (*Runtime, *bytes.Buffer) {
	t.Helper()
	var output bytes.Buffer
	return NewRuntimeWithModules(slog.New(slog.NewTextHandler(&output, nil)), NewModules(WithBuiltin(loggingModule{}))), &output
}

func TestLoadSuppliesScriptLogger(t *testing.T) {
	script := &Script{Name: "repair.star", Contents: `note("loading")`}
	for _, test := range []struct {
		name    string
		options []SessionOption
		want    string
	}{
		{name: "load", want: "msg=loading script_name=repair.star"},
		{name: "validation", options: []SessionOption{WithValidationSession()}},
		{name: "metadata validation", options: []SessionOption{WithMetadataValidationSession()}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rt, output := loggingRuntime(t)
			if _, err := rt.LoadScript(script, test.options...); err != nil {
				t.Fatal(err)
			}
			if got := output.String(); !strings.Contains(got, test.want) || test.want == "" && got != "" {
				t.Errorf("output = %q, want %q", got, test.want)
			}
		})
	}
}

func TestREPLSuppliesItsLogger(t *testing.T) {
	rt, output := loggingRuntime(t)
	if _, _, err := NewREPLSession(rt, nil).Execute(`note("typed")`); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "msg=typed session=repl") {
		t.Errorf("output = %q, want the REPL's logger", output)
	}
}

func TestLoggerComesAfterContextAndThread(t *testing.T) {
	rt, _ := loggingRuntime(t)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s, err := rt.LoadScript(&Script{Name: "repair.star", Contents: "def run():\n    note_in_workflow(\"running\")\n"}, WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		run, err := s.GetGlobal("run")
		if err != nil {
			return err
		}
		_, err = ExecuteFn(ctx, rt, run.(*starlark.Function), nil)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func TestCallWithoutLoggerIsRefused(t *testing.T) {
	rt, _ := loggingRuntime(t)
	note, err := loggingModule{}.Bindings()["note"].ToStarValue(rt, "note")
	if err != nil {
		t.Fatal(err)
	}
	_, err = starlark.Call(&starlark.Thread{}, note, starlark.Tuple{starlark.String("lost")}, nil)
	if err == nil || !strings.Contains(err.Error(), "note was called on a thread without a logger") {
		t.Fatalf("error = %v, want a refusal that names the function", err)
	}
}
