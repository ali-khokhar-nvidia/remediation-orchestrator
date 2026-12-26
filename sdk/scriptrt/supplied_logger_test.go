// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/log"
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
	if _, _, err := NewREPLSession(rt, nil).Execute(nil, `note("typed")`); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "msg=typed session=repl") {
		t.Errorf("output = %q, want the REPL's logger", output)
	}
}

func TestREPLInWorkflowLogsToTheWorkflow(t *testing.T) {
	rt, output := loggingRuntime(t)
	var suite testsuite.WorkflowTestSuite
	var ran bytes.Buffer
	suite.SetLogger(log.NewStructuredLogger(slog.New(slog.NewTextHandler(&ran, nil)).With("run", "command")))
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		source := func(context.Context, string) (*Script, error) {
			return &Script{Name: "shared.star", Contents: "note(\"loading\")\nready = True\n"}, nil
		}
		_, _, err := NewREPLSession(rt, source).Execute(ctx, "load(\"shared.star\", \"ready\")\nnote(\"typed\")")
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if output.Len() > 0 {
		t.Errorf("logged for the runtime: %q", output)
	}
	for _, want := range []string{"msg=loading run=command session=repl loaded_script=shared.star\n", "msg=typed run=command session=repl\n"} {
		if !strings.Contains(ran.String(), want) {
			t.Errorf("output = %q, want %q from the workflow's logger", ran.String(), want)
		}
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

// A script's log lines also name the helper file that wrote them.
func TestSuppliedLoggerNamesHelper(t *testing.T) {
	helper := map[string]*Script{"shared.star": {Name: "shared.star", Contents: "note(\"loading\")\ndef check():\n    note(\"checking\")\n"}}
	contents := "load('shared.star', 'check')\ncheck()\ndef run():\n    note('running')\n    check()\n"
	rt, output := loggingRuntime(t)
	s, err := rt.LoadScript(&Script{Name: "repair.star", Contents: contents}, WithDependencyScripts(helper))
	if err != nil {
		t.Fatal(err)
	}
	loaded := output.String()
	for _, want := range []string{"msg=loading script_name=repair.star loaded_script=shared.star\n", "msg=checking script_name=repair.star loaded_script=shared.star\n"} {
		if !strings.Contains(loaded, want) {
			t.Errorf("output while loading = %q, want %q", loaded, want)
		}
	}

	run, err := s.GetGlobal("run")
	if err != nil {
		t.Fatal(err)
	}
	var suite testsuite.WorkflowTestSuite
	var ran bytes.Buffer
	suite.SetLogger(log.NewStructuredLogger(slog.New(slog.NewTextHandler(&ran, nil))))
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := ExecuteFn(ctx, rt, run.(*starlark.Function), nil)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(ran.String()) {
		if strings.Contains(line, "msg=running") && strings.Contains(line, "loaded_script") {
			t.Errorf("the script's own line names a helper: %s", line)
		}
		if strings.Contains(line, "msg=checking") && !strings.Contains(line, "script_name=repair.star loaded_script=shared.star") {
			t.Errorf("the helper's line does not name both files: %s", line)
		}
	}
	if !strings.Contains(ran.String(), "msg=running") || !strings.Contains(ran.String(), "msg=checking") {
		t.Errorf("output = %q, want both lines", ran.String())
	}
}

// sorted calls note itself, so the file that called sorted wrote the line.
func TestSuppliedLoggerSkipsBuiltinCallers(t *testing.T) {
	rt, output := loggingRuntime(t)
	helper := map[string]*Script{"shared.star": {Name: "shared.star", Contents: "def check():\n    sorted(['helper'], key = note)\n"}}
	contents := "load('shared.star', 'check')\nsorted(['own'], key = note)\ncheck()\n"
	if _, err := rt.LoadScript(&Script{Name: "repair.star", Contents: contents}, WithDependencyScripts(helper)); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"msg=own script_name=repair.star\n", "msg=helper script_name=repair.star loaded_script=shared.star\n"} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("output = %q, want %q", output, want)
		}
	}
}

func TestLoadedFileLogsForTheLoadingScript(t *testing.T) {
	files := map[string]*Script{
		"a.star": {Name: "a.star", Contents: "load('b.star', 'check')\nnote('from a')\ncheck()\nready = True\n"},
		"b.star": {Name: "b.star", Contents: "def check():\n    note('from b')\n"},
	}
	rt, output := loggingRuntime(t)
	if _, err := rt.LoadScript(&Script{Name: "repair.star", Contents: "load('a.star', 'ready')\n"}, WithDependencyScripts(files)); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"msg=\"from a\" script_name=repair.star loaded_script=a.star\n",
		"msg=\"from b\" script_name=repair.star loaded_script=b.star\n",
	} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("output = %q, want %q", output, want)
		}
	}
}

// A helper passes note itself, so no code of the helper is on the thread that calls it.
func TestSuppliedLoggerNamesHelperThatPassedAFunction(t *testing.T) {
	var logs bytes.Buffer
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(loggingModule{}), WithModule("m", functionModule{})))
	helper := map[string]*Script{"shared.star": {Name: "shared.star", Contents: "def check():\n    m.retry(fn = note)\n"}}
	session, err := rt.LoadScript(&Script{Name: "repair.star", Contents: "load('shared.star', 'check')\ndef main():\n    check()\n    m.retry(fn = note)\n"}, WithDependencyScripts(helper))
	if err != nil {
		t.Fatal(err)
	}
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(log.NewStructuredLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := ExecuteFn(ctx, rt, session.globals["main"].(*starlark.Function), nil)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var lines []string
	for line := range strings.Lines(logs.String()) {
		if _, fields, ok := strings.Cut(line, "msg=node-1 "); ok {
			lines = append(lines, fields[strings.Index(fields, "script_name"):])
		}
	}
	if want := []string{"script_name=repair.star loaded_script=shared.star\n", "script_name=repair.star\n"}; !slices.Equal(lines, want) {
		t.Errorf("lines = %q, want %q", lines, want)
	}
}
