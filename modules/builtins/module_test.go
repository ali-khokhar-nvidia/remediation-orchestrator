// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package builtins

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type logRecorder struct {
	mu       sync.Mutex
	messages []string
}

func (r *logRecorder) record(message string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, message)
}

func (r *logRecorder) count(message string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	count := 0
	for _, recorded := range r.messages {
		if recorded == message {
			count++
		}
	}
	return count
}

type recordingHandler struct {
	next     slog.Handler
	recorder *logRecorder
}

func (h *recordingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *recordingHandler) Handle(ctx context.Context, record slog.Record) error {
	h.recorder.record(record.Message)
	return h.next.Handle(ctx, record)
}

func (h *recordingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &recordingHandler{
		next:     h.next.WithAttrs(attrs),
		recorder: h.recorder,
	}
}

func (h *recordingHandler) WithGroup(name string) slog.Handler {
	return &recordingHandler{
		next:     h.next.WithGroup(name),
		recorder: h.recorder,
	}
}

func newRecordingLogger(t *testing.T) (*slog.Logger, *logRecorder) {
	t.Helper()

	recorder := &logRecorder{}
	return slog.New(&recordingHandler{
		next:     slogt.New(t).Handler(),
		recorder: recorder,
	}), recorder
}

func newRuntime(logger *slog.Logger, module *Module) *scriptrt.Runtime {
	return scriptrt.NewRuntimeWithModules(
		logger,
		scriptrt.NewModules(scriptrt.WithBuiltin(module)),
	)
}

func newWorkflowPrintModule() *Module {
	return &Module{
		printFn: temporalutil.NewExecuteActivityFunc[printArgs, printResult](
			"builtins",
			"print",
			nil,
			temporalutil.Timeout{StartToClose: time.Second},
			temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}),
		),
	}
}

func TestPrintEmitsOneLogOutsideREPL(t *testing.T) {
	const message = "one log line"

	logger, logs := newRecordingLogger(t)
	runtime := newRuntime(logger, &Module{})

	if _, err := runtime.LoadScript(&scriptrt.Script{
		Name:     "print.star",
		Contents: `print("one log line")`,
	}); err != nil {
		t.Fatal(err)
	}

	if got := logs.count(message); got != 1 {
		t.Errorf("print log count = %d, want 1", got)
	}
}

// The workflow has what these functions need, so a script can't call them while it loads.
func TestFunctionsThatNeedAWorkflow(t *testing.T) {
	for _, call := range []string{"cluster_id()", "datacenter_id()", `sleep("1ms")`} {
		_, err := newRuntime(slogt.New(t), &Module{}).LoadScript(&scriptrt.Script{Name: "top_level.star", Contents: call})
		if err == nil || !strings.Contains(err.Error(), "from outside temporal workflow") {
			t.Errorf("%s at the top level: error = %v, want it refused", call, err)
		}
	}
}

// A saved function that prints from an activity logs like logging.info does: under the
// script that registered it, with the helper file that wrote the line.
func TestSavedCallbackPrintsUnderItsScript(t *testing.T) {
	var saved *scriptrt.Callback
	callbacks := scriptrt.ModuleFunc("Save a callback.", func() scriptrt.StarDict {
		return scriptrt.StarDict{"save": scriptrt.MakeStarFn("Save a callback.", []scriptrt.Param{{Name: "fn", Doc: "Function."}}, nil,
			func(fn *scriptrt.Callback) error {
				saved = fn
				return nil
			})}
	})
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithBuiltin(&Module{}), scriptrt.WithBuiltin(callbacks)))
	shared := &scriptrt.Script{Name: "shared.star", Contents: "def check():\n    print(\"checked\")\n"}
	if _, err := runtime.LoadScript(&scriptrt.Script{Name: "repair.star", Contents: "load(\"shared.star\", \"check\")\nsave(check)\n"},
		scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{shared.Name: shared})); err != nil {
		t.Fatal(err)
	}

	var output bytes.Buffer
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(slog.New(slog.NewTextHandler(&output, nil))))
	env := suite.NewTestActivityEnvironment()
	runCheck := func(ctx context.Context) error {
		_, err := saved.ExecuteInActivity(ctx, nil)
		return err
	}
	env.RegisterActivity(runCheck)
	if _, err := env.ExecuteActivity(runCheck); err != nil {
		t.Fatal(err)
	}
	if want := "script_name=repair.star loaded_script=shared.star"; !strings.Contains(output.String(), want) {
		t.Errorf("output = %q, want %q", &output, want)
	}
}

func TestPrintIsSuppressedDuringValidation(t *testing.T) {
	for _, sessionOption := range []scriptrt.SessionOption{
		scriptrt.WithValidationSession(),
		scriptrt.WithMetadataValidationSession(),
	} {
		logger, logs := newRecordingLogger(t)
		runtime := newRuntime(logger, &Module{})
		if _, err := runtime.LoadScript(
			&scriptrt.Script{Name: "print.star", Contents: `print("validation output")`},
			sessionOption,
		); err != nil {
			t.Fatal(err)
		}
		if got := logs.count("validation output"); got != 0 {
			t.Fatalf("print log count = %d, want 0", got)
		}
	}
}

func TestTenantIdentityBuiltins(t *testing.T) {
	const (
		tenantID   = "aws-pdx-slurmdev-1"
		tenantUUID = "11111111-1111-1111-1111-111111111111"
	)

	tests := []struct {
		name       string
		function   string
		tenantID   string
		tenantUUID string
		want       string
		wantErr    string
	}{
		{
			name:       "tenant ID",
			function:   "tenant_id",
			tenantID:   tenantID,
			tenantUUID: tenantUUID,
			want:       tenantID,
		},
		{
			name:       "tenant UUID",
			function:   "tenant_uuid",
			tenantID:   tenantID,
			tenantUUID: tenantUUID,
			want:       tenantUUID,
		},
		{
			name:       "missing tenant ID",
			function:   "tenant_id",
			tenantUUID: tenantUUID,
			wantErr:    "tenant ID is unavailable in workflow context",
		},
		{
			name:     "missing tenant UUID",
			function: "tenant_uuid",
			tenantID: tenantID,
			wantErr:  "tenant UUID is unavailable in workflow context",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newRuntime(slogt.New(t), &Module{})
			session, err := runtime.LoadScript(&scriptrt.Script{
				Name: "tenant_identity.star",
				Contents: "def main():\n" +
					"    return " + tt.function + "()\n",
			})
			if err != nil {
				t.Fatal(err)
			}
			mainFn, err := session.GetGlobal("main")
			if err != nil {
				t.Fatal(err)
			}

			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			var got string
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				if tt.tenantID != "" {
					ctx = tenantcontext.WithTenantID(ctx, tt.tenantID)
				}
				if tt.tenantUUID != "" {
					ctx = tenantcontext.WithTenantUUID(ctx, tt.tenantUUID)
				}
				result, executeErr := session.Execute(mainFn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
				if executeErr != nil {
					return executeErr
				}
				return result.Get(&got)
			})

			err = env.GetWorkflowError()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("workflow error = %v, want error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("%s() = %q, want %q", tt.function, got, tt.want)
			}
		})
	}
}

// What a file prints that the REPL loaded is in the output of the command, not in the workflow's history.
func TestPrintFromLoadedREPLScript(t *testing.T) {
	runtime := newRuntime(slogt.New(t), newWorkflowPrintModule())
	scriptSource := func(_ context.Context, name string) (*scriptrt.Script, error) {
		if name == "inner.star" {
			return &scriptrt.Script{Name: name, Contents: "def emit():\n    print(\"from inner\")\n"}, nil
		}
		return &scriptrt.Script{Name: name, Contents: "load(\"inner.star\", _emit=\"emit\")\nprint(\"loading\")\ndef emit():\n    print(\"from outer\")\n    _emit()\n"}, nil
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(context.Context, printArgs) (*printResult, error) {
		t.Error("the print ran as an activity")
		return &printResult{}, nil
	}, activity.RegisterOptions{Name: "builtins/print"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		repl := scriptrt.NewREPLSession(runtime, scriptSource, scriptrt.WithTemporalThreadModifier(ctx))
		for _, command := range []struct{ code, want string }{
			{"load(\"outer.star\", \"emit\")", "loading\n"},
			{"emit()", "from outer\nfrom inner\n"},
		} {
			if _, output, err := repl.Execute(command.code); err != nil || output != command.want {
				t.Errorf("%s: output %q, error %v, want %q", command.code, output, err, command.want)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func TestPrintInWorkflowUsesActivityOnce(t *testing.T) {
	const message = "workflow log line"

	logger, logs := newRecordingLogger(t)
	runtime := newRuntime(logger, newWorkflowPrintModule())

	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(logger))
	env := suite.NewTestWorkflowEnvironment()
	activityCalls := 0
	env.RegisterActivityWithOptions(
		func(ctx context.Context, args printArgs) (*printResult, error) {
			activityCalls++
			return (&activities{}).print(ctx, args)
		},
		activity.RegisterOptions{Name: "builtins/print"},
	)
	session, err := runtime.LoadScript(&scriptrt.Script{
		Name: "workflow.star",
		Contents: `def main():
    print("workflow log line")
`,
	})
	if err != nil {
		t.Fatal(err)
	}
	mainFn, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := session.Execute(mainFn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	if activityCalls != 1 {
		t.Errorf("print activity call count = %d, want 1", activityCalls)
	}
	if got := logs.count(message); got != 1 {
		t.Errorf("workflow print log count = %d, want 1", got)
	}
}

// A workflow ID function runs with or without a workflow around it.
func TestIDFunctionPrints(t *testing.T) {
	logger, logs := newRecordingLogger(t)
	runtime := newRuntime(logger, newWorkflowPrintModule())
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "repair.star", Contents: "def run_id():\n    print(\"chose an ID\")\n    return \"id-1\"\n"})
	if err != nil {
		t.Fatal(err)
	}
	idFn, err := session.GetGlobal("run_id")
	if err != nil {
		t.Fatal(err)
	}
	repair := &scriptrt.Workflow{Name: "repair", Script: "repair.star", IDFn: idFn.(*starlark.Function)}

	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(logger))
	activities := suite.NewTestActivityEnvironment()
	runID := func(ctx context.Context) error {
		_, idErr := repair.ExecuteIDFnOutsideWorkflow(ctx, &scriptrt.Args{})
		return idErr
	}
	activities.RegisterActivity(runID)
	if _, err := activities.ExecuteActivity(runID); err != nil {
		t.Fatal(err)
	}
	if got := logs.count("chose an ID"); got != 1 {
		t.Errorf("printed %d times from an activity, want 1", got)
	}

	recorded := 0
	workflows := suite.NewTestWorkflowEnvironment()
	workflows.RegisterActivityWithOptions(func(context.Context, printArgs) (*printResult, error) {
		recorded++
		return &printResult{}, nil
	}, activity.RegisterOptions{Name: "builtins/print"})
	workflows.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, idErr := repair.ExecuteIDFn(ctx, nil)
		return idErr
	})
	if err := workflows.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if recorded != 1 {
		t.Errorf("recorded %d times in a workflow, want 1", recorded)
	}
}

func TestPrintInWorkflowPropagatesActivityError(t *testing.T) {
	wantErr := errors.New("print activity failed")

	logger, _ := newRecordingLogger(t)
	runtime := newRuntime(logger, newWorkflowPrintModule())

	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(logger))
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(context.Context, printArgs) (*printResult, error) {
			return nil, wantErr
		},
		activity.RegisterOptions{Name: "builtins/print"},
	)
	session, err := runtime.LoadScript(&scriptrt.Script{
		Name: "workflow.star",
		Contents: `def main():
    print("fails")
`,
	})
	if err != nil {
		t.Fatal(err)
	}
	mainFn, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := session.Execute(mainFn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})

	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
		t.Fatalf("workflow error = %v, want error containing %q", err, wantErr)
	}
}
