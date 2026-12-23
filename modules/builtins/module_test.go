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

// A saved function that prints from an activity logs like logging.info does: under the
// script that registered it, with the helper file that wrote the line.
func TestSavedCallbackPrintsUnderItsScript(t *testing.T) {
	var saved *scriptrt.Callback
	callbacks := scriptrt.ModuleFunc("Save a callback.", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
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

func runLoadedREPLPrint(t *testing.T, version workflow.Version) (string, int, int) {
	t.Helper()

	output, activityCalls, logCount, _ := runLoadedREPLPrintWithActivity(t, version, nil)
	return output, activityCalls, logCount
}

// runLoadedREPLPrintWithActivity drives a print() call from a load()ed script
// inside a REPL workflow with the version gate pinned to version. When
// activityErr is non-nil the registered builtins/print activity returns it,
// letting callers assert how the gate branch handles activity failures. It
// returns the captured REPL output, the number of times the print activity
// ran, the number of captured "REPL output only" logs, and the workflow error.
func runLoadedREPLPrintWithActivity(t *testing.T, version workflow.Version, activityErr error) (string, int, int, error) {
	t.Helper()

	const message = "REPL output only"

	logger, logs := newRecordingLogger(t)
	runtime := newRuntime(logger, newWorkflowPrintModule())
	scriptSource := func(_ context.Context, scriptName string) (*scriptrt.Script, error) {
		return &scriptrt.Script{
			Name: scriptName,
			Contents: `def emit():
    print("REPL output only")
`,
		}, nil
	}

	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(logger))
	env := suite.NewTestWorkflowEnvironment()
	env.OnGetVersion(replPrintCaptureVersion, workflow.DefaultVersion, workflow.Version(1)).Return(version)
	activityCalls := 0
	env.RegisterActivityWithOptions(
		func(ctx context.Context, args printArgs) (*printResult, error) {
			activityCalls++
			if activityErr != nil {
				return nil, activityErr
			}
			return (&activities{}).print(ctx, args)
		},
		activity.RegisterOptions{Name: "builtins/print"},
	)

	var output string
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		repl := scriptrt.NewREPLSession(runtime, scriptSource, scriptrt.WithTemporalThreadModifier(ctx))
		var err error
		_, output, err = repl.Execute(
			`load("dependency.star", "emit")
emit()`,
			scriptrt.WithREPLThreadModifiers(scriptrt.WithTemporalThreadModifier(ctx)),
		)
		return err
	})

	return output, activityCalls, logs.count(message), env.GetWorkflowError()
}

func TestPrintFromLoadedREPLScript(t *testing.T) {
	const message = "REPL output only"

	tests := []struct {
		name              string
		version           workflow.Version
		wantActivityCalls int
		wantLogs          int
	}{
		{
			name:    "capture only",
			version: workflow.Version(1),
		},
		{
			name:              "legacy history",
			version:           workflow.DefaultVersion,
			wantActivityCalls: 1,
			wantLogs:          1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			output, activityCalls, logCount := runLoadedREPLPrint(t, tt.version)

			if want := message + "\n"; output != want {
				t.Errorf("REPL output = %q, want %q", output, want)
			}
			if activityCalls != tt.wantActivityCalls {
				t.Errorf("print activity call count = %d, want %d", activityCalls, tt.wantActivityCalls)
			}
			if logCount != tt.wantLogs {
				t.Errorf("REPL print log count = %d, want %d", logCount, tt.wantLogs)
			}
		})
	}
}

// TestREPLPrintCaptureVersionGate isolates the version-gate branch: with
// capture enabled, the gate alone decides whether the print activity runs.
// Post-gate runs (Version 1) must bypass the activity entirely, so a failing
// activity is never reached and the workflow still succeeds. Pre-gate runs
// (DefaultVersion) must still schedule the activity, so its error propagates
// out of print().
func TestREPLPrintCaptureVersionGate(t *testing.T) {
	activityErr := errors.New("print activity failed")

	t.Run("post-gate bypasses activity and ignores its failure", func(t *testing.T) {
		output, activityCalls, _, wfErr := runLoadedREPLPrintWithActivity(t, workflow.Version(1), activityErr)

		if wfErr != nil {
			t.Fatalf("workflow error = %v, want nil (activity must be bypassed)", wfErr)
		}
		if activityCalls != 0 {
			t.Errorf("print activity call count = %d, want 0 (post-gate must not schedule the activity)", activityCalls)
		}
		if want := "REPL output only\n"; output != want {
			t.Errorf("REPL output = %q, want %q", output, want)
		}
	})

	t.Run("pre-gate schedules activity and propagates its failure", func(t *testing.T) {
		_, activityCalls, _, wfErr := runLoadedREPLPrintWithActivity(t, workflow.DefaultVersion, activityErr)

		if wfErr == nil || !strings.Contains(wfErr.Error(), activityErr.Error()) {
			t.Fatalf("workflow error = %v, want error containing %q", wfErr, activityErr)
		}
		if activityCalls != 1 {
			t.Errorf("print activity call count = %d, want 1 (pre-gate must schedule the activity)", activityCalls)
		}
	})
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
