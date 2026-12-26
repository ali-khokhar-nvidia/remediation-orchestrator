// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"log/slog"
	"slices"
	"time"

	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"

	starlarktime "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/time"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// execution describes what a thread runs: a script that loads, a function of a script or a REPL
// command. ScriptRT builds the thread from it, and nothing changes it afterwards.
type execution struct {
	ctx     workflow.Context // nil outside a workflow
	session *Session         // nil for a function that is called without its session
	logger  scriptLogger
	hooks   functionHooks // from the context that the script was executed with
}

const executionLocalKey = "scriptrt.execution"

type hooksContextKey struct{}

// functionHooks run around each function that a script calls.
type functionHooks struct {
	before []FunctionHook
	after  []FunctionReturnHook
}

func hooksOf(ctx workflow.Context) functionHooks {
	if ctx == nil {
		return functionHooks{}
	}
	hooks, _ := ctx.Value(hooksContextKey{}).(functionHooks)
	return hooks
}

// WithFunctionHooks adds hooks for the script or the REPL command that is executed with ctx, the context of a
// workflow. They run, in this order, before each function that it calls.
func WithFunctionHooks(ctx workflow.Context, hooks ...FunctionHook) workflow.Context {
	all := hooksOf(ctx)
	all.before = slices.Concat(all.before, hooks)
	return workflow.WithValue(ctx, hooksContextKey{}, all)
}

// WithFunctionReturnHooks adds hooks for the script or the REPL command that is executed with ctx, the context of a
// workflow. They run, in this order, after each function that it calls.
func WithFunctionReturnHooks(ctx workflow.Context, hooks ...FunctionReturnHook) workflow.Context {
	all := hooksOf(ctx)
	all.after = slices.Concat(all.after, hooks)
	return workflow.WithValue(ctx, hooksContextKey{}, all)
}

// newThread builds the thread that runs e.
func (e execution) newThread() *starlark.Thread {
	t := &starlark.Thread{Print: func(t *starlark.Thread, msg string) { e.logger.forCall(t).Info(msg) }}
	if e.ctx != nil {
		starlarktime.SetNow(t, func() (time.Time, error) { return workflow.Now(e.ctx), nil })
	}
	if e.session != nil {
		t.Load = e.session.loadDependency
		if e.session.metadataValidation {
			limitSteps(t)
		}
	}
	for _, hook := range e.hooks.before {
		if hook != nil {
			t.FunctionHooks = append(t.FunctionHooks, func(name string, _ *starlark.Thread, args starlark.Tuple, kwargs []starlark.Tuple, position string) error {
				return hook(e.ctx, name, args, kwargs, position)
			})
		}
	}
	for _, hook := range e.hooks.after {
		if hook != nil {
			t.FunctionReturnHooks = append(t.FunctionReturnHooks, func(name string, _ *starlark.Thread, result starlark.Value, err error) {
				hook(e.ctx, name, result, err)
			})
		}
	}
	t.SetLocal(executionLocalKey, &e)
	return t
}

// executionOf returns what thread runs. It is empty for a thread that ScriptRT didn't build.
func executionOf(thread *starlark.Thread) *execution {
	if e, ok := thread.Local(executionLocalKey).(*execution); ok {
		return e
	}
	return &execution{}
}

// loadingSession returns the session of the script that is loading, or nil if none is.
func (e *execution) loadingSession() *Session {
	if e.session != nil && e.session.loading {
		return e.session
	}
	return nil
}

// scriptLogger is the logger of the script that a thread runs.
type scriptLogger struct {
	*slog.Logger
	script string
	// passedIn is the file that passed the function that the thread runs, if a module calls it.
	passedIn string
}

// newScriptLogger returns the logger for a script's function that runs without its session. It is
// the logger of the workflow or activity that runs it.
func newScriptLogger(logger log.Logger, script string) scriptLogger {
	return scriptLogger{Logger: slog.New(NewWorkflowSlogHandler(logger, "script_name", script)), script: script}
}

// forCall returns the logger for the function that thread is calling. When the call
// is written in a helper file, the logger names that file too.
func (l scriptLogger) forCall(thread *starlark.Thread) *slog.Logger {
	if file := callingFile(thread); file != "" && file != l.script {
		return l.With("loaded_script", file)
	}
	return l.Logger
}

// callingFile returns the file that the current call on thread is written in.
func callingFile(thread *starlark.Thread) string {
	for depth := 1; depth < thread.CallStackDepth(); depth++ {
		// A builtin such as sorted can make the call. Look for the script's code behind it.
		if caller := thread.CallFrame(depth).Pos.Filename(); caller != "<builtin>" {
			return caller
		}
	}
	// A module calls a function that a script passed, and that function is not a script's own.
	return executionOf(thread).logger.passedIn
}
