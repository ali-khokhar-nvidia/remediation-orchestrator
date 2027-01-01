// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scripttest

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarktest"
)

// Execution contains only the case-owned paths, never ambient deployment config.
type Execution struct {
	Root               string
	Directory          string
	PostgreSQLBinaries string
	// PostgreSQLTemplates is a directory the run's cases share, where the
	// first case that needs a database migrates one for the others to copy.
	// Empty migrates each database.
	PostgreSQLTemplates string
	// PreparePostgreSQL installs binaries on demand, under the template lock
	// when cases share a migrated database.
	PreparePostgreSQL func(context.Context, io.Writer) error
	// TemporalServer is shared by the cases, each environment in its own
	// namespace. Nil starts one for each environment.
	TemporalServer *temporaltest.Server
	Log            io.Writer
	// GRPCFakes lists the modules test.environment can point at a
	// test.grpc_fake through its grpc_fakes argument.
	GRPCFakes GRPCFakes
}

// GRPCFakes maps a module name to the load options that point that module at
// a tls=True test.grpc_fake, given its address and the client TLS settings
// that reach it.
type (
	GRPCFakes map[string]func(address string, clientTLS *tls.Config) []moduleloader.ModuleLoadOption
	execution struct {
		Execution
		ctx          context.Context
		logger       *slog.Logger
		traces       *backtraces
		file         string
		loading      int
		environments []*testenv.Environment
		// closers stop the fakes, after the environments that call them.
		closers    []func()
		assertions []error
		// turn holds a token while the test thread does not need it, so an
		// activity callback can run Starlark.
		turn chan struct{}
	}
)

// Execute evaluates one top-level test with the same interpreter as Remediation Orchestrator.
// The caller owns process isolation; native runtime resources are closed here.
func Execute(ctx context.Context, test Case, opts Execution) (resultErr error) {
	root, err := repositoryRoot(opts.Root)
	if err != nil {
		return err
	}
	opts.Root = root
	if opts.Log == nil {
		opts.Log = io.Discard
	}
	ctx, cancel := context.WithTimeout(ctx, test.Timeout)
	defer cancel()
	traces := &backtraces{byError: map[string][]string{}}
	state := &execution{Execution: opts, ctx: ctx, logger: slog.New(traces.handler(slog.NewTextHandler(opts.Log, nil))), traces: traces, file: test.File, turn: make(chan struct{}, 1)}
	defer func() {
		if evalErr, ok := resultErr.(*starlark.EvalError); ok {
			resultErr = errors.New(evalErr.Backtrace())
		}
		for i := len(state.environments) - 1; i >= 0; i-- {
			resultErr = errors.Join(resultErr, state.environments[i].Close())
		}
		for _, closer := range state.closers {
			closer()
		}
		resultErr = errors.Join(append([]error{resultErr, ctx.Err()}, state.assertions...)...)
	}()
	thread := &starlark.Thread{Name: test.ID(), Print: func(_ *starlark.Thread, msg string) { fmt.Fprintln(opts.Log, msg) }}
	stop := context.AfterFunc(ctx, func() { thread.Cancel(ctx.Err().Error()) })
	defer stop()
	starlarktest.SetReporter(thread, state)
	assertions, err := starlarktest.LoadAssertModule()
	if err != nil {
		return err
	}
	builtins := starlark.StringDict{
		"assert": assertions["assert"],
		"test": &starlarkstruct.Module{Name: "test", Members: starlark.StringDict{
			"environment":   starlark.NewBuiltin("test.environment", state.environment),
			"exec":          starlark.NewBuiltin("test.exec", state.runProgram),
			"functions":     starlark.NewBuiltin("test.functions", state.functions),
			"grpc_fake":     starlark.NewBuiltin("test.grpc_fake", state.grpcFake),
			"http_fake":     starlark.NewBuiltin("test.http_fake", state.httpFake),
			"jira":          starlark.NewBuiltin("test.jira", state.jira),
			"mcs":           starlark.NewBuiltin("test.mcs", state.mcs),
			"rsa_key":       starlark.NewBuiltin("test.rsa_key", state.rsaKey),
			"s3":            starlark.NewBuiltin("test.s3", state.s3),
			"teleport_fake": starlark.NewBuiltin("test.teleport_fake", state.teleportFake),
		}},
	}
	cache := map[string]starlark.StringDict{}
	active := map[string]bool{}
	thread.Load = func(thread *starlark.Thread, module string) (starlark.StringDict, error) {
		if module == "maestro_test" {
			return builtins, nil
		}
		path, resolveErr := resolveFile(root, module)
		if resolveErr != nil {
			return nil, resolveErr
		}
		if globals, ok := cache[path]; ok {
			return globals, nil
		}
		if active[path] {
			return nil, fmt.Errorf("cyclic load: %s", module)
		}
		active[path] = true
		state.loading++
		defer func() { state.loading--; delete(active, path) }()
		// Test files get the core modules scripts get, such as json.
		globals, execErr := starlark.ExecFileOptions(fileOptions, thread, path, nil, scriptrt.CoreStarlarkBuiltins())
		if execErr == nil {
			globals.Freeze()
			cache[path] = globals
		}
		return globals, execErr
	}
	globals, err := thread.Load(thread, test.File)
	if err != nil {
		return err
	}
	fn, ok := globals[test.Name].(*starlark.Function)
	if !ok || fn.NumParams() != 0 || fn.HasVarargs() || fn.HasKwargs() {
		return fmt.Errorf("%s is not a zero-argument test function", test.ID())
	}
	path, err := resolveFile(root, test.File)
	if err != nil {
		return err
	}
	if fn.Position().Filename() != path {
		return fmt.Errorf("%s was replaced by an imported function", test.ID())
	}
	_, err = starlark.Call(thread, fn, nil, nil)
	return err
}

func (e *execution) Error(args ...interface{}) {
	e.assertions = append(e.assertions, errors.New(fmt.Sprint(args...)))
}

// Worker writes a result only after cleanup has finished. stdout is not a
// protocol: scripts, native services, and loggers may all write to it.
func Worker(ctx context.Context, args []string, log io.Writer, grpcFakes GRPCFakes, preparePostgreSQL func(context.Context, io.Writer) error) error {
	if len(args) != 8 {
		return errors.New("invalid internal script-test invocation")
	}
	if args[7] != "2" {
		return errors.New("unsupported script-test worker protocol")
	}
	timeout, err := time.ParseDuration(args[3])
	if err != nil || timeout <= 0 {
		return errors.New("invalid case timeout")
	}
	test := Case{File: args[1], Name: args[2], Timeout: timeout}
	err = Execute(ctx, test, Execution{
		Root: args[0], Directory: args[4], PostgreSQLBinaries: args[5], PostgreSQLTemplates: args[6],
		PreparePostgreSQL: preparePostgreSQL, Log: log, GRPCFakes: grpcFakes,
	})
	outcome := caseOutcome{}
	if err != nil {
		outcome.Error = err.Error()
	}
	data, encodeErr := json.Marshal(outcome)
	if encodeErr != nil {
		return errors.Join(err, encodeErr)
	}
	return errors.Join(err, os.WriteFile(filepath.Join(args[4], "result.json"), data, 0o600))
}
