// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"errors"
	"log/slog"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestGlobalsBelongToTheRun(t *testing.T) {
	t.Parallel()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		run, other := WithRun(ctx, Run{}), WithRun(ctx, Run{})
		if _, err := setGlobal(run, "key", starlark.String("value")); err != nil {
			return err
		}
		if got, err := getGlobal(run, "key"); got != starlark.String("value") || err != nil {
			t.Errorf("get = %v, %v, want value", got, err)
		}
		child, cancel := workflow.WithCancel(run)
		defer cancel()
		if got, err := getGlobal(child, "key"); got != starlark.String("value") || err != nil {
			t.Errorf("get in a context of the same run = %v, %v, want value", got, err)
		}
		if got, err := getGlobal(other, "key"); got != starlark.String("") || err != nil {
			t.Errorf("get in another run = %v, %v, want an empty string", got, err)
		}
		if err := unsetGlobal(run, "key"); err != nil {
			return err
		}
		if got, err := getGlobal(run, "key"); got != starlark.String("") || err != nil {
			t.Errorf("get after unset = %v, %v, want an empty string", got, err)
		}

		// ctx has no run, so a script must not think that the key is only unset.
		_, getErr := getGlobal(ctx, "key")
		_, setErr := setGlobal(ctx, "key", starlark.String("value"))
		for _, err := range []error{getErr, setErr, unsetGlobal(ctx, "key")} {
			if !errors.Is(err, ErrNoRun) {
				t.Errorf("err = %v, want ErrNoRun", err)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func TestModuleCannotTakeANameOfScriptRT(t *testing.T) {
	t.Parallel()
	empty := NewRuntimeWithModules(slog.New(slog.DiscardHandler), NewModules())
	names := (&Session{rt: empty}).constructBuiltIns()
	if !names.Has("globals") || !names.Has("json") {
		t.Fatalf("names = %v, want at least globals and json", names.Keys())
	}
	for name := range names {
		err := NewRuntime(slog.New(slog.DiscardHandler)).LoadModules(NewModules(WithModule(name, &countedModule{})))
		if err == nil || !strings.Contains(err.Error(), "module "+name+":") {
			t.Errorf("LoadModules() with a module named %s = %v, want an error with its name", name, err)
		}
	}
}

func TestScriptsHaveGlobalsWithoutAnyModule(t *testing.T) {
	t.Parallel()
	rt := NewRuntimeWithModules(slog.New(slog.DiscardHandler), NewModules())
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		run, repl := WithRun(ctx, Run{}), NewREPLSession(rt, nil)
		if _, _, err := repl.Execute(run, `globals.set("key", "value")`); err != nil {
			return err
		}
		got, _, err := repl.Execute(run, `globals.get("key")`)
		if got != starlark.String("value") {
			t.Errorf("get = %v, want value", got)
		}
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
