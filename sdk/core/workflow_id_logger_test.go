// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// An ID function can come from an imported helper. Its log lines name the script
// that registered the workflow, so they lead to the workflow they are about. Their source
// is the line that logged, because log levels can be set for a source.
func TestIDFunctionLogsUnderRegisteringScript(t *testing.T) {
	var output bytes.Buffer
	var noteErr error
	logger := slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{AddSource: true}))
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("Workflows and logs.", func() scriptrt.StarDict {
			return scriptrt.StarDict{
				"register_workflow": scriptrt.MakeStarFn("Register a workflow.", []scriptrt.Param{
					{Name: "fn", Doc: "Workflow function."}, {Name: "id_fn", Doc: "Workflow ID function."},
				}, nil, func(d *scriptrt.Declarer, fn, idFn *starlark.Function) error {
					_, err := d.Workflow(fn, idFn, nil, nil, nil, 0)
					return err
				}),
				"note": scriptrt.MakeStarFn("Log a line.", nil, nil, func(l *slog.Logger) error {
					l.Info("noted")
					return noteErr
				}),
			}
		}))))
	store := mockstore.NewMockStore(mockstore.MockStoreData{})
	helper, err := store.AddNewScript(t.Context(), "shared.star", "def identity():\n    note()\n    return \"run-1\"\n", "test")
	if err != nil {
		t.Fatal(err)
	}
	script, err := store.AddNewScript(t.Context(), "repair.star", `load("shared.star", "identity")
def repair():
    pass
register_workflow(repair, identity)
`, "test")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.InsertScriptDependencies(t.Context(), script.ID, []scriptrt.DependencyEdge{{Name: helper.Name, DependencyScriptID: helper.ID}}, "test"); err != nil {
		t.Fatal(err)
	}
	session, err := rt.LoadScript(script, scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{helper.Name: helper}))
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := session.GetWorkflow("repair")
	if err != nil {
		t.Fatal(err)
	}
	m := NewWorkflowMinimal(store, rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))

	for _, test := range []struct {
		name string
		run  func(suite *testsuite.WorkflowTestSuite) error
	}{
		{name: "workflow", run: func(suite *testsuite.WorkflowTestSuite) error {
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions((&activities{store: store}).resolveDependencyScripts, activity.RegisterOptions{Name: "core/resolve_dependency_scripts"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, prepareErr := m.prepareWorkflowExecutionFromScript(ctx, script, "repair", "", nil, tenant.ConfigRef{}, false)
				return prepareErr
			})
			return env.GetWorkflowError()
		}},
		{name: "activity by name", run: func(suite *testsuite.WorkflowTestSuite) error {
			env := suite.NewTestActivityEnvironment()
			prepare := func(ctx context.Context) error {
				_, prepareErr := m.prepareWorkflowExecution(ctx, script.Name, "repair", "", nil, tenant.ConfigRef{}, false)
				return prepareErr
			}
			env.RegisterActivity(prepare)
			_, runErr := env.ExecuteActivity(prepare)
			return runErr
		}},
		{name: "activity", run: func(suite *testsuite.WorkflowTestSuite) error {
			env := suite.NewTestActivityEnvironment()
			prepare := func(ctx context.Context) error {
				_, prepareErr := m.prepareLoadedWorkflowExecution(ctx, WorkflowExecutionRequest{ScriptName: script.Name, WorkflowName: "repair", Workflow: loaded}, false)
				return prepareErr
			}
			env.RegisterActivity(prepare)
			_, runErr := env.ExecuteActivity(prepare)
			return runErr
		}},
		{name: "request", run: func(*testsuite.WorkflowTestSuite) error {
			_, prepareErr := m.prepareWorkflowExecution(t.Context(), script.Name, "repair", "", nil, tenant.ConfigRef{}, false)
			return prepareErr
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			output.Reset()
			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(logger))
			noteErr = nil
			if err := test.run(&suite); err != nil {
				t.Fatal(err)
			}
			noteErr = errors.New("no note")
			if err := test.run(&suite); err == nil || !strings.Contains(err.Error(), noteErr.Error()) {
				t.Fatalf("the failed ID function returned %v, want %v", err, noteErr)
			}
			var names, sources, failures []string
			for line := range bytes.Lines(output.Bytes()) {
				var record struct {
					Msg    string
					Script string `json:"script_name"`
					Source slog.Source
				}
				if err := json.Unmarshal(line, &record); err != nil {
					t.Fatal(err)
				}
				switch record.Msg {
				case "error executing function":
					failures = append(failures, record.Script)
				case "noted":
					names = append(names, record.Script)
					sources = append(sources, filepath.Base(record.Source.File))
				}
			}
			if want := []string{script.Name, script.Name}; !slices.Equal(names, want) {
				t.Errorf("the ID function logged under %v, want %v", names, want)
			}
			if want := []string{"workflow_id_logger_test.go", "workflow_id_logger_test.go"}; !slices.Equal(sources, want) {
				t.Errorf("the ID function's log lines come from %v, want %v", sources, want)
			}
			if want := []string{script.Name}; !slices.Equal(failures, want) {
				t.Errorf("the failed ID function was logged under %v, want %v", failures, want)
			}
		})
	}
}

// A start computes its ID with the script's function. That must not run once the start's context has ended.
func TestIDFunctionDoesNotRunAfterItsContextEnds(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("Workflows.", func() scriptrt.StarDict {
			return scriptrt.StarDict{"register_workflow": scriptrt.MakeStarFn("Register a workflow.", []scriptrt.Param{
				{Name: "fn", Doc: "Workflow function."}, {Name: "id_fn", Doc: "Workflow ID function."},
			}, nil, func(d *scriptrt.Declarer, fn, idFn *starlark.Function) error {
				_, err := d.Workflow(fn, idFn, nil, nil, nil, 0)
				return err
			})}
		}))))
	store := mockstore.NewMockStore(mockstore.MockStoreData{})
	script, err := store.AddNewScript(t.Context(), "repair.star", "def repair():\n    pass\ndef identity():\n    return \"run-1\"\nregister_workflow(repair, identity)\n", "test")
	if err != nil {
		t.Fatal(err)
	}
	session, err := rt.LoadScript(script)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := session.GetWorkflow("repair")
	if err != nil {
		t.Fatal(err)
	}
	m := NewWorkflowMinimal(store, rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	byName := func(ctx context.Context) error {
		_, prepareErr := m.prepareWorkflowExecutionFromScript(ctx, script, "repair", "", nil, tenant.ConfigRef{}, false)
		return prepareErr
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if err := byName(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("start by name from a request = %v, want context.Canceled", err)
	}
	if err := byName(t.Context()); err != nil {
		t.Errorf("start by name from a request = %v, want no error", err)
	}

	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	starts := func(ctx context.Context) error {
		ended, cancel := context.WithCancel(ctx)
		cancel()
		if startErr := byName(ended); !errors.Is(startErr, context.Canceled) {
			return fmt.Errorf("start by name from an activity: %w, want context.Canceled", startErr)
		}
		if _, startErr := m.prepareLoadedWorkflowExecution(ended, WorkflowExecutionRequest{ScriptName: script.Name, WorkflowName: "repair", Workflow: loaded}, false); !errors.Is(startErr, context.Canceled) {
			return fmt.Errorf("start of a loaded workflow from an activity: %w, want context.Canceled", startErr)
		}
		return nil
	}
	env.RegisterActivity(starts)
	if _, err := env.ExecuteActivity(starts); err != nil {
		t.Error(err)
	}
}
