// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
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
// that registered the workflow, so they lead to the workflow they are about.
func TestIDFunctionLogsUnderRegisteringScript(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("Workflows and logs.", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
			return scriptrt.StarDict{
				"register_workflow": scriptrt.MakeStarFn("Register a workflow.", []scriptrt.Param{
					{Name: "fn", Doc: "Workflow function."}, {Name: "id_fn", Doc: "Workflow ID function."},
				}, nil, func(d *scriptrt.Declarer, fn, idFn *starlark.Function) error {
					_, err := d.Workflow(fn, idFn, nil, nil, nil, 0)
					return err
				}),
				"note": scriptrt.MakeStarFn("Log a line.", nil, nil, func(l *slog.Logger) error {
					l.Info("noted")
					return nil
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
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&output, nil))))
			if err := test.run(&suite); err != nil {
				t.Fatal(err)
			}
			var names []any
			for line := range bytes.Lines(output.Bytes()) {
				var record map[string]any
				if err := json.Unmarshal(line, &record); err != nil {
					t.Fatal(err)
				}
				if record["msg"] == "noted" {
					names = append(names, record["script_name"])
				}
			}
			if len(names) != 1 || names[0] != script.Name {
				t.Errorf("the ID function logged under %v, want one line under %s", names, script.Name)
			}
		})
	}
}
