// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/interceptor"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	sdkworker "go.temporal.io/sdk/worker"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func newWorkflowIDTestRuntime(logger *slog.Logger) *scriptrt.Runtime {
	return scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("Registration", func(session *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
			return scriptrt.StarDict{
				"register_workflow": scriptrt.MakeStarFn("Register", []scriptrt.Param{
					{Name: "fn", Doc: "Workflow function."}, {Name: "id_fn", Doc: "Workflow identity function."},
				}, nil, func(fn *starlark.Function, idFn *scriptrt.Callback) error {
					_, err := session.RegisterWorkflow(fn, idFn, nil, nil, nil, 0, nil)
					return err
				}),
				"log_id": scriptrt.MakeStarFn("Log the ID call.", nil, nil, func(logger *slog.Logger) error {
					logger.Info("generate ID")
					return nil
				}),
			}
		}))))
}

func TestWorkflowIDDoesNotUseLoadLogger(t *testing.T) {
	var run, load bytes.Buffer
	rt := newWorkflowIDTestRuntime(slog.New(slog.NewJSONHandler(&run, nil)))
	script := scriptrt.Script{ID: uuid.New(), Name: "repair.star", Contents: `
print("loading")
def repair(hostname):
    """Repair a host.

    Args:
        hostname: string, The host to repair.
    """
    pass

def identify(hostname):
    log_id()
    return "repair-" + hostname

register_workflow(repair, identify)
`}
	store := mockstore.NewMockStore(mockstore.MockStoreData{Scripts: []scriptrt.Script{script}})
	ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: &fakeTemporalClient{}, TaskQueue: ScriptWorkflowName})
	m := NewMinimal(ctx, store, rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	diagnostics := temporallog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&load, nil)))
	prepared, err := m.prepareWorkflowExecutionFromScript(t.Context(), &script, "repair", "", map[string]any{"hostname": "node1"}, tenant.ConfigRef{}, false, scriptrt.WithLoadLogger(diagnostics))
	if err != nil {
		t.Fatal(err)
	}
	if prepared.workflowID != "repair-node1" {
		t.Errorf("unexpected ID %q", prepared.workflowID)
	}
	if !strings.Contains(load.String(), "loading") || strings.Contains(load.String(), "generate ID") || !strings.Contains(run.String(), "generate ID") {
		t.Errorf("load logs: %s, invocation logs: %s", &load, &run)
	}
}

func TestActivityWorkflowIDUsesCallingLogger(t *testing.T) {
	rt := newWorkflowIDTestRuntime(slogt.New(t))
	for _, name := range []string{"repair.star", "inspect.star"} {
		t.Run(name, func(t *testing.T) {
			testActivityWorkflowIDLogger(t, rt, name)
		})
	}
}

func testActivityWorkflowIDLogger(t *testing.T, rt *scriptrt.Runtime, name string) {
	helper := scriptrt.Script{ID: uuid.New(), Name: "shared.star", Contents: `
print("load helper")
def identify(hostname):
    if hostname == "invalid":
        print("ID rejected")
        fail("invalid hostname")
    log_id()
    return "repair-" + hostname
`}
	root := scriptrt.Script{ID: uuid.New(), Name: name, Contents: `
load("shared.star", "identify")
print("load root")
def repair(hostname):
    """Repair a host.

    Args:
        hostname: string, The host to repair.
    """
    pass
register_workflow(repair, identify)
`}
	store := mockstore.NewMockStore(mockstore.MockStoreData{Scripts: []scriptrt.Script{root, helper}})
	session, err := rt.LoadScript(&root, scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{helper.Name: &helper}))
	if err != nil {
		t.Fatal(err)
	}
	wf, err := session.GetWorkflow("repair")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name               string
		loaded             *scriptrt.Workflow
		separateLoadLogger bool
	}{
		{name: "loaded definition", loaded: wf},
		{name: "reload by name"},
		{name: "reload with separate diagnostics", separateLoadLogger: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeTemporalClient{describeErr: serviceerror.NewNotFound("not started")}
			ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: client})
			m := NewMinimal(ctx, store, rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
			var logs, diagnostics bytes.Buffer
			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
			env := suite.NewTestActivityEnvironment()
			env.SetWorkerOptions(sdkworker.Options{Interceptors: []interceptor.WorkerInterceptor{
				telemetry.NewMetricTagsInterceptor(tenantcontext.MetricAttributesFromWorkflowContext, tenantcontext.MetricAttributesFromContext),
			}})
			start := func(ctx context.Context, hostname string) (string, error) {
				args := map[string]any{"hostname": hostname}
				if tc.separateLoadLogger {
					// An explicit diagnostic logger must never become the ID function's logger.
					ctx = tenantcontext.WithTenantIDInContext(ctx, tenant.DefaultTenantID)
					logger := temporallog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&diagnostics, nil)))
					p, err := m.prepareWorkflowExecutionFromScript(ctx, &root, "repair", "", args, tenant.ConfigRef{}, false, scriptrt.WithLoadLogger(logger))
					if err != nil {
						return "", err
					}
					return p.workflowID, nil
				}
				_, err := m.ExecuteWorkflow(ctx, WorkflowExecutionRequest{ScriptName: root.Name, WorkflowName: "repair", Workflow: tc.loaded, Args: args})
				return client.startOptions.ID, err
			}
			env.RegisterActivity(start)
			result, err := env.ExecuteActivity(start, "node1")
			if err != nil {
				t.Fatal(err)
			}
			var id string
			if err := result.Get(&id); err != nil || id != "repair-node1" {
				t.Fatalf("workflow ID = %q, error = %v", id, err)
			}
			if _, err := env.ExecuteActivity(start, "invalid"); err == nil || !strings.Contains(err.Error(), "invalid hostname") {
				t.Fatalf("expected ID rejection, got %v", err)
			}
			if tc.loaded == nil {
				loadLogs := &logs
				if tc.separateLoadLogger {
					loadLogs = &diagnostics
				}
				if !strings.Contains(loadLogs.String(), "load root") || !strings.Contains(loadLogs.String(), "load helper") {
					t.Errorf("missing load diagnostics: %s", loadLogs)
				}
			}
			checkWorkflowIDLogs(t, &logs, &diagnostics, root.Name, helper.Name)
		})
	}
}

func checkWorkflowIDLogs(t *testing.T, logs, diagnostics *bytes.Buffer, root, helper string) {
	t.Helper()
	counts := map[string]int{"generate ID": 0, "ID rejected": 0, "error executing function": 0}
	decoder := json.NewDecoder(logs)
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		msg, _ := record["msg"].(string)
		if _, ok := counts[msg]; !ok {
			continue
		}
		counts[msg]++
		if record["script_name"] != root || record["tenant"] != tenant.DefaultTenantID {
			t.Errorf("wrong script or tenant for %q: %v", msg, record)
		}
		for _, field := range []string{"ActivityID", "WorkflowID", "RunID"} {
			if id, _ := record[field].(string); id == "" {
				t.Errorf("missing %s in ID log: %v", field, record)
			}
		}
		switch msg {
		case "ID rejected":
			if record["script_filename"] != helper {
				t.Errorf("print lost the helper filename: %v", record)
			}
		case "error executing function":
			if trace, _ := record["stack_trace"].(string); !strings.Contains(trace, helper) {
				t.Errorf("error lost the helper traceback: %v", record)
			}
		}
	}
	for msg, count := range counts {
		if count != 1 || strings.Contains(diagnostics.String(), msg) {
			t.Errorf("want %q once in the activity only, got %d, load diagnostics: %s", msg, count, diagnostics)
		}
	}
}

func TestAuthoritativeWorkflowIDAndPinnedRevision(t *testing.T) {
	rt := newWorkflowIDTestRuntime(slogt.New(t))
	original := scriptrt.Script{ID: uuid.New(), Name: "repair.star", Contents: `
def repair():
    pass

def identity():
    return "script-owned-id"

register_workflow(repair, identity)
`}
	store := mockstore.NewMockStore(mockstore.MockStoreData{Scripts: []scriptrt.Script{original}})
	tc := &fakeTemporalClient{describeErr: serviceerror.NewNotFound("not started"), executeErr: errors.New("start reached")}
	ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: tc, TaskQueue: ScriptWorkflowName})
	m := NewMinimal(ctx, store, rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	for _, authoritative := range []bool{false, true} {
		prepared, err := m.prepareWorkflowExecutionFromScript(context.Background(), &original, "repair", "controller-id", nil, tenant.ConfigRef{}, authoritative)
		if err != nil {
			t.Fatal(err)
		}
		want := "script-owned-id"
		if authoritative {
			want = "controller-id"
		}
		if prepared.workflowID != want {
			t.Fatalf("authoritative=%v id=%q want=%q", authoritative, prepared.workflowID, want)
		}
	}
	if _, err := m.prepareWorkflowExecutionFromScript(t.Context(), &original, "repair", "", nil, tenant.ConfigRef{}, true); err == nil || !strings.Contains(err.Error(), "must not be empty") {
		t.Fatalf("empty authoritative ID error=%v", err)
	}
	if _, err := store.AddNewScript(ctx, original.Name, "def different_workflow(): pass\n", "test"); err != nil {
		t.Fatal(err)
	}
	_, err := m.ExecuteWorkflow(ctx, WorkflowExecutionRequest{ScriptName: original.Name, ScriptID: &original.ID, WorkflowName: "repair", WorkflowID: "controller-id", Options: []ExecuteWorkflowOption{WithAuthoritativeWorkflowID()}})
	if !errors.Is(err, tc.executeErr) || tc.executeCalls != 1 || tc.startOptions.ID != "controller-id" {
		t.Fatalf("pinned authoritative launch: calls=%d id=%q error=%v", tc.executeCalls, tc.startOptions.ID, err)
	}
}
