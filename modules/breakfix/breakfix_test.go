// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package breakfix

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/orchestration"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	knowledgestar "github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestMain(m *testing.M) {
	code := m.Run()
	if err := dbtest.CleanupTestProcess(); err != nil {
		log.Print(err)
		code = 1
	}
	os.Exit(code)
}

type testClient struct{ client.Client }

func (*testClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return nil, serviceerror.NewNotFound("not started")
}

type testRun struct {
	client.WorkflowRun
	id string
}

func (r *testRun) GetID() string  { return r.id }
func (*testRun) GetRunID() string { return "default-test-run-id" }

func TestFactPollingAndWorkflowAdmission(t *testing.T) {
	for _, tc := range []struct {
		name       string
		decision   string
		blockFirst bool
	}{
		{name: "accept", decision: "accept"},
		{name: "skip", decision: "skip"},
		{name: "blocked retry accepts", decision: "accept", blockFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := dbtest.NewMaestroTestDB(t)
			ctx := tenantcontext.WithTenantIDInContext(tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString()), "repair-tenant")
			ctx = temporalutil.WithClient(ctx, &testClient{})
			w := workertest.NewRecordingWorker()
			var request core.WorkflowExecutionRequest
			starts := 0
			blocked := tc.blockFirst
			script := scriptrt.Script{ID: uuid.New(), Name: "repair.star", Contents: `
def repair_asset(repair):
    """Admit one candidate.

    Args:
        repair: dict[string:any], The triggering provider observation.

    Returns:
        string, The provider record key.
    """
    if repair['source'] != "inventory" or repair['system_key'] != "health-001" or repair['properties']["hostname"] != ["node-001"] or repair['properties']["state"] != ["DOWN", "DRAIN"]:
        fail("fact properties did not reach repair dictionary")
    repair = breakfix.` + tc.decision + `(repair, reason="local policy")
    return repair['system_key']
wf = register_workflow(repair_asset)
breakfix.on_fact("repair_candidate", wf, "inventory", inventory.facts.asset_health, match={"state": "DRAIN"})
`}
			st := mockstore.NewMockStore(mockstore.MockStoreData{Scripts: []scriptrt.Script{script}})
			graph := knowledge.New(pool)
			runtime := &orchestration.ControllerRuntime{Graph: graph, Store: st, Runs: orchestration.NewRunStore(pool), WorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeMulti), ExecuteWorkflow: func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				request = req
				if blocked {
					return nil, core.ErrCircuitBreakerOpen
				}
				starts++
				return &testRun{id: req.WorkflowID}, nil
			}}
			m, constructErr := NewModule(&ModuleConfig{}, w, runtime)
			if constructErr != nil {
				t.Fatal(constructErr)
			}
			catalog, catalogErr := knowledgestar.NewFactCatalog(map[string]*knowledge.Fact{
				"asset_health": {System: "inventory", Properties: []knowledge.Property{{Type: "fact_type", Value: "asset_health"}}},
			})
			if catalogErr != nil {
				t.Fatal(catalogErr)
			}
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
				scriptrt.WithBuiltin(workflows.NewModule(nil)), scriptrt.WithModule("breakfix", m),
				scriptrt.WithModule("inventory", scriptrt.ModuleFunc("Inventory facts", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
					return scriptrt.StarDict{"facts": scriptrt.MakeStarValue("Facts", catalog)}
				}, knowledgestar.StarTypes()...)),
			))
			session, loadErr := rt.LoadScript(&script)
			if loadErr != nil {
				t.Fatal(loadErr)
			}
			if err := core.PersistEntrypoints(ctx, st, session); err != nil {
				t.Fatal(err)
			}
			if _, err := graph.Insert(ctx, []*knowledge.Fact{{System: "inventory", SystemKey: "health-001", Properties: []knowledge.Property{{Type: "fact_type", Value: "asset_health"}, {Type: "hostname", Value: "node-001"}, {Type: "state", Value: "DOWN"}, {Type: "state", Value: "DRAIN"}}}}); err != nil {
				t.Fatal(err)
			}
			schedules := m.ScheduleSpecs(w.TaskQueue())
			if len(schedules) != 1 {
				t.Fatalf("schedules=%v", schedules)
			}
			var suite testsuite.WorkflowTestSuite
			poll := suite.NewTestWorkflowEnvironment()
			poll.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: ctx})
			for name, fn := range w.Activities {
				poll.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
			}
			poll.ExecuteWorkflow(w.Workflows["breakfix/poll_fact_triggers"])
			if err := poll.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if tc.blockFirst {
				stored, err := runtime.Runs.Get(ctx, ModuleName, request.WorkflowID)
				if err != nil {
					t.Fatal(err)
				}
				if starts != 0 || stored.IngestionState != orchestration.Blocked || stored.LaunchAttemptedAt != nil || stored.TemporalRunID != nil {
					t.Fatalf("definite rejection did not block admission: starts=%d run=%+v", starts, stored)
				}
				blocked = false
				if reconcileErr := m.ReconcileFactTriggers(ctx); reconcileErr != nil {
					t.Fatal(reconcileErr)
				}
				retried, err := runtime.Runs.Get(ctx, ModuleName, request.WorkflowID)
				if err != nil {
					t.Fatal(err)
				}
				if retried.ID != stored.ID || retried.IngestionState != orchestration.Ingesting || !retried.IngestionDeadline.After(stored.IngestionDeadline) {
					t.Fatalf("blocked retry did not reuse the run with a new deadline: before=%+v after=%+v", stored, retried)
				}
			}
			if starts != 1 {
				t.Fatalf("starts=%d", starts)
			}
			repair, ok := request.Args["repair"].(map[string]any)
			if !ok || len(repair) != 4 {
				t.Fatalf("invalid repair input: %+v", request.Args)
			}
			// Exercise the same argument envelope that ExecuteWorkflow sends
			// to Temporal, including scriptrt.Args' custom JSON serialization.
			workflowFn, fnErr := session.GetGlobal("repair_asset")
			if fnErr != nil {
				t.Fatal(fnErr)
			}
			functionArgs, argsErr := scriptrt.NewArgsFromMap(rt, workflowFn.(*starlark.Function), request.Args)
			if argsErr != nil {
				t.Fatal(argsErr)
			}
			encoded, marshalErr := json.Marshal(&core.ScriptWorkflowArgs{FunctionArgs: functionArgs})
			if marshalErr != nil {
				t.Fatal(marshalErr)
			}
			var restored core.ScriptWorkflowArgs
			if err := json.Unmarshal(encoded, &restored); err != nil {
				t.Fatal(err)
			}
			repairJSON, repairErr := json.Marshal(restored.FunctionArgs.Positional["repair"])
			if repairErr != nil {
				t.Fatal(repairErr)
			}
			var payload map[string]json.RawMessage
			if err := json.Unmarshal(repairJSON, &payload); err != nil {
				t.Fatal(err)
			}
			if len(payload) != 4 || payload["source"] == nil || payload["system_key"] == nil || payload["observed_at"] == nil || payload["properties"] == nil {
				t.Fatalf("repair input must contain only the provider observation: %s", repairJSON)
			}
			var restoredRepair map[string]any
			if err := json.Unmarshal(repairJSON, &restoredRepair); err != nil {
				t.Fatal(err)
			}
			if restoredRepair["source"] != "inventory" || restoredRepair["system_key"] != "health-001" || restoredRepair["observed_at"] != repair["observed_at"] {
				t.Fatalf("workflow input lost repair dictionary: %+v", restoredRepair)
			}
			env := suite.NewTestWorkflowEnvironment()
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: request.WorkflowID})
			env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: ctx})
			for name, fn := range w.Activities {
				env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
			}
			env.ExecuteWorkflow(func(wctx workflow.Context, input *core.ScriptWorkflowArgs) error {
				s, err := rt.LoadScript(&script, scriptrt.WithWorkflowContext(wctx))
				if err != nil {
					return err
				}
				fn, err := s.GetGlobal("repair_asset")
				if err != nil {
					return err
				}
				_, err = s.Execute(fn, input.FunctionArgs, scriptrt.WithTemporalThreadModifier(wctx))
				return err
			}, &restored)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if err := m.ReconcileFactTriggers(ctx); err != nil {
				t.Fatal(err)
			}
			if starts != 1 {
				t.Fatalf("repeated polling launched %d workflows", starts)
			}
			run, err := runtime.Runs.Get(ctx, ModuleName, request.WorkflowID)
			if err != nil {
				t.Fatal(err)
			}
			want := orchestration.Accepted
			if tc.decision == "skip" {
				want = orchestration.Skipped
			}
			if run.IngestionState != want {
				t.Fatalf("state=%s, want %s", run.IngestionState, want)
			}
		})
	}
}

func TestMetadataConstructor(t *testing.T) {
	var constructed bool
	for _, registered := range modules.RegisteredConstructs() {
		if registered.Name != ModuleName {
			continue
		}
		infra := modules.NoopInfra()
		infra.MetadataOnly = true
		w := workertest.NewRecordingWorker()
		mod, err := registered.Construct(&ModuleConfig{}, modules.NewLoader(), infra, w)
		if err != nil {
			t.Fatal(err)
		}
		m, ok := mod.(*Module)
		if !ok {
			t.Fatalf("constructed %T", mod)
		}
		if specs := m.ScheduleSpecs("metadata"); len(specs) != 1 || specs[0].ID != "breakfix/poll_fact_triggers" {
			t.Fatalf("metadata construction must declare the poll schedule for tenant schedule sync: %v", specs)
		}
		if len(w.Activities) != 2 || len(w.Workflows) != 1 {
			t.Fatalf("metadata dispatch handlers: activities=%v workflows=%v", w.Activities, w.Workflows)
		}
		bindings := m.ToStarDict(nil, slogt.New(t))
		for _, name := range []string{"on_fact", "accept", "skip"} {
			if _, ok := bindings[name]; !ok {
				t.Errorf("missing %s binding", name)
			}
		}

		constructed = true
	}
	if !constructed {
		t.Fatal("Break-Fix constructor was not registered")
	}
}

func TestModuleTimingConfiguration(t *testing.T) {
	cfg, err := modules.ParseModuleTOMLInput(ModuleName, `poll_interval = "2m"
activity_timeout = "3m"
ingestion_timeout = "4m"
`)
	if err != nil {
		t.Fatal(err)
	}
	timing, ok := cfg.(*ModuleConfig)
	if !ok || timing.PollInterval != 2*time.Minute || timing.ActivityTimeout != 3*time.Minute || timing.IngestionTimeout != 4*time.Minute {
		t.Fatalf("timing configuration = %+v", cfg)
	}
	for _, invalid := range []orchestration.ControllerConfig{
		{PollInterval: -time.Second},
		{ActivityTimeout: -time.Second},
		{IngestionTimeout: -time.Second},
	} {
		if _, err := NewModule(&ModuleConfig{ControllerConfig: invalid}, workertest.NewRecordingWorker(), nil); err == nil || !strings.Contains(err.Error(), "must not be negative") {
			t.Fatalf("negative timing accepted: %+v, error=%v", invalid, err)
		}
	}
}

func TestOnFactWorkflowParameters(t *testing.T) {
	m, err := NewModule(&ModuleConfig{}, workertest.NewRecordingWorker(), nil)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := knowledgestar.NewFactCatalog(map[string]*knowledge.Fact{
		"asset_health": {System: "inventory"},
	})
	if err != nil {
		t.Fatal(err)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)), scriptrt.WithModule("breakfix", m),
		scriptrt.WithModule("inventory", scriptrt.ModuleFunc("Inventory facts", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
			return scriptrt.StarDict{"facts": scriptrt.MakeStarValue("Facts", catalog)}
		}, knowledgestar.StarTypes()...)),
	))
	for _, tc := range []struct {
		name, params, docs, want string
	}{
		{name: "repair", params: "repair", docs: "Args:\n        repair: dict[string:any], Triggering observation."},
		{name: "renamed parameter", params: "node", docs: "Args:\n        node: dict[string:any], Triggering observation.", want: `must declare "repair" as its first positional parameter`},
		{name: "missing parameter", want: `must declare "repair" as its first positional parameter`},
		{name: "additional required parameter", params: "repair, region", docs: "Args:\n        repair: dict[string:any], Triggering observation.\n        region: string, Region.", want: `requires parameter "region"`},
		{name: "required keyword parameter", params: "repair, *, region", docs: "Args:\n        repair: dict[string:any], Triggering observation.\n    Kwargs:\n        region: string, Region.", want: `requires parameter "region"`},
		{name: "incompatible type", params: "repair", docs: "Args:\n        repair: int, Invalid context type.", want: "cannot accept the repair dictionary"},
		{name: "optional parameter", params: `repair, region="local"`, docs: "Args:\n        repair: dict[string:any], Triggering observation.\n    Kwargs:\n        region: string, Optional region."},
		{name: "optional keyword-only parameter", params: `repair, *, region="local"`, docs: "Args:\n        repair: dict[string:any], Triggering observation.\n    Kwargs:\n        region: string, Optional region."},
		{name: "keyword repair", params: "*, repair", docs: "Kwargs:\n        repair: dict[string:any], Triggering observation.", want: `must declare "repair" as its first positional parameter`},
		{name: "keyword repair documented under Args", params: "*, repair", docs: "Args:\n        repair: dict[string:any], Triggering observation.", want: `must declare "repair" as its first positional parameter`},
		{name: "optional parameter before repair", params: `region="local", repair=None`, docs: "Args:\n        repair: dict[string:any], Triggering observation.\n    Kwargs:\n        region: string, Optional region.", want: `must declare "repair" as its first positional parameter`},
		{name: "duplicate repair documentation", params: `repair, region="local"`, docs: "Args:\n        repair: dict[string:any], Triggering observation.\n        repair: dict[string:any], Duplicate argument.\n    Kwargs:\n        region: string, Optional region.", want: "document repair exactly once under Args as dict[string:any]"},
		{name: "repair documented as both positional and keyword", params: "repair", docs: "Args:\n        repair: dict[string:any], Triggering observation.\n    Kwargs:\n        repair: dict[string:any], Duplicate argument.", want: "document repair exactly once under Args as dict[string:any]"},
		{name: "untyped repair", params: "repair", docs: "Args:\n        repair: any, Triggering observation.", want: "document repair exactly once under Args as dict[string:any]"},
		{name: "repair documented as keyword", params: "repair", docs: "Kwargs:\n        repair: dict[string:any], Triggering observation.", want: "document repair exactly once under Args as dict[string:any]"},
		{name: "variadic repair is not a named parameter", params: "*repair", want: `must declare "repair" as its first positional parameter`},
	} {
		for _, direct := range []bool{false, true} {
			for _, validation := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/direct=%t/validation=%t", tc.name, direct, validation), func(t *testing.T) {
					script := &scriptrt.Script{Name: "registration.star", Contents: fmt.Sprintf(`
def repair_asset(%s):
    """Process an observation.

    %s
    """
    pass
wf = register_workflow(repair_asset)
`, tc.params, tc.docs)}
					if !direct {
						script.Contents += `breakfix.on_fact("repair_candidate", wf, "inventory", inventory.facts.asset_health)`
					}
					var options []scriptrt.SessionOption
					if validation {
						options = append(options, scriptrt.WithMetadataValidationSession())
					}
					session, err := rt.LoadScript(script, options...)
					if direct {
						if err != nil {
							t.Fatal(err)
						}
						value, getErr := session.GetGlobal("wf")
						if getErr != nil {
							t.Fatal(getErr)
						}
						raw, convertErr := scriptrt.FromStarValue(value)
						if convertErr != nil {
							t.Fatal(convertErr)
						}
						err = m.OnFact(session, "repair_candidate", raw.(*scriptrt.Workflow), orchestration.Trigger{
							Source: "inventory", FactName: "asset_health", Fact: &knowledge.Fact{System: "inventory"},
						})
					}
					if tc.want != "" {
						if err == nil || !strings.Contains(err.Error(), tc.want) {
							t.Fatalf("registration error = %v, want %q", err, tc.want)
						}
						if direct {
							if _, lookupErr := session.GetEntrypoint(scriptrt.EntrypointTypeOnFact, "repair_candidate"); lookupErr == nil {
								t.Fatal("incompatible workflow registered an entrypoint")
							}
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					if _, err := session.GetEntrypoint(scriptrt.EntrypointTypeOnFact, "repair_candidate"); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

// TestRepairShapeAfterSerialization runs workflows with the launch arguments
// Break-Fix builds, after the JSON round trip Temporal applies to them.
func TestRepairShapeAfterSerialization(t *testing.T) {
	m, err := NewModule(&ModuleConfig{}, workertest.NewRecordingWorker(), nil)
	if err != nil {
		t.Fatal(err)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)), scriptrt.WithModule("breakfix", m),
	))
	const repairDoc = "Args:\n        repair: dict[string:any], Triggering observation."
	const regionDoc = "\n    Kwargs:\n        region: string, Optional region."
	for _, tc := range []struct {
		name, params, docs, check string
		registers                 bool
	}{
		{name: "repair only", params: "repair", docs: repairDoc, check: "repair['system_key'] == 'health-001'", registers: true},
		{name: "optional positional after repair", params: `repair, region="local"`, docs: repairDoc + regionDoc, check: "repair['system_key'] == 'health-001' and region == 'local'", registers: true},
		{name: "optional keyword-only after repair", params: `repair, *, region="local"`, docs: repairDoc + regionDoc, check: "repair['system_key'] == 'health-001' and region == 'local'", registers: true},
		{name: "duplicate documented argument", params: `repair, region="local"`, docs: repairDoc + "\n        repair: dict[string:any], Duplicate argument." + regionDoc, check: "repair['system_key'] == 'health-001' and region['system_key'] == 'health-001'"},
		// The rejected shape misbinds: the repair dictionary reaches region.
		{name: "optional parameter before repair", params: `region="local", repair=None`, docs: repairDoc + regionDoc, check: "repair == None and region != 'local'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := &scriptrt.Script{Name: "shape.star", Contents: fmt.Sprintf(`
def repair_asset(%s):
    """Process an observation.

    %s
    """
    if not (%s):
        fail("unexpected workflow arguments")
`, tc.params, tc.docs, tc.check)}
			session, err := rt.LoadScript(script)
			if err != nil {
				t.Fatal(err)
			}
			value, err := session.GetGlobal("repair_asset")
			if err != nil {
				t.Fatal(err)
			}
			fn := value.(*starlark.Function)
			regErr := m.ValidateRegistration(session, &scriptrt.Workflow{MainFn: fn})
			if tc.registers != (regErr == nil) {
				t.Fatalf("registration error = %v, want accepted=%t", regErr, tc.registers)
			}
			prepared, err := m.PrepareFactLaunch(t.Context(), nil, orchestration.Trigger{}, &knowledge.Fact{
				System: "inventory", SystemKey: "health-001", ValidFrom: time.Now().UTC(),
				Properties: []knowledge.Property{{Type: "state", Value: "DRAIN"}},
			}, "repair-workflow")
			if err != nil {
				t.Fatal(err)
			}
			functionArgs, err := scriptrt.NewArgsFromMap(rt, fn, prepared.Args)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(&core.ScriptWorkflowArgs{FunctionArgs: functionArgs})
			if err != nil {
				t.Fatal(err)
			}
			var restored core.ScriptWorkflowArgs
			if err := json.Unmarshal(encoded, &restored); err != nil {
				t.Fatal(err)
			}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(wctx workflow.Context, input *core.ScriptWorkflowArgs) error {
				s, err := rt.LoadScript(script, scriptrt.WithWorkflowContext(wctx))
				if err != nil {
					return err
				}
				fn, err := s.GetGlobal("repair_asset")
				if err != nil {
					return err
				}
				_, err = s.Execute(fn, input.FunctionArgs, scriptrt.WithTemporalThreadModifier(wctx))
				return err
			}, &restored)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
