// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentestfact

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/orchestration"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

func TestScreenTestRequestPollSchedule(t *testing.T) {
	w := workertest.NewRecordingWorker()
	m, err := NewModule(modules.NoopInfra(), w)
	if err != nil {
		t.Fatal(err)
	}
	fallback, ok := any(m).(interface{ DefaultTenantScheduleFallback() bool })
	if !ok || !fallback.DefaultTenantScheduleFallback() {
		t.Fatal("default-tenant dynamic loading must discover the fact polling schedule")
	}
	schedules := m.ScheduleSpecs("test-queue")
	if len(schedules) != 1 {
		t.Fatalf("schedules = %d, want one fact poll schedule", len(schedules))
	}
	action := schedules[0].Action.(*client.ScheduleWorkflowAction)
	name := action.Workflow.(string)
	if _, registered := w.Workflows[name]; !registered || action.TaskQueue != "test-queue" {
		t.Fatalf("schedule targets unregistered workflow or wrong queue: %+v", action)
	}
}

func TestValidateRegistration(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithBuiltin(workflows.NewModule(nil))))
	const factDoc = "Args:\n        fact: dict[string:any], Provider observation."
	for _, tc := range []struct {
		name, params, docs string
		valid              bool
	}{
		{name: "fact", params: "fact", docs: factDoc, valid: true},
		{name: "optional parameter", params: `fact, region="local"`, docs: factDoc, valid: true},
		{name: "wrong name", params: "node", docs: factDoc},
		{name: "optional prefix", params: `region="local", fact=None`, docs: factDoc},
		{name: "required extra parameter", params: "fact, region", docs: factDoc},
		{name: "duplicate documentation", params: `fact, region=None`, docs: factDoc + "\n        fact: dict[string:any], Duplicate observation."},
		{name: "wrong documented type", params: "fact", docs: "Args:\n        fact: string, Invalid observation."},
		{name: "any as documented type", params: "fact", docs: "Args:\n        fact: any, Provider observation."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			session, err := rt.LoadScript(&scriptrt.Script{Name: "callback.star", Contents: fmt.Sprintf("def callback(%s):\n    \"\"\"Process an observation.\n\n    %s\n    \"\"\"\n    pass\n\nregister_workflow(callback)\n", tc.params, tc.docs)})
			if err != nil {
				t.Fatal(err)
			}
			wf, err := session.GetWorkflow("callback")
			if err != nil {
				t.Fatal(err)
			}
			err = (&Module{}).ValidateRegistration(wf)
			if (err == nil) != tc.valid {
				t.Fatalf("registration error = %v, want valid=%t", err, tc.valid)
			}
		})
	}
}

func TestPrepareFactLaunchPassesFactToCallback(t *testing.T) {
	m := &Module{}
	rt := scriptrt.NewRuntime(slogt.New(t))
	thread := &starlark.Thread{}
	callbacks, err := starlark.ExecFileOptions(&syntax.FileOptions{}, thread, "callback.star", `
def callback(fact):
    """Read the fact's tags.

    Args:
      fact: dict[string:any], Matched fact and its properties.
    """
    return fact["properties"]["tag"]
`, nil)
	if err != nil {
		t.Fatal(err)
	}
	callback := callbacks["callback"].(*starlark.Function)
	observedAt := time.Date(2026, 11, 23, 10, 30, 0, 123456789, time.FixedZone("EST", -5*60*60))
	for _, tc := range []struct {
		source string
		name   string
		key    string
	}{
		{source: ModuleName, name: requestedFactName, key: uuid.NewString()},
		{source: "inventory", name: "node_changed", key: "node-001"},
	} {
		t.Run(tc.source, func(t *testing.T) {
			trigger := orchestration.Trigger{Source: tc.source, FactName: tc.name}
			fact := &knowledge.Fact{
				System:    tc.source,
				SystemKey: tc.key,
				ValidFrom: observedAt,
				Properties: []knowledge.Property{
					{Type: "tag", Value: "gpu"},
					{Type: "hostname", Value: "node-001"},
					{Type: "tag", Value: "local"},
					{Type: "tag", Value: "gpu"},
				},
			}
			want := map[string]any{"fact": map[string]any{
				"source":      tc.source,
				"name":        tc.name,
				"system_key":  tc.key,
				"observed_at": "2026-11-23T15:30:00.123456789Z",
				"properties": map[string][]string{
					"hostname": {"node-001"},
					"tag":      {"gpu", "local", "gpu"},
				},
			}}
			prepared, err := m.PrepareFactLaunch(t.Context(), nil, trigger, fact, "")
			if err != nil || prepared == nil || !reflect.DeepEqual(prepared.Args, want) {
				t.Fatalf("prepare callback = %+v, %v, want arguments %v", prepared, err, want)
			}
			args, err := scriptrt.NewArgsFromMap(rt, callback, prepared.Args)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(args)
			if err != nil {
				t.Fatal(err)
			}
			var received scriptrt.Args
			if err = json.Unmarshal(encoded, &received); err != nil {
				t.Fatal(err)
			}
			positional, keyword, err := received.ToStarlarkTuple(rt)
			if err != nil {
				t.Fatal(err)
			}
			got, err := starlark.Call(thread, callback, positional, keyword)
			if wantTags := `["gpu", "local", "gpu"]`; err != nil || got.String() != wantTags {
				t.Fatalf("callback returned %v, %v, want %s", got, err, wantTags)
			}
		})
	}
}

func TestRecordRequestedScreenTest(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	graph := knowledge.New(pool)
	tenantID := uuid.New()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantID.String())
	const (
		scriptName   = "validation.star"
		workflowName = "validate"
		prefix       = "operator"
	)
	workflowArgs := map[string]any{"nodes": []any{"node-001"}, "mode": "full"}
	options := map[string]any{
		"script_name":   scriptName,
		"script_id":     uuid.NewString(),
		"workflow_name": workflowName,
		"launch_args":   workflowArgs,
		"requested_by":  "other@example.com",
	}
	wantOptions := screenTestLaunchOptions{
		ScriptName:             scriptName,
		WorkflowName:           workflowName,
		LaunchArgs:             workflowArgs,
		CustomWorkflowIDPrefix: prefix,
	}
	for _, tc := range []struct {
		name        string
		graph       knowledge.Graph
		published   bool
		actor       identity.Identity
		requestedBy string
		defaultArgs bool
	}{
		{
			name: "publishes request", graph: graph, published: true,
			actor: identity.ForUser("operator@example.com", ""), requestedBy: "operator@example.com",
		},
		{
			name:  "retains request after publication error",
			actor: identity.ForUser("operator@example.com", ""), requestedBy: "operator@example.com",
		},
		{name: "ignores supplied attribution without identity", graph: graph, published: true},
		{
			name: "ignores supplied attribution with invalid identity", graph: graph, published: true,
			actor: identity.Identity{Type: "invalid", ActorID: "untrusted@example.com"},
		},
		{name: "defaults omitted launch arguments", graph: graph, published: true, defaultArgs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actorCtx := identity.WithIdentity(ctx, tc.actor)
			m := &Module{pool: pool, kg: tc.graph, logger: slogt.New(t)}
			id := uuid.NewString()
			requestOptions := options
			want := wantOptions
			if tc.defaultArgs {
				requestOptions = map[string]any{"script_name": scriptName, "workflow_name": workflowName}
				want.LaunchArgs = map[string]any{}
			}
			result, err := m.requestScreenTestActivity(actorCtx, requestScreenTestArgs{
				RequestID: id, Options: requestOptions, CustomWorkflowIDPrefix: prefix,
			})
			if tc.published {
				if err != nil || result == nil || result.RequestID != id {
					t.Fatalf("request = %+v, %v, want saved ID %s", result, err, id)
				}
			} else if err == nil {
				t.Fatal("request succeeded, want an error")
			}
			var request screenTestLaunchOptions
			var createdAt, updatedAt time.Time
			var publishedAt *time.Time
			var hasRun bool
			if scanErr := pool.QueryRow(ctx, `SELECT options, created_at, updated_at, fact_published_at,
				EXISTS (SELECT 1 FROM screentestfact_runs WHERE tenant_uuid = @tenant_uuid)
				FROM screentestfact_requests WHERE tenant_uuid = @tenant_uuid AND request_id = @request_id`,
				pgx.NamedArgs{"tenant_uuid": tenantID, "request_id": id}).Scan(
				&request, &createdAt, &updatedAt, &publishedAt, &hasRun); scanErr != nil {
				t.Fatalf("load saved request: %v", scanErr)
			}
			if hasRun {
				t.Fatal("request submission created a run before callback admission")
			}
			want.RequestedBy = tc.requestedBy
			published := publishedAt != nil
			if !reflect.DeepEqual(request, want) || request.CustomWorkflowIDPrefix != prefix || published != tc.published {
				t.Fatalf("saved request = %+v, published = %v, want options %+v, prefix %q, published = %v", request, published, want, prefix, tc.published)
			}
			wantUpdatedAt := createdAt
			if publishedAt != nil {
				wantUpdatedAt = *publishedAt
			}
			if createdAt.IsZero() || updatedAt.Before(createdAt) || !updatedAt.Equal(wantUpdatedAt) {
				t.Fatalf("request timestamps = %v/%v, want updated_at %v", createdAt, updatedAt, wantUpdatedAt)
			}
			facts, _, err := graph.Query(ctx, &knowledge.Query{
				SystemKeys: []string{id},
				Properties: []knowledge.Property{{Type: "fact_type", Value: requestedFactName}},
			})
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for fact, err := range facts {
				if err != nil {
					t.Fatal(err)
				}
				if fact.System != "screentestfact" || fact.SystemKey != id {
					t.Fatalf("published fact = %+v, want screentestfact system and key %s", fact, id)
				}
				count++
			}
			wantCount := 0
			if tc.published {
				wantCount = 1
			}
			if count != wantCount {
				t.Fatalf("published facts = %d, want %d", count, wantCount)
			}
		})
	}
}

func TestRequestScreenTestFromWorkflow(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	w := workertest.NewRecordingWorker()
	m, err := NewModule(modules.NoopInfra(), w)
	if err != nil {
		t.Fatal(err)
	}
	m.pool = pool
	m.kg = knowledge.New(pool)
	tenantUUID := uuid.NewString()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetContextPropagators([]workflow.ContextPropagator{tenantcontext.NewPropagator(), identity.NewPropagator()})
	const activityName = ModuleName + "/request_screen_test"
	env.RegisterActivityWithOptions(w.Activities[activityName], activity.RegisterOptions{Name: activityName})
	env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		ctx = tenantcontext.WithTenantUUID(ctx, tenantUUID)
		ctx = identity.WithIdentityInWorkflow(ctx, identity.ForWorkflow("callback.star/request_test"))
		return m.requestScreenTest(ctx, map[string]any{
			"script_name":   "validation.star",
			"workflow_name": "validate",
			"launch_args":   map[string]any{"nodes": []string{"node-001"}, "mode": "full"},
			"requested_by":  "other@example.com",
		}, "")
	})
	if workflowErr := env.GetWorkflowError(); workflowErr != nil {
		t.Fatal(workflowErr)
	}
	var id string
	if resultErr := env.GetWorkflowResult(&id); resultErr != nil {
		t.Fatal(resultErr)
	}
	if _, parseErr := uuid.Parse(id); parseErr != nil {
		t.Fatalf("request ID %q is not a UUID: %v", id, parseErr)
	}
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	var saved screenTestLaunchOptions
	if scanErr := pool.QueryRow(ctx, `SELECT options FROM screentestfact_requests
		WHERE tenant_uuid = @tenant_uuid AND request_id = @request_id AND fact_published_at IS NOT NULL`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "request_id": id}).Scan(&saved); scanErr != nil {
		t.Fatalf("load published request %s: %v", id, scanErr)
	}
	if saved.RequestedBy != "callback.star/request_test" {
		t.Fatalf("request attribution = %q, want propagated workflow identity", saved.RequestedBy)
	}
	facts, _, queryErr := m.kg.Query(ctx, &knowledge.Query{
		System:     ModuleName,
		SystemKeys: []string{id},
		Properties: []knowledge.Property{{Type: "workflow_name", Value: "validate"}},
	})
	if queryErr != nil {
		t.Fatal(queryErr)
	}
	count := 0
	for _, factErr := range facts {
		if factErr != nil {
			t.Fatal(factErr)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("published facts = %d, want one for request %s", count, id)
	}
}

func TestGetRequestBindingReturnsTenantSettingsOrNone(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	w := workertest.NewRecordingWorker()
	m, err := NewModule(modules.NoopInfra(), w)
	if err != nil {
		t.Fatal(err)
	}
	m.pool = pool
	m.kg = knowledge.New(pool)
	tenantUUID := uuid.NewString()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	requestID, unpublishedID, defaultArgsID := uuid.New(), uuid.New(), uuid.New()
	options := screenTestLaunchOptions{
		ScriptName: "verify.star", WorkflowName: "validate",
		LaunchArgs: map[string]any{"nodes": []any{"node-001"}}, RequestedBy: "operator@example.com",
	}
	const prefix = "smoke-test"
	if saveErr := m.saveRequestAndPublishFact(ctx, requestID, options, prefix); saveErr != nil {
		t.Fatal(saveErr)
	}
	if _, saveErr := m.requestScreenTestActivity(ctx, requestScreenTestArgs{
		RequestID:              defaultArgsID.String(),
		Options:                map[string]any{"script_name": options.ScriptName, "workflow_name": options.WorkflowName},
		CustomWorkflowIDPrefix: prefix,
	}); saveErr != nil {
		t.Fatal(saveErr)
	}
	m.kg = nil
	if saveErr := m.saveRequestAndPublishFact(ctx, unpublishedID, options, prefix); saveErr == nil {
		t.Fatal("saving without the graph succeeded, want a publication error")
	}
	var appErr *temporal.ApplicationError
	if _, lookupErr := m.getRequestActivity(ctx, getRequestArgs{RequestID: "invalid"}); !errors.As(lookupErr, &appErr) || !appErr.NonRetryable() {
		t.Fatalf("invalid UUID error = %v, want nonretryable", lookupErr)
	}

	logger := slogt.New(t)
	rt := scriptrt.NewRuntime(logger)
	binding, err := m.Bindings()["get_request"].ToStarValue(rt, ModuleName+".get_request")
	if err != nil {
		t.Fatal(err)
	}
	wantSettings := map[string]any{
		"script_name": options.ScriptName, "workflow_name": options.WorkflowName,
		"launch_args": options.LaunchArgs, "custom_workflow_id_prefix": prefix,
	}
	for _, tc := range []struct {
		name        string
		id          uuid.UUID
		tenant      string
		found       bool
		published   bool
		defaultArgs bool
	}{
		{name: "published", id: requestID, tenant: tenantUUID, found: true, published: true},
		{name: "unpublished", id: unpublishedID, tenant: tenantUUID, found: true},
		{name: "unknown", id: uuid.New(), tenant: tenantUUID},
		{name: "different tenant", id: requestID, tenant: uuid.NewString()},
		{name: "omitted launch arguments stay a dictionary", id: defaultArgsID, tenant: tenantUUID, found: true, published: true, defaultArgs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.SetContextPropagators([]workflow.ContextPropagator{tenantcontext.NewPropagator()})
			const activityName = ModuleName + "/get_request"
			env.RegisterActivityWithOptions(w.Activities[activityName], activity.RegisterOptions{Name: activityName})
			env.ExecuteWorkflow(func(ctx workflow.Context) (map[string]any, error) {
				thread := &starlark.Thread{}
				thread.SetLocal("temporal-context", tenantcontext.WithTenantUUID(ctx, tc.tenant))
				value, err := starlark.Call(thread, binding, starlark.Tuple{starlark.String(tc.id.String())}, nil)
				if err != nil || value == starlark.None {
					return nil, err
				}
				decoded, err := scriptrt.FromStarValue(value)
				if err != nil {
					return nil, err
				}
				result, ok := decoded.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("get_request returned %T, want a dictionary or None", decoded)
				}
				return result, nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var got map[string]any
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatal(err)
			}
			if !tc.found {
				if got != nil {
					t.Fatalf("get_request returned %+v, want None", got)
				}
				return
			}
			expectedSettings := wantSettings
			if tc.defaultArgs {
				expectedSettings = map[string]any{
					"script_name": options.ScriptName, "workflow_name": options.WorkflowName,
					"launch_args": map[string]any{}, "custom_workflow_id_prefix": prefix,
				}
			}
			if got["request_id"] != tc.id.String() || !reflect.DeepEqual(got["settings"], expectedSettings) {
				t.Fatalf("get_request returned %+v, want saved request ID and reusable settings %+v", got, expectedSettings)
			}
			created, _ := got["created_at"].(string)
			if _, err := time.Parse(time.RFC3339Nano, created); err != nil {
				t.Fatalf("created_at = %v, want an RFC3339 timestamp", got["created_at"])
			}
			published, found := got["fact_published_at"]
			if !found || (published != nil) != tc.published {
				t.Fatalf("fact_published_at = %v, present = %v, want present and published = %v", published, found, tc.published)
			}
		})
	}
}
