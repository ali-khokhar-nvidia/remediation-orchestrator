// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentestfact

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/orchestration"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// Completion-wait events keep these fixtures independent of workflow scheduling order.
type childCompletionWaitInterceptor struct {
	interceptor.WorkerInterceptorBase
	beforeWait func(workflow.Context, workflow.ChildWorkflowFuture) error
}

func (i *childCompletionWaitInterceptor) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &childCompletionWaitInbound{WorkflowInboundInterceptorBase: interceptor.WorkflowInboundInterceptorBase{Next: next}, owner: i}
}

type childCompletionWaitInbound struct {
	interceptor.WorkflowInboundInterceptorBase
	owner *childCompletionWaitInterceptor
}

func (i *childCompletionWaitInbound) Init(next interceptor.WorkflowOutboundInterceptor) error {
	return i.Next.Init(&childCompletionWaitOutbound{WorkflowOutboundInterceptorBase: interceptor.WorkflowOutboundInterceptorBase{Next: next}, owner: i.owner})
}

type childCompletionWaitOutbound struct {
	interceptor.WorkflowOutboundInterceptorBase
	owner *childCompletionWaitInterceptor
}

func (i *childCompletionWaitOutbound) ExecuteChildWorkflow(ctx workflow.Context, name string, args ...any) workflow.ChildWorkflowFuture {
	return &childCompletionWaitFuture{ChildWorkflowFuture: i.Next.ExecuteChildWorkflow(ctx, name, args...), beforeWait: i.owner.beforeWait}
}

type childCompletionWaitFuture struct {
	workflow.ChildWorkflowFuture
	beforeWait func(workflow.Context, workflow.ChildWorkflowFuture) error
}

func (f *childCompletionWaitFuture) Get(ctx workflow.Context, value any) error {
	if err := f.beforeWait(ctx, f.ChildWorkflowFuture); err != nil {
		return err
	}
	return f.ChildWorkflowFuture.Get(ctx, value)
}

func TestScreenTestAdmissionBindings(t *testing.T) {
	type launchIdentity struct {
		ID         uuid.UUID
		WorkflowID string
		RunID      string
	}
	pool := dbtest.NewMaestroTestDB(t)
	w := workertest.NewRecordingWorker()
	infra := modules.NoopInfra()
	infra.Pool = pool
	infra.Store = mockstore.NewMockStore(mockstore.MockStoreData{})
	infra.TenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	m, err := NewModule(infra, w)
	if err != nil {
		t.Fatal(err)
	}
	store := orchestration.NewRunStore(pool)
	for _, tc := range []struct {
		name, body, wantError string
		wantChildError        string
		tenantID, prefix      string
		requestedBy           string
		actor                 identity.Identity
		decision              orchestration.IngestionState
		wantStarts            int
		withRequest           bool
		wrongTenant           bool
		wrongExecution        bool
		defaultLaunchArgs     bool
		retryCreate           bool
		differentTest         bool
		runAsync              bool
	}{
		{
			name: "one callback can start two tests with identical settings", decision: orchestration.Accepted, wantStarts: 2,
			body: `    accept(context=fact, reason="selected")
    accept(context=fact, reason="selected")
    first = start_screen_test(context=fact, **settings)
    second = start_screen_test(context=fact, **settings)
    if first == second:
        fail("separate launches reused a workflow ID")
    return second`,
		},
		{
			name: "run creation retry keeps one child and one run", decision: orchestration.Accepted, wantStarts: 1, retryCreate: true,
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, **settings)`,
		},
		{
			name: "default launch arguments and positional shared fields", decision: orchestration.Accepted, wantStarts: 1, defaultLaunchArgs: true,
			body: `    accept(context=fact, reason="selected")
    return start_screen_test("validation.star", "validate", fact)`,
		},
		{
			name: "explicit synchronous launch waits for completion", decision: orchestration.Accepted, wantStarts: 1,
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, run_async=False, **settings)`,
		},
		{
			name: "asynchronous launch returns before completion and survives callback cleanup", decision: orchestration.Accepted, wantStarts: 1, runAsync: true,
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, **settings)`,
		},
		{
			name: "user attribution comes from execution identity", decision: orchestration.Accepted, wantStarts: 1,
			requestedBy: "operator@example.com",
			actor:       identity.ForUser("operator@example.com", ""),
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, **settings)`,
		},
		{
			name: "workflow attribution comes from execution identity", decision: orchestration.Accepted, wantStarts: 1,
			actor: identity.ForWorkflow("callback.star/on_node_ready"), requestedBy: "callback.star/on_node_ready",
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, **settings)`,
		},
		{
			name: "invalid identity does not supply attribution", decision: orchestration.Accepted, wantStarts: 1,
			actor: identity.Identity{Type: "invalid", ActorID: "untrusted@example.com"},
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, **settings)`,
		},
		{
			name: "one callback can start different tests", decision: orchestration.Accepted, wantStarts: 2, differentTest: true,
			body: `    accept(context=fact, reason="selected")
    first = start_screen_test(context=fact, **settings)
    settings["workflow_name"] = "validate_again"
    settings["launch_args"]["mode"] = "changed"
    second = start_screen_test(context=fact, **settings)
    if first == second:
        fail("different tests reused a workflow ID")
    return second`,
		},
		{
			name: "script revision cannot be supplied by a script", decision: orchestration.Accepted,
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, script_id="cc4312c6-843c-4d3f-9d26-a16b6b254660", **settings)`,
			wantError: "unknown kwarg",
		},
		{
			name: "request ID is not a launch argument", decision: orchestration.Accepted,
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, request_id=None, **settings)`,
			wantError: "unknown kwarg",
		},
		{
			name: "requested by cannot be supplied by a script", decision: orchestration.Accepted,
			actor: identity.ForUser("operator@example.com", ""),
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, requested_by="other@example.com", **settings)`,
			wantError: "unknown kwarg",
		},
		{
			name: "settings wrapper is not a launch argument", decision: orchestration.Accepted,
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(script_name="validation.star", workflow_name="validate", context=fact, settings=settings)`,
			wantError: "unknown kwarg",
		},
		{
			name: "long workflow ID keeps tenant scope and launch identity", decision: orchestration.Accepted, wantStarts: 1,
			tenantID: strings.Repeat("a", 160), prefix: strings.Repeat("測試", 100),
			body: `    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, **settings)`,
		},
		{
			name: "launch with selected settings and a saved request", decision: orchestration.Accepted, wantStarts: 1, withRequest: true,
			body: `    request = get_request(fact["system_key"])
    request["settings"]["launch_args"]["mode"] = "selected"
    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, **request["settings"])`,
		},
		{
			name: "child requires explicit acceptance before creating a run", decision: orchestration.Ingesting, wantStarts: 1, runAsync: true,
			body:           `    return start_screen_test(context=fact, **settings)`,
			wantChildError: "accept this fact before starting a screen test",
		},
		{
			name: "skip is repeatable and prevents creating a run", decision: orchestration.Skipped, wantStarts: 1, runAsync: true,
			body: `    skip(context=fact, reason="selected")
    skip(context=fact, reason="selected")
    return start_screen_test(context=fact, **settings)`,
			wantChildError: "accept this fact before starting a screen test",
		},
		{
			name: "synchronous launch returns the child failure", decision: orchestration.Ingesting, wantStarts: 1,
			body:           `    return start_screen_test(context=fact, **settings)`,
			wantChildError: "accept this fact before starting a screen test",
			wantError:      "accept this fact before starting a screen test",
		},
		{
			name: "conflicting decisions are rejected", decision: orchestration.Accepted,
			body: `    accept(context=fact, reason="selected")
    skip(context=fact, reason="changed decision")`,
			wantError: "different decision",
		},
		{
			name: "admission uses the current callback instead of dictionary identity", decision: orchestration.Accepted, wantStarts: 1,
			body: `    fact["observed_at"] = "2026-01-01T00:00:00Z"
    fact["system_key"] = "another-provider-record"
    accept(context=fact, reason="selected")
    return start_screen_test(context=fact, **settings)`,
		},
		{
			name: "empty context cannot be accepted", decision: orchestration.Ingesting,
			body: `    accept(context={}, reason="selected")`, wantError: "provider observation",
		},
		{
			name: "another tenant cannot accept the observation", decision: orchestration.Ingesting, wrongTenant: true,
			body: `    accept(context=fact, reason="selected")`, wantError: "orchestration run not found",
		},
		{
			name: "another workflow execution cannot accept the observation", decision: orchestration.Ingesting, wrongExecution: true,
			body: `    accept(context=fact, reason="selected")`, wantError: "workflow execution conflicts with admission",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tenantUUID := uuid.New()
			ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
			observedAt := time.Now().UTC().Truncate(time.Microsecond)
			callbackID := uuid.NewString()
			requestID := uuid.New()
			options := screenTestLaunchOptions{
				ScriptName: "validation.star", WorkflowName: "validate", LaunchArgs: map[string]any{"mode": "original"},
			}
			if tc.defaultLaunchArgs {
				options.LaunchArgs = map[string]any{}
			}
			const prefix = "test-prefix"
			source, name, key := "inventory", "node_ready", "node-001"
			if tc.withRequest {
				options.RequestedBy = "original-requester@example.com"
				if err := m.saveRequestAndPublishFact(ctx, requestID, options, prefix); err != nil {
					t.Fatal(err)
				}
				source, name, key = ModuleName, requestedFactName, requestID.String()
			}
			if _, _, err := store.Insert(ctx, orchestration.Run{
				OrchestrationType: ModuleName, ScriptID: uuid.New(), ScriptName: "callback.star",
				CallbackName: "callback", WorkflowName: "callback", Source: source, Fact: name,
				SystemKey: key, FactObservedAt: observedAt, WorkflowID: callbackID,
				IngestionDeadline: observedAt.Add(time.Minute),
			}); err != nil {
				t.Fatal(err)
			}
			if tc.wrongExecution {
				if _, err := store.SetTemporalRunID(ctx, ModuleName, callbackID, "other-run"); err != nil {
					t.Fatal(err)
				}
			}
			logger := slogt.New(t)
			rt := scriptrt.NewRuntime(logger)
			bindings := m.Bindings()
			globals := starlark.StringDict{}
			for _, name := range []string{"accept", "skip", "start_screen_test", "get_request"} {
				binding, err := bindings[name].ToStarValue(rt, ModuleName+"."+name)
				if err != nil {
					t.Fatal(err)
				}
				globals[name] = binding
			}
			callbacks, err := starlark.ExecFileOptions(&syntax.FileOptions{}, &starlark.Thread{}, "callback.star",
				"def callback(fact, settings):\n"+tc.body+"\n", globals)
			if err != nil {
				t.Fatal(err)
			}
			fact, err := scriptrt.MakeStarValue("", map[string]any{
				"source": source, "name": name, "system_key": key, "observed_at": observedAt.Format(time.RFC3339Nano),
			}).ToStarValue(rt, "fact")
			if err != nil {
				t.Fatal(err)
			}
			launchSettings := map[string]any{
				"script_name": options.ScriptName, "workflow_name": options.WorkflowName, "launch_args": options.LaunchArgs,
			}
			if tc.runAsync {
				launchSettings["run_async"] = true
			}
			if tc.prefix != "" {
				launchSettings["custom_workflow_id_prefix"] = tc.prefix
			}
			settings, err := scriptrt.MakeStarValue("", launchSettings).ToStarValue(rt, "settings")
			if err != nil {
				t.Fatal(err)
			}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			const finishTrackingChild = "finish_tracking_child"
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{
				&childCompletionWaitInterceptor{beforeWait: func(ctx workflow.Context, child workflow.ChildWorkflowFuture) error {
					return child.SignalChildWorkflow(ctx, finishTrackingChild, nil).Get(ctx, nil)
				}},
			}})
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: callbackID})
			env.SetContextPropagators([]workflow.ContextPropagator{tenantcontext.NewPropagator(), identity.NewPropagator()})
			for _, name := range []string{"get_request", "transition_ingestion"} {
				activityName := ModuleName + "/" + name
				env.RegisterActivityWithOptions(w.Activities[activityName], activity.RegisterOptions{Name: activityName})
			}
			var launches []launchIdentity
			var childErrors []error
			var createAttempts []struct{ ID, WorkflowID, RunID, ActivityID string }
			env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, values converter.EncodedValues) {
				if info.TaskQueueName != w.TaskQueue() {
					t.Fatalf("tracking child queue = %q, want worker queue %q", info.TaskQueueName, w.TaskQueue())
				}
				var args runScreenTestArgs
				if decodeErr := values.Get(&args); decodeErr != nil {
					t.Fatal(decodeErr)
				}
				id, parseErr := uuid.Parse(args.ID)
				if parseErr != nil {
					t.Fatal(parseErr)
				}
				launches = append(launches, launchIdentity{ID: id, WorkflowID: info.WorkflowExecution.ID, RunID: info.WorkflowExecution.RunID})
			})
			env.SetOnChildWorkflowCompletedListener(func(_ *workflow.Info, _ converter.EncodedValue, childErr error) {
				childErrors = append(childErrors, childErr)
			})
			env.RegisterActivityWithOptions(func(activityCtx context.Context, args createScreenTestRunArgs) (*struct{}, error) {
				info := activity.GetInfo(activityCtx)
				if args.WorkflowID != info.WorkflowExecution.ID || args.RunID != info.WorkflowExecution.RunID {
					return nil, fmt.Errorf("run creation must execute inside its tracking child")
				}
				if tc.retryCreate {
					createAttempts = append(createAttempts, struct{ ID, WorkflowID, RunID, ActivityID string }{
						args.ID, args.WorkflowID, args.RunID, info.ActivityID,
					})
				}
				result, createErr := m.createScreenTestRunActivity(activityCtx, args)
				if createErr == nil && tc.retryCreate && info.Attempt == 1 {
					return nil, serviceerror.NewUnavailable("run creation response lost")
				}
				return result, createErr
			}, activity.RegisterOptions{Name: ModuleName + "/create_screen_test_run"})
			env.RegisterWorkflowWithOptions(func(childCtx workflow.Context, args runScreenTestArgs) error {
				info := workflow.GetInfo(childCtx)
				parent := info.ParentWorkflowExecution
				if parent == nil || parent.ID != args.Context.WorkflowID || parent.RunID != args.Context.RunID {
					return fmt.Errorf("tracking workflow must be a child of its fact callback")
				}
				workflow.GetSignalChannel(childCtx, finishTrackingChild).Receive(childCtx, nil)
				_, createErr := m.createScreenTestRunActivityFn(childCtx, createScreenTestRunArgs{
					ID: args.ID, Context: args.Context, WorkflowID: info.WorkflowExecution.ID,
					RunID: info.WorkflowExecution.RunID, Options: args.Options,
				}).Get(childCtx)
				return createErr
			}, workflow.RegisterOptions{Name: RunWorkflowName})
			workflowTenant := tenantUUID.String()
			if tc.wrongTenant {
				workflowTenant = uuid.NewString()
			}
			tenantID := tc.tenantID
			if tenantID == "" {
				tenantID = "test-tenant"
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
				thread := &starlark.Thread{}
				ctx = tenantcontext.WithTenantID(tenantcontext.WithTenantUUID(ctx, workflowTenant), tenantID)
				ctx = identity.WithIdentityInWorkflow(ctx, tc.actor)
				callbackCtx, cancel := workflow.WithCancel(ctx)
				thread.SetLocal("temporal-context", callbackCtx)
				value, callErr := starlark.Call(thread, callbacks["callback"], starlark.Tuple{fact, settings}, nil)
				// Script cleanup cancels the callback context after the binding returns.
				cancel()
				if callErr != nil {
					return "", callErr
				}
				ids, ok := value.(starlark.Tuple)
				if !ok || len(ids) != 2 {
					return "", fmt.Errorf("callback returned %v, want workflow and run IDs", value)
				}
				workflowID, workflowOK := starlark.AsString(ids[0])
				runID, runOK := starlark.AsString(ids[1])
				last := launches[len(launches)-1]
				if !workflowOK || !runOK || workflowID != last.WorkflowID || runID != last.RunID {
					return "", fmt.Errorf("callback returned %v, want execution %s/%s", value, last.WorkflowID, last.RunID)
				}
				wantCompleted := tc.wantStarts
				if tc.runAsync {
					wantCompleted = 0
				}
				if len(childErrors) != wantCompleted {
					return "", fmt.Errorf("launch returned after %d child completions, want %d", len(childErrors), wantCompleted)
				}
				if tc.runAsync {
					for _, launched := range launches {
						if signalErr := workflow.SignalExternalWorkflow(ctx, launched.WorkflowID, launched.RunID, finishTrackingChild, nil).Get(ctx, nil); signalErr != nil {
							return "", signalErr
						}
					}
				}
				// The harness waits for asynchronous children before checking persistence.
				if waitErr := workflow.Await(ctx, func() bool { return len(childErrors) == tc.wantStarts }); waitErr != nil {
					return "", waitErr
				}
				return workflowID, nil
			})
			workflowErr := env.GetWorkflowError()
			if tc.wantError == "" && workflowErr != nil || tc.wantError != "" && (workflowErr == nil || !strings.Contains(workflowErr.Error(), tc.wantError)) {
				t.Fatalf("callback error = %v, want %q", workflowErr, tc.wantError)
			}
			if len(childErrors) != tc.wantStarts {
				t.Fatalf("completed children = %d, want %d", len(childErrors), tc.wantStarts)
			}
			for _, childErr := range childErrors {
				if tc.wantChildError == "" && childErr != nil || tc.wantChildError != "" && (childErr == nil || !strings.Contains(childErr.Error(), tc.wantChildError)) {
					t.Fatalf("tracking child error = %v, want %q", childErr, tc.wantChildError)
				}
			}
			callback, err := store.Get(ctx, ModuleName, callbackID)
			if err != nil || callback.IngestionState != tc.decision {
				t.Fatalf("callback = %+v, %v, want %s", callback, err, tc.decision)
			}
			if callback.Source != source || callback.Fact != name || callback.SystemKey != key || !callback.FactObservedAt.Equal(observedAt) {
				t.Fatalf("callback observation changed: %+v", callback)
			}
			if tc.decision != orchestration.Ingesting && callback.IngestionReason != "selected" {
				t.Fatalf("decision reason = %q, want selected", callback.IngestionReason)
			}
			var requestCount, runCount int
			if err := pool.QueryRow(ctx, `SELECT
				(SELECT count(*) FROM screentestfact_requests WHERE tenant_uuid = @tenant_uuid),
				(SELECT count(*) FROM screentestfact_runs WHERE tenant_uuid = @tenant_uuid AND callback_workflow_id = @callback_workflow_id)`,
				pgx.NamedArgs{"tenant_uuid": tenantUUID, "callback_workflow_id": callbackID}).Scan(&requestCount, &runCount); err != nil {
				t.Fatal(err)
			}
			if (requestCount == 1) != tc.withRequest || requestCount > 1 || len(launches) != tc.wantStarts {
				t.Fatalf("stored requests = %d, starts = %d, want saved request = %t and %d starts", requestCount, len(launches), tc.withRequest, tc.wantStarts)
			}
			wantRuns := tc.wantStarts
			if tc.wantChildError != "" {
				wantRuns = 0
			}
			if tc.retryCreate {
				if len(createAttempts) != 2 || createAttempts[0] != createAttempts[1] {
					t.Fatalf("retry changed run creation identity: %+v", createAttempts)
				}
			}
			if runCount != wantRuns {
				t.Fatalf("stored runs = %d, want %d", runCount, wantRuns)
			}
			if tc.wantStarts == 0 {
				return
			}
			if tc.wantError == "" {
				var result string
				lastWorkflowID := launches[len(launches)-1].WorkflowID
				if resultErr := env.GetWorkflowResult(&result); resultErr != nil || lastWorkflowID != result {
					t.Fatalf("workflow result = %q, %v, want workflow ID %q", result, resultErr, lastWorkflowID)
				}
			}
			if wantRuns == 0 {
				return
			}
			want := options
			want.RequestedBy = tc.requestedBy
			want.CustomWorkflowIDPrefix = tc.prefix
			if tc.withRequest {
				var original screenTestLaunchOptions
				loadErr := pool.QueryRow(ctx, `SELECT options FROM screentestfact_requests
					WHERE tenant_uuid = @tenant_uuid AND request_id = @request_id`, pgx.NamedArgs{"tenant_uuid": tenantUUID, "request_id": requestID}).Scan(&original)
				wantOriginal := options
				wantOriginal.CustomWorkflowIDPrefix = prefix
				if loadErr != nil || !reflect.DeepEqual(original, wantOriginal) {
					t.Fatalf("original request = %+v, %v, want unchanged options %+v", original, loadErr, wantOriginal)
				}
				want.CustomWorkflowIDPrefix = prefix
				want.LaunchArgs = map[string]any{"mode": "selected"}
			}
			for i, launched := range launches {
				var run launchIdentity
				var snapshot screenTestLaunchOptions
				if err := pool.QueryRow(ctx, `SELECT id, workflow_id, run_id, options FROM screentestfact_runs
					WHERE tenant_uuid = @tenant_uuid AND id = @id AND callback_workflow_id = @callback_workflow_id`,
					pgx.NamedArgs{"tenant_uuid": tenantUUID, "id": launched.ID, "callback_workflow_id": callbackID}).
					Scan(&run.ID, &run.WorkflowID, &run.RunID, &snapshot); err != nil {
					t.Fatal(err)
				}
				if launched != run {
					t.Fatalf("Temporal start = %+v, want saved run %+v", launched, run)
				}
				if i > 0 && (launched.ID == launches[0].ID || launched.WorkflowID == launches[0].WorkflowID) {
					t.Fatalf("separate calls reused a launch: %+v", launches)
				}
				if tc.prefix != "" {
					namespace := tenantID + ":" + tenantUUID.String() + ":"
					suffix := strings.ReplaceAll(launched.ID.String(), "-", "")
					if id := launched.WorkflowID; !strings.HasPrefix(id, namespace) || !strings.HasSuffix(id, suffix) ||
						len(id+"-test") > MaxWorkflowIDLength || !utf8.ValidString(id) {
						t.Fatalf("Temporal workflow ID %q must preserve namespace %q and suffix %q, leave room for -test and be valid UTF-8", id, namespace, suffix)
					}
				}
				expectedOptions := want
				if tc.differentTest && i > 0 {
					expectedOptions.WorkflowName = "validate_again"
					expectedOptions.LaunchArgs = map[string]any{"mode": "changed"}
				}
				if tc.prefix == "" {
					prefix := expectedOptions.CustomWorkflowIDPrefix
					if prefix == "" {
						prefix = expectedOptions.ScriptName
					}
					wantID := tenantID + ":" + tenantUUID.String() + ":screentestfact-" + prefix + "-" + expectedOptions.WorkflowName + "-" + strings.ReplaceAll(run.ID.String(), "-", "")
					if run.WorkflowID != wantID {
						t.Fatalf("workflow ID = %q, want %q", run.WorkflowID, wantID)
					}
				}
				if !reflect.DeepEqual(snapshot, expectedOptions) {
					t.Fatalf("run snapshot = %+v, want %+v", snapshot, expectedOptions)
				}
			}
		})
	}
}

func TestStartScreenTestSynchronousCancellation(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	m := &Module{
		worker:                 workertest.NewRecordingWorker(),
		tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
	}
	var childExecution workflow.Execution
	var childErr error
	var childFinished bool
	var cancel workflow.CancelFunc
	const trackingChildReady = "tracking_child_ready"
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{
		&childCompletionWaitInterceptor{beforeWait: func(ctx workflow.Context, _ workflow.ChildWorkflowFuture) error {
			workflow.GetSignalChannel(ctx, trackingChildReady).Receive(ctx, nil)
			cancel()
			return nil
		}},
	}})
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, _ runScreenTestArgs) error {
		info := workflow.GetInfo(ctx)
		childExecution = info.WorkflowExecution
		parent := info.ParentWorkflowExecution
		if signalErr := workflow.SignalExternalWorkflow(ctx, parent.ID, parent.RunID, trackingChildReady, nil).Get(ctx, nil); signalErr != nil {
			return signalErr
		}
		childErr = workflow.Await(ctx, func() bool { return false })
		childFinished = true
		return childErr
	}, workflow.RegisterOptions{Name: RunWorkflowName})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var callbackCtx workflow.Context
		callbackCtx, cancel = workflow.WithCancel(ctx)
		defer cancel()
		workflowID, runID, launchErr := m.startScreenTest(callbackCtx, "validation.star", "validate",
			map[string]any{"source": "inventory"}, nil, "", false)
		if workflowID != childExecution.ID || runID != childExecution.RunID {
			return fmt.Errorf("canceled launch returned %s/%s, want %s/%s", workflowID, runID, childExecution.ID, childExecution.RunID)
		}
		// Keep the parent alive until it can observe the child's cancellation.
		finished, waitErr := workflow.AwaitWithTimeout(ctx, time.Second, func() bool { return childFinished })
		if waitErr != nil || !finished {
			return fmt.Errorf("tracking child did not finish after callback cancellation: %v", waitErr)
		}
		return launchErr
	})
	if launchErr := env.GetWorkflowError(); !temporal.IsCanceledError(launchErr) || !temporal.IsCanceledError(childErr) {
		t.Fatalf("callback error = %v, tracking child error = %v, want cancellation for both", launchErr, childErr)
	}
}
