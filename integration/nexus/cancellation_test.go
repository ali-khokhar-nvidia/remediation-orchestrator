// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/internal/nexusidentity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
)

// Use a real server: SDK test-suite mocks do not exercise the predicted history
// event IDs used to match ActivityTaskScheduled events to activity futures.
func TestNexusCancellationBeforeActivity(t *testing.T) {
	env := NewTestEnvironment(t)
	endpoint := serveNexus(t, env, "cancel-before-activity", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "example", temporalnexus.NewWorkflowRunOperation("block", blockUntilCancelled,
			func(_ context.Context, _ map[string]any, options nexusrpc.StartOperationOptions) (client.StartWorkflowOptions, error) {
				return client.StartWorkflowOptions{ID: "cancel-probe-" + options.RequestID}, nil
			})); err != nil {
			t.Fatal(err)
		}
		w.RegisterWorkflow(blockUntilCancelled)
	})
	tc := env.TemporalService.GetClient()
	w := sdkworker.New(tc, "cancel-before-activity", sdkworker.Options{Interceptors: []interceptor.WorkerInterceptor{nexusidentity.NewInterceptor()}})
	w.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "after-cancel"})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, mode string) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
		if mode == "direct-cancel-before-send" || mode == "cancel-and-return" {
			child, cancel := workflow.WithCancel(ctx)
			workflow.NewNexusClient(endpoint, "example").ExecuteOperation(child, "block", map[string]any{}, workflow.NexusOperationOptions{
				CancellationType:       workflow.NexusOperationCancellationTypeWaitCompleted,
				ScheduleToCloseTimeout: time.Minute,
			})
			cancel()
		} else if mode != "activity-only" {
			child, cancel := workflow.WithCancel(ctx)
			started := false
			workflow.Go(child, func(child workflow.Context) {
				future := workflow.NewNexusClient(endpoint, "example").ExecuteOperation(child, "block", map[string]any{}, workflow.NexusOperationOptions{
					CancellationType:       workflow.NexusOperationCancellationTypeWaitCompleted,
					ScheduleToCloseTimeout: time.Minute,
				})
				started = true
				if workflow.Await(child, future.IsReady) != nil {
					// Match nexus.call's bounded cleanup in the canceled branch.
					// The parent is free to continue before this branch resumes.
					cleanup, stop := workflow.NewDisconnectedContext(child)
					defer stop()
					_, _ = workflow.AwaitWithTimeout(cleanup, time.Second, future.IsReady)
				}
			})
			if err := workflow.Await(ctx, func() bool { return started }); err != nil {
				return err
			}
			if mode == "cancel-after-send" {
				// Commit the operation command before canceling it.
				if err := workflow.Sleep(ctx, time.Millisecond); err != nil {
					return err
				}
			}
			cancel()
			if mode == "parent-timer-after-cancel" {
				if err := workflow.Sleep(ctx, time.Millisecond); err != nil {
					return err
				}
			}
		}
		if mode == "cancel-and-return" {
			return nil
		}
		return workflow.ExecuteActivity(ctx, "after-cancel").Get(ctx, nil)
	}, workflow.RegisterOptions{Name: "cancel-before-activity"})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)

	for _, mode := range []string{"activity-only", "cancel-and-return", "direct-cancel-before-send", "cancel-before-send", "parent-timer-after-cancel", "cancel-after-send"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: "cancel-before-activity"}, "cancel-before-activity", mode)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = tc.TerminateWorkflow(context.Background(), run.GetID(), run.GetRunID(), "test cleanup")
			})
			events := tc.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var operations, cancellations, scheduled, completed int
			for events.HasNext() {
				event, err := events.Next()
				if err != nil {
					t.Fatal(err)
				}
				if event.GetNexusOperationScheduledEventAttributes() != nil {
					operations++
				}
				if event.GetNexusOperationCancelRequestedEventAttributes() != nil {
					cancellations++
				}
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
					scheduled++
					t.Logf("activity scheduled: event=%d activity_id=%s", event.GetEventId(), a.GetActivityId())
				}
				if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
					completed++
					t.Logf("activity completed: event=%d scheduled_event=%d", event.GetEventId(), a.GetScheduledEventId())
				}
				if failure := event.GetWorkflowTaskFailedEventAttributes(); failure != nil {
					// A newly arrived operation completion can race the workflow's
					// completion command. Temporal retries that task normally.
					if failure.GetCause() == enums.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND {
						t.Logf("retrying completion race at event %d", event.GetEventId())
						continue
					}
					t.Fatalf("workflow task failed at event %d after operations=%d activities_scheduled=%d activities_completed=%d: %s", event.GetEventId(), operations, scheduled, completed, failure.GetFailure().GetMessage())
				}
			}
			if err := run.Get(ctx, nil); err != nil {
				t.Fatal(err)
			}
			wantOperations, wantActivities := 1, 1
			if mode == "activity-only" {
				wantOperations = 0
			}
			if mode == "cancel-and-return" {
				wantActivities = 0
			}
			if operations != wantOperations || cancellations != wantOperations || scheduled != wantActivities || completed != wantActivities {
				t.Fatalf("operations=%d cancellations=%d activities_scheduled=%d activities_completed=%d; want %d,%d,%d,%d", operations, cancellations, scheduled, completed, wantOperations, wantOperations, wantActivities, wantActivities)
			}
		})
	}
}

// Exercise real Starlark pool cancellation at the per-run Nexus limit, across
// several simultaneous runs. Parents must keep making progress after the pool
// closes, and every satellite operation must receive its cancellation.
func TestNexusPoolCancellationAtScale(t *testing.T) {
	const pools, callsPerPool = 5, 30
	env := NewTestEnvironment(t, WithDynamicModuleLoading(),
		WithModuleConfig("nexus", ""), WithModuleConfig("testsync", ""),
		WithModuleConfig("testing", ""), WithModuleConfig("http", ""))
	tenantID := env.CreateTestTenant("nexus-pool-cancel").String()
	namespace := env.TemporalService.GetNamespace()
	handlerID := func(pool, call any) string {
		return fmt.Sprintf("pool-cancel-%v-%v-%s", pool, call, namespace)
	}
	endpoint := serveNexus(t, env, "pool-cancel", func(w sdkworker.Worker) {
		block := temporalnexus.NewWorkflowRunOperation("block", blockUntilCancelled,
			func(_ context.Context, in map[string]any, _ nexusrpc.StartOperationOptions) (client.StartWorkflowOptions, error) {
				return client.StartWorkflowOptions{ID: handlerID(in["pool"], in["call"])}, nil
			})
		if err := nexusdiscovery.RegisterService(w, "example", block); err != nil {
			t.Fatal(err)
		}
		w.RegisterWorkflow(blockUntilCancelled)
	})
	enableNexusTest(t, env, tenantID, "nexus-pool-cancel", endpoint, "example")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("continued"))
	}))
	t.Cleanup(server.Close)
	script := fmt.Sprintf(`
def _work(pool, call):
    if call == %[1]d:
        return testsync.wait()
    return nexus.call(%[2]q, "example", "block", args={"pool": pool, "call": call})

def run(pool):
    """Cancel a full pool and continue with an ordinary activity.

    Args:
        pool: int, identifies this concurrent pool.
    """
    for result in patterns.pool("cancel concurrent calls", range(%[1]d + 1), lambda n: patterns.spawn(lambda p, n=n: _work(pool, n))):
        testing.assert(result, "cancel")
        break
    response = http.get(%[3]q)
    testing.assert(response.status_code, 200)
    testing.assert(response.body, "continued")
    # Keep the caller alive until the test observes satellite cancellation.
    # Closing it immediately also tests delivery racing workflow completion.
    testsync.phase("continued")
    testsync.wait()

register_workflow(run)
`, callsPerPool, endpoint, server.URL)
	if err := env.AddScriptWithTenant("pool_cancel.star", script, tenantID); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	c := env.TemporalService.GetClient()
	runs := make([]client.WorkflowRun, pools)
	for pool := range pools {
		runs[pool] = env.RunWorkflow("pool_cancel.star", "run", map[string]any{"pool": pool}, WithTenantUUID(tenantID))
	}
	// Keep every pool running until all 150 operations have actually started.
	// Otherwise an admission error or an early exit could masquerade as success.
	for pool, run := range runs {
		events := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		started := 0
		for started < callsPerPool && events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatalf("pool %d waiting for operations: %v", pool, err)
			}
			if event.GetNexusOperationStartedEventAttributes() != nil {
				started++
			}
		}
		if started != callsPerPool {
			t.Fatalf("pool %d started %d operations, want %d", pool, started, callsPerPool)
		}
	}
	for pool, run := range runs {
		if err := c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), nexusTestSignal, "cancel"); err != nil {
			t.Fatalf("cancel pool %d: %v", pool, err)
		}
	}
	for pool, run := range runs {
		waitNexusTestPhase(t, ctx, env, run, "continued")
		events := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		requested := 0
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if event.GetNexusOperationCancelRequestedEventAttributes() != nil {
				requested++
			}
			if failure := event.GetWorkflowTaskFailedEventAttributes(); failure != nil && failure.GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND {
				t.Fatalf("pool %d workflow task failed: %s", pool, failure.GetFailure().GetMessage())
			}
		}
		if requested != callsPerPool {
			t.Fatalf("pool %d requested %d cancellations, want %d", pool, requested, callsPerPool)
		}
		for call := range callsPerPool {
			err := c.GetWorkflow(ctx, handlerID(pool, call), "").Get(ctx, nil)
			if !temporal.IsCanceledError(err) {
				t.Fatalf("pool %d call %d ended with %v, want cancellation", pool, call, err)
			}
		}
		if err := c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), nexusTestSignal, "finish"); err != nil {
			t.Fatalf("finish pool %d: %v", pool, err)
		}
		if err := run.Get(ctx, nil); err != nil {
			t.Fatalf("pool %d did not finish after cancellation: %v", pool, err)
		}
	}
}
