// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/replserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// These tests exercise nexus.call through a real Temporal server. Live stub
// services run in this test process on separate SDK workers and task queues to
// test routing, discovery, cancellation, and retirement without a satellite
// application. Outage cases also use missing endpoints or unpolled task queues.

// A service that is down must fail a call within its start timeout, not hold
// the script for the call's whole budget, which for a long wait can be days.
// The service is discovered successfully, then stops polling.
func TestNexusCallToAServiceThatIsDownFailsWithinTheStartTimeout(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("nexus", ""),
	)
	tenantUUID := env.CreateTestTenant("nexus-down").String()
	idle, stop := serveNexusWithStop(t, env, "nexus-down", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "example", nexusrpc.NewSyncOperation("whoami", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			return nil, nil
		})); err != nil {
			t.Fatal(err)
		}
	})

	enableNexusTest(t, env, tenantUUID, "nexus-down", idle, "example")
	if err := env.AddScriptWithTenant("nexus_down.star", `
def test_down():
    result = nexus.call("`+idle+`", "example", "whoami",
        timeout_seconds = 600, start_timeout_seconds = 2, maestro = {"use_result": True})
    testing.assert(result.is_err(), True)
    if "timeout" not in result.error.lower() and "timed out" not in result.error.lower():
        fail("expected the call to time out waiting to start, got: " + result.error)

register_workflow(test_down)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	stop()
	started := time.Now()
	if err := env.RunWorkflow("nexus_down.star", "test_down", nil, WithTenantUUID(tenantUUID)).Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if elapsed := time.Since(started); elapsed > time.Minute {
		t.Fatalf("the call took %s to fail, want it bounded by the 2s start timeout rather than the 600s budget", elapsed)
	}
}

// Inspect the business command after successful discovery so a metadata-load
// failure cannot stand in for the timeout contract exposed to script authors.
func TestNexusCallRecordsOperationTimeouts(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("nexus", ""))
	id := env.CreateTestTenant("nexus-timeouts").String()
	endpoint := serveNexus(t, env, "nexus-timeouts", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "example", nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			return map[string]any{"ok": true}, nil
		})); err != nil {
			t.Fatal(err)
		}
	})
	enableNexusTest(t, env, id, "nexus-timeouts", endpoint, "example")
	script := fmt.Sprintf("def run():\n    nexus.call(%q, \"example\", \"ping\", timeout_seconds=30, start_timeout_seconds=60)\nregister_workflow(run)\n", endpoint)
	if err := env.AddScriptWithTenant("nexus_timeouts.star", script, id); err != nil {
		t.Fatal(err)
	}
	run := env.RunWorkflow("nexus_timeouts.star", "run", nil, WithTenantUUID(id))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	events := env.TemporalService.GetClient().GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	count := 0
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if op := event.GetNexusOperationScheduledEventAttributes(); op != nil {
			count++
			if op.GetEndpoint() != endpoint || op.GetService() != "example" || op.GetOperation() != "ping" {
				t.Fatalf("unexpected Nexus operation: %v", op)
			}
			if op.GetScheduleToStartTimeout().AsDuration() != 30*time.Second || op.GetScheduleToCloseTimeout().AsDuration() != 30*time.Second {
				t.Fatalf("serialized timeouts were not capped to the total budget: %v", op)
			}
		}
	}
	if count != 1 {
		t.Fatalf("scheduled Nexus operations=%d, want one business operation", count)
	}
}

// serveNexus starts a live stub in this process on its own Temporal SDK worker
// and task queue, so calls from Maestro cross the real Nexus transport. Each
// test gets a unique cluster-wide endpoint and cleans up its endpoint and worker.
func serveNexus(t *testing.T, env *TestEnvironment, name string, register func(sdkworker.Worker)) string {
	t.Helper()
	endpoint, _ := serveNexusWithStop(t, env, name, register)
	return endpoint
}

func serveNexusWithStop(t *testing.T, env *TestEnvironment, name string, register func(sdkworker.Worker)) (string, func()) {
	t.Helper()
	namespace := env.TemporalService.GetNamespace()
	endpoint := temporaltest.NexusEndpointName(name, namespace)
	w := sdkworker.New(env.TemporalService.GetClient(), endpoint, sdkworker.Options{})
	register(w)
	if err := w.Start(); err != nil {
		t.Fatalf("failed to start the %s worker: %v", name, err)
	}
	stop := sync.OnceFunc(w.Stop)
	t.Cleanup(stop)
	temporaltest.CreateNexusEndpoint(t, env.TemporalService.GetClient(), endpoint, namespace, endpoint)
	return endpoint, stop
}

// The server rejects the workflow task that schedules an operation on an
// endpoint it does not know, and retries the task forever; the call has to
// fail instead, where the script can see it.
func TestNexusCallToAMissingEndpointFails(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("nexus", ""),
	)
	tenantUUID := env.CreateTestTenant("nexus-missing").String()
	missing := serveNexus(t, env, "nexus-missing", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "example", nexusrpc.NewSyncOperation("whoami", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			return nil, nil
		})); err != nil {
			t.Fatal(err)
		}
	})

	enableNexusTest(t, env, tenantUUID, "nexus-missing", missing, "example")
	if err := env.AddScriptWithTenant("nexus_missing.star", `
def test_missing():
    result = nexus.call("`+missing+`", "example", "whoami", maestro = {"use_result": True})
    testing.assert(result.is_err(), True)
    if "does not exist" not in result.error:
        fail("expected the call to report the missing endpoint, got: " + result.error)

register_workflow(test_missing)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	operator := env.TemporalService.GetClient().OperatorService()
	endpoints, err := operator.ListNexusEndpoints(t.Context(), &operatorservice.ListNexusEndpointsRequest{Name: missing})
	if err != nil || len(endpoints.GetEndpoints()) != 1 {
		t.Fatalf("lookup endpoint: %v %v", endpoints, err)
	}
	ep := endpoints.GetEndpoints()[0]
	if _, err := operator.DeleteNexusEndpoint(t.Context(), &operatorservice.DeleteNexusEndpointRequest{Id: ep.GetId(), Version: ep.GetVersion()}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := env.RunWorkflow("nexus_missing.star", "test_missing", nil, WithTenantUUID(tenantUUID)).Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

// The server allows 30 operations in flight per run and rejects the workflow
// task that would schedule a 31st, which would leave the script stuck in
// nexus.call; the 31st call has to fail instead, where the script can see it.
func TestNexusCallPastTheServerLimitFails(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("nexus", ""),
	)
	tenantUUID := env.CreateTestTenant("nexus-limit").String()

	// Each call starts a workflow whose activity is held until the test ends,
	// so every call that gets in stays in flight. A workflow-backed operation
	// stays in flight on the caller's side without holding a request open on
	// the server.
	release := make(chan struct{})
	hold := func(ctx context.Context) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	namespace := env.TemporalService.GetNamespace()
	pause := temporalnexus.NewWorkflowRunOperation("pause", holdUntilReleased,
		func(_ context.Context, in map[string]any, _ nexusrpc.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: fmt.Sprintf("nexus-limit-%v-%s", in["n"], namespace)}, nil
		})
	endpoint := serveNexus(t, env, "nexus-limit", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "limit", pause); err != nil {
			t.Fatal(err)
		}
		w.RegisterWorkflow(holdUntilReleased)
		w.RegisterActivityWithOptions(hold, activity.RegisterOptions{Name: "hold"})
	})
	// Registered after serveNexus, so it runs before the worker stops.
	t.Cleanup(func() { close(release) })

	// Thirty calls get in and stay in flight, so the only call to finish is the
	// one refused. Leaving the pool cancels the rest.
	enableNexusTest(t, env, tenantUUID, "nexus-limit", endpoint, "limit")
	if err := env.AddScriptWithTenant("nexus_limit.star", `
def _call(n):
    return nexus.call("`+endpoint+`", "limit", "pause", args = {"n": n})

def test_limit():
    """Call once more than the server allows.

    Returns:
        str: Completion marker following the timer.
    """
    refused = None
    for refused in patterns.pool("over the limit", range(31), lambda n: patterns.spawn(lambda p, n = n: _call(n))):
        break
    if "already has 30 Nexus calls in flight" not in str(refused):
        fail("expected the 31st call to be refused, got: " + str(refused))
    sleep("1ms")
    return "finished"

register_workflow(test_limit)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	run := env.RunWorkflow("nexus_limit.star", "test_limit", nil, WithTenantUUID(tenantUUID))
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	replayNexusWorkflow(t, ctx, env, run, "test_limit")
}

func holdUntilReleased(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	if err := workflow.ExecuteActivity(ctx, "hold").Get(ctx, nil); err != nil {
		return nil, err
	}
	return in, nil
}

// blockUntilCancelled stands in for a long operation, such as waiting on a
// ticket, that only ends when its caller gives up on it.
func blockUntilCancelled(ctx workflow.Context, _ map[string]any) (map[string]any, error) {
	_ = workflow.Await(ctx, func() bool { return false })
	return nil, ctx.Err()
}

// Cancelling a script must cancel the operation it is waiting on, rather than
// leave the service working for a caller that has gone.
func TestNexusCallIsCancelledWithTheScript(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("nexus", ""),
	)
	tenantUUID := env.CreateTestTenant("nexus-cancel").String()
	handlerID := "nexus-cancel-handler-" + env.TemporalService.GetNamespace()

	block := temporalnexus.NewWorkflowRunOperation("block", blockUntilCancelled,
		func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: handlerID}, nil
		})
	endpoint := serveNexus(t, env, "nexus-cancel", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "cancel", block); err != nil {
			t.Fatal(err)
		}
		w.RegisterWorkflow(blockUntilCancelled)
	})

	enableNexusTest(t, env, tenantUUID, "nexus-cancel", endpoint, "cancel")
	if err := env.AddScriptWithTenant("nexus_cancel.star", `
def test_cancel():
    nexus.call("`+endpoint+`", "cancel", "block")

register_workflow(test_cancel)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := env.TemporalService.GetClient()
	script := env.RunWorkflow("nexus_cancel.star", "test_cancel", nil, WithTenantUUID(tenantUUID))

	for {
		if _, err := c.DescribeWorkflowExecution(ctx, handlerID, ""); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the operation's workflow never started: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}

	if err := c.CancelWorkflow(ctx, script.GetID(), script.GetRunID()); err != nil {
		t.Fatalf("failed to cancel the script: %v", err)
	}
	err := c.GetWorkflow(ctx, handlerID, "").Get(ctx, nil)
	if !temporal.IsCanceledError(err) {
		t.Fatalf("the operation's workflow ended with %v, want it cancelled with the script", err)
	}
}

// Hold the handler open after cancellation so its Nexus slot cannot be reused
// until the test releases the activity.
func holdNexusThroughCancellation(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	disconnected, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	disconnected = workflow.WithActivityOptions(disconnected, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	if err := workflow.ExecuteActivity(disconnected, "hold-after-cancel").Get(disconnected, nil); err != nil {
		return nil, err
	}
	return in, ctx.Err()
}

func TestNexusCancellationRetainsSlotsUntilOperationsClose(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("testsync", ""),
		WithModuleConfig("nexus", ""),
	)
	tenantUUID := env.CreateTestTenant("nexus-cancel-slots").String()
	release, started := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var count atomic.Int32
	hold := func(ctx context.Context) error {
		if count.Add(1) == 30 {
			close(started)
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	namespace := env.TemporalService.GetNamespace()
	pause := temporalnexus.NewWorkflowRunOperation("pause", holdNexusThroughCancellation,
		func(_ context.Context, in map[string]any, _ nexusrpc.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: fmt.Sprintf("nexus-cancel-slots-%v-%s", in["n"], namespace)}, nil
		})
	quick := nexusrpc.NewSyncOperation("quick",
		func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			return map[string]any{"ok": true}, nil
		})
	endpoint := serveNexus(t, env, "nexus-cancel-slots", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "slots", pause, quick); err != nil {
			t.Fatal(err)
		}
		w.RegisterWorkflow(holdNexusThroughCancellation)
		w.RegisterActivityWithOptions(hold, activity.RegisterOptions{Name: "hold-after-cancel"})
	})
	t.Cleanup(unblock)

	enableNexusTest(t, env, tenantUUID, "nexus-cancel-slots", endpoint, "slots")
	if err := env.AddScriptWithTenant("nexus_cancel_slots.star", `
def _wait_or_call(n):
    if n == 30:
        return testsync.wait()
    return nexus.call("`+endpoint+`", "slots", "pause", args = {"n": n})

def test_cancel_slots():
    for result in patterns.pool("cancel at capacity", range(31), lambda n: patterns.spawn(lambda p, n = n: _wait_or_call(n))):
        break
    testsync.phase("canceling")
    testsync.wait()
    result = nexus.call("`+endpoint+`", "slots", "quick", maestro = {"use_result": True})
    testing.assert(result.is_err(), True)
    if "already has 30 Nexus calls in flight" not in result.error:
        fail("expected canceled operations to retain their slots, got: " + result.error)
    testsync.phase("reserved")
    testsync.wait()
    nexus.call("`+endpoint+`", "slots", "quick")

register_workflow(test_cancel_slots)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	run := env.RunWorkflow("nexus_cancel_slots.star", "test_cancel_slots", nil, WithTenantUUID(tenantUUID))
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatalf("operations did not fill all slots: %v", ctx.Err())
	}
	if err := env.TemporalService.GetClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), nexusTestSignal, "cancel"); err != nil {
		t.Fatalf("could not cancel the pool: %v", err)
	}
	waitNexusTestPhase(t, ctx, env, run, "canceling")
	history := env.TemporalService.GetClient().GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	requested := 0
	for requested < 30 && history.HasNext() {
		event, err := history.Next()
		if err != nil {
			t.Fatalf("read cancellation requests: %v", err)
		}
		if event.GetNexusOperationCancelRequestedEventAttributes() != nil {
			requested++
		}
	}
	if requested != 30 {
		t.Fatalf("cancellation requests = %d, want 30", requested)
	}
	if err := env.TemporalService.GetClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), nexusTestSignal, "check"); err != nil {
		t.Fatalf("could not check reserved slots: %v", err)
	}
	waitNexusTestPhase(t, ctx, env, run, "reserved")
	unblock()
	// A handler ending and its Nexus completion reaching the caller are separate
	// events. Wait for the latter before telling the script it can reuse slots.
	closed := 0
	for closed < 30 && history.HasNext() {
		event, err := history.Next()
		if err != nil {
			t.Fatalf("read caller history: %v", err)
		}
		if event.GetNexusOperationCanceledEventAttributes() != nil ||
			event.GetNexusOperationCompletedEventAttributes() != nil ||
			event.GetNexusOperationFailedEventAttributes() != nil ||
			event.GetNexusOperationTimedOutEventAttributes() != nil {
			closed++
		}
	}
	if closed != 30 {
		t.Fatalf("closed operations = %d, want 30", closed)
	}
	if err := env.TemporalService.GetClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), nexusTestSignal, "closed"); err != nil {
		t.Fatalf("could not resume the script: %v", err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("slot reuse failed after terminal completion: %v", err)
	}
}

func enableNexusTest(t *testing.T, env *TestEnvironment, tenantUUID, tenantID, endpoint, service string) {
	t.Helper()
	svc := nexuslifecycle.Service{Endpoint: endpoint, Name: service}
	env.upsertTestTenantWithConfig(uuid.MustParse(tenantUUID), tenantID, fmt.Sprintf("[modules.nexus]\nservices=[{endpoint=%q,name=%q}]\n", endpoint, service))
	_, err := env.WaitForNexusDiscovery(t.Context(), tenantUUID, endpoint, service)
	if err != nil {
		t.Fatal(err)
	}
	catalog := nexuslifecycle.Catalog{Revision: 1, Description: "integration", Services: []nexuslifecycle.Service{svc}}
	if _, err := (nexuslifecycle.Store{Pool: env.Pool}).Apply(t.Context(), catalog, ""); err != nil {
		t.Fatal(err)
	}
}

func nexusAPIRequest(t *testing.T, ctx context.Context, env *TestEnvironment, method, path string, input, output any) {
	t.Helper()
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, method, env.ServerURL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusAccepted {
		t.Fatalf("%s %s returned %s", method, path, response.Status)
	}
	if err = json.NewDecoder(response.Body).Decode(output); err != nil {
		t.Fatal(err)
	}
}

func TestNexusUnavailableDiscoveryDoesNotBlockTenantAndRecovers(t *testing.T) {
	env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("nexus", ""), WithModuleConfig("testing", ""))
	id := env.CreateTestTenant("module-load-retry")
	endpoint := temporaltest.NexusEndpointName("module-load-retry", env.TemporalService.GetNamespace())
	env.upsertTestTenantWithConfig(id, "module-load-retry", fmt.Sprintf("[modules.nexus]\nservices=[{endpoint=%q,name=%q}]\n", endpoint, "inventory"))
	store := nexuslifecycle.Store{Pool: env.Pool}
	if _, err := store.Apply(t.Context(), nexuslifecycle.Catalog{Revision: 1, Description: "initial", Services: []nexuslifecycle.Service{{Endpoint: endpoint, Name: "inventory"}}}, ""); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf(`
def unrelated():
    testing.assert(True, True)
def pending():
    result = nexus.call(%q, "inventory", "ping", maestro = {"use_result": True})
    testing.assert(result.is_err(), True)
    if "never been successfully discovered" not in result.error or "misconfigured" not in result.error:
        fail("unexpected discovery error: " + result.error)
def recovered():
    """Retry pending discovery in this run.

    Returns:
        str: Completion marker after recovery and the following timer.
    """
    result = nexus.call(%q, "inventory", "ping", maestro={"use_result":True})
    testing.assert(result.is_err(), True)
    for _ in range(60):
        if not result.is_err():
            break
        sleep("100ms")
        result = nexus.call(%q, "inventory", "ping", maestro={"use_result":True})
    testing.assert(result.is_err(), False)
    sleep("1ms")
    return "finished"
register_workflow(unrelated)
register_workflow(pending)
register_workflow(recovered)
`, endpoint, endpoint, endpoint)
	if err := env.AddScriptWithTenant("discovery_recovery.star", script, id.String()); err != nil {
		t.Fatalf("unavailable satellite prevented script loading: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for _, entry := range []string{"unrelated", "pending"} {
		if err := env.RunWorkflow("discovery_recovery.star", entry, nil, WithTenantUUID(id.String())).Get(ctx, nil); err != nil {
			t.Fatalf("%s workflow: %v", entry, err)
		}
	}
	recovery := env.RunWorkflow("discovery_recovery.star", "recovered", nil, WithTenantUUID(id.String()))
	var lookupID int64
	waitNexusEvent(t, ctx, env, recovery, func(event *history.HistoryEvent) bool {
		if scheduled := event.GetActivityTaskScheduledEventAttributes(); scheduled != nil && scheduled.ActivityType.GetName() == "nexus/lookup" {
			lookupID = event.GetEventId()
		}
		completed := event.GetActivityTaskCompletedEventAttributes()
		return lookupID != 0 && completed != nil && completed.GetScheduledEventId() == lookupID
	})
	var describes, remoteCalls atomic.Int32
	_, stop := serveNexusWithStop(t, env, "module-load-retry", func(w sdkworker.Worker) {
		service := nexusrpc.NewService("inventory")
		service.MustRegister(nexusrpc.NewSyncOperation(nexusdiscovery.Operation, func(context.Context, nexusrpc.NoValue, nexusrpc.StartOperationOptions) (nexusdiscovery.Description, error) {
			describes.Add(1)
			return nexusdiscovery.Description{ProtocolVersion: 1, Service: "inventory", Methods: []string{"ping"}}, nil
		}))
		service.MustRegister(nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			remoteCalls.Add(1)
			return nil, nil
		}))
		w.RegisterNexusService(service)
	})
	if _, err := env.WaitForNexusDiscovery(ctx, id.String(), endpoint, "inventory"); err != nil {
		t.Fatalf("background discovery did not recover: %v", err)
	}
	if err := recovery.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	stop()
	replayNexusWorkflow(t, ctx, env, recovery, "recovered")
	if remoteCalls.Load() != 1 {
		t.Fatalf("replay contacted satellite: %d calls", remoteCalls.Load())
	}
	if describes.Load() != 1 {
		t.Fatalf("successful descriptions=%d, want one shared registration", describes.Load())
	}
}

func TestNexusStaticStartupDoesNotWaitForDiscovery(t *testing.T) {
	t.Parallel()
	endpoint := "unavailable-" + uuid.NewString()
	env := NewTestEnvironment(t, WithModuleConfig("nexus", fmt.Sprintf("services=[{endpoint=%q,name=\"inventory\"}]", endpoint)))
	if err := env.AddScript("no_nexus_call.star", "def run():\n    pass\nregister_workflow(run)\n"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := env.RunWorkflow("no_nexus_call.star", "run", nil).Get(ctx, nil); err != nil {
		t.Fatalf("unavailable satellite blocked unrelated static workflow: %v", err)
	}
}

func TestNexusModuleDiscoveryIsSharedAcrossRunsUntilFlush(t *testing.T) {
	env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("testing", ""), WithModuleConfig("nexus", ""))
	id := env.CreateTestTenant("module-shape")
	var describes, calls, unexpected atomic.Int32
	var upgraded atomic.Bool
	endpoint, stop := serveNexusWithStop(t, env, "module-shape", func(w sdkworker.Worker) {
		service := nexusrpc.NewService("inventory")
		service.MustRegister(nexusrpc.NewSyncOperation(nexusdiscovery.Operation, func(context.Context, nexusrpc.NoValue, nexusrpc.StartOperationOptions) (nexusdiscovery.Description, error) {
			describes.Add(1)
			methods := []string{"ping"}
			if upgraded.Load() {
				methods = append(methods, "new_method")
			}
			return nexusdiscovery.Description{ProtocolVersion: 1, Service: "inventory", Methods: methods}, nil
		}))
		service.MustRegister(nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			calls.Add(1)
			return map[string]any{"ok": true}, nil
		}))
		service.MustRegister(nexusrpc.NewSyncOperation("new_method", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			unexpected.Add(1)
			return nil, nil
		}))
		w.RegisterNexusService(service)
	})
	svc := nexuslifecycle.Service{Endpoint: endpoint, Name: "inventory"}
	if _, err := (nexuslifecycle.Store{Pool: env.Pool}).Apply(t.Context(), nexuslifecycle.Catalog{Revision: 1, Description: "initial", Services: []nexuslifecycle.Service{svc}}, ""); err != nil {
		t.Fatal(err)
	}
	env.upsertTestTenantWithConfig(id, "module-shape", fmt.Sprintf("[modules.nexus]\nservices=[{endpoint=%q,name=%q}]\n", endpoint, svc.Name))
	script := fmt.Sprintf(`def run():
    """Call only methods in the recorded interface.

    Returns:
        str: Completion marker following the method check and timer.
    """
    nexus.call(%q, "inventory", "ping")
    result = nexus.call(%q, "inventory", "new_method", maestro = {"use_result": True})
    testing.assert(result.is_err(), True)
    sleep("1ms")
    return "finished"
register_workflow(run)
`, endpoint, endpoint)
	if err := env.AddScriptWithTenant("module_shape.star", script, id.String()); err != nil {
		t.Fatal(err)
	}
	if _, err := env.WaitForNexusDiscovery(t.Context(), id.String(), endpoint, svc.Name); err != nil {
		t.Fatal(err)
	}
	if describes.Load() != 1 {
		t.Fatalf("initial discovery calls=%d, want one", describes.Load())
	}
	upgraded.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	// Exercise the actual REPL HTTP initialization, not just a cache lookup.
	request, replErr := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/debug/repl", nil)
	if replErr != nil {
		t.Fatal(replErr)
	}
	request.Header.Set("X-Tenant-UUID", id.String())
	response, replErr := env.HTTPClient().Do(request)
	if replErr != nil {
		t.Fatal(replErr)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("start REPL: %s", response.Status)
	}
	redirect := response.Header.Get("HX-Redirect")
	if !strings.HasPrefix(redirect, "/debug/repl/") {
		t.Fatalf("REPL redirect: %q", redirect)
	}
	replID, _, _ := strings.Cut(strings.TrimPrefix(redirect, "/debug/repl/"), "?")
	t.Cleanup(func() { _ = env.TemporalService.GetClient().CancelWorkflow(context.Background(), replID, "") })
	replHistory := env.TemporalService.GetClient().GetWorkflowHistory(ctx, replID, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	if !replHistory.HasNext() {
		t.Fatal("REPL history is empty")
	}
	started, replErr := replHistory.Next()
	if replErr != nil {
		t.Fatal(replErr)
	}
	var replArgs replserver.REPLWorkflowArgs
	if replErr = converter.GetDefaultDataConverter().FromPayloads(started.GetWorkflowExecutionStartedEventAttributes().GetInput(), &replArgs); replErr != nil {
		t.Fatal(replErr)
	}
	if replArgs.ConfigTOML == "" || strings.Contains(replArgs.ConfigTOML, "new_method") {
		t.Fatalf("REPL configuration changed: %+v", replArgs)
	}
	var original client.WorkflowRun
	for range 2 {
		run := env.RunWorkflow("module_shape.star", "run", nil, WithTenantUUID(id.String()))
		if err := run.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
		original = run
		events := env.TemporalService.GetClient().GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if op := event.GetNexusOperationScheduledEventAttributes(); op != nil && op.GetOperation() != "ping" {
				t.Fatalf("workflow scheduled unexpected operation %q", op.GetOperation())
			}
		}
	}
	if describes.Load() != 1 || calls.Load() != 2 || unexpected.Load() != 0 {
		t.Fatalf("describes=%d business=%d unknown dispatches=%d", describes.Load(), calls.Load(), unexpected.Load())
	}
	// An unrelated tenant config revision must keep the shared interface.
	// A shared discovery flush is required to refresh a cached interface.
	env.upsertTestTenantWithConfig(id, "module-shape", fmt.Sprintf("env_color = \"#000000\"\n[modules.nexus]\nservices=[{endpoint=%q,name=%q}]\n", endpoint, svc.Name))

	if description, err := env.WaitForNexusDiscovery(ctx, id.String(), endpoint, svc.Name); err != nil || description.OperationLabel("new_method") != nexusdiscovery.UnknownOperation || describes.Load() != 1 {
		t.Fatalf("unrelated config revision changed interface: %+v describes=%d err=%v", description, describes.Load(), err)
	}
	var flush struct{}
	nexusAPIRequest(t, ctx, env, http.MethodPost, "/api/v1/nexus/discovery/flush", nil, &flush)
	reloaded := fmt.Sprintf(`def run():
    nexus.call(%q, "inventory", "new_method")
register_workflow(run)
`, endpoint)
	if err := env.AddScriptWithTenant("module_shape_reloaded.star", reloaded, id.String()); err != nil {
		t.Fatal(err)
	}
	if _, err := env.WaitForNexusDiscovery(ctx, id.String(), endpoint, svc.Name); err != nil {
		t.Fatal(err)
	}
	if err := env.RunWorkflow("module_shape_reloaded.star", "run", nil, WithTenantUUID(id.String())).Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if describes.Load() != 2 || unexpected.Load() != 1 {
		t.Fatalf("reload describes=%d new method calls=%d", describes.Load(), unexpected.Load())
	}
	stop()
	replayNexusWorkflow(t, ctx, env, original, "run")
	if describes.Load() != 2 || calls.Load() != 2 || unexpected.Load() != 1 {
		t.Fatalf("replay contacted changed satellite: describes=%d business=%d unexpected=%d", describes.Load(), calls.Load(), unexpected.Load())
	}
}

func TestNexusTenantConfigUpdatesDoNotPublishOrRetireDeploymentServices(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("nexus", ""), WithModuleConfig("testing", ""), WithModuleConfig("testsync", ""))
	a := env.CreateTestTenant("config-a")
	b := env.CreateTestTenant("config-b")
	var calls atomic.Int32
	endpoint := serveNexus(t, env, "tenant-config", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "inventory", nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			calls.Add(1)
			return map[string]any{"ok": true}, nil
		})); err != nil {
			t.Fatal(err)
		}
	})
	service := nexuslifecycle.Service{Endpoint: endpoint, Name: "inventory"}
	catalog := nexuslifecycle.Catalog{Revision: 1, Description: "deployment services only", Services: []nexuslifecycle.Service{service}}
	store := nexuslifecycle.Store{Pool: env.Pool}
	if _, err := store.Apply(t.Context(), catalog, ""); err != nil {
		t.Fatal(err)
	}
	script := "tenant_access.star"
	text := fmt.Sprintf(`def allowed():
    nexus.call(%q, "inventory", "ping")
def denied():
    result = nexus.call(%q, "inventory", "ping", maestro = {"use_result": True})
    testing.assert(result.is_err(), True)
def waiting():
    for phase in ["initial", "reenabled"]:
        nexus.call(%q, "inventory", "ping")
        testsync.phase(phase)
        testsync.wait()
        if phase == "initial":
            result = nexus.call(%q, "inventory", "ping", maestro = {"use_result": True})
            if not result.is_err() or "not enabled for this tenant" not in result.error:
                fail("in-flight call did not honor the updated allowlist")
            testsync.phase("denied")
            testsync.wait()
    sleep("1h")
register_workflow(allowed)
register_workflow(denied)
register_workflow(waiting)
`, endpoint, endpoint, endpoint, endpoint)
	for _, id := range []uuid.UUID{a, b} {
		if err := env.AddScriptWithTenant(script, text, id.String()); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	run := func(id uuid.UUID, entry string) {
		t.Helper()
		if err := env.RunWorkflow(script, entry, nil, WithTenantUUID(id.String())).Get(ctx, nil); err != nil {
			t.Fatalf("tenant %s entry %s: %v", id, entry, err)
		}
	}
	configure := func(id uuid.UUID, name string, enabled bool) {
		config := "[modules.nexus]\nservices=[]\n"
		if enabled {
			config = fmt.Sprintf("[modules.nexus]\nservices=[{endpoint=%q,name=%q}]\n", endpoint, service.Name)
		}
		env.upsertTestTenantWithConfig(id, name, config)
		if enabled {
			if _, err := env.WaitForNexusDiscovery(ctx, id.String(), endpoint, service.Name); err != nil {
				t.Fatal(err)
			}
		}
	}
	run(a, "denied")
	run(b, "denied")
	configure(a, "config-a", true)
	run(a, "allowed")
	run(b, "denied")
	waiting := env.RunWorkflow(script, "waiting", nil, WithTenantUUID(a.String()))
	t.Cleanup(func() {
		_ = env.TemporalService.GetClient().TerminateWorkflow(context.Background(), waiting.GetID(), waiting.GetRunID(), "test cleanup")
	})
	waitNexusTestPhase(t, ctx, env, waiting, "initial")
	configure(a, "config-a", false)
	if err := env.TemporalService.GetClient().SignalWorkflow(ctx, waiting.GetID(), waiting.GetRunID(), nexusTestSignal, "check removed service"); err != nil {
		t.Fatal(err)
	}
	waitNexusTestPhase(t, ctx, env, waiting, "denied")
	run(a, "denied")
	configure(b, "config-b", true)
	run(b, "allowed")
	run(a, "denied")
	configure(a, "config-a", true)
	if err := env.TemporalService.GetClient().SignalWorkflow(ctx, waiting.GetID(), waiting.GetRunID(), nexusTestSignal, "check restored service"); err != nil {
		t.Fatal(err)
	}
	waitNexusTestPhase(t, ctx, env, waiting, "reenabled")
	run(a, "allowed")
	if got := calls.Load(); got != 5 {
		t.Fatalf("remote business calls=%d, want five authorized calls", got)
	}
	env.maintainNexus(ctx, env.TemporalWorker.TaskQueue(), a.String())
	desc, err := env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, waiting.GetID(), waiting.GetRunID())
	if err != nil || desc.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("tenant config change retired a live dependency: %+v %v", desc, err)
	}
	plan, err := store.Plan(ctx, catalog)
	if err != nil || plan.PreviousRevision != 1 || len(plan.Removals) != 0 || plan.Acceptance != "" {
		t.Fatalf("tenant-only edits changed the deployment catalog: %+v %v", plan, err)
	}
}

func TestNexusRetirementWithAndWithoutNRORestart(t *testing.T) {
	for _, restart := range []bool{false, true} {
		withRestart := restart
		t.Run(fmt.Sprintf("restart-%t", restart), func(t *testing.T) {
			t.Parallel()
			env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("nexus", ""), WithModuleConfig("testsync", ""))
			a := env.CreateTestTenant("retire-a").String()
			b := env.CreateTestTenant("retire-b").String()
			endpoint := serveNexus(t, env, "retire", func(w sdkworker.Worker) {
				for _, name := range []string{"inventory", "unrelated"} {
					if err := nexusdiscovery.RegisterService(w, name, nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
						return map[string]any{"ok": true}, nil
					})); err != nil {
						t.Fatal(err)
					}
				}
			})
			selected := nexuslifecycle.Service{Endpoint: endpoint, Name: "inventory"}
			other := nexuslifecycle.Service{Endpoint: endpoint, Name: "unrelated"}
			cfg := fmt.Sprintf("[modules.testsync]\n[modules.nexus]\nservices=[{endpoint=%q,name=%q},{endpoint=%q,name=%q}]\n", endpoint, "inventory", endpoint, "unrelated")
			env.upsertTestTenantWithConfig(uuid.MustParse(a), "retire-a", cfg)
			env.upsertTestTenantWithConfig(uuid.MustParse(b), "retire-b", cfg)
			catalog := nexuslifecycle.Catalog{Revision: 1, Description: "initial", Services: []nexuslifecycle.Service{selected, other}}
			store := nexuslifecycle.Store{Pool: env.Pool}
			if _, err := store.Apply(t.Context(), catalog, ""); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			start := func(id, tenantID, service string) client.WorkflowRun {
				if _, err := env.WaitForNexusDiscovery(ctx, tenantID, endpoint, service); err != nil {
					t.Fatal(err)
				}
				script := fmt.Sprintf("retire_%s.star", id)
				text := fmt.Sprintf(`def wait():
    nexus.call(%[1]q, %[2]q, "ping")
    testsync.wait()
    again = nexus.call(%[1]q, %[2]q, "ping", maestro = {"use_result": True})
    if again.is_err() and "not available in the current deployment" in again.error:
        testsync.phase("refused")
    sleep("1h")
register_workflow(wait)
`, endpoint, service)
				if err := env.AddScriptWithTenant(script, text, tenantID); err != nil {
					t.Fatal(err)
				}
				run := env.RunWorkflow(script, "wait", nil, WithTenantUUID(tenantID))
				waitNexusMethod(t, ctx, env, run, "ping")
				return run
			}
			affected := start("a", a, "inventory")
			tenantB := start("b", b, "inventory")
			unrelated := start("other", a, "unrelated")
			// Dependencies cover the entire run, including recovery handlers.
			// The same maintenance pass settles all terminal outcomes.
			for _, outcome := range []struct {
				name, tail, handler string
				canceled            bool
			}{
				{"completed", "", "", false},
				{"failed", "    fail(\"expected lifecycle test failure\")\n", "", false},
				{"canceled", "    sleep(\"1h\")\n", "", true},
				{"recovered-failure", "    fail(\"expected lifecycle test failure\")\n", "on_failure", false},
				{"recovered-cancellation", "    sleep(\"1h\")\n", "on_cancel", true},
			} {
				script := "lifecycle_" + outcome.name + ".star"
				registration := "register_workflow(complete)\n"
				if outcome.handler != "" {
					registration = fmt.Sprintf("def recover(error=None):\n    nexus.call(%q,%q,\"ping\")\n    testsync.phase(\"recovering\")\n    testsync.wait()\nregister_workflow(complete, %s=recover)\n", endpoint, "inventory", outcome.handler)
				}
				text := fmt.Sprintf("def complete():\n    nexus.call(%q,%q,\"ping\")\n%s%s", endpoint, "inventory", outcome.tail, registration)
				if err := env.AddScriptWithTenant(script, text, a); err != nil {
					t.Fatal(err)
				}
				run := env.RunWorkflow(script, "complete", nil, WithTenantUUID(a))
				if outcome.canceled {
					waitNexusEvent(t, ctx, env, run, func(event *history.HistoryEvent) bool {
						started := event.GetTimerStartedEventAttributes()
						return started != nil && started.GetStartToFireTimeout().AsDuration() == time.Hour
					})
					if err := env.TemporalService.GetClient().CancelWorkflow(ctx, run.GetID(), run.GetRunID()); err != nil {
						t.Fatal(err)
					}
				}
				checkPending := func(want int) {
					t.Helper()
					var total, pending int
					if err := env.Pool.QueryRow(ctx, "SELECT count(*),count(*) FILTER (WHERE NOT settled) FROM nexus_dependencies WHERE namespace=$1 AND workflow_id=$2 AND run_id=$3", env.TemporalService.GetNamespace(), run.GetID(), run.GetRunID()).Scan(&total, &pending); err != nil || total != 1 || pending != want {
						t.Fatalf("%s dependencies: total=%d pending=%d want=%d err=%v", outcome.name, total, pending, want, err)
					}
				}
				if outcome.handler != "" {
					waitNexusTestPhase(t, ctx, env, run, "recovering")
					checkPending(1)
					env.maintainNexus(ctx, env.TemporalWorker.TaskQueue(), a)
					checkPending(1)
					if err := env.TemporalService.GetClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), nexusTestSignal, "continue"); err != nil {
						t.Fatal(err)
					}
				}
				err := run.Get(ctx, nil)
				switch {
				case outcome.canceled:
					if !temporal.IsCanceledError(err) {
						t.Fatalf("workflow cancellation=%v", err)
					}
				case outcome.name == "failed":
					if err == nil || !strings.Contains(err.Error(), "expected lifecycle test failure") {
						t.Fatalf("workflow failure=%v", err)
					}
				default:
					if err != nil {
						t.Fatal(err)
					}
				}
				env.maintainNexus(ctx, env.TemporalWorker.TaskQueue(), a)
				checkPending(0)
			}
			// Server-side termination is settled through the same maintenance path.
			closed := start("closed", a, "inventory")
			if err := env.TemporalService.GetClient().TerminateWorkflow(ctx, closed.GetID(), closed.GetRunID(), "closed before retirement"); err != nil {
				t.Fatal(err)
			}
			env.maintainNexus(ctx, env.TemporalWorker.TaskQueue(), a)
			for _, run := range []client.WorkflowRun{affected, tenantB, unrelated} {
				t.Cleanup(func() {
					_ = env.TemporalService.GetClient().TerminateWorkflow(context.Background(), run.GetID(), run.GetRunID(), "test cleanup")
				})
			}
			catalog.Revision = 2
			catalog.Description = "retirement test"
			// Both an NRO rollout and a satellite-only retirement remove the
			// deployment service for every tenant.
			catalog.Services = []nexuslifecycle.Service{other}
			var plan nexuslifecycle.Plan
			nexusAPIRequest(t, ctx, env, http.MethodPost, "/api/v1/nexus/catalog/plan", catalog, &plan)
			wantAffected := 2
			if len(plan.Affected) != wantAffected {
				t.Fatalf("removal report includes closed runs: %+v", plan)
			}
			nexusAPIRequest(t, ctx, env, http.MethodPut, "/api/v1/nexus/catalog", nexuslifecycle.ApplyRequest{Catalog: catalog, Acceptance: plan.Acceptance}, &plan)
			if err := store.Acquire(ctx, a, selected, nexuslifecycle.Execution{Namespace: env.TemporalService.GetNamespace(), WorkflowID: "new", RunID: "new"}); !errors.Is(err, nexuslifecycle.ErrUnavailable) {
				t.Fatalf("retired-service admission error=%v; want ErrUnavailable", err)
			}
			// A run that called the service before its retirement can't call it again.
			if err := env.TemporalService.GetClient().SignalWorkflow(ctx, affected.GetID(), affected.GetRunID(), nexusTestSignal, "call again"); err != nil {
				t.Fatal(err)
			}
			waitNexusTestPhase(t, ctx, env, affected, "refused")
			queue := env.TemporalWorker.TaskQueue()
			if withRestart {
				env.TemporalWorker.Stop()
				replacement := worker.NewTemporalWorker(env.TemporalService.GetClient(), "nexus-retirement-recovery")
				infra := moduleloader.NoopModuleInfra()
				infra.Pool, infra.Logger = env.Pool, env.logger
				infra.TenantWorkflowExecutor = env.TenantWorkflowExecutor
				replacement.RegisterDynamicActivity(moduleloader.DynamicActivityDefinition(env.TenantManager, infra))
				replacement.RegisterActivity(moduleloader.DynamicConfigActivityName, moduleloader.DynamicConfigActivity(env.TenantManager))
				replacement.RegisterDynamicWorkflow(moduleloader.DynamicWorkflowDefinition(infra))
				stop, startErr := replacement.Start()
				if startErr != nil {
					t.Fatal(startErr)
				}
				t.Cleanup(stop)
				queue = replacement.TaskQueue()
			}
			env.maintainNexus(ctx, queue, a)
			env.maintainNexus(ctx, queue, b)
			terminated := []client.WorkflowRun{affected, tenantB}
			for _, run := range terminated {
				event := waitNexusEvent(t, ctx, env, run, func(e *history.HistoryEvent) bool { return e.GetWorkflowExecutionTerminatedEventAttributes() != nil })
				reason := event.GetWorkflowExecutionTerminatedEventAttributes().GetReason()
				if !strings.Contains(reason, "deregistered") || !strings.Contains(reason, "inventory") || !strings.Contains(reason, "retirement test") {
					t.Fatalf("reason=%q", reason)
				}
			}
			survivors := []client.WorkflowRun{unrelated}
			for _, run := range survivors {
				desc, err := env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				if err != nil || desc.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
					t.Fatalf("unrelated run affected: %+v %v", desc, err)
				}
			}
			var status nexuslifecycle.RetirementStatus
			nexusAPIRequest(t, ctx, env, http.MethodGet, "/api/v1/nexus/retirements/2", nil, &status)
			if status.Outstanding != 0 {
				t.Fatalf("outstanding=%d", status.Outstanding)
			}
		})
	}
}

func waitNexusMethod(t *testing.T, ctx context.Context, env *TestEnvironment, run client.WorkflowRun, operation string) *history.HistoryEvent {
	t.Helper()
	scheduled := map[int64]bool{}
	return waitNexusEvent(t, ctx, env, run, func(event *history.HistoryEvent) bool {
		if start := event.GetNexusOperationScheduledEventAttributes(); start != nil && start.GetOperation() == operation {
			scheduled[event.GetEventId()] = true
		}
		completed := event.GetNexusOperationCompletedEventAttributes()
		return completed != nil && scheduled[completed.GetScheduledEventId()]
	})
}

func waitNexusEvent(t *testing.T, ctx context.Context, env *TestEnvironment, run client.WorkflowRun, match func(*history.HistoryEvent) bool) *history.HistoryEvent {
	t.Helper()
	iterator := env.TemporalService.GetClient().GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iterator.HasNext() {
		event, err := iterator.Next()
		if err != nil {
			t.Fatal(err)
		}
		if match(event) {
			return event
		}
	}
	t.Fatalf("workflow %s closed without expected Nexus event", run.GetID())
	return nil
}

func TestNexusRetirementTerminatesAWorkflowWithRejectedScheduling(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t, WithModuleConfig("nexus", ""))
	endpoint := serveNexus(t, env, "deleted", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "inventory", nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
			return nil, nil
		})); err != nil {
			t.Fatal(err)
		}
	})
	selected := nexuslifecycle.Service{Endpoint: endpoint, Name: "inventory"}
	tenantUUID := tenant.DefaultTenantUUID.String()
	catalog := nexuslifecycle.Catalog{Revision: 1, Description: "initial", Services: []nexuslifecycle.Service{selected}}
	store := nexuslifecycle.Store{Pool: env.Pool}
	if _, err := store.Apply(t.Context(), catalog, ""); err != nil {
		t.Fatal(err)
	}
	w := worker.NewTemporalWorker(env.TemporalService.GetClient(), "rejected-nexus-caller")
	acquire := temporalutil.RegisterActivity(w, "test", "acquire", func(ctx context.Context, in nexuslifecycle.AcquireArgs) (*struct{}, error) {
		return &struct{}{}, nexuslifecycle.Acquire(ctx, store, in)
	}, temporalutil.DefaultFastTimeout)
	w.RegisterWorkflow("rejected-nexus-caller", func(ctx workflow.Context, svc nexuslifecycle.Service) error {
		if _, err := acquire(ctx, nexuslifecycle.AcquireArgs{Tenant: tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx).TenantUUID, Service: svc}).Get(ctx); err != nil {
			return err
		}
		c := workflow.NewNexusClient(svc.Endpoint, svc.Name)
		if err := c.ExecuteOperation(ctx, "ping", map[string]any{}, workflow.NexusOperationOptions{ScheduleToCloseTimeout: time.Minute}).Get(ctx, nil); err != nil {
			return err
		}
		workflow.GetSignalChannel(ctx, "continue").Receive(ctx, nil)
		// The endpoint is now deleted. This command fails its workflow task.
		return c.ExecuteOperation(ctx, "ping", map[string]any{}, workflow.NexusOperationOptions{ScheduleToCloseTimeout: time.Second}).Get(ctx, nil)
	})
	stop, err := w.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenant.DefaultTenantID)
	run, err := env.TemporalService.GetClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: w.TaskQueue()}, "rejected-nexus-caller", selected)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = env.TemporalService.GetClient().TerminateWorkflow(context.Background(), run.GetID(), run.GetRunID(), "test cleanup")
	})
	waitNexusMethod(t, ctx, env, run, "ping")
	// Deliberately bypass normal ordering to reproduce the race, rather than
	// merely test termination of an otherwise healthy waiting workflow.
	operator := env.TemporalService.GetClient().OperatorService()
	endpoints, err := operator.ListNexusEndpoints(ctx, &operatorservice.ListNexusEndpointsRequest{Name: endpoint})
	if err != nil || len(endpoints.GetEndpoints()) != 1 {
		t.Fatalf("endpoint lookup=%v %v", endpoints, err)
	}
	ep := endpoints.GetEndpoints()[0]
	if _, err = operator.DeleteNexusEndpoint(ctx, &operatorservice.DeleteNexusEndpointRequest{Id: ep.GetId(), Version: ep.GetVersion()}); err != nil {
		t.Fatal(err)
	}
	if err = env.TemporalService.GetClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "continue", nil); err != nil {
		t.Fatal(err)
	}
	waitNexusEvent(t, ctx, env, run, func(e *history.HistoryEvent) bool {
		a := e.GetWorkflowTaskFailedEventAttributes()
		return a != nil && a.GetCause() == enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES
	})
	catalog.Revision = 2
	catalog.Description = "remove deleted satellite"
	catalog.Services = nil
	plan, err := store.Plan(ctx, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Apply(ctx, catalog, plan.Acceptance); err != nil {
		t.Fatal(err)
	}
	env.maintainNexus(ctx, env.TemporalWorker.TaskQueue(), tenantUUID)
	e := waitNexusEvent(t, ctx, env, run, func(e *history.HistoryEvent) bool { return e.GetWorkflowExecutionTerminatedEventAttributes() != nil })
	if !strings.Contains(e.GetWorkflowExecutionTerminatedEventAttributes().GetReason(), "remove deleted satellite") {
		t.Fatal("missing retirement reason")
	}
}

// Capture real histories so a replay failure cannot be hidden by a hand-authored
// sequence of policy markers. Replay must use recorded lookup results even when
// the current configuration or satellite availability has changed.
func TestRepeatedNexusCallsReplayRecordedPolicy(t *testing.T) {
	env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("nexus", ""))
	id := env.CreateTestTenant("nexus-replay")
	var remoteCalls atomic.Int32
	endpoint, stop := serveNexusWithStop(t, env, "policy-replay", func(w sdkworker.Worker) {
		for _, service := range []string{"allowed", "denied"} {
			if err := nexusdiscovery.RegisterService(w, service, nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
				remoteCalls.Add(1)
				return map[string]any{"ok": true}, nil
			})); err != nil {
				t.Fatal(err)
			}
		}
	})
	enableNexusTest(t, env, id.String(), "nexus-replay", endpoint, "allowed")
	script := fmt.Sprintf(`
def repeated_calls():
    """Exercise repeated calls across recorded policy decisions.

    Returns:
        str: Completion marker after all calls and the following timer.
    """
    for i in range(3):
        result = nexus.call(%q, "allowed", "ping")
        if not json.decode(result)["ok"]:
            fail("allowed call did not return its recorded result")
        rejected = nexus.call(%q, "denied", "ping", maestro = {"use_result": True})
        if not rejected.is_err() or "not enabled for this tenant" not in rejected.error:
            fail("denied call did not return its recorded error")
    sleep("1ms")
    return "finished"

register_workflow(repeated_calls)
`, endpoint, endpoint)
	if err := env.AddScriptWithTenant("nexus_policy_replay.star", script, id.String()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	run := env.RunWorkflow("nexus_policy_replay.star", "repeated_calls", nil, WithTenantUUID(id.String()))
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("record repeated calls: %v", err)
	}
	events := env.TemporalService.GetClient().GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var lastOperation, finalTimer int64
	operations := 0
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if op := event.GetNexusOperationScheduledEventAttributes(); op != nil {
			if op.GetEndpoint() != endpoint || op.GetService() != "allowed" || op.GetOperation() != "ping" {
				t.Fatalf("unexpected Nexus command in captured history: %v", op)
			}
			operations++
			lastOperation = event.GetEventId()
		}
		if event.GetTimerStartedEventAttributes() != nil {
			finalTimer = event.GetEventId()
		}
	}
	if operations != 3 || remoteCalls.Load() != 3 || finalTimer <= lastOperation {
		t.Fatalf("history has %d Nexus commands, %d remote calls, final timer=%d, last operation=%d", operations, remoteCalls.Load(), finalTimer, lastOperation)
	}
	stop()

	for _, currentService := range []string{"allowed", "denied"} {
		t.Run("current_policy_allows_"+currentService, func(t *testing.T) {
			var builds atomic.Int32
			build := func(configTOML string) (*scriptrt.Runtime, error) {
				rt, err := env.RuntimeBuilder()(strings.ReplaceAll(configTOML, "allowed", currentService))
				if err != nil {
					return nil, err
				}
				builds.Add(1)
				return rt, nil
			}
			replayNexusWorkflow(t, ctx, env, run, "repeated_calls", scriptworkflow.WithReplayRuntimeBuilder(build))
			if builds.Load() == 0 {
				t.Fatal("replay did not rebuild the recorded runtime")
			}
			if got := remoteCalls.Load(); got != 3 {
				t.Fatalf("replay executed remote calls: total=%d, want original 3 only", got)
			}
		})
	}
}

func TestNexusStaticDefaultTenantDiscoveryAndOfflineReplay(t *testing.T) {
	endpoint := "static-replay-" + uuid.NewString()
	env := NewTestEnvironment(t, WithModuleConfig("nexus", fmt.Sprintf("services=[{endpoint=%q,name=\"inventory\"}]", endpoint)), WithModuleConfig("testsync", ""))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	var describes, calls atomic.Int32
	var upgraded atomic.Bool
	rediscover := make(chan struct{})
	release := sync.OnceFunc(func() { close(rediscover) })
	t.Cleanup(release)
	satellite := sdkworker.New(env.TemporalService.GetClient(), endpoint, sdkworker.Options{})
	service := nexusrpc.NewService("inventory")
	service.MustRegister(nexusrpc.NewSyncOperation(nexusdiscovery.Operation, func(ctx context.Context, _ nexusrpc.NoValue, _ nexusrpc.StartOperationOptions) (nexusdiscovery.Description, error) {
		describes.Add(1)
		if upgraded.Load() {
			select {
			case <-rediscover:
				return nexusdiscovery.Description{ProtocolVersion: 1, Service: "inventory", Methods: []string{"new_method"}}, nil
			case <-ctx.Done():
				return nexusdiscovery.Description{}, ctx.Err()
			}
		}
		return nexusdiscovery.Description{ProtocolVersion: 1, Service: "inventory", Methods: []string{"ping"}}, nil
	}))
	service.MustRegister(nexusrpc.NewSyncOperation("ping", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
		calls.Add(1)
		return map[string]any{"ok": true}, nil
	}))
	service.MustRegister(nexusrpc.NewSyncOperation("new_method", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
		calls.Add(1)
		return map[string]any{"ok": true}, nil
	}))
	satellite.RegisterNexusService(service)
	if err := satellite.Start(); err != nil {
		t.Fatal(err)
	}
	stop := sync.OnceFunc(satellite.Stop)
	t.Cleanup(func() { release(); stop() })
	temporaltest.CreateNexusEndpoint(t, env.TemporalService.GetClient(), endpoint, env.TemporalService.GetNamespace(), endpoint)
	svc := nexuslifecycle.Service{Endpoint: endpoint, Name: "inventory"}
	if _, err := (nexuslifecycle.Store{Pool: env.Pool}).Apply(ctx, nexuslifecycle.Catalog{Revision: 1, Description: "static replay regression", Services: []nexuslifecycle.Service{svc}}, ""); err != nil {
		t.Fatal(err)
	}

	// Exercise default-tenant maintenance and discovery, without replacing the
	// module or registering discovery services directly.
	var flush struct{}
	nexusAPIRequest(t, ctx, env, http.MethodPost, "/api/v1/nexus/discovery/flush", nil, &flush)
	if _, err := env.WaitForConfiguredNexusDiscovery(ctx, nexusdiscovery.LookupRequest{Endpoint: endpoint, Service: svc.Name}); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf(`def static_call():
    """Use the statically configured Nexus module.

    Returns:
        str: Completion marker following the call and timer.
    """
    result = nexus.call(%q, "inventory", "ping")
    if not json.decode(result)["ok"]:
        fail("missing satellite result")
    testsync.phase("before-flush")
    testsync.wait()
    pending = nexus.call(%q, "inventory", "new_method", maestro = {"use_result": True})
    if not pending.is_err() or "discovery is pending" not in pending.error:
        fail("flush did not invalidate this workflow's interface")
    testsync.phase("pending")
    testsync.wait()
    nexus.call(%q, "inventory", "new_method")
    removed = nexus.call(%q, "inventory", "ping", maestro = {"use_result": True})
    if not removed.is_err() or "not exposed" not in removed.error:
        fail("workflow retained the pre-flush method set")
    sleep("1ms")
    return "finished"

register_workflow(static_call)
`, endpoint, endpoint, endpoint, endpoint)
	if err := env.AddScript("nexus_static_replay.star", script); err != nil {
		t.Fatal(err)
	}
	run := env.RunWorkflow("nexus_static_replay.star", "static_call", nil)
	waitNexusTestPhase(t, ctx, env, run, "before-flush")
	beforeFlush := describes.Load()
	upgraded.Store(true)
	nexusAPIRequest(t, ctx, env, http.MethodPost, "/api/v1/nexus/discovery/flush", nil, &flush)

	if err := env.TemporalService.GetClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), nexusTestSignal, "observe pending"); err != nil {
		t.Fatal(err)
	}
	waitNexusTestPhase(t, ctx, env, run, "pending")
	release()
	if _, err := env.WaitForConfiguredNexusDiscovery(ctx, nexusdiscovery.LookupRequest{Endpoint: endpoint, Service: svc.Name}); err != nil {
		t.Fatal(err)
	}
	if err := env.TemporalService.GetClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), nexusTestSignal, "observe refreshed"); err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("static default-tenant call: %v", err)
	}
	if describes.Load() != beforeFlush+1 || calls.Load() != 2 {
		t.Fatalf("discovery calls=%d operation calls=%d", describes.Load(), calls.Load())
	}
	stop()
	originalDescribes := describes.Load()

	replayNexusWorkflow(t, ctx, env, run, "static_call")
	if calls.Load() != 2 || describes.Load() != originalDescribes {
		t.Fatalf("replay contacted satellite: describes=%d (was %d), operations=%d", describes.Load(), originalDescribes, calls.Load())
	}
}
