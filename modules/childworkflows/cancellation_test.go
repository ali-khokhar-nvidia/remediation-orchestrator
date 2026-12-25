// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package childworkflows_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	// builtins looks up its optional slurm dependency by name, which fails
	// unless slurm is linked, so the tests link every public module.
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/all"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv"
)

// Neither child nor parent handles cancellation, so a cancelled sleep ends it
// CANCELED. Survivor waits only for its release signal. The parent never calls
// handle.get(), which would turn a cancelled child into a result value and let
// the parent complete instead.
const cancellationScript = `
def child():
    '''Wait to be cancelled.'''
    sleep("1h")

def survivor():
    '''Wait for the release signal, then complete.'''
    testsignal.wait("release")

def parent(attached, detached):
    '''Start children, then wait to be cancelled.

    Args:
        attached: dict[string:string], workflow function by workflow ID of children to start attached.
        detached: dict[string:string], parent-close policy name by workflow ID of children to start detached. The ABANDON child runs survivor, and the others child.
    '''
    for workflow_id, name in attached.items():
        childworkflow.run_workflow("cancellation.star", name, {}, workflow_id = workflow_id)
    for workflow_id, policy in detached.items():
        name = "survivor" if policy == "ABANDON" else "child"
        childworkflow.run_workflow("cancellation.star", name, {}, workflow_id = workflow_id, detached = True, parent_close_policy = getattr(childworkflow.ParentClosePolicy, policy))
    sleep("1h")

def wait_for_cleanup():
    '''Stay open through cancellation so the parent has a child to clean up.'''
    testsignal.notify_parent("ready")
    testsignal.wait("release")

def launch(child_id):
    '''Start an attached survivor and return without waiting for it.

    Args:
        child_id: string, workflow ID of the survivor.
    '''
    childworkflow.run_workflow("cancellation.star", "wait_for_cleanup", {}, workflow_id = child_id)
    testsignal.wait("ready")

register_workflow(wait_for_cleanup)
register_workflow(launch)
register_workflow(child)
register_workflow(survivor)
register_workflow(parent)
`

// cancelWorkflowsActivity is the activity a cancelled parent uses to request
// cancellation of its attached children.
const cancelWorkflowsActivity = "core/cancel_workflows"

// historyServiceIdentity is the identity the pinned Temporal server gives a
// cancellation request it sends for a workflow, including one applying a
// REQUEST_CANCEL parent-close policy.
const historyServiceIdentity = "history-service"

func TestCancelParent(t *testing.T) {
	env := newEnvironment(t, nil)
	children := []struct {
		name string
		// detachedPolicy is the parent-close policy of a detached child, and
		// empty for an attached child.
		detachedPolicy   string
		afterParentClose enums.WorkflowExecutionStatus
		workflowID       string
		runID            string
	}{
		{name: "attached", afterParentClose: enums.WORKFLOW_EXECUTION_STATUS_CANCELED},
		{name: "terminate", detachedPolicy: "TERMINATE", afterParentClose: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED},
		{name: "request-cancel", detachedPolicy: "REQUEST_CANCEL", afterParentClose: enums.WORKFLOW_EXECUTION_STATUS_CANCELED},
		{name: "abandon", detachedPolicy: "ABANDON", afterParentClose: enums.WORKFLOW_EXECUTION_STATUS_RUNNING},
	}
	attached := map[string]string{}
	detached := map[string]string{}
	wantRequests := map[string]bool{}
	for i := range children {
		children[i].workflowID = t.Name() + "-" + children[i].name
		if children[i].detachedPolicy == "" {
			attached[children[i].workflowID] = "child"
			wantRequests[children[i].workflowID] = true
		} else {
			detached[children[i].workflowID] = children[i].detachedPolicy
		}
	}
	parentID, parentRunID := startParent(t, env, attached, detached)
	for i := range children {
		children[i].runID = waitForStatus(t, env, children[i].workflowID, "", enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
	}

	cancelWorkflow(t, env, parentID, parentRunID)

	waitForStatus(t, env, parentID, parentRunID, enums.WORKFLOW_EXECUTION_STATUS_CANCELED)
	if got := cancelRequests(t, env, parentID, parentRunID); !maps.Equal(got, wantRequests) {
		t.Fatalf("parent requested cancellation of %v, want %v", got, wantRequests)
	}
	policies := childPolicies(t, env, parentID, parentRunID)
	for _, child := range children {
		waitForStatus(t, env, child.workflowID, child.runID, child.afterParentClose)
		if child.detachedPolicy == "" || child.detachedPolicy == "ABANDON" {
			if got := policies[child.workflowID]; got != enums.PARENT_CLOSE_POLICY_ABANDON {
				t.Fatalf("%s parent-close policy = %v, want ABANDON", child.workflowID, got)
			}
		}
		if child.detachedPolicy == "ABANDON" {
			completeSurvivor(t, env, child.workflowID, child.runID)
		}
		requests := cancelRequested(t, env, child.workflowID, child.runID)
		switch child.detachedPolicy {
		case "":
			// The SDK's request, which names the parent and its initiating
			// event, or the cleanup activity's, which names no parent. Never
			// the close policy's, which names the parent but no event; this
			// child's policy is ABANDON.
			if len(requests) == 0 {
				t.Fatalf("%s got no cancellation request", child.name)
			}
			for _, r := range requests {
				external := r.GetExternalWorkflowExecution()
				fromSDK := external.GetWorkflowId() == parentID && external.GetRunId() == parentRunID && r.GetExternalInitiatedEventId() > 0
				fromCleanup := external == nil && r.GetExternalInitiatedEventId() == 0
				if !fromSDK && !fromCleanup {
					t.Fatalf("%s got a cancellation request from neither its parent nor its cleanup: %v", child.name, r)
				}
			}
		case "REQUEST_CANCEL":
			// Only the server applying the parent-close policy: it names the
			// parent but no event in the parent's history.
			if len(requests) != 1 {
				t.Fatalf("%s got %d cancellation requests, want 1: %v", child.name, len(requests), requests)
			}
			r := requests[0]
			if r.GetIdentity() != historyServiceIdentity || r.GetExternalInitiatedEventId() != 0 ||
				r.GetExternalWorkflowExecution().GetWorkflowId() != parentID || r.GetExternalWorkflowExecution().GetRunId() != parentRunID {
				t.Fatalf("%s cancellation request = %v, want one from %q naming parent %s/%s and no parent event", child.name, r, historyServiceIdentity, parentID, parentRunID)
			}
		default:
			if len(requests) != 0 {
				t.Fatalf("%s got cancellation requests %v, want none", child.name, requests)
			}
		}
	}
}

func TestCancelDuringCompletion(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	env := newEnvironment(t, func(ctx context.Context, activity string, _ int32, _ []any) error {
		if activity != "scriptserver/self_complete_skip_indexing_workflow_run" {
			return nil
		}
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	releaseCompletion := sync.OnceFunc(func() { close(release) })
	defer releaseCompletion()
	childID := t.Name() + "-child"
	parent, err := env.Maestro.ExecuteWorkflow(env.Context(), core.WorkflowExecutionRequest{
		TaskQueue:    env.TemporalWorker.TaskQueue(),
		ScriptName:   "cancellation.star",
		WorkflowName: "launch",
		Args:         map[string]any{"child_id": childID},
		Options:      []core.ExecuteWorkflowOption{core.WithSkipIndexing(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-env.Context().Done():
		t.Fatal("parent never started its completion activity")
	}
	cancelWorkflow(t, env, parent.GetID(), parent.GetRunID())
	releaseCompletion()
	if err := parent.Get(env.Context(), nil); err != nil {
		t.Fatal(err)
	}
	for _, event := range history(t, env, parent.GetID(), parent.GetRunID()) {
		if event.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName() == cancelWorkflowsActivity {
			if len(cancelRequested(t, env, childID, "")) == 0 {
				t.Fatal("attached child received no cancellation request before parent returned")
			}
			completeSurvivor(t, env, childID, "")
			return
		}
	}
	t.Fatal("parent closed without requesting attached-child cancellation through the cleanup activity")
}

// TestRestartDuringCancellation sends a restart command while a cancelled
// parent is cancelling its attached child. The parent finishes cancelling
// instead of restarting.
func TestRestartDuringCancellation(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	env := newEnvironment(t, func(ctx context.Context, activity string, _ int32, _ []any) error {
		if activity != cancelWorkflowsActivity {
			return nil
		}
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	childID := t.Name() + "-child"
	parentID, parentRunID := startParent(t, env, map[string]string{childID: "child"}, map[string]string{})
	childRunID := waitForStatus(t, env, childID, "", enums.WORKFLOW_EXECUTION_STATUS_RUNNING)

	cancelWorkflow(t, env, parentID, parentRunID)
	select {
	case <-entered:
	case <-env.Context().Done():
		t.Fatal("parent never started cancelling its attached child")
	}
	restart(t, env, parentID, parentRunID)
	// Let the parent handle the command before the cleanup finishes.
	waitForTaskAfterSignal(t, env, parentID, parentRunID)
	close(release)

	waitForStatus(t, env, parentID, parentRunID, enums.WORKFLOW_EXECUTION_STATUS_CANCELED)
	waitForStatus(t, env, childID, childRunID, enums.WORKFLOW_EXECUTION_STATUS_CANCELED)
}

// TestRestartSkipsCancellation restarts a parent that was not cancelled. It
// neither cancels its attached child nor records the cleanup's version, and
// the child keeps running until released.
func TestRestartSkipsCancellation(t *testing.T) {
	env := newEnvironment(t, nil)
	childID := t.Name() + "-child"
	parentID, parentRunID := startParent(t, env, map[string]string{childID: "survivor"}, map[string]string{})
	childRunID := waitForStatus(t, env, childID, "", enums.WORKFLOW_EXECUTION_STATUS_RUNNING)

	restart(t, env, parentID, parentRunID)

	waitForStatus(t, env, parentID, parentRunID, enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW)
	// The continued run launches the same child ID, which the original child
	// holds while it runs. Close the continued run before releasing the
	// original, so that it cannot start the child again.
	continuedRunID := waitForStatus(t, env, parentID, "", enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
	if err := env.TemporalService.GetClient().TerminateWorkflow(env.Context(), parentID, continuedRunID, "test done"); err != nil {
		t.Fatal(err)
	}
	for _, event := range history(t, env, parentID, parentRunID) {
		if a := event.GetActivityTaskScheduledEventAttributes(); a.GetActivityType().GetName() == cancelWorkflowsActivity {
			t.Fatalf("restarted parent scheduled %s", cancelWorkflowsActivity)
		}
		if marker := event.GetMarkerRecordedEventAttributes(); marker != nil && strings.Contains(marker.String(), "cancel-attached-children") {
			t.Fatal("restarted parent recorded the cancellation cleanup version")
		}
	}
	waitForStatus(t, env, childID, childRunID, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
	completeSurvivor(t, env, childID, childRunID)
	if requests := cancelRequested(t, env, childID, childRunID); len(requests) != 0 {
		t.Fatalf("child of restarted parent got cancellation requests %v", requests)
	}
}

// testSignal lets a script wait for a signal.
type testSignal struct{}

func (testSignal) Doc() string { return "Wait for test signals." }

func (testSignal) Bindings() scriptrt.StarDict {
	return scriptrt.StarDict{
		"notify_parent": scriptrt.MakeStarFn(
			"Notify the parent that the child has started its script.",
			[]scriptrt.Param{{Name: "name", Doc: "Signal name."}},
			[]scriptrt.Return{},
			func(ctx workflow.Context, name string) error {
				parent := workflow.GetInfo(ctx).ParentWorkflowExecution
				return workflow.SignalExternalWorkflow(ctx, parent.ID, parent.RunID, name, nil).Get(ctx, nil)
			},
		),
		"wait": scriptrt.MakeStarFn(
			"Wait for a signal.",
			[]scriptrt.Param{{Name: "name", Doc: "Signal name."}},
			[]scriptrt.Return{},
			func(ctx workflow.Context, name string) error {
				workflow.GetSignalChannel(ctx, name).Receive(ctx, nil)
				return nil
			},
		),
	}
}

func newEnvironment(t *testing.T, hook testenv.ActivityHook) *testenv.Environment {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	env, err := testenv.New(ctx, slogt.New(t), testenv.Config{
		TestName:          t.Name(),
		MockDB:            true,
		Scripts:           map[string]string{"cancellation.star": cancellationScript},
		ModuleLoadOptions: []moduleloader.ModuleLoadOption{moduleloader.WithModuleForTest("testsignal", func(worker.Worker) scriptrt.Module { return testSignal{} })},
		ActivityHook:      hook,
	})
	if env != nil {
		t.Cleanup(func() {
			if closeErr := env.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	return env
}

// startParent starts the parent workflow and returns its ID and run ID once
// it is running.
func startParent(t *testing.T, env *testenv.Environment, attached, detached map[string]string) (string, string) {
	t.Helper()
	parent, err := env.StartWorkflow("cancellation.star", "parent", map[string]any{
		"attached": attached,
		"detached": detached,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return parent.GetID(), waitForStatus(t, env, parent.GetID(), "", enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
}

func completeSurvivor(t *testing.T, env *testenv.Environment, workflowID, runID string) {
	t.Helper()
	if err := env.TemporalService.GetClient().SignalWorkflow(env.Context(), workflowID, runID, "release", nil); err != nil {
		t.Fatal(err)
	}
	waitForStatus(t, env, workflowID, runID, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED)
}

// restart sends the restart-with-latest command to a script workflow run.
func restart(t *testing.T, env *testenv.Environment, workflowID, runID string) {
	t.Helper()
	command := scriptworkflow.MakeScriptWorkflowControlCommand(scriptworkflow.ScriptWorkflowControlCommandRestartWithLatest, url.Values{"reason": {"test"}})
	if err := env.TemporalService.GetClient().SignalWorkflow(env.Context(), workflowID, runID, scriptworkflow.ScriptWorkflowControlSignalName, command); err != nil {
		t.Fatal(err)
	}
}

// waitForTaskAfterSignal waits until the run completes a workflow task after
// its last signal.
func waitForTaskAfterSignal(t *testing.T, env *testenv.Environment, workflowID, runID string) {
	t.Helper()
	for {
		signaled := false
		for _, event := range history(t, env, workflowID, runID) {
			switch event.GetEventType() {
			case enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
				signaled = true
			case enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
				if signaled {
					return
				}
			}
		}
		select {
		case <-env.Context().Done():
			t.Fatalf("%s/%s never handled its signal", workflowID, runID)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func history(t *testing.T, env *testenv.Environment, workflowID, runID string) []*historypb.HistoryEvent {
	t.Helper()
	var history []*historypb.HistoryEvent
	events := env.TemporalService.GetClient().GetWorkflowHistory(env.Context(), workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		history = append(history, event)
	}
	return history
}

// cancelRequests returns the IDs of the workflows the run asked to cancel.
func cancelRequests(t *testing.T, env *testenv.Environment, workflowID, runID string) map[string]bool {
	t.Helper()
	ids := map[string]bool{}
	for _, event := range history(t, env, workflowID, runID) {
		if request := event.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes(); request != nil {
			ids[request.GetWorkflowExecution().GetWorkflowId()] = true
		}
	}
	return ids
}

// childPolicies returns the parent-close policy the run recorded when it
// initiated each child, by the child's workflow ID.
func childPolicies(t *testing.T, env *testenv.Environment, workflowID, runID string) map[string]enums.ParentClosePolicy {
	t.Helper()
	policies := map[string]enums.ParentClosePolicy{}
	for _, event := range history(t, env, workflowID, runID) {
		if initiated := event.GetStartChildWorkflowExecutionInitiatedEventAttributes(); initiated != nil {
			policies[initiated.GetWorkflowId()] = initiated.GetParentClosePolicy()
		}
	}
	return policies
}

// cancelRequested returns the cancellation requests the run received.
func cancelRequested(t *testing.T, env *testenv.Environment, workflowID, runID string) []*historypb.WorkflowExecutionCancelRequestedEventAttributes {
	t.Helper()
	var requests []*historypb.WorkflowExecutionCancelRequestedEventAttributes
	for _, event := range history(t, env, workflowID, runID) {
		if request := event.GetWorkflowExecutionCancelRequestedEventAttributes(); request != nil {
			requests = append(requests, request)
		}
	}
	return requests
}

// cancelWorkflow cancels a run through the script API, as a user does.
func cancelWorkflow(t *testing.T, env *testenv.Environment, workflowID, runID string) {
	t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for name, value := range map[string]string{"workflow_id": workflowID, "run_id": runID} {
		if err := form.WriteField(name, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(env.Context(), http.MethodPost, env.ServerURL+"/api/v1/workflow/cancel", &body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", form.FormDataContentType())
	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		resBody, _ := io.ReadAll(res.Body)
		t.Fatalf("cancel %s/%s: status %d: %s", workflowID, runID, res.StatusCode, resBody)
	}
}

// waitForStatus polls Temporal until the run has the wanted status and
// returns its run ID. An empty runID means the latest run, which may not have
// started yet. A closed run never changes status, so any other closed status
// fails at once.
func waitForStatus(t *testing.T, env *testenv.Environment, workflowID, runID string, want enums.WorkflowExecutionStatus) string {
	t.Helper()
	ctx := env.Context()
	var got enums.WorkflowExecutionStatus
	for {
		description, err := env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, workflowID, runID)
		var notFound *serviceerror.NotFound
		switch {
		case err == nil:
			info := description.GetWorkflowExecutionInfo()
			got = info.GetStatus()
			if got == want {
				return info.GetExecution().GetRunId()
			}
			if got != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
				t.Fatalf("%s/%s status = %s, want %s", workflowID, runID, got, want)
			}
		case !errors.As(err, &notFound) && ctx.Err() == nil:
			t.Fatalf("describe %s/%s: %v", workflowID, runID, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s/%s status = %s, want %s", workflowID, runID, got, want)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
