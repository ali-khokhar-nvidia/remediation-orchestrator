// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
	tclient "go.temporal.io/sdk/client"
)

func TestMaestroChildWorkflows(t *testing.T) {
	t.Run("run_workflow get succeeds with data", func(t *testing.T) {
		testRunWorkflowGetSuccess(t)
	})
	t.Run("run_workflow get captures failure", func(t *testing.T) {
		testRunWorkflowGetFailure(t)
	})
	t.Run("run_workflow with patterns.select", func(t *testing.T) {
		testRunWorkflowWithSelect(t)
	})
	t.Run("batch fan-out with select loop", func(t *testing.T) {
		testBatchSelectLoop(t)
	})
	t.Run("batch with concurrency control via select", func(t *testing.T) {
		testBatchWithConcurrencyControl(t)
	})
	t.Run("run_workflow with invalid script name", func(t *testing.T) {
		testRunWorkflowLaunchFailure(t)
	})
	t.Run("get() is idempotent across multiple calls", func(t *testing.T) {
		testRunWorkflowGetTwice(t)
	})
	t.Run("children outlive parent via ParentClosePolicy ABANDON", func(t *testing.T) {
		testChildAbandonedAfterParentExits(t)
	})
	t.Run("parent cancellation propagates to in-flight children", func(t *testing.T) {
		testParentCancellationPropagatesToChildren(t)
	})
	t.Run("detached=True survives parent cancellation", func(t *testing.T) {
		testDetachedChildSurvivesCancellation(t)
	})
	t.Run("default child survives parent termination via ABANDON close policy", func(t *testing.T) {
		testChildSurvivesParentTermination(t)
	})
	t.Run("explicit parent-close policies", testParentClosePolicies)
	t.Run("unsupported parent-close policies default to ABANDON", testUnsupportedParentClosePolicies)
}

func testRunWorkflowGetSuccess(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("child.star", `
def child_workflow(node):
  """Child workflow that returns data.

  Args:
    node: string, the target node.

  Returns:
      dict: workflow result.
  """
  return {"node": node, "status": "healthy"}

register_workflow(child_workflow)
`),
		WithScript("parent.star", `
def parent_workflow():
  handle = childworkflow.run_workflow(
      "child.star", "child_workflow", {"node": "gpu-01"},
      parent_close_policy=childworkflow.ParentClosePolicy.ABANDON,
  )

  # handle has workflow_id and run_id immediately
  testing.assert(handle.workflow_id != "", True)
  testing.assert(handle.run_id != "", True)

  # get() blocks until complete and returns WorkflowResult
  result = handle.get()

  if result.status != "passed":
    fail("unexpected status: " + result.status + " err: " + result.err)

  testing.assert(result.err, "")

  # data is the raw return value — access directly as a dict
  testing.assert(result.data["node"], "gpu-01")
  testing.assert(result.data["status"], "healthy")

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	run := env.RunWorkflow("parent.star", "parent_workflow", nil)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}
}

func testRunWorkflowGetFailure(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("failing_child.star", `
def failing_child():
  fail("intentional failure")

register_workflow(failing_child)
`),
		WithScript("failing_parent.star", `
def parent_workflow():
  handle = childworkflow.run_workflow("failing_child.star", "failing_child", {})
  result = handle.get()

  testing.assert(result.status, "failed")
  testing.assert(result.err != "", True)
  testing.assert(result.data, None)

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	run := env.RunWorkflow("failing_parent.star", "parent_workflow", nil)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}
}

func testRunWorkflowWithSelect(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("select_child.star", `
def fast_child():
  """Run the workflow.

  Returns:
      dict: workflow result.
  """
  return {"winner": "fast"}

def slow_child():
  """Run the workflow.

  Returns:
      dict: workflow result.
  """
  return {"winner": "slow"}

register_workflow(fast_child)
register_workflow(slow_child)
`),
		WithScript("select_parent.star", `
def parent_workflow():
  child_a = childworkflow.run_workflow("select_child.star", "fast_child", {})
  child_b = childworkflow.run_workflow("select_child.star", "slow_child", {})

  # patterns.select waits for the first child to complete
  selected = patterns.select("wait for child", {
    child_a: lambda p: "a",
    child_b: lambda p: "b",
  })

  # One of them completed; verify we got a valid selection
  testing.assert(selected in ["a", "b"], True)

  # We can still get() both handles (the completed one returns immediately)
  result_a = child_a.get()
  result_b = child_b.get()
  testing.assert(result_a.status, "passed")
  testing.assert(result_b.status, "passed")

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	run := env.RunWorkflow("select_parent.star", "parent_workflow", nil)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}
}

func testBatchSelectLoop(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("batch_child.star", `
def ok_child(node):
  """A child that succeeds.

  Args:
    node: string, the node name.

  Returns:
      dict: workflow result.
  """
  return {"node": node, "ok": True}

def bad_child():
  fail("something broke")

register_workflow(ok_child)
register_workflow(bad_child)
`),
		WithScript("batch_parent.star", `
def parent_workflow():
  # Launch 3 children: two succeed, one fails.
  # Track handles by workflow_id for lookup after select.
  all_handles = []
  node_by_wfid = {}

  for node in ["node-a", "node-c"]:
    h = childworkflow.run_workflow(
        "batch_child.star", "ok_child", {"node": node})
    all_handles.append(h)
    node_by_wfid[h.workflow_id] = node

  h_fail = childworkflow.run_workflow(
      "batch_child.star", "bad_child", {})
  all_handles.append(h_fail)
  node_by_wfid[h_fail.workflow_id] = "node-b"

  passed = []
  failed = []

  # Select loop: process each result as it arrives
  remaining = list(all_handles)
  for _ in range(len(all_handles)):
    cases = {}
    for h in remaining:
      cases[h] = lambda p: p.value

    winner = patterns.select("batch", cases)
    result = winner.get()
    node = node_by_wfid[result.workflow_id]

    # Remove the completed handle
    new_remaining = []
    for h in remaining:
      if h.workflow_id != result.workflow_id:
        new_remaining.append(h)
    remaining = new_remaining

    if result.status == "passed":
      passed.append(node)
    else:
      failed.append(node)

  testing.assert(len(passed), 2)
  testing.assert(len(failed), 1)
  testing.assert("node-b" in failed, True)
  testing.assert("node-a" in passed, True)
  testing.assert("node-c" in passed, True)

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	run := env.RunWorkflow("batch_parent.star", "parent_workflow", nil)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}
}

func testBatchWithConcurrencyControl(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("cc_child.star", `
def ok_child(node):
  """A child that succeeds.

  Args:
    node: string, the node name.

  Returns:
      dict: workflow result.
  """
  return {"node": node, "count": 1}

register_workflow(ok_child)
`),
		WithScript("cc_parent.star", `
def parent_workflow():
  nodes = ["n1", "n2", "n3", "n4", "n5"]
  BATCH_SIZE = 2

  node_by_wfid = {}
  remaining = []
  next_idx = 0
  results = []

  # Fill the initial window.
  for _ in range(min(BATCH_SIZE, len(nodes))):
    node = nodes[next_idx]
    next_idx += 1
    h = childworkflow.run_workflow("cc_child.star", "ok_child", {"node": node})
    node_by_wfid[h.workflow_id] = node
    remaining.append(h)

  # Process completions via select; backfill as slots free up.
  for _ in range(len(nodes)):
    if not remaining:
      break
    cases = {}
    for h in remaining:
      cases[h] = lambda p: p.value
    winner = patterns.select("batch", cases)
    result = winner.get()
    node = node_by_wfid[result.workflow_id]
    results.append(node)
    remaining = [h for h in remaining if h.workflow_id != result.workflow_id]

    if next_idx < len(nodes):
      node = nodes[next_idx]
      next_idx += 1
      h = childworkflow.run_workflow("cc_child.star", "ok_child", {"node": node})
      node_by_wfid[h.workflow_id] = node
      remaining.append(h)

  testing.assert(len(results), 5)
  # All nodes should appear exactly once.
  for node in nodes:
    testing.assert(node in results, True)

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	run := env.RunWorkflow("cc_parent.star", "parent_workflow", nil)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}
}

// testRunWorkflowLaunchFailure verifies that a launch failure (invalid
// workflow function name on a valid script) surfaces as an exception in the
// WorkflowResult rather than crashing the parent.
//
// Uses an invalid workflow name rather than an invalid script name because
// script lookup happens in a Temporal activity with default retry policy, so
// a missing script retries for minutes before failing. An invalid workflow
// name is rejected synchronously in prepareWorkflowExecutionFromScript.
func testRunWorkflowLaunchFailure(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("valid_child.star", `
def real_workflow():
  """Run the workflow.

  Returns:
      dict: workflow result.
  """
  return {"ok": True}

register_workflow(real_workflow)
`),
		WithScript("launch_fail_parent.star", `
def parent_workflow():
  handle = childworkflow.run_workflow("valid_child.star", "nonexistent_workflow", {})
  result = handle.get()

  testing.assert(result.status, "exception")
  testing.assert(result.err != "", True)

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	run := env.RunWorkflow("launch_fail_parent.star", "parent_workflow", nil)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}
}

// testRunWorkflowGetTwice verifies that calling handle.get() multiple times
// returns the same result. Second and subsequent calls resolve from the
// already-completed future without re-executing the child.
func testRunWorkflowGetTwice(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("twice_child.star", `
def twice_child(node):
  """A child that returns data.

  Args:
    node: string, target node.

  Returns:
      dict: workflow result.
  """
  return {"node": node, "count": 7}

register_workflow(twice_child)
`),
		WithScript("twice_parent.star", `
def parent_workflow():
  handle = childworkflow.run_workflow("twice_child.star", "twice_child", {"node": "gpu-01"})

  first = handle.get()
  second = handle.get()

  testing.assert(first.status, "passed")
  testing.assert(second.status, "passed")
  testing.assert(first.workflow_id, second.workflow_id)
  testing.assert(first.run_id, second.run_id)
  testing.assert(first.data, second.data)

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	run := env.RunWorkflow("twice_parent.star", "parent_workflow", nil)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}
}

// testChildAbandonedAfterParentExits verifies that children continue running
// when their parent exits without awaiting them. ExecuteChildWorkflow sets
// ParentClosePolicy=ABANDON so in-flight children are not terminated with the
// parent.
func testChildAbandonedAfterParentExits(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("abandon_child.star", `
def abandon_child(node):
  """A child that records completion so the test can detect it finished.

  Args:
    node: string, target node.

  Returns:
      dict: workflow result.
  """
  return {"node": node, "done": True}

register_workflow(abandon_child)
`),
		WithScript("abandon_parent.star", `
# The parent launches the child with a pinned workflow_id and exits without
# calling get(). ParentClosePolicy=ABANDON means the child keeps running.
def parent_workflow(child_id):
  """Launch a child without awaiting it.

  Args:
    child_id: string, pinned workflow ID for the child so the test can poll it.
  """
  childworkflow.run_workflow(
      "abandon_child.star",
      "abandon_child",
      {"node": "gpu-01"},
      workflow_id = child_id,
  )

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	childID := "abandoned-child-test-" + time.Now().Format("20060102T150405.000000000")

	run := env.RunWorkflow("abandon_parent.star", "parent_workflow", map[string]any{"child_id": childID})
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}

	// Parent has completed. The child should still run to completion on its own
	// because ParentClosePolicy=ABANDON. GetWorkflow().Get() blocks until the
	// child terminates and surfaces a non-nil error for any non-completed state.
	client := env.TemporalService.GetClient()
	if err := client.GetWorkflow(context.Background(), childID, "").Get(context.Background(), nil); err != nil {
		t.Fatalf("abandoned child %s did not complete successfully: %v", childID, err)
	}

	// Confirm the child's status is COMPLETED (not CANCELED/TERMINATED).
	desc, err := client.DescribeWorkflowExecution(context.Background(), childID, "")
	if err != nil {
		t.Fatalf("failed to describe child workflow %s: %v", childID, err)
	}
	if got := desc.GetWorkflowExecutionInfo().GetStatus(); got != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("expected child %s status COMPLETED, got %v", childID, got)
	}
}

// testParentCancellationPropagatesToChildren verifies that cancelling a parent
// sends a cancel down to its in-flight children via the shared workflow
// context. ParentClosePolicy=ABANDON only governs what happens on parent
// *close* — it does not detach the child from cancel propagation. The clean
// abandon path (parent exits without cancel) is covered by
// testChildAbandonedAfterParentExits.
func testParentCancellationPropagatesToChildren(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("cancel_child.star", `
def sleepy_child(node):
  """A child that sleeps, simulating in-flight work.

  Args:
    node: string, target node.

  Returns:
      dict: workflow result.
  """
  sleep("3s")
  return {"node": node, "done": True}

register_workflow(sleepy_child)
`),
		WithScript("cancel_parent.star", `
def parent_workflow(child_id):
  """Launch a child and await it so parent cancellation catches it mid-run.

  Args:
    child_id: string, pinned child workflow ID so the test can poll it.
  """
  handle = childworkflow.run_workflow(
      "cancel_child.star",
      "sleepy_child",
      {"node": "gpu-01"},
      workflow_id = child_id,
  )
  # Block here; test cancels the parent while we're waiting.
  handle.get()

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	childID := "cancelled-parent-child-" + time.Now().Format("20060102T150405.000000000")

	run := env.RunWorkflow("cancel_parent.star", "parent_workflow", map[string]any{"child_id": childID})

	client := env.TemporalService.GetClient()

	// Wait until the child is running its sleep timer so we know it's mid-run
	// before cancelling the parent. Tolerate "workflow not found" while the
	// parent is still in the process of dispatching the child.
	if err := waitForChildTimerStarted(context.Background(), client, childID); err != nil {
		t.Fatalf("child did not start timer before deadline: %v", err)
	}

	// Cancel the parent while the child is sleeping.
	if err := client.CancelWorkflow(context.Background(), run.GetID(), run.GetRunID()); err != nil {
		t.Fatalf("failed to cancel parent workflow: %v", err)
	}

	// Parent ends after cancel propagates (or racing child-complete). We don't
	// care about the parent's terminal status here — the child is what we're
	// verifying.
	_ = run.Get(context.Background(), nil)

	// Child's sleep was cancelled via propagation, so the child must NOT end
	// COMPLETED. Getting a non-nil error from Get() is the observable signal
	// that cancellation reached the child.
	if getErr := client.GetWorkflow(context.Background(), childID, "").Get(context.Background(), nil); getErr == nil {
		t.Fatalf("expected child %s to be canceled via parent cancel, but it completed successfully", childID)
	}
	childDesc, err := client.DescribeWorkflowExecution(context.Background(), childID, "")
	if err != nil {
		t.Fatalf("failed to describe child: %v", err)
	}
	if got := childDesc.GetWorkflowExecutionInfo().GetStatus(); got == enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("expected child %s to not be COMPLETED after parent cancel (cancellation should propagate), got COMPLETED", childID)
	}
}

// testDetachedChildSurvivesCancellation is the inverse of
// testParentCancellationPropagatesToChildren: with detached=True the child is
// launched on a disconnected workflow context, so cancellation of the parent
// must NOT propagate. The parent's handle.get() unblocks with an error (the
// parent's own ctx is cancelled) but the child continues to completion.
func testDetachedChildSurvivesCancellation(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("detached_child.star", `
def sleepy_child(node):
  """A child that sleeps so the parent can be cancelled mid-run.

  Args:
    node: string, target node.

  Returns:
      dict: workflow result.
  """
  sleep("3s")
  return {"node": node, "done": True}

register_workflow(sleepy_child)
`),
		WithScript("detached_parent.star", `
def parent_workflow(child_id):
  """Launch a child with detached=True and block; the test cancels us.

  Args:
    child_id: string, pinned child workflow ID so the test can poll it.
  """
  handle = childworkflow.run_workflow(
      "detached_child.star",
      "sleepy_child",
      {"node": "gpu-01"},
      workflow_id = child_id,
      detached = True,
  )
  handle.get()

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	childID := "detached-child-" + time.Now().Format("20060102T150405.000000000")

	run := env.RunWorkflow("detached_parent.star", "parent_workflow", map[string]any{"child_id": childID})

	client := env.TemporalService.GetClient()

	if err := waitForChildTimerStarted(context.Background(), client, childID); err != nil {
		t.Fatalf("child did not start timer before deadline: %v", err)
	}

	if err := client.CancelWorkflow(context.Background(), run.GetID(), run.GetRunID()); err != nil {
		t.Fatalf("failed to cancel parent workflow: %v", err)
	}

	// Parent ends after cancel; we don't care about its terminal status.
	_ = run.Get(context.Background(), nil)

	// Disconnected ctx means cancellation does not flow to the child, so the
	// child must run to successful completion.
	if err := client.GetWorkflow(context.Background(), childID, "").Get(context.Background(), nil); err != nil {
		t.Fatalf("expected detached child %s to complete despite parent cancel, got: %v", childID, err)
	}
	desc, err := client.DescribeWorkflowExecution(context.Background(), childID, "")
	if err != nil {
		t.Fatalf("failed to describe child: %v", err)
	}
	if got := desc.GetWorkflowExecutionInfo().GetStatus(); got != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("expected detached child %s status COMPLETED, got %v", childID, got)
	}
}

// testChildSurvivesParentTermination verifies that the default
// ParentClosePolicy=ABANDON in ExecuteChildWorkflow protects in-flight children
// when the parent is terminated via client.TerminateWorkflow. This is a
// regression guard: if someone changes the default to REQUEST_CANCEL or
// TERMINATE, the existing fire-and-forget callers (e.g. cron parents that
// dispatch long-running maintenance children) would silently break.
func testChildSurvivesParentTermination(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("terminate_child.star", `
def sleepy_child(node):
  """A child that sleeps so the parent can be terminated mid-run.

  Args:
    node: string, target node.

  Returns:
      dict: workflow result.
  """
  sleep("3s")
  return {"node": node, "done": True}

register_workflow(sleepy_child)
`),
		WithScript("terminate_parent.star", `
def parent_workflow(child_id):
  """Launch a child with the default detached=False and block on get().

  Args:
    child_id: string, pinned child workflow ID so the test can poll it.
  """
  handle = childworkflow.run_workflow(
      "terminate_child.star",
      "sleepy_child",
      {"node": "gpu-01"},
      workflow_id = child_id,
  )
  handle.get()

register_workflow(parent_workflow)
`),
		WithModuleConfig("testing", ""),
		WithMockDB(),
	)

	childID := "terminate-parent-child-" + time.Now().Format("20060102T150405.000000000")

	run := env.RunWorkflow("terminate_parent.star", "parent_workflow", map[string]any{"child_id": childID})

	client := env.TemporalService.GetClient()

	if err := waitForChildTimerStarted(context.Background(), client, childID); err != nil {
		t.Fatalf("child did not start timer before deadline: %v", err)
	}

	if err := client.TerminateWorkflow(context.Background(), run.GetID(), run.GetRunID(), "test termination"); err != nil {
		t.Fatalf("failed to terminate parent workflow: %v", err)
	}

	// Parent ends after termination; we don't care about its terminal status.
	_ = run.Get(context.Background(), nil)

	// ABANDON close policy means child must complete despite parent termination.
	if err := client.GetWorkflow(context.Background(), childID, "").Get(context.Background(), nil); err != nil {
		t.Fatalf("expected child %s to complete after parent termination (ABANDON policy), got: %v", childID, err)
	}
	desc, err := client.DescribeWorkflowExecution(context.Background(), childID, "")
	if err != nil {
		t.Fatalf("failed to describe child: %v", err)
	}
	if got := desc.GetWorkflowExecutionInfo().GetStatus(); got != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("expected child %s status COMPLETED after parent termination, got %v (default ParentClosePolicy may have regressed away from ABANDON)", childID, got)
	}
}

func testParentClosePolicies(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("policy_child.star", `
def child():
  sleep("1h")

register_workflow(child)
`),
		WithScript("policy_parent.star", `
POLICIES = {
  "TERMINATE": childworkflow.ParentClosePolicy.TERMINATE,
  "REQUEST_CANCEL": childworkflow.ParentClosePolicy.REQUEST_CANCEL,
}

def parent(child_id, policy, action):
  """Launch a child with a parent-close policy.

  Args:
    child_id: string, child workflow ID.
    policy: string, policy name.
    action: string, how the test closes the parent.
  """
  childworkflow.run_workflow(
      "policy_child.star", "child", {}, workflow_id=child_id,
      detached=True, parent_close_policy=POLICIES[policy],
  )
  if action != "complete":
    # Let the parent observe cancellation independently of its detached child.
    sleep("1h")

register_workflow(parent)
`),
		WithMockDB(),
	)
	client := env.TemporalService.GetClient()
	for _, policy := range []struct {
		name   string
		status enums.WorkflowExecutionStatus
	}{
		{"TERMINATE", enums.WORKFLOW_EXECUTION_STATUS_TERMINATED},
		{"REQUEST_CANCEL", enums.WORKFLOW_EXECUTION_STATUS_CANCELED},
	} {
		for _, action := range []string{"complete", "cancel", "terminate"} {
			t.Run(policy.name+"/"+action, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				childID := fmt.Sprintf("policy-%s-%s-%d", policy.name, action, time.Now().UnixNano())
				run := env.RunWorkflow("policy_parent.star", "parent", map[string]any{"child_id": childID, "policy": policy.name, "action": action})
				if action != "complete" {
					if err := waitForChildTimerStarted(ctx, client, childID); err != nil {
						t.Fatal(err)
					}
				}
				switch action {
				case "cancel":
					if err := client.CancelWorkflow(ctx, run.GetID(), run.GetRunID()); err != nil {
						t.Fatal(err)
					}
				case "terminate":
					if err := client.TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "test parent-close policy"); err != nil {
						t.Fatal(err)
					}
				}
				if err := run.Get(ctx, nil); action == "complete" && err != nil {
					t.Fatalf("parent did not complete: %v", err)
				}
				if err := client.GetWorkflow(ctx, childID, "").Get(ctx, nil); err == nil {
					t.Fatal("child completed despite its parent-close policy")
				}
				description, err := client.DescribeWorkflowExecution(ctx, childID, "")
				if err != nil {
					t.Fatal(err)
				}
				if got := description.GetWorkflowExecutionInfo().GetStatus(); got != policy.status {
					t.Fatalf("child status = %v, want %v", got, policy.status)
				}
			})
		}
	}
}

func testUnsupportedParentClosePolicies(t *testing.T) {
	env := NewTestEnvironment(t,
		WithScript("fallback_policy.star", `
def child():
  """Complete the child workflow.

  Returns:
    string: completion marker.
  """
  return "done"

def parent(policy):
  """Launch a child with an unsupported policy.

  Args:
    policy: int, unsupported policy.
  """
  childworkflow.run_workflow("fallback_policy.star", "child", {}, parent_close_policy=policy)

register_workflow(child)
register_workflow(parent)
`),
		WithMockDB(),
	)
	client := env.TemporalService.GetClient()
	for _, policy := range []int64{-1, 0, 42, 1<<32 + 1} {
		t.Run(fmt.Sprint(policy), func(t *testing.T) {
			run := env.RunWorkflow("fallback_policy.star", "parent", map[string]any{"policy": policy})
			if err := run.Get(t.Context(), nil); err != nil {
				t.Fatalf("parent failed: %v", err)
			}
			history := client.GetWorkflowHistory(t.Context(), run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for history.HasNext() {
				event, err := history.Next()
				if err != nil {
					t.Fatal(err)
				}
				if attrs := event.GetStartChildWorkflowExecutionInitiatedEventAttributes(); attrs != nil {
					if got := attrs.GetParentClosePolicy(); got != enums.PARENT_CLOSE_POLICY_ABANDON {
						t.Fatalf("parent-close policy = %v, want ABANDON", got)
					}
					return
				}
			}
			t.Fatal("child workflow was not launched")
		})
	}
}

// waitForChildTimerStarted polls for a TIMER_STARTED event on the child
// workflow, tolerating the window where the child has been dispatched but is
// not yet registered in Temporal's history API. Cannot reuse
// temporaltest.WaitForTimerStarted because it errors on "workflow not found".
func waitForChildTimerStarted(ctx context.Context, tc tclient.Client, childID string) error {
	start := time.Now()
	for {
		iter := tc.GetWorkflowHistory(ctx, childID, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		foundTimer := false
		sawNotFound := false
		for iter.HasNext() {
			event, err := iter.Next()
			if err != nil {
				// Child workflow isn't registered yet; retry until deadline.
				sawNotFound = true
				break
			}
			if event.GetEventType() == enums.EVENT_TYPE_TIMER_STARTED {
				foundTimer = true
				break
			}
		}
		if foundTimer {
			return nil
		}
		if time.Since(start) > 10*time.Second {
			if sawNotFound {
				return fmt.Errorf("child %s never registered in Temporal within 10 seconds", childID)
			}
			return fmt.Errorf("child %s did not start timer within 10 seconds", childID)
		}
	}
}
