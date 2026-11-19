// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func TestSelectCancellation(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", "register_memory_file_source = true"),
		WithScript("select_cancellation.star", `
def hold(source):
    """Wait for a timer and return its marker.

    Args:
        source: string, timer event source to use.

    Returns:
        dict: marker returned when the timer expires.
    """
    timer = patterns.deadline("1800s") if source == "deadline" else patterns.timeout("1800s")
    return patterns.select("hold", {timer: lambda p: {"marker": "expired"}})

def on_cancel(source):
    """Record cancellation cleanup.

    Args:
        source: string, timer event source to use.

    Returns:
        string: cleanup confirmation.
    """
    return "cleanup completed"

def hold_with_cleanup(source):
    """Wait for a timer with cancellation cleanup.

    Args:
        source: string, timer event source to use.

    Returns:
        dict: marker returned when the timer expires.
    """
    return hold(source)

register_workflow(hold)
register_workflow(hold_with_cleanup, on_cancel=on_cancel)
`))
	c := env.TemporalService.GetClient()
	for _, source := range []string{"deadline", "timeout"} {
		for _, function := range []string{"hold", "hold_with_cleanup"} {
			t.Run(source+"/"+function, func(t *testing.T) {
				run := env.RunWorkflow("select_cancellation.star", function, map[string]any{
					"source": source,
				})
				if err := temporaltest.WaitForTimerStarted(t.Context(), c, run); err != nil {
					t.Fatalf("workflow did not reach timer: %v", err)
				}
				if err := c.CancelWorkflow(t.Context(), run.GetID(), run.GetRunID()); err != nil {
					t.Fatal(err)
				}
				if err := run.Get(t.Context(), nil); !temporal.IsCanceledError(err) {
					t.Fatalf("workflow error = %v, want cancellation", err)
				}
				description, err := c.DescribeWorkflowExecution(t.Context(), run.GetID(), run.GetRunID())
				if err != nil {
					t.Fatal(err)
				}
				if status := description.WorkflowExecutionInfo.Status; status != enums.WORKFLOW_EXECUTION_STATUS_CANCELED {
					t.Fatalf("workflow status = %v, want CANCELED", status)
				}
				if _, err := c.QueryWorkflow(t.Context(), run.GetID(), run.GetRunID(), function+":"+scriptrt.WorkFlowQueryName); err == nil {
					t.Fatal("canceled workflow published a successful timer result")
				}
				if function == "hold_with_cleanup" {
					encoded, err := c.QueryWorkflow(t.Context(), run.GetID(), run.GetRunID(), "on_cancel:"+scriptrt.WorkFlowQueryName)
					if err != nil {
						t.Fatalf("query cancellation handler: %v", err)
					}
					var result string
					if err := encoded.Get(&result); err != nil {
						t.Fatal(err)
					}
					if result != "cleanup completed" {
						t.Fatalf("cancellation handler result = %q", result)
					}
				}
			})
		}
	}
}
