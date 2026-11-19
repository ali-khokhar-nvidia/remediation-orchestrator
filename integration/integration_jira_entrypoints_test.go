// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"testing"

	"go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/jirasim"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func makeJiraEntrypointsEnv(t *testing.T, opts ...TestOption) *TestEnvironment {
	t.Helper()

	simTest, err := jirasim.NewJiraSimulator("test")
	if err != nil {
		t.Fatalf("Failed to create test simulator: %v", err)
	}

	return NewTestEnvironment(t,
		append([]TestOption{
			WithModuleConfig("testing", "register_memory_file_source = true"),
			WithModuleConfig("signalstore", ""),
			WithSimulator("jirasim_test", simTest),
		}, opts...)...,
	)
}

func TestJira_OnRequestQuery(t *testing.T) {
	t.Parallel()

	script := `
def on_request_query_callback(work_item):
	"""Callback invoked for each work item matching the JQL query.

	Args:
		work_item: jira.WorkItem, the matching work item.
	"""
	print("work_item.key: %s" % work_item.key)
	print("work_item.id: %s" % work_item.id)

def seed_issue():
	"""Create an issue in project TEST so the poller has something to match.

	Returns:
	    any: workflow result.
	"""
	conn = jira.open("test")
	return conn.workitem("", create = [
		messaging.field("project", "TEST"),
		messaging.field("issuetype", "Bug"),
		messaging.field("summary", "issue for on_request_query test"),
	])
register_workflow(seed_issue)

conn = jira.open("test")
wf = register_workflow(on_request_query_callback)
conn.start_workflow_when("on_request_query_test", wf, "issuetype = Bug")
conn.start_workflow_when("on_request_query_test_nomatch", wf, "issuetype = NotAnIssueTypeThatExists")
`
	scriptName := "test_jira_on_request_query.star"

	env := makeJiraEntrypointsEnv(t, WithScript(scriptName, script))

	// Seed an issue in the simulator so the JQL "project = TEST" returns it
	seedRun := env.RunWorkflow(scriptName, "seed_issue", nil)
	if err := seedRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("seed_issue workflow failed: %v", err)
	}
	t.Logf("seed_issue workflow completed with ID: %v", seedRun.GetID())

	// Trigger the jira request query poller schedule
	scheduleID := fmt.Sprintf("schedule_%s/%s_poller", "jira", scriptrt.EntrypointTypeOnJiraRequestQuery)
	scheduled := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err := scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleID, err)
	}

	// Callback workflow should have been launched for TEST-1 (the seeded issue)
	wfID := "jira-request-query-on_request_query_test-TEST-1"
	wfRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), wfID, "")
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get on_request_query callback workflow result: %v", err)
	}
	requireKeywordSearchAttributeAbsent(t, DescribeWorkflowExecution(t, env, wfRun), "Hostname")

	executions, err := env.TemporalService.GetClient().ListWorkflow(t.Context(), &workflowservice.ListWorkflowExecutionsRequest{
		Query: fmt.Sprintf("WorkflowId = '%s'", wfID),
	})
	if err != nil {
		t.Fatalf("failed to list workflow executions: %v", err)
	}
	if len(executions.Executions) != 1 {
		t.Fatalf("expected 1 workflow execution for %s, got %d", wfID, len(executions.Executions))
	}

	// We should not have any executions for the nomatch workflow
	nomatchWfID := "jira-request-query-on_request_query_test_nomatch-TEST-1"
	nomatchExecutions, err := env.TemporalService.GetClient().ListWorkflow(t.Context(), &workflowservice.ListWorkflowExecutionsRequest{
		Query: fmt.Sprintf("WorkflowId = '%s'", nomatchWfID),
	})
	if err != nil {
		t.Fatalf("failed to list workflow executions: %v", err)
	}
	if len(nomatchExecutions.Executions) != 0 {
		t.Fatalf("expected no workflow execution for %s, got %d", nomatchWfID, len(nomatchExecutions.Executions))
	}
}
