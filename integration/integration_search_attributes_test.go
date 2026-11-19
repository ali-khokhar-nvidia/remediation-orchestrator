// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	workflowSearchAttributeActivityProducerWorkflow = "workflow-search-attributes-activity-producer"
	workflowSearchAttributeChildProducerWorkflow    = "workflow-search-attributes-child-producer"
)

type workflowSearchAttributeProducerArgs struct {
	ScriptName   string
	WorkflowName string
	WorkflowID   string
}

func TestWorkflowSearchAttributes_DirectExecution(t *testing.T) {
	t.Parallel()

	scriptName := "workflow_search_attributes.star"
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript(scriptName, `
def main():
	"""Run the workflow.

	Returns:
	    string: workflow result.
	"""
	return "ok"

register_workflow(main)
`),
	)

	workflowRun, err := env.Maestro.ExecuteWorkflow(t.Context(), core.WorkflowExecutionRequest{
		TaskQueue:    core.ScriptWorkflowName,
		ScriptName:   scriptName,
		WorkflowName: "main",
		WorkflowID:   "workflow-search-attributes-direct",
		Args:         map[string]any{},
		Options: []core.ExecuteWorkflowOption{
			core.WithClusterID("test-cluster"),
			core.WithHostname("host-01"),
			core.WithCreatedBy("user@example.com"),
		},
	})
	if err != nil {
		t.Fatalf("failed to execute workflow: %v", err)
	}

	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	RequireKeywordSearchAttributes(t, DescribeWorkflowExecution(t, env, workflowRun), map[string]string{
		"ScriptWorkflowName": scriptName + "/main",
		"ClusterID":          "test-cluster",
		"Hostname":           "host-01",
		"CreatedBy":          "user@example.com",
		"TenantUUID":         tenant.DefaultTenantUUID.String(),
	})
}

func TestWorkflowSearchAttributes_DirectExecutionNonDefaultTenant(t *testing.T) {
	scriptName := "workflow_search_attributes_direct_tenant.star"
	env := NewTestEnvironment(t, WithMockDB(), WithDynamicModuleLoading())

	tenantID := "workflow-search-attributes-direct"
	tenantUUID := env.CreateTestTenant(tenantID)
	if err := env.AddScriptWithTenant(scriptName, `
def main():
	"""Run the workflow.

	Returns:
	    string: workflow result.
	"""
	return "ok"

register_workflow(main)
`, tenantUUID.String()); err != nil {
		t.Fatalf("failed to add tenant script: %v", err)
	}

	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenantID)
	workflowRun, err := env.Maestro.ExecuteWorkflow(ctx, core.WorkflowExecutionRequest{
		TaskQueue:    env.TemporalWorker.TaskQueue(),
		ScriptName:   scriptName,
		WorkflowName: "main",
		WorkflowID:   "workflow-search-attributes-direct-tenant-" + uuid.NewString(),
		Args:         map[string]any{},
	})
	if err != nil {
		t.Fatalf("failed to execute workflow: %v", err)
	}
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	RequireKeywordSearchAttributes(t, DescribeWorkflowExecution(t, env, workflowRun), map[string]string{
		"ScriptWorkflowName": scriptName + "/main",
		"TenantUUID":         tenantUUID.String(),
	})
}

func TestWorkflowSearchAttributes_ActivityExecutionNonDefaultTenant(t *testing.T) {
	scriptName := "workflow_search_attributes_activity_tenant.star"
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithDynamicModuleLoading(),
		func(env *TestEnvironment) {
			env.Config.SetupEnvBeforeWorkerStartHook = func(env *TestEnvironment) error {
				taskQueue := env.TemporalWorker.TaskQueue()
				env.TemporalWorker.RegisterWorkflow(workflowSearchAttributeActivityProducerWorkflow, func(ctx workflow.Context, args workflowSearchAttributeProducerArgs) error {
					_, _, err := env.Maestro.ExecuteWorkflowFromWorkflow(ctx, core.WorkflowExecutionRequest{
						TaskQueue:    taskQueue,
						ScriptName:   args.ScriptName,
						WorkflowName: args.WorkflowName,
						WorkflowID:   args.WorkflowID,
						Args:         map[string]any{},
					})
					return err
				})
				return nil
			}
		},
	)

	tenantID := "workflow-search-attributes-activity"
	tenantUUID := env.CreateTestTenant(tenantID)
	if err := env.AddScriptWithTenant(scriptName, `
def main():
	"""Run the workflow.

	Returns:
	    string: workflow result.
	"""
	return "ok"

register_workflow(main)
`, tenantUUID.String()); err != nil {
		t.Fatalf("failed to add tenant script: %v", err)
	}

	startCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	startCtx = tenantcontext.WithTenantIDInContext(startCtx, tenantID)
	launchedWorkflowID := "workflow-search-attributes-activity-tenant-" + uuid.NewString()
	physicalWorkflowID, err := env.TenantWorkflowExecutor.ResolveID(startCtx, workflowexec.LogicalID(launchedWorkflowID))
	if err != nil {
		t.Fatalf("failed to resolve launched workflow ID: %v", err)
	}
	parentRun, err := env.TemporalService.GetClient().ExecuteWorkflow(
		startCtx,
		client.StartWorkflowOptions{
			ID:        "workflow-search-attributes-activity-parent-" + uuid.NewString(),
			TaskQueue: env.TemporalWorker.TaskQueue(),
		},
		workflowSearchAttributeActivityProducerWorkflow,
		workflowSearchAttributeProducerArgs{
			ScriptName:   scriptName,
			WorkflowName: "main",
			WorkflowID:   launchedWorkflowID,
		},
	)
	if err != nil {
		t.Fatalf("failed to execute parent workflow: %v", err)
	}
	if err := parentRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("parent workflow failed: %v", err)
	}
	if err := env.TemporalService.GetClient().GetWorkflow(t.Context(), physicalWorkflowID, "").Get(t.Context(), nil); err != nil {
		t.Fatalf("launched workflow failed: %v", err)
	}

	RequireKeywordSearchAttributes(t, describeWorkflowRun(t, env, physicalWorkflowID, ""), map[string]string{
		"ScriptWorkflowName": scriptName + "/main",
		"TenantUUID":         tenantUUID.String(),
	})
}

func TestWorkflowSearchAttributes_ChildExecutionNonDefaultTenant(t *testing.T) {
	const tenantID = "workflow-search-attributes-child"
	scriptName := "workflow_search_attributes_child_tenant.star"
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithDynamicModuleLoading(),
		func(env *TestEnvironment) {
			env.Config.SetupEnvBeforeWorkerStartHook = func(env *TestEnvironment) error {
				taskQueue := env.TemporalWorker.TaskQueue()
				env.TemporalWorker.RegisterWorkflow(workflowSearchAttributeChildProducerWorkflow, func(ctx workflow.Context, args workflowSearchAttributeProducerArgs) (string, error) {
					child, err := env.Maestro.ExecuteChildWorkflow(ctx, core.WorkflowExecutionRequest{
						TaskQueue:    taskQueue,
						ScriptName:   args.ScriptName,
						WorkflowName: args.WorkflowName,
						WorkflowID:   args.WorkflowID,
						Args:         map[string]any{},
						Options:      []core.ExecuteWorkflowOption{core.WithGlobalDedupe()},
					})
					if err != nil {
						return "", err
					}
					if err := child.Future.Get(ctx, nil); err != nil {
						return "", err
					}
					return child.WorkflowID, nil
				})
				return nil
			}
		},
	)

	tenantUUID := env.CreateTestTenant(tenantID)
	if err := env.AddScriptWithTenant(scriptName, `
def child():
	"""Run the workflow.

	Returns:
	    string: workflow result.
	"""
	return "ok"

register_workflow(child)
`, tenantUUID.String()); err != nil {
		t.Fatalf("failed to add tenant script: %v", err)
	}

	startCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	startCtx = tenantcontext.WithTenantIDInContext(startCtx, tenantID)
	childWorkflowID := "workflow-search-attributes-child-tenant-" + uuid.NewString()
	startParent := func() client.WorkflowRun {
		t.Helper()
		parentRun, startErr := env.TemporalService.GetClient().ExecuteWorkflow(
			startCtx,
			client.StartWorkflowOptions{
				ID:        "workflow-search-attributes-child-parent-" + uuid.NewString(),
				TaskQueue: env.TemporalWorker.TaskQueue(),
			},
			workflowSearchAttributeChildProducerWorkflow,
			workflowSearchAttributeProducerArgs{
				ScriptName:   scriptName,
				WorkflowName: "child",
				WorkflowID:   childWorkflowID,
			},
		)
		if startErr != nil {
			t.Fatalf("failed to execute parent workflow: %v", startErr)
		}
		return parentRun
	}

	parentRun := startParent()
	var physicalChildWorkflowID string
	if runErr := parentRun.Get(t.Context(), &physicalChildWorkflowID); runErr != nil {
		t.Fatalf("parent workflow failed: %v", runErr)
	}

	RequireKeywordSearchAttributes(t, describeWorkflowRun(t, env, physicalChildWorkflowID, ""), map[string]string{
		"ScriptWorkflowName": scriptName + "/child",
		"TenantUUID":         tenantUUID.String(),
	})

	duplicateErr := startParent().Get(t.Context(), nil)
	if duplicateErr == nil {
		t.Fatal("duplicate parent workflow succeeded, want global dedupe error")
	}
	var applicationErr *temporal.ApplicationError
	if !errors.As(duplicateErr, &applicationErr) || applicationErr.Type() != "WorkflowAlreadyExists" {
		t.Fatalf("duplicate parent workflow error = %v, want WorkflowAlreadyExists", duplicateErr)
	}
}

func TestWorkflowSearchAttributes_CreatedByUsesPropagatedIdentity(t *testing.T) {
	t.Parallel()

	scriptName := "workflow_search_attributes_identity.star"
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript(scriptName, `
def main():
	"""Run the workflow.

	Returns:
	    string: workflow result.
	"""
	return "ok"

register_workflow(main)
`),
	)

	ctx := identity.WithIdentity(t.Context(), identity.ForUser("actor@example.com", "session-1"))
	workflowRun, err := env.Maestro.ExecuteWorkflow(ctx, core.WorkflowExecutionRequest{
		TaskQueue:    core.ScriptWorkflowName,
		ScriptName:   scriptName,
		WorkflowName: "main",
		WorkflowID:   "workflow-search-attributes-identity",
		Args:         map[string]any{},
		Options: []core.ExecuteWorkflowOption{
			core.WithCreatedBy("fallback@example.com"),
		},
	})
	if err != nil {
		t.Fatalf("failed to execute workflow: %v", err)
	}

	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	RequireKeywordSearchAttributes(t, DescribeWorkflowExecution(t, env, workflowRun), map[string]string{
		"ScriptWorkflowName": scriptName + "/main",
		"CreatedBy":          "actor@example.com",
		"TenantUUID":         tenant.DefaultTenantUUID.String(),
	})
}

func TestWorkflowSearchAttributes_CreatedByAbsentWhenNotProvided(t *testing.T) {
	t.Parallel()

	scriptName := "workflow_search_attributes_no_creator.star"
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript(scriptName, `
def main():
	"""Run the workflow.

	Returns:
	    string: workflow result.
	"""
	return "ok"

register_workflow(main)
`),
	)

	workflowRun, err := env.Maestro.ExecuteWorkflow(t.Context(), core.WorkflowExecutionRequest{
		TaskQueue:    core.ScriptWorkflowName,
		ScriptName:   scriptName,
		WorkflowName: "main",
		WorkflowID:   "workflow-search-attributes-no-creator",
		Args:         map[string]any{},
	})
	if err != nil {
		t.Fatalf("failed to execute workflow: %v", err)
	}

	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	desc := DescribeWorkflowExecution(t, env, workflowRun)
	RequireKeywordSearchAttributes(t, desc, map[string]string{
		"ScriptWorkflowName": scriptName + "/main",
		"TenantUUID":         tenant.DefaultTenantUUID.String(),
	})
	requireKeywordSearchAttributeAbsent(t, desc, "CreatedBy")
}

func TestWorkflowSearchAttributes_CreatedByPresentOnHTTPEntrypoint(t *testing.T) {
	t.Parallel()

	scriptName := "workflow_search_attributes_http.star"
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript(scriptName, `
def main():
	"""Run the workflow.

	Returns:
	    string: workflow result.
	"""
	return "ok"

register_workflow(main)
`),
	)

	workflowRun := env.RunWorkflow(scriptName, "main", nil)
	if workflowRun == nil {
		t.Fatal("workflow was rejected")
	}

	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	desc := DescribeWorkflowExecution(t, env, workflowRun)
	RequireKeywordSearchAttributes(t, desc, map[string]string{
		"ScriptWorkflowName": scriptName + "/main",
		"CreatedBy":          store.DefaultUser,
		"TenantUUID":         tenant.DefaultTenantUUID.String(),
	})
}
