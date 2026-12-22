// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptnoderegistrypopulator

import (
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestSetNodeRegistryPopulatorInMetadataValidationSession(t *testing.T) {
	registered := 0
	module, err := NewModule(
		&ModuleConfig{},
		"",
		nil,
		nil,
		nil,
		func(
			_ *scriptrt.Session,
			_ *scriptrt.Workflow,
			name string,
			entrypointType scriptrt.EntrypointType,
			_ map[string]any,
			opts map[string]any,
		) error {
			registered++
			if name != "populate_noderegistry" {
				t.Errorf("entrypoint name = %q, want populate_noderegistry", name)
			}
			if entrypointType != EntrypointTypeScriptNodeRegistryPopulator {
				t.Errorf("entrypoint type = %q, want %q", entrypointType, EntrypointTypeScriptNodeRegistryPopulator)
			}
			if got := opts[OptKeyDataSource]; got != "BCM" {
				t.Errorf("data source = %v, want BCM", got)
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}

	runtime, err := scriptrt.NewRuntimeWithModules(
		slogt.New(t),
		scriptrt.NewModules(
			scriptrt.WithModule("scriptnoderegistrypopulator", module),
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = runtime.LoadScript(
		&scriptrt.Script{Name: "script_noderegistry_populator.star", Contents: `
def populate_noderegistry():
    """Populate the node registry.

    Returns:
        list: nodes to register.
    """
    return []

workflow = register_workflow(populate_noderegistry)
scriptnoderegistrypopulator.set_noderegistry_populator("populate_noderegistry", workflow, data_source = "BCM")
`},
		scriptrt.WithMetadataValidationSession(),
	)
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	if registered != 1 {
		t.Fatalf("registered entrypoints = %d, want 1", registered)
	}
}

func TestGetAllNodesPassesLogicalIDAndQueriesPhysicalID(t *testing.T) {
	t.Parallel()

	const (
		populatorWorkflow = "populate_noderegistry"
		childWorkflow     = "test_child_workflow"
	)

	tests := []struct {
		tenantID   string
		tenantUUID string
	}{
		{tenantID: "oci-hsg", tenantUUID: "fca2b581-02fc-40e1-b2df-711cd11a3044"},
		{tenantID: "oci-other", tenantUUID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"},
	}

	seenWorkflowIDs := map[string]string{}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.tenantID, func(t *testing.T) {
			expectedLogicalID := "scriptnoderegistrypopulator-" + populatorWorkflow
			expectedPhysicalID := tenant.ScopedID(
				tc.tenantID,
				tc.tenantUUID,
				expectedLogicalID,
			)
			got := executeGetAllNodes(t, tc.tenantID, tc.tenantUUID, populatorWorkflow, childWorkflow)
			if got.childWorkflowID != expectedLogicalID {
				t.Fatalf("child workflowID = %q, want logical ID %q", got.childWorkflowID, expectedLogicalID)
			}
			if got.queryWorkflowID != expectedPhysicalID {
				t.Fatalf("query workflowID = %q, want physical ID %q", got.queryWorkflowID, expectedPhysicalID)
			}
			if got.workflowName != populatorWorkflow {
				t.Fatalf("child workflowName = %q, want %q", got.workflowName, populatorWorkflow)
			}

			if previousTenantID, ok := seenWorkflowIDs[got.queryWorkflowID]; ok {
				t.Fatalf("tenant %q and tenant %q produced the same query workflowID %q", previousTenantID, tc.tenantID, got.queryWorkflowID)
			}
			seenWorkflowIDs[got.queryWorkflowID] = tc.tenantID
		})
	}
}

type getAllNodesResult struct {
	childWorkflowID string
	queryWorkflowID string
	workflowName    string
}

func executeGetAllNodes(t *testing.T, tenantID, tenantUUID, populatorWorkflow, childWorkflow string) getAllNodesResult {
	t.Helper()

	var capturedReq core.WorkflowExecutionRequest
	var capturedQueryWorkflowID string

	mod, err := NewModule(
		&ModuleConfig{},
		"test-task-queue",
		func(ctx workflow.Context, req core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error) {
			capturedReq = req
			return &core.ChildWorkflowResult{
				WorkflowID: tenant.ScopedID(tenantID, tenantUUID, req.WorkflowID),
				RunID:      "run-id",
				Future:     workflow.ExecuteChildWorkflow(ctx, childWorkflow),
			}, nil
		},
		func(ctx workflow.Context, workflowID, runID, workflowName, queryName string, failOnUnknownQueryError bool) (any, error) {
			capturedQueryWorkflowID = workflowID
			return []*noderegistry.DatacenterNode{{DatacenterNodeID: "node-1"}}, nil
		},
		func(ctx workflow.Context, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
			return []*scriptrt.Entrypoint{
				scriptrt.NewTestEntrypoint(populatorWorkflow, EntrypointTypeScriptNodeRegistryPopulator, uuid.New(), "populator.star"),
			}, nil
		},
		func(
			*scriptrt.Session,
			*scriptrt.Workflow,
			string,
			scriptrt.EntrypointType,
			map[string]any,
			map[string]any,
		) error {
			return nil
		},
	)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{
		ID:        tenant.ScopedID(tenantID, tenantUUID, "schedule_populate_node_registry"),
		TaskQueue: "test-task-queue",
	})
	env.RegisterWorkflowWithOptions(
		func(ctx workflow.Context) error { return nil },
		workflow.RegisterOptions{Name: childWorkflow},
	)
	env.ExecuteWorkflow(func(ctx workflow.Context) ([]*noderegistry.DatacenterNode, error) {
		ctx = tenantcontext.WithTenantUUID(ctx, tenantUUID)
		ctx = tenantcontext.WithTenantID(ctx, tenantID)
		ctx = tenant.WithWorkflowTenantInfo(ctx, tenant.WorkflowTenantInfo{TenantID: tenantID})
		return mod.GetAllNodes(ctx)
	})

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	var nodes []*noderegistry.DatacenterNode
	if err := env.GetWorkflowResult(&nodes); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}
	if len(nodes) != 1 || nodes[0].DatacenterNodeID != "node-1" {
		t.Fatalf("nodes = %#v, want one node with ID node-1", nodes)
	}
	return getAllNodesResult{
		childWorkflowID: capturedReq.WorkflowID,
		queryWorkflowID: capturedQueryWorkflowID,
		workflowName:    capturedReq.WorkflowName,
	}
}
