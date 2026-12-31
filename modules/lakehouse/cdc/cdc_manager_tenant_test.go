// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cdc

import (
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// The manager dispatches its stager/applier children and cancels them by ID
// from inside its own workflow. These tests pin the two properties that make
// that safe:
//
//   - multitenant: the children carry the manager's tenant in their physical
//     IDs and inherit its tenant context, so tenants cannot share or cancel
//     each other's consumers, and a manager without a tenant fails closed;
//   - single-tenant: the tenant-executor dispatch issues the SAME child command
//     as the unscoped dispatch it replaces — raw ID, no tenant search
//     attributes, no newly propagated tenant — because single-tenant
//     deployments have eternal managers in flight that must replay
//     deterministically across the change.

// cdcConsumers are the manager's two children by workflow name and logical ID.
var cdcConsumers = []struct{ name, id string }{
	{CDCStagerWorkflowName, cdcStagerWorkflowID},
	{CDCApplierWorkflowName, cdcApplierWorkflowID},
}

// childObservation is what a consumer child can see of how it was started.
type childObservation struct {
	WorkflowID       string
	ParentWorkflowID string
	SearchAttributes int    // indexed search-attribute fields on the child
	TenantUUID       string // tenant propagated through the workflow header
	TenantID         string
}

// observeChild stands in for the consumer workflows: the tests observe how the
// manager STARTS them, not what they do.
func observeChild(ctx workflow.Context) (*childObservation, error) {
	info := workflow.GetInfo(ctx)
	obs := &childObservation{
		WorkflowID:       info.WorkflowExecution.ID,
		SearchAttributes: workflow.GetTypedSearchAttributes(ctx).Size(),
		TenantUUID:       tenantcontext.FromWorkflowContext(ctx),
		TenantID:         tenantcontext.TenantIDFromWorkflowContext(ctx),
	}
	if info.ParentWorkflowExecution != nil {
		obs.ParentWorkflowID = info.ParentWorkflowExecution.ID
	}
	return obs, nil
}

// consumerDispatch starts one consumer child from a parent workflow context.
type consumerDispatch func(ctx workflow.Context, name, id string) (workflow.ChildWorkflowFuture, error)

// legacyUnscopedDispatch is the child dispatch the manager used before its
// consumers were tenant-scoped, kept as the reference command shape that
// in-flight single-tenant managers were started with.
func legacyUnscopedDispatch(ctx workflow.Context, name, id string) (workflow.ChildWorkflowFuture, error) {
	return workflowexec.Global().ExecuteChild(ctx, workflowexec.GlobalChildRequest{
		ID:      id,
		Options: cdcChildWorkflowOptions(),
	}, name)
}

func newConsumerTestEnv(t *testing.T) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetContextPropagators([]workflow.ContextPropagator{tenantcontext.NewPropagator()})
	env.RegisterWorkflowWithOptions(observeChild, workflow.RegisterOptions{Name: CDCStagerWorkflowName})
	env.RegisterWorkflowWithOptions(observeChild, workflow.RegisterOptions{Name: CDCApplierWorkflowName})
	return env
}

func withWorkflowTenant(tenantID, tenantUUID string) func(workflow.Context) workflow.Context {
	return func(ctx workflow.Context) workflow.Context {
		ctx = tenantcontext.WithTenantUUID(ctx, tenantUUID)
		return tenantcontext.WithTenantID(ctx, tenantID)
	}
}

// runConsumerDispatch runs a parent workflow that dispatches one consumer the
// way the manager does (disconnected context, ABANDON child, wait for the
// child to be started) and returns what the child observed. A dispatch error
// is returned as the second value; any other failure fails the test.
func runConsumerDispatch(t *testing.T, name, id string, withTenant func(workflow.Context) workflow.Context, dispatch consumerDispatch) (childObservation, string) {
	t.Helper()
	env := newConsumerTestEnv(t)
	type parentResult struct {
		Child       *childObservation
		DispatchErr string
	}
	parent := func(ctx workflow.Context) (*parentResult, error) {
		if withTenant != nil {
			ctx = withTenant(ctx)
		}
		dctx, _ := workflow.NewDisconnectedContext(ctx)
		future, err := dispatch(dctx, name, id)
		if err != nil {
			return &parentResult{DispatchErr: err.Error()}, nil
		}
		if err := future.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
			return nil, err
		}
		var obs childObservation
		if err := future.Get(ctx, &obs); err != nil {
			return nil, err
		}
		return &parentResult{Child: &obs}, nil
	}
	env.ExecuteWorkflow(parent)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("%s: parent workflow failed: %v", name, err)
	}
	var got parentResult
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatalf("%s: get parent result: %v", name, err)
	}
	if got.Child == nil {
		return childObservation{}, got.DispatchErr
	}
	return *got.Child, ""
}

// TestCDCStartConsumerSingleTenantMatchesUnscopedDispatch is the replay-safety
// proof for single-tenant deployments: the tenant-executor dispatch and the
// unscoped dispatch it replaces must produce a child that observes exactly the
// same start — same raw ID, no search attributes, no newly propagated tenant —
// both for a legacy parent with no tenant in its context and for a parent that
// the control surface started with the default tenant propagated.
func TestCDCStartConsumerSingleTenantMatchesUnscopedDispatch(t *testing.T) {
	mod := &Service{tenantExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle)}
	parents := []struct {
		name       string
		withTenant func(workflow.Context) workflow.Context
	}{
		{"no tenant in parent context", nil},
		{"default tenant in parent context", withWorkflowTenant(tenant.DefaultTenantID, tenant.DefaultTenantUUID.String())},
	}
	for _, p := range parents {
		for _, c := range cdcConsumers {
			legacy, legacyErr := runConsumerDispatch(t, c.name, c.id, p.withTenant, legacyUnscopedDispatch)
			if legacyErr != "" {
				t.Fatalf("%s / %s: reference unscoped dispatch failed: %s", p.name, c.name, legacyErr)
			}
			scoped, scopedErr := runConsumerDispatch(t, c.name, c.id, p.withTenant, mod.cdcStartConsumer)
			if scopedErr != "" {
				t.Fatalf("%s / %s: single-tenant dispatch failed: %s", p.name, c.name, scopedErr)
			}
			if scoped != legacy {
				t.Errorf("%s / %s: single-tenant dispatch observed %+v, unscoped dispatch observed %+v — the child command must be identical",
					p.name, c.name, scoped, legacy)
			}
			if legacy.WorkflowID != c.id {
				t.Errorf("%s / %s: child workflow id = %q, want raw %q", p.name, c.name, legacy.WorkflowID, c.id)
			}
			if legacy.SearchAttributes != 0 {
				t.Errorf("%s / %s: child has %d search attributes, want none in single-tenant mode", p.name, c.name, legacy.SearchAttributes)
			}
		}
	}
}

func TestCDCStartConsumerMultitenantScopesChildPerTenant(t *testing.T) {
	mod := &Service{tenantExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeMulti)}
	tenants := []struct{ id, uuid string }{
		{testTenantID, testTenantUUID},
		{otherTenantID, otherTenantUUID},
	}
	owner := map[string]string{}
	for _, tn := range tenants {
		for _, c := range cdcConsumers {
			got, dispatchErr := runConsumerDispatch(t, c.name, c.id, withWorkflowTenant(tn.id, tn.uuid), mod.cdcStartConsumer)
			if dispatchErr != "" {
				t.Fatalf("%s / %s: dispatch failed: %s", tn.id, c.name, dispatchErr)
			}
			if want := scopedID(tn.id, tn.uuid, c.id); got.WorkflowID != want {
				t.Errorf("%s / %s: child workflow id = %q, want %q", tn.id, c.name, got.WorkflowID, want)
			}
			if got.TenantUUID != tn.uuid || got.TenantID != tn.id {
				t.Errorf("%s / %s: child tenant = %s/%s, want the parent's %s/%s", tn.id, c.name, got.TenantID, got.TenantUUID, tn.id, tn.uuid)
			}
			if got.SearchAttributes == 0 {
				t.Errorf("%s / %s: child carries no tenant search attribute", tn.id, c.name)
			}
			if prev, dup := owner[got.WorkflowID]; dup {
				t.Errorf("child workflow id %q is shared between tenants %s and %s", got.WorkflowID, prev, tn.id)
			}
			owner[got.WorkflowID] = tn.id
		}
	}
}

func TestCDCStartConsumerMultitenantRejectsMissingTenant(t *testing.T) {
	mod := &Service{tenantExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeMulti)}
	for _, c := range cdcConsumers {
		// A manager with no tenant in its context must not start an unscoped
		// consumer that every tenant could then attach to.
		_, dispatchErr := runConsumerDispatch(t, c.name, c.id, nil, mod.cdcStartConsumer)
		if !strings.Contains(dispatchErr, "required in multitenant mode") {
			t.Errorf("%s: dispatch without tenant = %q, want missing-tenant rejection", c.name, dispatchErr)
		}
	}
}

// TestCDCWorkflowIDInWorkflowMatchesControlSurface pins that the ID the manager
// cancels from inside its workflow is the ID it started the child with and the
// ID the control surface addresses for the same tenant.
func TestCDCWorkflowIDInWorkflowMatchesControlSurface(t *testing.T) {
	cases := []struct {
		name       string
		mode       workflowexec.Mode
		withTenant func(workflow.Context) workflow.Context
		requestCtx func() (string, string) // tenant for the control-surface side
		wantScoped bool
	}{
		{"multitenant", workflowexec.ModeMulti, withWorkflowTenant(testTenantID, testTenantUUID), func() (string, string) { return testTenantID, testTenantUUID }, true},
		{"single-tenant", workflowexec.ModeSingle, nil, nil, false},
	}
	for _, c := range cases {
		mod := &Service{tenantExecutor: workflowexec.NewTenantExecutor(c.mode)}
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		resolver := func(ctx workflow.Context) ([]string, error) {
			if c.withTenant != nil {
				ctx = c.withTenant(ctx)
			}
			ids := make([]string, 0, len(cdcConsumers))
			for _, consumer := range cdcConsumers {
				id, err := mod.cdcWorkflowIDInWorkflow(ctx, consumer.id)
				if err != nil {
					return nil, err
				}
				ids = append(ids, id)
			}
			return ids, nil
		}
		env.ExecuteWorkflow(resolver)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("%s: resolver workflow failed: %v", c.name, err)
		}
		var inWorkflow []string
		if err := env.GetWorkflowResult(&inWorkflow); err != nil {
			t.Fatalf("%s: get result: %v", c.name, err)
		}
		for i, consumer := range cdcConsumers {
			want := consumer.id
			if c.wantScoped {
				tenantID, tenantUUID := c.requestCtx()
				want = scopedID(tenantID, tenantUUID, consumer.id)
				fromRequest, err := mod.cdcWorkflowPhysicalID(tenantContext(tenantID, tenantUUID), consumer.id)
				if err != nil {
					t.Fatalf("%s: control-surface resolve %q: %v", c.name, consumer.id, err)
				}
				if fromRequest != inWorkflow[i] {
					t.Errorf("%s: %q resolves to %q in-workflow but %q on the control surface", c.name, consumer.id, inWorkflow[i], fromRequest)
				}
			}
			if inWorkflow[i] != want {
				t.Errorf("%s: in-workflow id for %q = %q, want %q", c.name, consumer.id, inWorkflow[i], want)
			}
		}
	}
}
