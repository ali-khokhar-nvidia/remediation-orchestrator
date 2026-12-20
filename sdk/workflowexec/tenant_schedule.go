// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package workflowexec

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// TenantScheduleActionRequest separates tenant scheduled execution policy from its Temporal action.
type TenantScheduleActionRequest struct {
	ID     IDPolicy
	Action client.ScheduleWorkflowAction
}

// TenantScheduleRequest separates tenant schedule and action ID policies from Temporal's
// schedule options. Both IDs are physicalized at this boundary.
type TenantScheduleRequest struct {
	ID       IDPolicy
	ActionID IDPolicy
	Options  client.ScheduleOptions
}

// NewScheduleAction constructs a tenant-owned scheduled workflow action.
func (e *TenantExecutor) NewScheduleAction(ctx context.Context, request TenantScheduleActionRequest) (*client.ScheduleWorkflowAction, error) {
	tenantIdentity, err := resolveTenant(e.mode, tenantcontext.ExecutionTenantIdentityFromContext(ctx))
	if err != nil {
		return nil, err
	}
	workflowID, err := physicalID(e.mode, tenantIdentity, request.ID)
	if err != nil {
		return nil, err
	}
	if workflowID == "" {
		return nil, fmt.Errorf("schedule action ID cannot use AutoID")
	}
	action, err := scheduleAction(request.Action, workflowID, tenantIdentity)
	if err != nil {
		return nil, err
	}
	return &action, nil
}

// CreateOrUpdateSchedule creates or updates a tenant-owned schedule and returns
// its physical schedule ID.
func (e *TenantExecutor) CreateOrUpdateSchedule(ctx context.Context, temporalClient client.Client, request TenantScheduleRequest) (string, error) {
	return e.CreateOrUpdateScheduleIf(ctx, temporalClient, request, nil)
}

// CreateOrUpdateScheduleIf checks the current schedule against the resolved
// options in Temporal's update callback. Returning an error leaves it unchanged.
func (e *TenantExecutor) CreateOrUpdateScheduleIf(ctx context.Context, temporalClient client.Client, request TenantScheduleRequest, checkUpdate func(client.ScheduleDescription, client.ScheduleOptions) error) (string, error) {
	preparedContext, options, err := e.prepareSchedule(ctx, request)
	if err != nil {
		return "", err
	}
	if err := createOrUpdateSchedule(preparedContext, temporalClient, options, checkUpdate); err != nil {
		return options.ID, err
	}
	return options.ID, nil
}

// PrepareSchedule resolves a tenant schedule request without sending it to
// Temporal. Production callers should normally use CreateOrUpdateSchedule;
// this split supports validation and pure-data tests.
func (e *TenantExecutor) PrepareSchedule(ctx context.Context, request TenantScheduleRequest) (client.ScheduleOptions, error) {
	_, options, err := e.prepareSchedule(ctx, request)
	return options, err
}

func (e *TenantExecutor) prepareSchedule(ctx context.Context, request TenantScheduleRequest) (context.Context, client.ScheduleOptions, error) {
	if request.Options.ID != "" {
		return nil, client.ScheduleOptions{}, conflictingIDError("ScheduleOptions.ID")
	}
	tenantIdentity, err := resolveTenant(e.mode, tenantcontext.ExecutionTenantIdentityFromContext(ctx))
	if err != nil {
		return nil, client.ScheduleOptions{}, err
	}
	scheduleID, err := physicalID(e.mode, tenantIdentity, request.ID)
	if err != nil {
		return nil, client.ScheduleOptions{}, fmt.Errorf("schedule ID: %w", err)
	}
	if scheduleID == "" {
		return nil, client.ScheduleOptions{}, fmt.Errorf("schedule ID cannot use AutoID")
	}
	actionID, err := physicalID(e.mode, tenantIdentity, request.ActionID)
	if err != nil {
		return nil, client.ScheduleOptions{}, fmt.Errorf("schedule action ID: %w", err)
	}
	if actionID == "" {
		return nil, client.ScheduleOptions{}, fmt.Errorf("schedule action ID cannot use AutoID")
	}
	workflowAction, ok := request.Options.Action.(*client.ScheduleWorkflowAction)
	if !ok || workflowAction == nil {
		return nil, client.ScheduleOptions{}, fmt.Errorf("schedule action must start a workflow")
	}
	action, err := scheduleAction(*workflowAction, actionID, tenantIdentity)
	if err != nil {
		return nil, client.ScheduleOptions{}, err
	}
	request.Options.ID = scheduleID
	request.Options.Action = &action
	request.Options.TypedSearchAttributes = tenantSearchAttributes(request.Options.TypedSearchAttributes, tenantIdentity)
	ctx = createContextWithValidIdentity(ctx)
	return contextWithResolvedTenant(ctx, tenantIdentity), request.Options, nil
}
