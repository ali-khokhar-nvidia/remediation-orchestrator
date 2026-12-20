// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package workflowexec

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/client"
)

// GlobalScheduleRequest describes an explicitly global schedule and its workflow action.
type GlobalScheduleRequest struct {
	ID       string
	ActionID string
	Options  client.ScheduleOptions
}

// CreateOrUpdateSchedule creates or updates an explicitly global schedule.
func (GlobalExecutor) CreateOrUpdateSchedule(ctx context.Context, temporalClient client.Client, request GlobalScheduleRequest) error {
	ctx, options, err := prepareGlobalSchedule(ctx, request)
	if err != nil {
		return err
	}
	return createOrUpdateSchedule(ctx, temporalClient, options, nil)
}

func prepareGlobalSchedule(ctx context.Context, request GlobalScheduleRequest) (context.Context, client.ScheduleOptions, error) {
	if request.ID == "" {
		return nil, client.ScheduleOptions{}, fmt.Errorf("global schedule ID is required")
	}
	if request.ActionID == "" {
		return nil, client.ScheduleOptions{}, fmt.Errorf("global schedule action ID is required")
	}
	if request.Options.ID != "" {
		return nil, client.ScheduleOptions{}, fmt.Errorf("ScheduleOptions.ID must be empty; use GlobalScheduleRequest.ID")
	}
	workflowAction, ok := request.Options.Action.(*client.ScheduleWorkflowAction)
	if !ok || workflowAction == nil {
		return nil, client.ScheduleOptions{}, fmt.Errorf("schedule action must start a workflow")
	}
	if workflowAction.ID != "" {
		return nil, client.ScheduleOptions{}, fmt.Errorf("ScheduleWorkflowAction.ID must be empty; use GlobalScheduleRequest.ActionID")
	}
	action := *workflowAction
	action.ID = request.ActionID
	request.Options.ID = request.ID
	request.Options.Action = &action
	ctx = createContextWithValidIdentity(ctx)
	return ctx, request.Options, nil
}
