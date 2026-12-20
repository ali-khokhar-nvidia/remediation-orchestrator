// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package workflowexec

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
)

func createOrUpdateSchedule(ctx context.Context, temporalClient client.Client, options client.ScheduleOptions, checkUpdate func(client.ScheduleDescription, client.ScheduleOptions) error) error {
	if temporalClient == nil {
		return fmt.Errorf("client is nil")
	}
	if options.Spec.Jitter == 0 {
		options.Spec.Jitter = time.Minute
	}
	handle := temporalClient.ScheduleClient().GetHandle(ctx, options.ID)
	if _, err := handle.Describe(ctx); err != nil {
		var notFound *serviceerror.NotFound
		if !errors.As(err, &notFound) {
			return fmt.Errorf("failed to describe schedule %s: %w", options.ID, err)
		}
		if _, err := temporalClient.ScheduleClient().Create(ctx, options); err != nil {
			return fmt.Errorf("failed to create schedule %s: %w", options.ID, err)
		}
		return nil
	}
	if err := handle.Update(ctx, client.ScheduleUpdateOptions{
		DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			if checkUpdate != nil {
				if err := checkUpdate(input.Description, options); err != nil {
					return nil, err
				}
			}
			return buildScheduleUpdate(input, options), nil
		},
	}); err != nil {
		return fmt.Errorf("failed to update schedule %s: %w", options.ID, err)
	}
	return nil
}

func buildScheduleUpdate(input client.ScheduleUpdateInput, options client.ScheduleOptions) *client.ScheduleUpdate {
	schedule := input.Description.Schedule
	schedule.Spec = &options.Spec
	schedule.Action = options.Action
	if options.Overlap != 0 || options.CatchupWindow != 0 {
		if schedule.Policy == nil {
			schedule.Policy = &client.SchedulePolicies{}
		}
		if options.Overlap != 0 {
			schedule.Policy.Overlap = options.Overlap
		}
		if options.CatchupWindow != 0 {
			schedule.Policy.CatchupWindow = options.CatchupWindow
		}
	}
	update := &client.ScheduleUpdate{Schedule: &schedule}
	if options.TypedSearchAttributes.Size() > 0 {
		update.TypedSearchAttributes = &options.TypedSearchAttributes
	}
	return update
}

func createContextWithValidIdentity(ctx context.Context) context.Context {
	if identity.FromContext(ctx).Valid() {
		return ctx
	}
	return createContextWithMaestroSchedulerIdentity(ctx)
}

func createContextWithMaestroSchedulerIdentity(ctx context.Context) context.Context {
	return identity.WithIdentity(ctx, createMaestroSchedulerIdentity())
}

func createMaestroSchedulerIdentity() identity.Identity {
	return identity.ForWorkflow("maestro-scheduler")
}
