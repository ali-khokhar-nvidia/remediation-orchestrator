// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// The ordinary entrypoint reader may skip scripts that fail to load. Only
// stores that can confirm a complete set may reconcile provider schedules.
type scheduleEntrypointStore interface {
	ScheduleEntrypoints(context.Context, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, int64, error)
	CheckScheduleCleanup(context.Context, scriptrt.EntrypointType, int64) error
}

type entrypointScheduleScope struct {
	Module     string                  `json:"module"`
	Type       scriptrt.EntrypointType `json:"type"`
	Generation int64                   `json:"generation"`
}

// Keep these schedules outside the two ownership values known to old workers.
func (s entrypointScheduleScope) owner() string {
	return "moduleloader.entrypoint." + url.QueryEscape(s.Module)
}

var (
	scheduleOwnerKey  = temporal.NewSearchAttributeKeyKeyword(core.SearchAttributeCreatedBy)
	scheduleTenantKey = temporal.NewSearchAttributeKeyKeyword(workflowexec.SearchAttributeTenantUUID)
)

func (s entrypointScheduleScope) owns(desc *client.ScheduleDescription, tenantUUID string) bool {
	owner, _ := desc.TypedSearchAttributes.GetKeyword(scheduleOwnerKey)
	id, _ := desc.TypedSearchAttributes.GetKeyword(scheduleTenantKey)
	return owner == s.owner() && id == tenantUUID
}

func (s entrypointScheduleScope) checkCleanup(ctx context.Context, st store.Store, tenantUUID string) error {
	reader, ok := st.(scheduleEntrypointStore)
	if !ok {
		return fmt.Errorf("store cannot verify schedule ownership for %s", s.Module)
	}
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)
	return reader.CheckScheduleCleanup(ctx, s.Type, s.Generation)
}

// A matching ID alone does not identify a legacy schedule. Require the same
// tenant and named workflow action before taking responsibility for it.
func checkEntrypointSchedule(current client.ScheduleDescription, desired client.ScheduleOptions) error {
	owner, tagged := current.TypedSearchAttributes.GetKeyword(scheduleOwnerKey)
	wantOwner, _ := desired.TypedSearchAttributes.GetKeyword(scheduleOwnerKey)
	id, ok := current.TypedSearchAttributes.GetKeyword(scheduleTenantKey)
	wantID, _ := desired.TypedSearchAttributes.GetKeyword(scheduleTenantKey)
	if !ok || id != wantID || (tagged && owner != wantOwner) {
		return fmt.Errorf("schedule %q has a different owner", desired.ID)
	}
	if !tagged {
		action, ok := current.Schedule.Action.(*client.ScheduleWorkflowAction)
		want := desired.Action.(*client.ScheduleWorkflowAction)
		if !ok || action.ID != want.ID || action.Workflow != want.Workflow {
			return fmt.Errorf("schedule %q has a different workflow action", desired.ID)
		}
	}
	return nil
}

func (a *moduleScheduleSyncActivities) syncEntrypointProvider(ctx context.Context, tc client.Client, queue, name string, provider core.EntrypointScheduleProvider, args updateModuleSchedulesArgs) (entrypointScheduleScope, []string, error) {
	scope := entrypointScheduleScope{Module: name, Type: provider.ScheduleEntrypointType()}
	reader, ok := a.store.(scheduleEntrypointStore)
	if !ok {
		return scope, nil, fmt.Errorf("store does not support schedule entrypoints")
	}
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, args.TenantUUID)
	ctx = tenantcontext.WithTenantIDInContext(ctx, args.TenantID)
	entries, generation, err := reader.ScheduleEntrypoints(ctx, scope.Type)
	if err != nil {
		return scope, nil, err
	}
	scope.Generation = generation
	// Resolve all IDs before writing. Two scripts can declare the same logical
	// schedule, and the store does not guarantee an iteration order.
	requests := make([]workflowexec.TenantScheduleRequest, 0, len(entries))
	seen := make(map[string]string, len(entries))
	for _, ep := range entries {
		req, err := provider.ScheduleForEntrypoint(queue, ep)
		if err != nil {
			return scope, nil, fmt.Errorf("entrypoint %q: %w", ep.Name(), err)
		}
		action, ok := req.Options.Action.(*client.ScheduleWorkflowAction)
		if !ok || action == nil {
			return scope, nil, fmt.Errorf("entrypoint %q requires a workflow action", ep.Name())
		}
		workflowName, ok := action.Workflow.(string)
		if !ok || workflowName == "" {
			return scope, nil, fmt.Errorf("entrypoint %q requires a named workflow", ep.Name())
		}
		if args.TenantID != tenant.DefaultTenantID {
			scoped := *action
			scoped.Workflow = dynamicModuleWorkflowName(name, workflowName)
			req.Options.Action = &scoped
		}
		req.Options.TypedSearchAttributes = temporal.NewSearchAttributes(
			req.Options.TypedSearchAttributes.Copy(), scheduleOwnerKey.ValueSet(scope.owner()),
		)
		opts, err := a.tenantWorkflowExecutor.PrepareSchedule(ctx, req)
		if err != nil {
			return scope, nil, fmt.Errorf("entrypoint %q: %w", ep.Name(), err)
		}
		if other, ok := seen[opts.ID]; ok {
			return scope, nil, fmt.Errorf("duplicate schedule %q in %q and %q", opts.ID, other, ep.ScriptName())
		}
		seen[opts.ID] = ep.ScriptName()
		requests = append(requests, req)
	}
	var ids []string
	var errs []error
	for _, req := range requests {
		id, err := a.tenantWorkflowExecutor.CreateOrUpdateScheduleIf(ctx, tc, req, checkEntrypointSchedule)
		if err != nil {
			errs = append(errs, fmt.Errorf("schedule %q: %w", id, err))
			continue
		}
		ids = append(ids, id)
	}
	return scope, ids, errors.Join(errs...)
}
