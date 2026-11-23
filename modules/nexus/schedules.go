// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"errors"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

// MaintenanceWorkflow ensures discovery is running and reconciles tenant retirements.
const MaintenanceWorkflow = "nexus/maintenance"

// registerMaintenance installs maintenance during ordinary module loading.
// The scheduled activity receives resolved configuration just like any module activity.
func (m *Module) registerMaintenance(w worker.Worker, pool *pgxpool.Pool) {
	maintain := temporalutil.RegisterActivity(w, "nexus", "maintain", func(ctx context.Context, _ struct{}) (*struct{}, error) {
		tc, info := activity.GetClient(ctx), activity.GetInfo(ctx)
		// Register discovery first so reconciliation cannot consume its time budget.
		// The shared ID gives concurrent tenant maintenance runs one discovery execution.
		// Context propagation supplies the initiating tenant to ordinary dynamic dispatch.
		_, discoveryErr := workflowexec.Global().SignalWithStart(ctx, tc, workflowexec.GlobalStartRequest{ID: DiscoveryWorkflowID, Options: client.StartWorkflowOptions{TaskQueue: info.TaskQueue}}, discoveryRegister, m.policy.Services, DiscoveryWorkflowID, discoveryState{})
		_, reconcileErr := nexuslifecycle.Reconcile(ctx, nexuslifecycle.Store{Pool: pool}, tc, info.WorkflowNamespace, tenantcontext.ExecutionTenantIdentityFromContext(ctx).TenantUUID)
		return &struct{}{}, errors.Join(reconcileErr, discoveryErr)
	}, temporalutil.Timeout{StartToClose: 30 * time.Second, ScheduleToClose: time.Minute})
	w.RegisterWorkflow(MaintenanceWorkflow, func(ctx workflow.Context) error { _, err := maintain(ctx, struct{}{}).Get(ctx); return err })
}

// DefaultTenantScheduleFallback enables Nexus maintenance for the default tenant
// when its dynamic modules are loaded by schedule reconciliation.
//
// TEMPORARY WORKAROUND: the default tenant's scheduler currently honors only
// static modules' ScheduleSpecs. Remove this method and the moduleloader opt-in
// hook once dynamic ScheduleSpecs are honored for the default tenant as well.
// ScheduleSpecs remains the single definition for the maintenance schedule.
func (*Module) DefaultTenantScheduleFallback() bool { return true }

// ScheduleSpecs lets the ordinary loader maintain one maintenance schedule
// for each tenant applying Nexus, including modules with an empty service list.
func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	return []client.ScheduleOptions{{
		ID:                 nexuslifecycle.ScheduleID,
		Spec:               client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: 5 * time.Minute}}},
		Action:             &client.ScheduleWorkflowAction{ID: nexuslifecycle.ScheduleID, Workflow: MaintenanceWorkflow, TaskQueue: taskQueue},
		Overlap:            enums.SCHEDULE_OVERLAP_POLICY_SKIP,
		TriggerImmediately: true,
	}}
}
