// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nexus"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
)

// MaintainNexus runs the same tenant workflow used by the module's schedule.
func (env *Environment) MaintainNexus(ctx context.Context, tenantUUID string) error {
	selected, err := env.TenantStore.GetByUUID(ctx, uuid.MustParse(tenantUUID))
	if err != nil {
		return err
	}
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)
	ctx = tenantcontext.WithTenantIDInContext(ctx, *selected.ID)
	run, err := env.TenantWorkflowExecutor.Execute(ctx, env.TemporalService.GetClient(), workflowexec.TenantStartRequest{ID: workflowexec.AutoID(), Options: client.StartWorkflowOptions{TaskQueue: env.TemporalWorker.TaskQueue()}}, nexus.MaintenanceWorkflow)
	if err != nil {
		return err
	}
	return run.Get(ctx, nil)
}

func (env *Environment) WaitForNexusDiscovery(ctx context.Context, tenantID, endpoint, service string) (nexusdiscovery.ServiceDescription, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := env.MaintainNexus(ctx, tenantID); err != nil {
		return nexusdiscovery.ServiceDescription{}, err
	}
	return nexus.WaitForDiscovery(ctx, env.TemporalService.GetClient(), nexusdiscovery.LookupRequest{Endpoint: endpoint, Service: service})
}

func (env *Environment) WaitForConfiguredNexusDiscovery(ctx context.Context, request nexusdiscovery.LookupRequest) (nexusdiscovery.ServiceDescription, error) {
	return env.WaitForNexusDiscovery(ctx, tenant.DefaultTenantUUID.String(), request.Endpoint, request.Service)
}
