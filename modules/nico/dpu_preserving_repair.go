// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	nicopb "github.com/NVIDIA/infra-controller/rest-api/proto/core/gen/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// DpuPreservationContract records operator authorization for the exact assigned
// Instance. The maintenance freeze covers writers outside Maestro: existing
// Core reprovision APIs do not atomically fence dispatch on Instance ownership.
type DpuPreservationContract struct {
	Reference, InstanceID, TenantID, MaintenanceReference string
	TenantOrg                                             string
	ReleaseGuardQualification, CoreBuildVersion           string
	ExpiresAt                                             time.Time
}

func (c *DpuPreservationContract) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{"reference": scriptrt.MakeStarValue("Reviewed owning-tenant maintenance contract", c.Reference)}
}

func (c *DpuPreservationContract) validate(now time.Time) error {
	if c == nil {
		return fmt.Errorf("an owning-tenant preservation contract is required")
	}
	for _, value := range []string{c.Reference, c.InstanceID, c.TenantID, c.TenantOrg, c.MaintenanceReference, c.ReleaseGuardQualification, c.CoreBuildVersion} {
		if value == "" || len(value) > 2048 || strings.TrimSpace(value) != value {
			return fmt.Errorf("preservation contract identities and qualification references must be explicit and trimmed")
		}
	}
	if !now.Before(c.ExpiresAt) || c.ExpiresAt.Sub(now) > 24*time.Hour {
		return fmt.Errorf("preservation contract must expire within 24 hours")
	}
	return nil
}

type dpuPreservingRepairArgs struct {
	DataHall, SiteID, HostMachineID, DpuMachineID, IncidentKey string
	HostStateVersion                                           string
	Contract                                                   *DpuPreservationContract
}

type dpuRepairPending struct {
	RequestedAt time.Time
	InitiatedAt time.Time
}

func preservingHostProtected(host *Machine) bool {
	if host == nil || host.Health == nil || host.IsUsableByTenant {
		return false
	}
	for _, alert := range host.Health.Alerts {
		if alert != nil && alert.ID == "HostUpdateInProgress" && slices.Contains(alert.Classifications, "PreventAllocations") && slices.Contains(alert.Classifications, "PreventInstanceDeletion") {
			return true
		}
	}
	return false
}

func validatePreservingInstance(host *Machine, instances *nicopb.InstanceList, c *DpuPreservationContract, hostID string) error {
	if host == nil || host.InstanceID != c.InstanceID || host.TenantID != c.TenantID || host.Tenant == nil || host.Tenant.Org != c.TenantOrg || len(instances.GetInstances()) != 1 {
		return dpuSafetyError("preserving repair lost the expected REST/Core Instance or tenant")
	}
	if host.Instance != nil && host.Instance.ID != "" && host.Instance.ID != c.InstanceID {
		return dpuSafetyError("embedded REST Instance identity is mismatched")
	}
	if host.Instance != nil && host.Instance.TenantID != "" && host.Instance.TenantID != c.TenantID {
		return dpuSafetyError("embedded REST Instance tenant identity is mismatched")
	}
	instance := instances.GetInstances()[0]
	state := instance.GetStatus().GetTenant().GetState()
	if instance.GetStatus().GetTenant() == nil || instance.GetId().GetValue() != c.InstanceID || instance.GetMachineId().GetId() != hostID || instance.GetConfig().GetTenant().GetTenantOrganizationId() != c.TenantOrg || state == nicopb.TenantState_TERMINATING || state == nicopb.TenantState_TERMINATED || state == nicopb.TenantState_INVALID {
		return dpuSafetyError("preserving repair Instance ownership changed")
	}
	if !preservingHostProtected(host) {
		return dpuSafetyError("preserving repair requires allocation and Instance-deletion protection")
	}
	return nil
}

func (a *adminClient) preservingHealthReports(ctx context.Context, machineID string) ([]*MachineHealthReport, error) {
	response, err := a.forge.ListMachineHealthReports(ctx, &nicopb.MachineId{Id: machineID})
	if err != nil {
		return nil, err
	}
	var reports []*MachineHealthReport
	for _, entry := range response.GetHealthReportEntries() {
		report := entry.GetReport()
		if report == nil || report.GetSource() == "" || report.GetObservedAt() == nil || report.GetObservedAt().CheckValid() != nil {
			return nil, dpuSafetyError("Core health report identity or observation time is invalid")
		}
		converted := &MachineHealthReport{Source: report.GetSource(), Mode: entry.GetMode().String(), ObservedAt: report.GetObservedAt().AsTime().Format(time.RFC3339Nano)}
		for _, probe := range report.GetSuccesses() {
			converted.Successes = append(converted.Successes, &HealthProbe{ID: probe.GetId(), Target: probe.GetTarget()})
		}
		for _, alert := range report.GetAlerts() {
			converted.Alerts = append(converted.Alerts, &Alert{ID: alert.GetId(), Message: alert.GetMessage(), Classifications: alert.GetClassifications()})
		}
		reports = append(reports, converted)
	}
	return reports, nil
}

// Existing NICo APIs are deliberately used only for restarting an already
// started, tenant-approved request set. No Set, Instance power/release, host
// reprovision or sanitization fallback is available in this activity.
func (a *activities) DpuPreservingRepairActivity(ctx context.Context, args dpuPreservingRepairArgs) (*DpuReprovisionResult, error) {
	return a.dpuPreservingRepair(ctx, args, time.Now)
}

func (a *activities) dpuPreservingRepair(ctx context.Context, args dpuPreservingRepairArgs, now func() time.Time) (*DpuReprovisionResult, error) {
	if !a.dpuRemediationEnabled {
		return nil, dpuSafetyError("DPU remediation is disabled")
	}
	if err := args.Contract.validate(now()); err != nil {
		return nil, nonRetryableNICoError(err)
	}
	for _, value := range []string{args.DataHall, args.SiteID, args.HostMachineID, args.DpuMachineID, args.IncidentKey, args.HostStateVersion} {
		if value == "" || strings.TrimSpace(value) != value {
			return nil, dpuSafetyError("repair target, incident and state version must be explicit")
		}
	}
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	admin, err := entry.grpcClient()
	if err != nil {
		return nil, err
	}
	if err = admin.init(); err != nil {
		return nil, err
	}
	version, err := admin.forge.Version(ctx, &nicopb.VersionRequest{})
	if err != nil {
		return nil, err
	}
	if version.GetBuildVersion() != args.Contract.CoreBuildVersion {
		return nil, dpuSafetyError("Core build differs from the qualified preservation contract")
	}
	rest, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	host, err := rest.GetMachine(ctx, args.HostMachineID)
	if err != nil {
		return nil, err
	}
	if host == nil || host.ID != args.HostMachineID || host.SiteID != args.SiteID {
		return nil, dpuSafetyError("preserving repair REST host or site mismatch")
	}
	instances, err := admin.forge.FindInstanceByMachineID(ctx, &nicopb.MachineId{Id: args.HostMachineID})
	if err != nil {
		return nil, err
	}
	if err = validatePreservingInstance(host, instances, args.Contract, args.HostMachineID); err != nil {
		return nil, err
	}
	machines, err := admin.forge.FindMachinesByIds(ctx, &nicopb.MachinesByIdsRequest{MachineIds: []*nicopb.MachineId{{Id: args.HostMachineID}, {Id: args.DpuMachineID}}})
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*nicopb.Machine)
	for _, machine := range machines.GetMachines() {
		id := machine.GetId().GetId()
		if id == "" || byID[id] != nil {
			return nil, dpuSafetyError("ambiguous preserving repair identity")
		}
		byID[id] = machine
	}
	coreHost, dpu := byID[args.HostMachineID], byID[args.DpuMachineID]
	if len(byID) != 2 || coreHost.GetMachineType() != nicopb.MachineType_HOST || dpu.GetMachineType() != nicopb.MachineType_DPU || !strings.HasPrefix(coreHost.GetState(), "Assigned/Failed") || coreHost.GetStateVersion() != args.HostStateVersion || !strings.HasPrefix(dpu.GetState(), "Assigned/Failed") {
		return nil, dpuSafetyError("preserving repair requires the unchanged failed DPU target")
	}
	relation, top := dpu.GetStatus().GetAssociatedHostMachineId().GetId(), dpu.GetAssociatedHostMachineId().GetId() //nolint:SA1019 // The check covers the old and the new field.
	if relation == "" && top == "" || relation != "" && relation != args.HostMachineID || top != "" && top != args.HostMachineID {
		return nil, dpuSafetyError("preserving repair DPU association changed")
	}
	pending, err := admin.forge.ListDpuWaitingForReprovisioning(ctx, &nicopb.DpuReprovisioningListRequest{})
	if err != nil {
		return nil, err
	}
	hostUpdates, err := admin.forge.ListHostsWaitingForReprovisioning(ctx, &nicopb.HostReprovisioningListRequest{})
	if err != nil {
		return nil, err
	}
	for _, update := range hostUpdates.GetHosts() {
		if update.GetId().GetId() == args.HostMachineID {
			return nil, dpuSafetyError("host reprovision work conflicts with preserving DPU repair")
		}
	}
	requests := make(map[string]dpuRepairPending)
	ids := make([]string, 0)
	for _, id := range coreHost.GetStatus().GetAssociatedDpuMachineIds() {
		value := id.GetId()
		if value == "" || slices.Contains(ids, value) {
			return nil, dpuSafetyError("ambiguous complete host DPU scope")
		}
		ids = append(ids, value)
	}
	if !slices.Contains(ids, args.DpuMachineID) {
		return nil, dpuSafetyError("host does not contain the failed DPU")
	}
	if len(ids) > 16 {
		return nil, dpuSafetyError("preserving repair supports at most 16 host DPUs")
	}
	for _, request := range pending.GetDpus() {
		id := request.GetId().GetId()
		if !slices.Contains(ids, id) {
			continue
		}
		if _, exists := requests[id]; exists {
			return nil, dpuSafetyError("ambiguous pending reprovision request")
		}
		if request.GetRequestedAt() == nil || request.GetRequestedAt().CheckValid() != nil || request.GetInitiatedAt() == nil || request.GetInitiatedAt().CheckValid() != nil || !request.GetUserApprovalReceived() {
			return nil, dpuSafetyError("repair requires an existing started and tenant-approved request for every host DPU")
		}
		requests[id] = dpuRepairPending{RequestedAt: request.GetRequestedAt().AsTime(), InitiatedAt: request.GetInitiatedAt().AsTime()}
	}
	if len(requests) != len(ids) {
		return nil, dpuSafetyError("repair request set must cover every attached DPU")
	}
	submitted := now()
	if err = args.Contract.validate(submitted); err != nil {
		return nil, nonRetryableNICoError(err)
	}
	_, err = admin.forge.TriggerDpuReprovisioning(ctx, &nicopb.DpuReprovisioningRequest{MachineId: &nicopb.MachineId{Id: args.HostMachineID}, Mode: nicopb.DpuReprovisioningRequest_Restart, Initiator: nicopb.UpdateInitiator_Automatic, UpdateFirmware: true})
	if err != nil {
		return nil, err
	}
	return &DpuReprovisionResult{Cluster: args.DataHall, SiteID: args.SiteID, HostMachineID: args.HostMachineID, DpuMachineID: args.DpuMachineID, Mode: "Restart", IncidentKey: args.IncidentKey, SubmittedAt: submitted, AcceptedAt: now(), Preservation: args.Contract, RepairPending: requests}, nil
}

func (m *Module) registerDpuPreservingRepair(w worker.Worker, moduleName string) {
	m.dpuPreservingRepairFn = temporalutil.RegisterActivity(w, moduleName, "dpu_preserving_reprovision_restart", m.activities.DpuPreservingRepairActivity, temporalutil.DefaultFastTimeout, temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}))
}

func (m *Module) addDpuPreservingRepairBindings(dict scriptrt.StarDict) {
	dict["dpu_preservation_contract"] = scriptrt.MakeStarFn("Record a reviewed owning-tenant opt-in, exclusive maintenance freeze and exact Core build qualified for PreventInstanceDeletion. References are operator evidence, not delegated tenant credentials. This constructor does not establish the freeze, qualify a build or enable repair.", []scriptrt.Param{
		{Name: "reference", Doc: "Reviewed owning-tenant opt-in reference."},
		{Name: "instance_id", Doc: "Exact assigned NICo Instance UUID."},
		{Name: "tenant_id", Doc: "Exact REST tenant database UUID."},
		{Name: "tenant_org", Doc: "Owning organization from REST tenant.org, matching Core tenant_organization_id."},
		{Name: "maintenance_reference", Doc: "Evidence of an exclusive maintenance freeze covering all lifecycle writers."},
		{Name: "release_guard_qualification", Doc: "Qualification evidence for this Core build's existing PreventInstanceDeletion enforcement."},
		{Name: "core_build_version", Doc: "Exact qualified Core build_version string."},
		{Name: "expires_at", Doc: "RFC3339 approval expiry, after now and within 24 hours."},
	}, []scriptrt.Return{{Name: "contract", Doc: "Explicit assigned-Instance preservation contract."}}, func(ctx workflow.Context, reference, instance, tenantID, tenantOrg, maintenance, qualification, build, expires string) (*DpuPreservationContract, error) {
		at, err := time.Parse(time.RFC3339, expires)
		if err != nil {
			return nil, err
		}
		c := &DpuPreservationContract{Reference: reference, InstanceID: instance, TenantID: tenantID, TenantOrg: tenantOrg, MaintenanceReference: maintenance, ReleaseGuardQualification: qualification, CoreBuildVersion: build, ExpiresAt: at}
		return c, c.validate(workflow.Now(ctx))
	})
	dict["dpu_preserving_reprovision_restart"] = scriptrt.MakeStarFn("Restart an existing tenant-approved reprovision request set while retaining its assigned Instance. Requires the reviewed contract, a pre-established allocation/deletion hold, a durable host claim and maintenance freeze. Uses existing Core TriggerDpuReprovisioning Restart once; ambiguous results require observation and operator review. It may restart the host and apply site-configured DPU firmware. Acceptance does not prove recovery or data integrity.", []scriptrt.Param{
		{Name: "data_hall", Doc: dataHallParamDoc},
		{Name: "site_id", Doc: "Expected site UUID, verified against the NICo host record."},
		{Name: "host_machine_id", Doc: "Authoritative assigned host ID."},
		{Name: "dpu_machine_id", Doc: "Failed DPU ID attached to the expected host."},
		{Name: "incident_key", Doc: "Durable incident key matching the owner host claim and audit record."},
		{Name: "host_state_version", Doc: "Core host state_version captured for the assigned failure."},
		{Name: "contract", Doc: "Reviewed DpuPreservationContract for this exact Instance and tenant."},
	}, []scriptrt.Return{{Name: "receipt", Doc: "Accepted Restart receipt for wait_for_dpu_recovery(action='firmware')."}}, func(ctx workflow.Context, hall, site, host, dpu, incident, version string, contract *DpuPreservationContract) (*DpuReprovisionResult, error) {
		result, err := m.dpuPreservingRepairFn(ctx, dpuPreservingRepairArgs{DataHall: hall, SiteID: site, HostMachineID: host, DpuMachineID: dpu, IncidentKey: incident, HostStateVersion: version, Contract: contract}).Get(ctx)
		if err != nil {
			temporalutil.EscalateIncident(ctx, err)
			return nil, err
		}
		info := workflow.GetInfo(ctx)
		result.WorkflowID, result.RunID = info.WorkflowExecution.ID, info.WorkflowExecution.RunID
		return result, nil
	})
}
