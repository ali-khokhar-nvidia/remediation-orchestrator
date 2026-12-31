// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	nicopb "github.com/NVIDIA/infra-controller/rest-api/proto/core/gen/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dpurecovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// DpuRecoveryArgs scopes read-only recovery to one protected host and incident.
// Firmware requires the same workflow run's accepted Set receipt and a baseline
// for every attached DPU; restart requires an observed down transition.
type DpuRecoveryArgs struct {
	DataHall           string
	SiteID             string
	HostMachineID      string
	DpuMachineIDs      []string
	IncidentKey        string
	Action             string
	Policy             *DpuRecoveryPolicy
	ExpectedVersions   map[string]string
	FirmwareRequest    *DpuReprovisionResult
	ExpectedInstanceID string
	ExpectedTenantID   string
}

func (args DpuRecoveryArgs) validate() error {
	if err := args.Policy.validate(args.Action); err != nil {
		return err
	}
	for _, value := range []string{args.DataHall, args.SiteID, args.HostMachineID, args.IncidentKey} {
		if strings.TrimSpace(value) == "" || value != strings.TrimSpace(value) {
			return fmt.Errorf("data hall, site, host, and incident must be nonempty and trimmed")
		}
	}
	if len(args.DpuMachineIDs) == 0 || len(args.DpuMachineIDs) > 16 || (args.Action == "restart" && len(args.DpuMachineIDs) != 1) {
		return fmt.Errorf("restart requires one DPU; firmware requires the full host DPU set (up to 16)")
	}
	seen := make(map[string]bool)
	for _, id := range args.DpuMachineIDs {
		if id == "" || id != strings.TrimSpace(id) || id == args.HostMachineID || seen[id] {
			return fmt.Errorf("DPU IDs must be unique, trimmed, and different from the host")
		}
		seen[id] = true
	}
	if args.Action == "firmware" && len(args.ExpectedVersions) == 0 {
		return fmt.Errorf("firmware requires explicit expected component versions")
	}
	if args.Action == "firmware" {
		r := args.FirmwareRequest
		if r == nil || (r.Mode != dpuReprovisionSet && (r.Mode != "Restart" || r.Preservation == nil)) || r.Cluster != args.DataHall || r.SiteID != args.SiteID ||
			r.HostMachineID != args.HostMachineID || r.IncidentKey != args.IncidentKey || !slices.Contains(args.DpuMachineIDs, r.DpuMachineID) ||
			r.SubmittedAt.IsZero() || r.AcceptedAt.Before(r.SubmittedAt) {
			return fmt.Errorf("firmware recovery requires the accepted Set receipt for this host, site, and data hall")
		}
		if r.Preservation != nil && (r.Mode != "Restart" || len(r.RepairPending) != len(args.DpuMachineIDs)) {
			return fmt.Errorf("preserving recovery requires the complete accepted Restart request set")
		}
	}
	if args.Action == "restart" && args.FirmwareRequest != nil {
		return fmt.Errorf("restart must not carry a firmware request")
	}
	if args.Action == "restart" && len(args.ExpectedVersions) != 0 {
		return fmt.Errorf("restart must not carry a firmware baseline")
	}
	if (args.ExpectedInstanceID == "") != (args.ExpectedTenantID == "") {
		return fmt.Errorf("expected instance and tenant IDs must be provided together")
	}
	if args.ExpectedInstanceID != "" && args.Action != "restart" {
		return fmt.Errorf("expected instance and tenant IDs are only supported for restart")
	}
	for _, name := range workflow.DeterministicKeys(args.ExpectedVersions) {
		version := args.ExpectedVersions[name]
		if strings.TrimSpace(name) == "" || name != strings.TrimSpace(name) || strings.TrimSpace(version) == "" || version != strings.TrimSpace(version) {
			return fmt.Errorf("expected component names and versions must be nonempty and trimmed")
		}
	}
	return nil
}

// ReadDpuRecoveryActivity reads authoritative identity, allocation protection,
// lifecycle, pending requests, inventory, and health without mutating NICo.
// Rechecking identity and protection on each poll prevents recovery evidence
// from completing a claim after its target becomes ambiguous, assigned, or
// allocatable. Lifecycle, pending work, inventory, and health together let the
// monitor distinguish verified recovery from request acceptance alone.
func (a *activities) ReadDpuRecoveryActivity(ctx context.Context, args DpuRecoveryArgs) (*DpuRecoverySample, error) {
	if err := args.validate(); err != nil {
		return nil, nonRetryableNICoError(err)
	}
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, nonRetryableNICoError(err)
	}
	if !a.dpuRemediationEnabled {
		return nil, dpuSafetyError("DPU remediation is disabled")
	}
	admin, err := entry.grpcClient()
	if err != nil {
		return nil, nonRetryableNICoError(err)
	}
	if err = admin.init(); err != nil {
		return nil, classifyDpuRecoveryReadError(err)
	}
	rest, err := entry.restClient()
	if err != nil {
		return nil, nonRetryableNICoError(err)
	}
	ids := []*nicopb.MachineId{{Id: args.HostMachineID}}
	for _, id := range args.DpuMachineIDs {
		ids = append(ids, &nicopb.MachineId{Id: id})
	}
	machines, err := admin.forge.FindMachinesByIds(ctx, &nicopb.MachinesByIdsRequest{MachineIds: ids})
	if err != nil {
		return nil, classifyDpuRecoveryReadError(err)
	}
	byID := make(map[string]*nicopb.Machine)
	for _, machine := range machines.GetMachines() {
		id := machine.GetId().GetId()
		if id == "" || byID[id] != nil {
			return nil, dpuSafetyError("ambiguous recovery machine identity")
		}
		byID[id] = machine
	}
	host := byID[args.HostMachineID]
	if host == nil || host.GetMachineType() != nicopb.MachineType_HOST {
		return nil, dpuSafetyError("recovery host identity is missing or mismatched")
	}
	if !slices.ContainsFunc(host.GetStatus().GetAssociatedDpuMachineIds(), func(id *nicopb.MachineId) bool { return id.GetId() == args.DpuMachineIDs[0] }) {
		return nil, dpuSafetyError("host does not list the recovery DPU")
	}
	if args.Action == "firmware" {
		attached := make([]string, 0)
		for _, id := range host.GetStatus().GetAssociatedDpuMachineIds() {
			attached = append(attached, id.GetId())
		}
		expected := slices.Clone(args.DpuMachineIDs)
		slices.Sort(attached)
		slices.Sort(expected)
		if !slices.Equal(attached, expected) {
			return nil, dpuSafetyError("firmware recovery must cover the complete authoritative host DPU set")
		}
	}
	// Allocation protection belongs to the action owner and remains in place
	// after the Maestro claim is completed. This observer never removes it.
	hostREST, err := rest.GetMachine(ctx, args.HostMachineID)
	if err != nil {
		return nil, classifyDpuRecoveryReadError(err)
	}
	if hostREST == nil || hostREST.ID != args.HostMachineID || hostREST.SiteID != args.SiteID {
		return nil, dpuSafetyError("REST recovery host identity or site is mismatched")
	}
	var preservation *DpuPreservationContract
	if args.FirmwareRequest != nil {
		preservation = args.FirmwareRequest.Preservation
	}
	instances, err := admin.forge.FindInstanceByMachineID(ctx, &nicopb.MachineId{Id: args.HostMachineID})
	if err != nil {
		return nil, classifyDpuRecoveryReadError(err)
	}
	if preservation == nil {
		if validationErr := validateRecoveryInstance(hostREST, instances, args); validationErr != nil {
			return nil, validationErr
		}
	} else {
		if !strings.HasPrefix(host.GetState(), "Assigned/") {
			return nil, dpuSafetyError("preserving recovery host left the assigned lifecycle")
		}
		if contractErr := preservation.validate(time.Now()); contractErr != nil {
			return nil, dpuSafetyError(contractErr.Error())
		}
		version, versionErr := admin.forge.Version(ctx, &nicopb.VersionRequest{})
		if versionErr != nil {
			return nil, classifyDpuRecoveryReadError(versionErr)
		}
		if version.GetBuildVersion() != preservation.CoreBuildVersion {
			return nil, dpuSafetyError("Core build differs from the qualified preservation contract")
		}
		if validationErr := validatePreservingInstance(hostREST, instances, preservation, args.HostMachineID); validationErr != nil {
			return nil, validationErr
		}
	}
	protected := false
	if hostREST.Health != nil {
		for _, alert := range hostREST.Health.Alerts {
			if alert != nil && alert.ID == "HostUpdateInProgress" && slices.Contains(alert.Classifications, "PreventAllocations") {
				protected = true
			}
		}
	}
	if !protected || hostREST.IsUsableByTenant {
		return nil, dpuSafetyError("NICo allocation exclusion must remain held throughout recovery")
	}
	pending, err := admin.forge.ListDpuWaitingForReprovisioning(ctx, &nicopb.DpuReprovisioningListRequest{})
	if err != nil {
		return nil, classifyDpuRecoveryReadError(err)
	}
	if pending == nil {
		return nil, dpuSafetyError("missing authoritative reprovision response")
	}
	pendingIDs := make(map[string]*nicopb.DpuReprovisioningListResponse_DpuReprovisioningListItem)
	for _, item := range pending.GetDpus() {
		if item == nil || item.GetId().GetId() == "" || pendingIDs[item.GetId().GetId()] != nil {
			return nil, dpuSafetyError("ambiguous reprovision request identity")
		}
		pendingIDs[item.GetId().GetId()] = item
	}
	sample := &DpuRecoverySample{HostState: host.GetState()}
	for _, id := range args.DpuMachineIDs {
		machine := byID[id]
		statusHostID := machine.GetStatus().GetAssociatedHostMachineId().GetId()
		topHostID := machine.GetAssociatedHostMachineId().GetId() //nolint:SA1019 // The check covers the old and the new field.
		if machine == nil || machine.GetMachineType() != nicopb.MachineType_DPU || (statusHostID == "" && topHostID == "") ||
			(statusHostID != "" && statusHostID != args.HostMachineID) || (topHostID != "" && topHostID != args.HostMachineID) {
			return nil, dpuSafetyError("recovery DPU identity or host relation is mismatched")
		}
		inventory, err := rest.GetDpuMachine(ctx, id, args.SiteID)
		if err != nil {
			return nil, classifyDpuRecoveryReadError(err)
		}
		if inventory == nil || inventory.ID != id || inventory.HostMachineID != args.HostMachineID || inventory.SiteID != args.SiteID {
			return nil, dpuSafetyError("recovery DPU inventory identity is mismatched")
		}
		var reports []*MachineHealthReport
		if preservation != nil {
			reports, err = admin.preservingHealthReports(ctx, id)
		} else {
			reports, err = rest.MachineHealthReports(ctx, id)
		}
		if err != nil {
			return nil, classifyDpuRecoveryReadError(err)
		}
		versions := make(map[string]string)
		for _, component := range inventory.SoftwareComponents {
			if _, duplicate := versions[component.Name]; duplicate {
				return nil, dpuSafetyError("ambiguous DPU software inventory")
			}
			versions[component.Name] = component.Version
		}
		observed := time.Time{}
		timestamp := machine.GetStatus().GetLastObservationTime()
		if timestamp != nil && timestamp.CheckValid() == nil {
			observed = timestamp.AsTime()
		}
		request := pendingIDs[id]
		requestedAt := time.Time{}
		initiatedAt := time.Time{}
		if timestamp := request.GetRequestedAt(); timestamp != nil && timestamp.CheckValid() == nil {
			requestedAt = timestamp.AsTime()
		}
		if timestamp := request.GetInitiatedAt(); timestamp != nil && timestamp.CheckValid() == nil {
			initiatedAt = timestamp.AsTime()
		}
		sample.Dpus = append(sample.Dpus, DpuRecoveryDpu{
			ID: id, State: machine.GetState(), ObservedAt: observed,
			Pending: request != nil, PendingRequestedAt: requestedAt, PendingInitiatedAt: initiatedAt, PendingFirmware: request.GetUpdateFirmware(), HealthReports: reports, Versions: versions,
		})
	}
	// An upgrade on another DPU affects the same host; do not declare a restart
	// recovered while that host is still carrying reprovision work.
	if args.Action == "restart" {
		for _, id := range host.GetStatus().GetAssociatedDpuMachineIds() {
			if pendingIDs[id.GetId()] != nil {
				return nil, dpuSafetyError("host has pending firmware work during restart recovery")
			}
		}
		if pendingIDs[args.DpuMachineIDs[0]] != nil {
			return nil, dpuSafetyError("DPU has pending firmware work during restart recovery")
		}
	}
	encoded, encodingErr := json.Marshal(sample)
	if encodingErr != nil || len(encoded) > dpuRecoverySampleByteLimit {
		return nil, nonRetryableNICoError(fmt.Errorf("recovery sample exceeds the bounded history payload contract"))
	}
	return sample, nil
}

func validateRecoveryInstance(host *Machine, instances *nicopb.InstanceList, args DpuRecoveryArgs) error {
	hostAssigned := host.Instance != nil || host.InstanceID != "" || host.TenantID != ""
	if hostAssigned && args.ExpectedInstanceID == "" {
		return dpuSafetyError("assigned-host recovery requires an approved owning-tenant contract")
	}
	switch {
	case instances == nil:
		return dpuSafetyError("attached or ambiguous recovery instance identity")
	case len(instances.GetInstances()) == 0 && !hostAssigned:
		return nil
	case hostAssigned && len(instances.GetInstances()) == 1:
		return validateAttachedInstance(instances.GetInstances()[0], host, args.ExpectedInstanceID, args.ExpectedTenantID)
	case hostAssigned && len(instances.GetInstances()) == 0:
		// REST lags Core after a release. Retrying lets the observer's bounded
		// read-failure budget absorb the lag, while any other REST owner stays terminal.
		instanceID, tenantID, err := hostInstanceIdentity(host)
		if err != nil {
			return err
		}
		if instanceID != args.ExpectedInstanceID || tenantID != args.ExpectedTenantID {
			return dpuSafetyError("attached instance requires matching instance and tenant IDs")
		}
		return temporal.NewApplicationError("REST still reports the released recovery instance", dpuRecoveryReleasePendingErrorType)
	default:
		return dpuSafetyError("attached or ambiguous recovery instance identity")
	}
}

func classifyDpuRecoveryReadError(err error) error {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.PermissionDenied, codes.Unauthenticated, codes.NotFound, codes.Unimplemented, codes.FailedPrecondition:
		return nonRetryableNICoError(err)
	default:
		return classifyNICoActivityError(err)
	}
}

func (m *Module) registerDpuRecoveryActivity(w worker.Worker, moduleName string) {
	w.RegisterWorkflow(dpuRecoveryObserverName, m.dpuRecoveryObserver)
	m.readDpuRecoveryActFn = temporalutil.RegisterActivity(w, moduleName, "read_dpu_recovery", m.activities.ReadDpuRecoveryActivity,
		temporalutil.DefaultFastTimeout, temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}))
}

func (m *Module) waitForDpuRecovery(ctx workflow.Context, args DpuRecoveryArgs) (result *dpurecovery.Result, returnErr error) {
	monitorStarted := workflow.Now(ctx)
	outcome := dpuRecoveryRejected
	defer func() {
		if temporal.IsCanceledError(returnErr) || ctx.Err() != nil {
			outcome = dpuRecoveryCancelled
		}
		recordDpuRecovery(ctx, args, monitorStarted, outcome, result, returnErr)
	}()
	if err := args.validate(); err != nil {
		return nil, err
	}
	var err error
	args.DataHall, err = m.routeDataHall(ctx, args.DataHall)
	if err != nil {
		return nil, err
	}
	info := workflow.GetInfo(ctx)
	if args.Action == "firmware" && (args.FirmwareRequest.WorkflowID != info.WorkflowExecution.ID || args.FirmwareRequest.RunID != info.WorkflowExecution.RunID) {
		return nil, fmt.Errorf("firmware request belongs to a different workflow run")
	}
	if workflow.GetVersion(ctx, "dpu-recovery-checkpoint-child", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		if encoded, err := json.Marshal(args); err != nil || len(encoded) > dpuRecoveryArgsByteLimit {
			return nil, fmt.Errorf("recovery arguments exceed the bounded checkpoint payload contract")
		}
		state := newDpuRecoveryCheckpoint(ctx, args)
		remaining := state.Deadline.Sub(workflow.Now(ctx))
		if remaining <= 0 {
			outcome = dpuRecoveryTimeout
			state.Result.Reason = "timeout: incident_deadline_expired"
			temporalutil.EscalateIncident(ctx, fmt.Errorf("%s", state.Result.Reason))
			return state.Result, nil
		}
		if m.tenantWorkflowExecutor == nil {
			return nil, fmt.Errorf("checkpointed recovery requires the process tenant workflow executor")
		}
		// Once observation starts, child failures require operator recovery and
		// must remain visible to timeout/escalation alerts.
		outcome = dpuRecoveryEscalated
		future, startErr := m.tenantWorkflowExecutor.ExecuteChild(ctx, workflowexec.TenantChildRequest{
			ID: workflowexec.AutoID(),
			Options: workflow.ChildWorkflowOptions{
				WaitForCancellation: true,
				// The observer enforces the original deadline. The server watchdog
				// also closes it when no worker is available to run that check.
				WorkflowExecutionTimeout: remaining + 30*time.Second,
			},
		}, dpuRecoveryObserverName, state)
		if startErr != nil {
			temporalutil.EscalateIncident(ctx, startErr)
			return nil, startErr
		}
		var observation dpuRecoveryObservation
		if err := future.Get(ctx, &observation); err != nil {
			if temporal.IsTimeoutError(err) {
				outcome = dpuRecoveryTimeout
			}
			temporalutil.EscalateIncident(ctx, err)
			workflow.GetLogger(ctx).Error("DPU recovery child failed; retain claim and allocation protection", "incident_key", args.IncidentKey, "error", err)
			return nil, err
		}
		if observation.Result == nil {
			err := fmt.Errorf("recovery child returned no observation; retain claim and protection")
			temporalutil.EscalateIncident(ctx, err)
			return nil, err
		}
		outcome = observation.Outcome
		if !observation.Result.Recovered {
			temporalutil.EscalateIncident(ctx, fmt.Errorf("recovery observer requires escalation: %s", observation.Result.Reason))
		}
		return observation.Result, nil
	}
	state := newDpuRecoveryCheckpoint(ctx, args)
	// Existing histories retain their original recovery-relative deadline.
	state.Deadline = state.Started.Add(args.Policy.Timeout)
	return m.observeDpuRecovery(ctx, state, false, &outcome)
}

func (m *Module) observeDpuRecovery(ctx workflow.Context, state dpuRecoveryCheckpoint, rollover bool, outcome *dpuRecoveryOutcome) (*dpurecovery.Result, error) {
	args := state.Args
	started, deadline := state.Started, state.Deadline
	result := state.Result
	*outcome = dpuRecoveryEscalated
	tracker := state.Progress.restore()
	failures, lastReason := state.Failures, state.LastReason
	reads := 0
	for workflow.Now(ctx).Before(deadline) {
		if rollover && temporalutil.HistoryBudgetReached(ctx) {
			if reads == 0 {
				result.Reason = "history_budget_without_progress"
				return result, nil
			}
			state.Progress = checkpointProgress(tracker)
			state.Failures, state.LastReason = failures, lastReason
			// The last sample is useful to operators but is not needed to resume
			// observation. Keep checkpoints independent of inventory payload size.
			checkpointResult := *result
			checkpointResult.Details = ""
			state.Result = &checkpointResult
			if err := state.validateCheckpoint(ctx); err != nil {
				result.Reason = "unsafe_continuation: " + err.Error()
				return result, nil
			}
			workflow.GetLogger(ctx).Info("DPU recovery checkpoint", "incident_key", args.IncidentKey,
				"host_machine_id", args.HostMachineID, "owner_run_id", state.Owner.RunID,
				"deadline", deadline, "history_events", workflow.GetInfo(ctx).GetCurrentHistoryLength(),
				"history_bytes", workflow.GetInfo(ctx).GetCurrentHistorySize())
			return nil, workflow.NewContinueAsNewError(ctx, dpuRecoveryObserverName, state)
		}
		remaining := deadline.Sub(workflow.Now(ctx))
		sample, readErr := m.readDpuRecoveryActFn(ctx, args,
			temporalutil.WithActivityStartToCloseTimeout(min(30*time.Second, remaining)),
			temporalutil.WithActivityScheduleToCloseTimeout(remaining)).Get(ctx)
		reads++
		now := workflow.Now(ctx)
		if temporal.IsCanceledError(readErr) || ctx.Err() != nil {
			workflow.GetLogger(ctx).Error("DPU recovery cancelled; host claim remains held", "host_machine_id", args.HostMachineID, "incident_key", args.IncidentKey)
			if readErr != nil {
				return nil, readErr
			}
			return nil, ctx.Err()
		}
		delay := args.Policy.PollInterval
		if readErr != nil {
			tracker.resetHealth(now)
			failures++
			lastReason = "read_failure"
			var appErr *temporal.ApplicationError
			if errors.As(readErr, &appErr) && appErr.NonRetryable() {
				lastReason = "terminal_read_failure"
			}
			details, _ := json.Marshal(map[string]string{"error": readErr.Error(), "contract_reference": args.Policy.ContractReference})
			result.Details = string(details)
			if lastReason == "terminal_read_failure" || failures >= args.Policy.MaxReadFailures {
				break
			}
			// The observer alone retries, with bounded backoff. Power and reprovision
			// activities never appear in this loop.
			delay = min(args.Policy.PollInterval*time.Duration(1<<min(failures-1, 4)), max(args.Policy.PollInterval, time.Minute))
		} else {
			failures = 0
			details, _ := json.Marshal(sample)
			result.Details = string(details)
			if sample == nil {
				lastReason = "missing_observation"
				break
			}
			recovered, reason := tracker.observe(sample, args, started, now)
			lastReason = reason
			if !now.Before(deadline) {
				break
			}
			if recovered {
				*outcome = dpuRecoveryRecovered
				result.Recovered = true
				result.Reason = reason
				result.VerifiedAt = now
				// Evidence must be consumed promptly by the same Temporal execution.
				result.ValidUntil = minRecoveryTime(tracker.lastHealthy.Add(args.Policy.MaxHealthAge), now.Add(5*time.Minute))
				return result, nil
			}
			if reason == "terminal_state" || reason == "ambiguous_health_source" || reason == "unmatched_reprovision_request" {
				break
			}
		}
		remaining = deadline.Sub(workflow.Now(ctx))
		if remaining <= 0 {
			break
		}
		if err := workflow.Sleep(ctx, min(delay, remaining)); err != nil {
			workflow.GetLogger(ctx).Error("DPU recovery cancelled; host claim remains held", "host_machine_id", args.HostMachineID, "incident_key", args.IncidentKey)
			return nil, err
		}
	}
	result.Reason = lastReason
	if !workflow.Now(ctx).Before(deadline) {
		*outcome = dpuRecoveryTimeout
		result.Reason = "timeout: " + lastReason
	}
	workflow.GetLogger(ctx).Error("DPU recovery requires operator escalation; host claim remains held",
		"host_machine_id", args.HostMachineID, "dpu_machine_ids", args.DpuMachineIDs, "incident_key", args.IncidentKey,
		"action", args.Action, "reason", result.Reason, "details", result.Details)
	return result, nil
}

func minRecoveryTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
