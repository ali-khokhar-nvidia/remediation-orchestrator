// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	nicopb "github.com/NVIDIA/infra-controller/rest-api/proto/core/gen/v1"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func preservationTestContract(now time.Time) *DpuPreservationContract {
	return &DpuPreservationContract{Reference: "tenant-opt-in", InstanceID: "instance-1", TenantID: "11111111-1111-4111-8111-111111111111", TenantOrg: "tenant-org-1", MaintenanceReference: "exclusive-maintenance", ReleaseGuardQualification: "qualified-release-guard", CoreBuildVersion: "qualified-core", ExpiresAt: now.Add(time.Hour)}
}

func TestMachineProjectsRESTTenantOrganizationSeparatelyFromUUID(t *testing.T) {
	var host Machine
	if err := json.Unmarshal([]byte(`{"id":"host-1","tenantId":"11111111-1111-4111-8111-111111111111","tenant":{"org":"tenant-org-1"}}`), &host); err != nil {
		t.Fatal(err)
	}
	if host.TenantID != "11111111-1111-4111-8111-111111111111" || host.Tenant == nil || host.Tenant.Org != "tenant-org-1" {
		t.Fatalf("REST tenant mapping: %+v", host)
	}
	value, err := host.Attrs()["tenant_org"].ToStarValue(nil, "tenant_org")
	if err != nil || value.String() != `"tenant-org-1"` {
		t.Fatalf("Starlark tenant_org=%v error=%v", value, err)
	}
}

func TestPreservingRepairUsesOnlyExistingRestartAndRejectsUnsafePreconditions(t *testing.T) {
	for _, scenario := range []struct {
		name                                                                          string
		disabled, expired, noGuard, ownerChanged, stateChanged, noApproval, ambiguous bool
		dispatchError                                                                 error
		preflightDelay                                                                time.Duration
		changedTenantID, changedTenantOrg, missingTenant, embeddedTenantChanged       bool
		wrongSite                                                                     bool
		want                                                                          string
		dispatches                                                                    int
	}{
		{name: "accepted", dispatches: 1},
		{name: "disabled", disabled: true, want: "disabled"},
		{name: "expired approval", expired: true, want: "expire"},
		{name: "approval valid immediately before expiry", preflightDelay: time.Hour - time.Nanosecond, dispatches: 1},
		{name: "approval expires at dispatch", preflightDelay: time.Hour, want: "expire"},
		{name: "approval expires during preflight", preflightDelay: time.Hour + time.Nanosecond, want: "expire"},
		{name: "missing deletion guard", noGuard: true, want: "deletion protection"},
		{name: "changed owner", ownerChanged: true, want: "ownership changed"},
		{name: "wrong REST host site", wrongSite: true, want: "host or site mismatch"},
		{name: "changed REST tenant UUID", changedTenantID: true, want: "expected REST/Core"},
		{name: "changed REST tenant organization", changedTenantOrg: true, want: "expected REST/Core"},
		{name: "missing REST tenant mapping", missingTenant: true, want: "expected REST/Core"},
		{name: "embedded REST tenant UUID mismatch", embeddedTenantChanged: true, want: "embedded REST Instance tenant"},
		{name: "changed failed state", stateChanged: true, want: "unchanged failed"},
		{name: "missing prior tenant approval", noApproval: true, want: "tenant-approved"},
		{name: "ambiguous identity", ambiguous: true, want: "ambiguous"},
		{name: "ambiguous response is never retried", dispatchError: status.Error(codes.DeadlineExceeded, "response lost"), want: "response lost", dispatches: 1},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			clockNow := now
			dispatched := 0
			conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})), grpc.WithUnaryInterceptor(func(_ context.Context, method string, request, response any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
				switch method {
				case nicopb.Forge_Version_FullMethodName:
					response.(*nicopb.BuildInfo).BuildVersion = "qualified-core"
				case nicopb.Forge_FindInstanceByMachineID_FullMethodName:
					tenant := "tenant-org-1"
					if scenario.ownerChanged {
						tenant = "another-tenant"
					}
					response.(*nicopb.InstanceList).Instances = []*nicopb.Instance{{Id: &nicopb.InstanceId{Value: "instance-1"}, MachineId: &nicopb.MachineId{Id: "host-1"}, Config: &nicopb.InstanceConfig{Tenant: &nicopb.TenantConfig{TenantOrganizationId: tenant}}, Status: &nicopb.InstanceStatus{Tenant: &nicopb.InstanceTenantStatus{State: nicopb.TenantState_FAILED}}}}
				case nicopb.Forge_FindMachinesByIds_FullMethodName:
					host := &nicopb.Machine{Id: &nicopb.MachineId{Id: "host-1"}, MachineType: nicopb.MachineType_HOST, State: "Assigned/Failed", StateVersion: "failed-version", Status: &nicopb.MachineStatus{AssociatedDpuMachineIds: []*nicopb.MachineId{{Id: "dpu-1"}}}}
					dpu := &nicopb.Machine{Id: &nicopb.MachineId{Id: "dpu-1"}, MachineType: nicopb.MachineType_DPU, State: "Assigned/Failed", Status: &nicopb.MachineStatus{AssociatedHostMachineId: &nicopb.MachineId{Id: "host-1"}}}
					if scenario.stateChanged {
						host.StateVersion = "new-version"
					}
					response.(*nicopb.MachineList).Machines = []*nicopb.Machine{host, dpu}
					if scenario.ambiguous {
						response.(*nicopb.MachineList).Machines = append(response.(*nicopb.MachineList).Machines, dpu)
					}
				case nicopb.Forge_ListDpuWaitingForReprovisioning_FullMethodName:
					response.(*nicopb.DpuReprovisioningListResponse).Dpus = []*nicopb.DpuReprovisioningListResponse_DpuReprovisioningListItem{{Id: &nicopb.MachineId{Id: "dpu-1"}, RequestedAt: timestamppb.New(now.Add(-time.Hour)), InitiatedAt: timestamppb.New(now.Add(-time.Minute)), UserApprovalReceived: !scenario.noApproval}}
				case nicopb.Forge_ListHostsWaitingForReprovisioning_FullMethodName:
					clockNow = now.Add(scenario.preflightDelay)
				case nicopb.Forge_TriggerDpuReprovisioning_FullMethodName:
					dispatched++
					got := request.(*nicopb.DpuReprovisioningRequest)
					if got.GetMachineId().GetId() != "host-1" || got.GetMode() != nicopb.DpuReprovisioningRequest_Restart {
						t.Fatalf("unsafe dispatch: %v", got)
					}
					return scenario.dispatchError
				default:
					t.Fatalf("unexpected or destructive RPC: %s", method)
				}
				return nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			admin := &adminClient{connect: func() (*grpc.ClientConn, nicopb.ForgeClient, error) { return conn, nicopb.NewForgeClient(conn), nil }}
			rest := restClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Fatalf("unexpected REST mutation: %s", r.Method)
				}
				classifications := []string{"PreventAllocations", "PreventInstanceDeletion"}
				if scenario.noGuard {
					classifications = []string{"PreventAllocations"}
				}
				host := &Machine{ID: "host-1", SiteID: "site-1", InstanceID: "instance-1", TenantID: "11111111-1111-4111-8111-111111111111", Tenant: &TenantSummary{Org: "tenant-org-1"}, Health: &Health{Alerts: []*Alert{{ID: "HostUpdateInProgress", Classifications: classifications}}}}
				if scenario.wrongSite {
					host.SiteID = "other-site"
				}
				if scenario.changedTenantID {
					host.TenantID = "22222222-2222-4222-8222-222222222222"
				}
				if scenario.changedTenantOrg {
					host.Tenant.Org = "another-org"
				}
				if scenario.missingTenant {
					host.Tenant = nil
				}
				if scenario.embeddedTenantChanged {
					host.Instance = &Instance{ID: "instance-1", TenantID: "22222222-2222-4222-8222-222222222222"}
				}
				if encodeErr := json.NewEncoder(w).Encode(host); encodeErr != nil {
					t.Error(encodeErr)
				}
			})
			c := preservationTestContract(now)
			if scenario.expired {
				c.ExpiresAt = now.Add(-time.Second)
			}
			a := &activities{dpuRemediationEnabled: !scenario.disabled, halls: []dataHallEntry{{cluster: "dh1", admin: admin, client: rest}}}
			result, err := a.dpuPreservingRepair(t.Context(), dpuPreservingRepairArgs{DataHall: "dh1", SiteID: "site-1", HostMachineID: "host-1", DpuMachineID: "dpu-1", IncidentKey: "incident-1", HostStateVersion: "failed-version", Contract: c}, func() time.Time { return clockNow })
			if scenario.want != "" {
				if err == nil || !strings.Contains(err.Error(), scenario.want) {
					t.Fatalf("error=%v want=%s", err, scenario.want)
				}
			} else if err != nil || result.Mode != "Restart" || len(result.RepairPending) != 1 {
				t.Fatalf("result=%v error=%v", result, err)
			}
			if dispatched != scenario.dispatches {
				t.Fatalf("dispatches=%d want=%d", dispatched, scenario.dispatches)
			}
		})
	}
}

func TestPreservingRecoveryNeedsNewInitiationThenClearance(t *testing.T) {
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, advanced := range []bool{false, true} {
		args := recoveryTestArgs("firmware")
		args.FirmwareRequest.Mode = "Restart"
		args.FirmwareRequest.Preservation = preservationTestContract(started)
		original := dpuRepairPending{RequestedAt: started.Add(-time.Hour), InitiatedAt: started.Add(-time.Minute)}
		args.FirmwareRequest.RepairPending = map[string]dpuRepairPending{"dpu-1": original}
		tracker := &dpuRecoveryTracker{}
		pending := recoveryTestSample(started.Add(time.Second))
		pending.Dpus[0].Pending = true
		pending.Dpus[0].PendingRequestedAt = original.RequestedAt
		pending.Dpus[0].PendingInitiatedAt = original.InitiatedAt
		if advanced {
			pending.Dpus[0].PendingInitiatedAt = started.Add(time.Second)
		}
		if recovered, _ := tracker.observe(pending, args, started, started.Add(time.Second)); recovered {
			t.Fatal("pending work proved completion")
		}
		for _, seconds := range []int{2, 4} {
			now := started.Add(time.Duration(seconds) * time.Second)
			recovered, _ := tracker.observe(recoveryTestSample(now), args, started, now)
			if recovered != (advanced && seconds == 4) {
				t.Fatalf("advanced=%v at=%d recovered=%v", advanced, seconds, recovered)
			}
		}
	}
}

func TestPreservingOverrideProtectsAllocationAndDeletion(t *testing.T) {
	rest, err := buildHealthOverrideREST("dpu-preserving-repair")
	if err != nil {
		t.Fatal(err)
	}
	if rest.Source != "overrides.dpu-preserving-repair" || len(rest.Alerts) != 1 {
		t.Fatal("mismatched override source")
	}
	for _, name := range []string{"PreventAllocations", "PreventInstanceDeletion"} {
		if !strings.Contains(strings.Join(rest.Alerts[0].Classifications, ","), name) {
			t.Fatalf("missing protection %s", name)
		}
	}
}

func TestPreservingBindingDoesNotRetryAmbiguousRestart(t *testing.T) {
	cfg := validConfig()
	mod, err := NewModule(&cfg, workertest.NewRecordingWorker())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mod.Close() })
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	now := time.Now()
	env.SetStartTime(now)
	calls := 0
	env.RegisterActivityWithOptions(func(_ context.Context, args dpuPreservingRepairArgs) (*DpuReprovisionResult, error) {
		calls++
		if args.HostMachineID != "host-1" || args.HostStateVersion != "failed-version" || args.Contract.InstanceID != "instance-1" || args.Contract.TenantID != "11111111-1111-4111-8111-111111111111" || args.Contract.TenantOrg != "tenant-org-1" {
			t.Errorf("incorrect arguments: %+v", args)
		}
		return nil, status.Error(codes.DeadlineExceeded, "restart response lost")
	}, activity.RegisterOptions{Name: "nico/dpu_preserving_reprovision_restart"})
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
		_, _, err := repl.Execute(fmt.Sprintf(`contract = nico.dpu_preservation_contract("tenant-opt-in", "instance-1", "11111111-1111-4111-8111-111111111111", "tenant-org-1", "exclusive-maintenance", "qualified-release-guard", "qualified-core", %q)
nico.dpu_preserving_reprovision_restart("dh1", "site-1", "host-1", "dpu-1", "incident-1", "failed-version", contract)`, now.Add(time.Hour).Format(time.RFC3339)))
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "restart response lost") {
		t.Fatalf("workflow error=%v", err)
	}
	if calls != 1 {
		t.Fatalf("activity attempts=%d want=1", calls)
	}
}
