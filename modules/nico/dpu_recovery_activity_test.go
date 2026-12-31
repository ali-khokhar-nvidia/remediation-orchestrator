// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	nicopb "github.com/NVIDIA/infra-controller/rest-api/proto/core/gen/v1"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestReadDpuRecoveryVerifiesHostScopeAndOnlyReads(t *testing.T) {
	tests := []struct {
		name, action, wantError                                                                                        string
		assigned, unprotected, extraDpu, badRelation, badSite, pending, topOnly, both, missingRelation, conflictingTop bool
		preserving, lostPreservingOwner                                                                                bool
		lostRestTenant                                                                                                 bool
		confirmed, onlyInstanceID                                                                                      bool
		attachedInstance, restTenantID                                                                                 string
		restOnlyInstance                                                                                               string
		wantRetryable                                                                                                  bool
	}{
		{name: "restart snapshot", action: "restart"},
		{name: "top-level association", action: "restart", topOnly: true},
		{name: "both associations", action: "restart", both: true},
		{name: "missing association", action: "restart", missingRelation: true, wantError: "host relation"},
		{name: "conflicting top-level association", action: "restart", conflictingTop: true, wantError: "host relation"},
		{name: "firmware snapshot", action: "firmware", pending: true},
		{name: "assigned host", action: "restart", assigned: true, wantError: "assigned-host recovery"},
		{name: "lost allocation exclusion", action: "restart", unprotected: true, wantError: "allocation exclusion"},
		{name: "firmware must cover all DPUs", action: "firmware", extraDpu: true, wantError: "complete authoritative host DPU set"},
		{name: "changed association", action: "restart", badRelation: true, wantError: "host relation"},
		{name: "changed site", action: "restart", badSite: true, wantError: "host identity or site"},
		{name: "restart overlaps firmware", action: "restart", pending: true, wantError: "pending firmware work"},
		{name: "preserving recovery reads Core health", action: "firmware", pending: true, preserving: true},
		{name: "preserving recovery rejects changed owner", action: "firmware", preserving: true, lostPreservingOwner: true, wantError: "ownership changed"},
		{name: "preserving recovery rejects changed REST tenant", action: "firmware", preserving: true, lostRestTenant: true, wantError: "expected REST/Core"},
		{name: "preserving recovery rejects lost hold", action: "firmware", preserving: true, unprotected: true, wantError: "deletion protection"},
		{name: "attached restart with confirmed IDs", action: "restart", confirmed: true, attachedInstance: "instance-1"},
		{name: "attached restart continues after instance release", action: "restart", confirmed: true},
		{name: "attached restart rejects changed tenant", action: "restart", confirmed: true, attachedInstance: "instance-1", restTenantID: "tenant-2", wantError: "matching instance and tenant IDs"},
		{name: "attached restart retries while REST lags release", action: "restart", confirmed: true, restOnlyInstance: "instance-1", wantError: "released recovery instance", wantRetryable: true},
		{name: "attached restart rejects REST-only replaced instance", action: "restart", confirmed: true, restOnlyInstance: "instance-2", wantError: "matching instance and tenant IDs"},
		{name: "attached restart rejects replaced instance", action: "restart", confirmed: true, attachedInstance: "instance-2", wantError: "matching instance and tenant IDs"},
		{name: "attached restart requires confirmed IDs", action: "restart", attachedInstance: "instance-1", wantError: "assigned-host recovery"},
		{name: "confirmed IDs are restart only", action: "firmware", pending: true, confirmed: true, wantError: "only supported for restart"},
		{name: "confirmed IDs are provided together", action: "restart", confirmed: true, onlyInstanceID: true, wantError: "provided together"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()
			pendingTime := now
			if tt.preserving {
				pendingTime = now.Add(-time.Minute)
			}
			conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})),
				grpc.WithUnaryInterceptor(func(_ context.Context, method string, _ any, response any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
					switch method {
					case nicopb.Forge_FindMachinesByIds_FullMethodName:
						host := &nicopb.Machine{Id: &nicopb.MachineId{Id: "host-1"}, MachineType: nicopb.MachineType_HOST, State: "Ready", Status: &nicopb.MachineStatus{AssociatedDpuMachineIds: []*nicopb.MachineId{{Id: "dpu-1"}}}}
						if tt.preserving {
							host.State = "Assigned/Ready"
						}
						dpu := &nicopb.Machine{Id: &nicopb.MachineId{Id: "dpu-1"}, MachineType: nicopb.MachineType_DPU, State: "Ready", Status: &nicopb.MachineStatus{AssociatedHostMachineId: &nicopb.MachineId{Id: "host-1"}, LastObservationTime: timestamppb.New(now)}}
						if tt.topOnly || tt.both {
							dpu.AssociatedHostMachineId = &nicopb.MachineId{Id: "host-1"} //nolint:SA1019 // The check covers the old and the new field.
						}
						if tt.topOnly || tt.missingRelation {
							dpu.Status.AssociatedHostMachineId = nil
						}
						if tt.conflictingTop {
							dpu.AssociatedHostMachineId = &nicopb.MachineId{Id: "other-host"} //nolint:SA1019 // The check covers the old and the new field.
						}
						if tt.extraDpu {
							host.Status.AssociatedDpuMachineIds = append(host.Status.AssociatedDpuMachineIds, &nicopb.MachineId{Id: "dpu-2"})
						}
						if tt.badRelation {
							dpu.Status.AssociatedHostMachineId.Id = "other-host"
						}
						response.(*nicopb.MachineList).Machines = []*nicopb.Machine{host, dpu}
					case nicopb.Forge_FindInstanceByMachineID_FullMethodName:
						instanceID, tenant := tt.attachedInstance, "tenant-org-1"
						if tt.preserving {
							instanceID = "instance-1"
						}
						if tt.lostPreservingOwner {
							tenant = "other-tenant"
						}
						if instanceID != "" {
							response.(*nicopb.InstanceList).Instances = []*nicopb.Instance{{Id: &nicopb.InstanceId{Value: instanceID}, MachineId: &nicopb.MachineId{Id: "host-1"}, Config: &nicopb.InstanceConfig{Tenant: &nicopb.TenantConfig{TenantOrganizationId: tenant}}, Status: &nicopb.InstanceStatus{Tenant: &nicopb.InstanceTenantStatus{State: nicopb.TenantState_READY}}}}
						}
					case nicopb.Forge_Version_FullMethodName:
						response.(*nicopb.BuildInfo).BuildVersion = "qualified-core"
					case nicopb.Forge_ListMachineHealthReports_FullMethodName:
						response.(*nicopb.ListHealthReportResponse).HealthReportEntries = []*nicopb.HealthReportEntry{{Report: &nicopb.HealthReport{Source: "dpu-health", ObservedAt: timestamppb.New(now), Successes: []*nicopb.HealthProbeSuccess{{Id: "network-ready"}}}}}
					case nicopb.Forge_ListDpuWaitingForReprovisioning_FullMethodName:
						if tt.pending {
							response.(*nicopb.DpuReprovisioningListResponse).Dpus = []*nicopb.DpuReprovisioningListResponse_DpuReprovisioningListItem{{Id: &nicopb.MachineId{Id: "dpu-1"}, RequestedAt: timestamppb.New(pendingTime), InitiatedAt: timestamppb.New(now), UpdateFirmware: true}}
						}
					default:
						t.Errorf("unexpected or mutating RPC %s", method)
					}
					return nil
				}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			admin := &adminClient{connect: func() (*grpc.ClientConn, nicopb.ForgeClient, error) { return conn, nicopb.NewForgeClient(conn), nil }}
			rest := restClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Fatalf("observer issued mutating HTTP request %s", r.Method)
				}
				var value any
				switch r.URL.Path {
				case "/v2/org/test/nico/machine/host-1":
					host := &Machine{ID: "host-1", SiteID: "site-1", Status: "Ready", Health: &Health{Alerts: []*Alert{{ID: "HostUpdateInProgress", Classifications: []string{"PreventAllocations"}}}}}
					if tt.preserving {
						host.InstanceID = "instance-1"
						host.TenantID = "11111111-1111-4111-8111-111111111111"
						host.Tenant = &TenantSummary{Org: "tenant-org-1"}
						if tt.lostRestTenant {
							host.TenantID = "22222222-2222-4222-8222-222222222222"
						}
						host.Health.Alerts[0].Classifications = append(host.Health.Alerts[0].Classifications, "PreventInstanceDeletion")
					}
					if tt.assigned {
						host.InstanceID = "instance-1"
					}
					if tt.restOnlyInstance != "" {
						host.InstanceID = tt.restOnlyInstance
						host.TenantID = "tenant-1"
					}
					if tt.attachedInstance != "" {
						host.InstanceID = tt.attachedInstance
						host.TenantID = "tenant-1"
						if tt.restTenantID != "" {
							host.TenantID = tt.restTenantID
						}
						host.Tenant = &TenantSummary{Org: "tenant-org-1"}
					}
					if tt.unprotected {
						host.Health = nil
					}
					if tt.badSite {
						host.SiteID = "other-site"
					}
					value = host
				case "/v2/org/test/nico/dpu/dpu-1":
					if r.URL.Query().Get("siteId") != "site-1" {
						t.Error("inventory lookup used wrong site")
					}
					value = &DpuMachine{ID: "dpu-1", SiteID: "site-1", HostMachineID: "host-1", SoftwareComponents: []DpuMachineSoftwareComponent{{Name: "nic", Version: "approved-version"}}}
				case "/v2/org/test/nico/machine/dpu-1/health-report":
					if tt.preserving {
						t.Fatal("preserving recovery used host REST health route for a DPU")
					}
					value = recoveryTestSample(now).Dpus[0].HealthReports
				default:
					t.Errorf("unexpected HTTP read %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if encodeErr := json.NewEncoder(w).Encode(value); encodeErr != nil {
					t.Error(encodeErr)
				}
			})
			acts := &activities{dpuRemediationEnabled: true, halls: []dataHallEntry{{cluster: "dh1", admin: admin, client: rest}}}
			args := recoveryTestArgs(tt.action)
			if tt.confirmed {
				args.ExpectedInstanceID = "instance-1"
				args.ExpectedTenantID = "tenant-1"
			}
			if tt.onlyInstanceID {
				args.ExpectedTenantID = ""
			}
			if args.FirmwareRequest != nil {
				args.FirmwareRequest.SubmittedAt = now.Add(-time.Second)
				args.FirmwareRequest.AcceptedAt = now
				if tt.preserving {
					args.FirmwareRequest.Mode = "Restart"
					args.FirmwareRequest.Preservation = preservationTestContract(now)
					args.FirmwareRequest.RepairPending = map[string]dpuRepairPending{"dpu-1": {RequestedAt: pendingTime, InitiatedAt: now.Add(-time.Minute)}}
				}
			}
			sample, err := acts.ReadDpuRecoveryActivity(t.Context(), args)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("error=%v want=%s", err, tt.wantError)
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.NonRetryable() == tt.wantRetryable {
					t.Fatalf("error=%v retryable=%v", err, tt.wantRetryable)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantHostState := "Ready"
			if tt.preserving {
				wantHostState = "Assigned/Ready"
			}
			if sample.HostState != wantHostState || len(sample.Dpus) != 1 || sample.Dpus[0].Pending != tt.pending || sample.Dpus[0].Versions["nic"] != "approved-version" || (tt.pending && (!sample.Dpus[0].PendingRequestedAt.Equal(pendingTime) || !sample.Dpus[0].PendingFirmware)) {
				t.Fatalf("snapshot=%+v", sample)
			}
		})
	}
}
