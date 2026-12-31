// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"strings"
	"testing"

	nicopb "github.com/NVIDIA/infra-controller/rest-api/proto/core/gen/v1"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestDpuPowerActivityUsesExistingAdminRPC(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	tests := []struct {
		name                string
		noAdmin             bool
		assigned            bool
		wrongRelation       bool
		ambiguous           bool
		missingDpu          bool
		conflictingRelation bool
		readErr             error
		siteID              *string
		restErr             bool
		acknowledged        bool
		expectedInstanceID  string
		expectedTenantID    string
		restTenantOrg       string
		noRest              bool
		unprotected         bool
		otherHold           bool
		acknowledgeOnly     bool
		powerErr            error
		wantError           string
		wantDispatch        int
		wantOutcome         string
		wantStage           string
	}{
		{name: "admin transport required", wantOutcome: "configuration_failure", wantStage: "configuration", noAdmin: true, wantError: "admin gRPC client not configured"},
		{name: "REST transport required", wantOutcome: "configuration_failure", wantStage: "configuration", noRest: true, wantError: "REST client not configured"},
		{name: "unassigned protected host", wantOutcome: "accepted", wantStage: "submission", wantDispatch: 1},
		{name: "unprotected unassigned host", wantOutcome: "accepted", wantStage: "submission", unprotected: true, wantDispatch: 1},
		{name: "unprotected attached host blocked", wantOutcome: "rejected", wantStage: "preflight", assigned: true, acknowledged: true, unprotected: true, wantError: "HostUpdateInProgress"},
		{name: "attached host with another PreventAllocations alert blocked", wantOutcome: "rejected", wantStage: "preflight", assigned: true, acknowledged: true, otherHold: true, wantError: "HostUpdateInProgress"},
		{name: "attached instance blocked", wantOutcome: "rejected", wantStage: "preflight", assigned: true, wantError: "attached or ambiguous instance"},
		{name: "acknowledged attached instance", wantOutcome: "accepted", wantStage: "submission", assigned: true, acknowledged: true, wantDispatch: 1},
		{name: "mismatched expected instance", wantOutcome: "rejected", wantStage: "preflight", assigned: true, acknowledged: true, expectedInstanceID: "instance-2", wantError: "matching instance and tenant IDs"},
		{name: "tenant organization is not the tenant UUID", wantOutcome: "rejected", wantStage: "preflight", assigned: true, acknowledged: true, expectedTenantID: "tenant-org-1", wantError: "matching instance and tenant IDs"},
		{name: "REST tenant organization differs from Core", wantOutcome: "rejected", wantStage: "preflight", assigned: true, acknowledged: true, restTenantOrg: "tenant-org-2", wantError: "matching instance and tenant IDs"},
		{name: "unassigned host rejects acknowledgement with expected IDs", wantOutcome: "rejected", wantStage: "preflight", acknowledged: true, wantError: "unassigned host cannot carry"},
		{name: "unassigned host rejects acknowledgement alone", wantOutcome: "rejected", wantStage: "preflight", acknowledgeOnly: true, wantError: "unassigned host cannot carry"},
		{name: "unassigned host rejects expected instance ID", wantOutcome: "rejected", wantStage: "preflight", expectedInstanceID: "instance-1", wantError: "unassigned host cannot carry"},
		{name: "unassigned host rejects expected tenant ID", wantOutcome: "rejected", wantStage: "preflight", expectedTenantID: "tenant-1", wantError: "unassigned host cannot carry"},
		{name: "multiple attached instances", wantOutcome: "rejected", wantStage: "preflight", ambiguous: true, acknowledged: true, wantError: "attached or ambiguous instance"},
		{name: "missing DPU", wantOutcome: "rejected", wantStage: "preflight", missingDpu: true, wantError: "identity is missing"},
		{name: "conflicting host relations", wantOutcome: "rejected", wantStage: "preflight", conflictingRelation: true, wantError: "host relation"},
		{name: "failed read prevents dispatch", wantOutcome: "preflight_failure", wantStage: "preflight", readErr: status.Error(codes.Unavailable, "read failed"), wantError: "read failed"},
		{name: "failed REST host read prevents dispatch", wantOutcome: "preflight_failure", wantStage: "preflight", restErr: true, wantError: "read host identity"},
		{name: "wrong host relation", wantOutcome: "rejected", wantStage: "preflight", wrongRelation: true, wantError: "host relation"},
		{name: "missing requested site", wantOutcome: "rejected", wantStage: "preflight", siteID: strPtr(""), wantError: "site_id is required"},
		{name: "wrong requested site", wantOutcome: "rejected", wantStage: "preflight", siteID: strPtr("other-site"), wantError: "host identity or site is mismatched"},
		{name: "ambiguous dispatch surfaces without a retry", wantOutcome: "ambiguous_failure", wantStage: "submission", powerErr: status.Error(codes.DeadlineExceeded, "response lost"), wantError: "response lost", wantDispatch: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dispatched := 0
			conn, err := grpc.NewClient("passthrough:///unused",
				grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})),
				grpc.WithUnaryInterceptor(func(_ context.Context, method string, request, response any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
					switch method {
					case nicopb.Forge_FindMachinesByIds_FullMethodName:
						if tt.readErr != nil {
							return tt.readErr
						}
						hostID := "host-1"
						if tt.wrongRelation {
							hostID = "other-host"
						}
						health := &nicopb.HealthReport{Alerts: []*nicopb.HealthProbeAlert{
							{Id: "HostUpdateInProgress", Classifications: []string{"SuppressExternalAlerting"}},
							{Id: "PoweredOff", Classifications: []string{"PreventAllocations"}},
							{Id: "HostUpdateInProgress", Classifications: []string{"PreventAllocations"}},
						}}
						switch {
						case tt.unprotected:
							health.Alerts = health.Alerts[:1]
						case tt.otherHold:
							health.Alerts = health.Alerts[:2]
						}
						response.(*nicopb.MachineList).Machines = []*nicopb.Machine{
							{Id: &nicopb.MachineId{Id: "host-1"}, MachineType: nicopb.MachineType_HOST, Health: health},
							{Id: &nicopb.MachineId{Id: "dpu-1"}, MachineType: nicopb.MachineType_DPU, Status: &nicopb.MachineStatus{AssociatedHostMachineId: &nicopb.MachineId{Id: hostID}}},
						}
						if tt.missingDpu {
							response.(*nicopb.MachineList).Machines = response.(*nicopb.MachineList).Machines[:1]
						}
						if tt.conflictingRelation {
							response.(*nicopb.MachineList).Machines[1].AssociatedHostMachineId = &nicopb.MachineId{Id: "other-host"} //nolint:SA1019 // The check covers the old and the new field.
						}
					case nicopb.Forge_FindInstanceByMachineID_FullMethodName:
						if tt.assigned || tt.ambiguous {
							instance := &nicopb.Instance{Id: &nicopb.InstanceId{Value: "instance-1"}, Config: &nicopb.InstanceConfig{Tenant: &nicopb.TenantConfig{TenantOrganizationId: "tenant-org-1"}}}
							response.(*nicopb.InstanceList).Instances = []*nicopb.Instance{instance}
						}
						if tt.ambiguous {
							response.(*nicopb.InstanceList).Instances = append(response.(*nicopb.InstanceList).Instances, &nicopb.Instance{})
						}
					case nicopb.Forge_AdminPowerControl_FullMethodName:
						dispatched++
						power := request.(*nicopb.AdminPowerControlRequest)
						if power.GetMachineId() != "dpu-1" || power.GetAction() != nicopb.AdminPowerControlRequest_GracefulRestart {
							t.Errorf("unexpected power request: %v", power)
						}
						return tt.powerErr
					default:
						t.Fatalf("unexpected RPC %q", method)
					}
					return nil
				}),
			)
			if err != nil {
				t.Fatal(err)
			}
			admin := &adminClient{connect: func() (*grpc.ClientConn, nicopb.ForgeClient, error) { return conn, nicopb.NewForgeClient(conn), nil }}
			t.Cleanup(func() { _ = conn.Close() })
			if tt.noAdmin {
				admin = nil
			}
			reader, meter := dpuMetricReader(t)
			counter, err := meter.Int64Counter("maestro_nico_dpu_power_requests_total")
			if err != nil {
				t.Fatal(err)
			}
			var rest *client
			if !tt.noRest {
				rest = restClient(t, func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/v2/org/test/nico/machine/host-1" {
						t.Errorf("unexpected REST path %q", r.URL.Path)
						w.WriteHeader(http.StatusNotFound)
						return
					}
					if tt.restErr {
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					host := dpuTestHost()
					if tt.assigned {
						host = dpuTestAssignedHost()
						host.Tenant = &TenantSummary{Org: "tenant-org-1"}
						if tt.restTenantOrg != "" {
							host.Tenant.Org = tt.restTenantOrg
						}
					}
					writeJSON(t, w, host)
				})
			}
			a := &activities{metrics: nicoActivityMetrics{dpuPowerRequests: counter}, dpuRemediationEnabled: true, halls: []dataHallEntry{{cluster: "dh1", admin: admin, client: rest}}}
			siteID := dpuTestSiteID
			if tt.siteID != nil {
				siteID = *tt.siteID
			}
			req := DpuTargetRequest{HostMachineID: "host-1", DpuMachineID: "dpu-1", SiteID: siteID}
			if tt.acknowledgeOnly {
				req.AcknowledgeAttachedInstance = true
			}
			if tt.acknowledged {
				req.AcknowledgeAttachedInstance = true
				req.ExpectedInstanceID = "instance-1"
				req.ExpectedTenantID = "tenant-1"
			}
			if tt.expectedInstanceID != "" {
				req.ExpectedInstanceID = tt.expectedInstanceID
			}
			if tt.expectedTenantID != "" {
				req.ExpectedTenantID = tt.expectedTenantID
			}
			result, err := executeTestActivity(t, a.DpuPowerActivity, DpuPowerArgs{DataHall: "dh1", DpuTargetRequest: req})
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) || result != nil {
					t.Fatalf("result = %#v, error = %v; want %q", result, err, tt.wantError)
				}
			} else if err != nil || result == nil || !result.Accepted || result.DpuMachineID != "dpu-1" || result.SiteID != dpuTestSiteID || result.Action != "GracefulRestart" {
				t.Fatalf("result = %#v, error = %v", result, err)
			}
			assertDpuCounter(t, reader, "maestro_nico_dpu_power_requests_total", map[string]string{"outcome": tt.wantOutcome, "stage": tt.wantStage})
			if dispatched != tt.wantDispatch {
				t.Fatalf("power dispatches = %d, want %d", dispatched, tt.wantDispatch)
			}
		})
	}
}

func TestDpuPowerActivityRejectsBeforeDispatchWhenDisabled(t *testing.T) {
	requests := 0
	restClient := restClient(t, func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.WriteHeader(http.StatusInternalServerError)
	})
	a := &activities{halls: []dataHallEntry{{cluster: "dh1", client: restClient}}}
	result, err := executeTestActivity(t, a.DpuPowerActivity, DpuPowerArgs{DataHall: "dh1", DpuTargetRequest: DpuTargetRequest{
		HostMachineID: "host-1", DpuMachineID: "dpu-1",
	}})
	if err == nil || result != nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("DpuPowerActivity() = %#v, %v; want disabled rejection", result, err)
	}
	if requests != 0 {
		t.Fatalf("NICo requests = %d, want 0", requests)
	}
}

func TestDpuPowerFailureOutcome(t *testing.T) {
	for _, tt := range []struct {
		code codes.Code
		want string
	}{
		{codes.PermissionDenied, "rejected"},
		{codes.InvalidArgument, "rejected"},
		{codes.NotFound, "rejected"},
		{codes.FailedPrecondition, "rejected"},
		{codes.Unauthenticated, "rejected"},
		{codes.DeadlineExceeded, "ambiguous_failure"},
		{codes.Unavailable, "ambiguous_failure"},
		{codes.Internal, "ambiguous_failure"},
	} {
		t.Run(tt.code.String(), func(t *testing.T) {
			err := fmt.Errorf("wrapped: %w", status.Error(tt.code, "failure"))
			if got := dpuPowerFailureOutcome(err); got != tt.want {
				t.Fatalf("outcome = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestDpuPowerBindingDoesNotRetryAmbiguousDispatch(t *testing.T) {
	cfg := validConfig()
	w := workertest.NewRecordingWorker()
	mod, err := NewModule(&cfg, w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mod.Close() })
	if _, ok := w.Activities["nico/dpu_power"]; !ok {
		t.Fatal("DPU power activity was not registered")
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	calls := 0
	env.RegisterActivityWithOptions(func(_ context.Context, args DpuPowerArgs) (*DpuPowerResult, error) {
		calls++
		if args.DataHall != "dh1" || args.HostMachineID != "host-1" || args.DpuMachineID != "dpu-1" || args.SiteID != dpuTestSiteID || args.IncidentKey != "incident-1" ||
			args.ExpectedInstanceID != "instance-1" || args.ExpectedTenantID != "tenant-1" || !args.AcknowledgeAttachedInstance {
			t.Errorf("wrong routed args: %#v", args)
		}
		return nil, status.Error(codes.DeadlineExceeded, "response lost after dispatch")
	}, activity.RegisterOptions{Name: "nico/dpu_power"})
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
		_, _, err := repl.Execute(`nico.dpu_power("dh1", "host-1", "dpu-1", site_id="` + dpuTestSiteID + `", incident_key="incident-1", expected_instance_id="instance-1", expected_tenant_id="tenant-1", acknowledge_attached_instance=True)`)
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "response lost after dispatch") {
		t.Fatalf("workflow error = %v", err)
	}
	if calls != 1 {
		t.Fatalf("activity attempts = %d, want 1", calls)
	}
}
