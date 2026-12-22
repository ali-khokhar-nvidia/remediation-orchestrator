// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

const dpuTestSiteID = "11111111-1111-4111-8111-111111111111"

func TestValidateDpuTargetUsesNICoHostRelationAndInstanceIdentity(t *testing.T) {
	tests := []struct {
		name      string
		enabled   bool
		host      Machine
		dpu       DpuMachine
		request   DpuTargetRequest
		wantError string
		wantReads int
	}{
		{
			name: "disabled blocks before reading NICo", host: dpuTestHost(), dpu: dpuTestMachine(),
			request: dpuTestRequest(), wantError: "disabled",
		},
		{
			name: "unassigned matching relation", enabled: true, host: dpuTestHost(), dpu: dpuTestMachine(),
			request: dpuTestRequest(), wantReads: 2,
		},
		{
			name: "wrong host response", enabled: true, host: Machine{ID: "other-host", SiteID: dpuTestSiteID}, dpu: dpuTestMachine(),
			request: dpuTestRequest(), wantError: "host identity", wantReads: 1,
		},
		{
			name: "missing host site", enabled: true, host: Machine{ID: "host-1"}, dpu: dpuTestMachine(),
			request: dpuTestRequest(), wantError: "site is missing", wantReads: 1,
		},
		{
			name: "requested site mismatch", enabled: true, host: dpuTestHost(), dpu: dpuTestMachine(),
			request:   DpuTargetRequest{HostMachineID: "host-1", DpuMachineID: "dpu-1", SiteID: "other-site"},
			wantError: "requested site", wantReads: 1,
		},
		{
			name: "DPU attached to another host", enabled: true, host: dpuTestHost(),
			dpu:     DpuMachine{ID: "dpu-1", SiteID: dpuTestSiteID, HostMachineID: "other-host"},
			request: dpuTestRequest(), wantError: "host relation", wantReads: 2,
		},
		{
			name: "DPU response site mismatch", enabled: true, host: dpuTestHost(),
			dpu:     DpuMachine{ID: "dpu-1", SiteID: "other-site", HostMachineID: "host-1"},
			request: dpuTestRequest(), wantError: "site is mismatched", wantReads: 2,
		},
		{
			name: "assigned host without acknowledgement", enabled: true, host: dpuTestAssignedHost(), dpu: dpuTestMachine(),
			request: dpuTestRequest(), wantError: "attached instance requires", wantReads: 2,
		},
		{
			name: "tenant without instance identity", enabled: true,
			host: Machine{ID: "host-1", SiteID: dpuTestSiteID, TenantID: "tenant-1"}, dpu: dpuTestMachine(),
			request: dpuTestRequest(), wantError: "attached instance requires", wantReads: 2,
		},
		{
			name: "assigned host with wrong instance", enabled: true, host: dpuTestAssignedHost(), dpu: dpuTestMachine(),
			request:   DpuTargetRequest{HostMachineID: "host-1", DpuMachineID: "dpu-1", ExpectedInstanceID: "old-instance", ExpectedTenantID: "tenant-1", AcknowledgeAttachedInstance: true},
			wantError: "attached instance requires", wantReads: 2,
		},
		{
			name: "assigned host with wrong tenant", enabled: true, host: dpuTestAssignedHost(), dpu: dpuTestMachine(),
			request:   DpuTargetRequest{HostMachineID: "host-1", DpuMachineID: "dpu-1", ExpectedInstanceID: "instance-1", ExpectedTenantID: "other-tenant", AcknowledgeAttachedInstance: true},
			wantError: "attached instance requires", wantReads: 2,
		},
		{
			name: "assigned host with explicit matching identities", enabled: true, host: dpuTestAssignedHost(), dpu: dpuTestMachine(),
			request:   DpuTargetRequest{HostMachineID: "host-1", DpuMachineID: "dpu-1", ExpectedInstanceID: "instance-1", ExpectedTenantID: "tenant-1", AcknowledgeAttachedInstance: true},
			wantReads: 2,
		},
		{
			name: "NICo host instance relation disagrees", enabled: true,
			host: Machine{ID: "host-1", SiteID: dpuTestSiteID, InstanceID: "instance-1", TenantID: "tenant-1", Instance: &Instance{ID: "instance-2", TenantID: "tenant-1"}},
			dpu:  dpuTestMachine(), request: dpuTestRequest(), wantError: "instance identities disagree", wantReads: 2,
		},
		{
			name: "unassigned host rejects stale acknowledgement", enabled: true, host: dpuTestHost(), dpu: dpuTestMachine(),
			request:   DpuTargetRequest{HostMachineID: "host-1", DpuMachineID: "dpu-1", ExpectedInstanceID: "instance-1", AcknowledgeAttachedInstance: true},
			wantError: "unassigned host", wantReads: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reads := 0
			restClient := restClient(t, func(w http.ResponseWriter, r *http.Request) {
				reads++
				switch r.URL.Path {
				case "/v2/org/test/nico/machine/host-1":
					if err := json.NewEncoder(w).Encode(tt.host); err != nil {
						t.Errorf("encode host: %v", err)
					}
				case "/v2/org/test/nico/dpu/dpu-1":
					if r.URL.Query().Get("siteId") != dpuTestSiteID {
						t.Errorf("DPU lookup siteId = %q, want %q", r.URL.Query().Get("siteId"), dpuTestSiteID)
					}
					if err := json.NewEncoder(w).Encode(tt.dpu); err != nil {
						t.Errorf("encode DPU: %v", err)
					}
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			a := &activities{dpuRemediationEnabled: tt.enabled}
			got, err := a.validateDpuTarget(t.Context(), restClient, tt.request)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("validateDpuTarget() error = %v, want %q", err, tt.wantError)
				}
			} else if err != nil {
				t.Fatalf("validateDpuTarget() error = %v", err)
			} else if got.Host.ID != "host-1" || got.Dpu.ID != "dpu-1" {
				t.Errorf("validated target = %#v", got)
			}
			if reads != tt.wantReads {
				t.Errorf("NICo reads = %d, want %d", reads, tt.wantReads)
			}
		})
	}
}

func TestDpuReprovisionRestartRESTActivityGatesTheAction(t *testing.T) {
	tests := []struct {
		name      string
		enabled   bool
		assigned  bool
		dpuHostID string
		wantError string
		wantPatch bool
	}{
		{name: "disabled", dpuHostID: "host-1", wantError: "disabled"},
		{name: "wrong DPU relation", enabled: true, dpuHostID: "other-host", wantError: "host relation"},
		{name: "attached host", enabled: true, assigned: true, dpuHostID: "host-1", wantError: "does not support attached hosts"},
		{name: "matching DPU relation", enabled: true, dpuHostID: "host-1", wantPatch: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			patched := false
			restClient := restClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v2/org/test/nico/machine/host-1":
					host := dpuTestHost()
					if tt.assigned {
						host = dpuTestAssignedHost()
					}
					if err := json.NewEncoder(w).Encode(host); err != nil {
						t.Errorf("encode host: %v", err)
					}
				case "/v2/org/test/nico/dpu/dpu-1":
					dpu := dpuTestMachine()
					dpu.HostMachineID = tt.dpuHostID
					if err := json.NewEncoder(w).Encode(dpu); err != nil {
						t.Errorf("encode DPU: %v", err)
					}
				case "/v2/org/test/nico/machine/host-1/dpu/reprovision":
					patched = true
					var body DpuReprovisionRequest
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("decode action: %v", err)
					}
					if body.AcknowledgeAttachedInstance {
						t.Error("unassigned host action acknowledged an attached instance")
					}
					w.WriteHeader(http.StatusAccepted)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			a := &activities{dpuRemediationEnabled: tt.enabled, halls: []dataHallEntry{{cluster: "dh1", client: restClient}}}
			args := DpuReprovisionRestartArgs{DataHall: "dh1", MachineID: "host-1", DpuMachineID: "dpu-1"}
			if tt.assigned {
				args.ExpectedInstanceID = "instance-1"
				args.ExpectedTenantID = "tenant-1"
				args.AcknowledgeAttachedInstance = true
			}
			result, err := executeTestActivity(t, a.DpuReprovisionRestartRESTActivity, args)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("restart error = %v, want %q", err, tt.wantError)
				}
			} else if err != nil || result == nil || !result.Success {
				t.Fatalf("restart result = %#v, error = %v", result, err)
			}
			if patched != tt.wantPatch {
				t.Errorf("PATCH sent = %t, want %t", patched, tt.wantPatch)
			}
		})
	}
}

func TestGetDpuMachineActivityPreservesInventory(t *testing.T) {
	restClient := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/dpu/dpu-1" || r.URL.Query().Get("siteId") != dpuTestSiteID {
			t.Errorf("unexpected DPU read: %s %s", r.Method, r.URL.String())
		}
		dpu := dpuTestMachine()
		dpu.DpuAgentVersion = "1.2.3"
		dpu.BMCInfo = &DpuBMCInfo{FirmwareRevision: "4.5.6"}
		dpu.SoftwareComponents = []DpuMachineSoftwareComponent{{Name: "NIC firmware", Version: "7.8.9"}}
		if err := json.NewEncoder(w).Encode(dpu); err != nil {
			t.Errorf("encode inventory: %v", err)
		}
	})
	a := &activities{halls: []dataHallEntry{{cluster: "dh1", client: restClient}}}
	result, err := executeTestActivity(t, a.GetDpuMachineActivity, GetDpuMachineArgs{DataHall: "dh1", DpuMachineID: "dpu-1", SiteID: dpuTestSiteID})
	if err != nil {
		t.Fatalf("GetDpuMachineActivity() error = %v", err)
	}
	if result.Dpu.HostMachineID != "host-1" || result.Dpu.DpuAgentVersion != "1.2.3" || result.Dpu.BMCInfo.FirmwareRevision != "4.5.6" || result.Dpu.SoftwareComponents[0].Version != "7.8.9" {
		t.Errorf("inventory = %#v", result.Dpu)
	}
}

func TestDpuSafetyBindingsExposeVerifiedInventory(t *testing.T) {
	cfg := validConfig()
	cfg.EnableDPURemediation = true
	w := workertest.NewRecordingWorker()
	mod, err := NewModule(&cfg, w)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	t.Cleanup(func() {
		if err := mod.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})
	mod.activities.halls[0].client = restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/org/test/nico/machine/host-1":
			if err := json.NewEncoder(w).Encode(dpuTestHost()); err != nil {
				t.Errorf("encode host: %v", err)
			}
		case "/v2/org/test/nico/dpu/dpu-1":
			dpu := dpuTestMachine()
			dpu.BMCInfo = &DpuBMCInfo{FirmwareRevision: "4.5.6"}
			dpu.SoftwareComponents = []DpuMachineSoftwareComponent{{Name: "NIC firmware", Version: "7.8.9"}}
			if err := json.NewEncoder(w).Encode(dpu); err != nil {
				t.Errorf("encode DPU: %v", err)
			}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	for _, name := range []string{"get_dpu_machine", "validate_dpu_target"} {
		registered, ok := w.Activities["nico/"+name]
		if !ok {
			t.Fatalf("missing nico/%s activity", name)
		}
		env.RegisterActivityWithOptions(registered, activity.RegisterOptions{Name: "nico/" + name})
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
		checks := []struct{ expression, want string }{
			{`nico.get_dpu_machine("dh1", "dpu-1", "` + dpuTestSiteID + `").dpu.software_components[0].version`, `"7.8.9"`},
			{`nico.get_dpu_machine("dh1", "dpu-1", "` + dpuTestSiteID + `").dpu.bmc_info.firmware_revision`, `"4.5.6"`},
			{`nico.validate_dpu_target("dh1", "host-1", "dpu-1").target.dpu.host_machine_id`, `"host-1"`},
		}
		for _, check := range checks {
			value, _, err := repl.Execute(check.expression)
			if err != nil {
				return fmt.Errorf("%s: %w", check.expression, err)
			}
			if value.String() != check.want {
				return fmt.Errorf("%s = %s, want %s", check.expression, value, check.want)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func dpuTestHost() Machine {
	return Machine{ID: "host-1", SiteID: dpuTestSiteID}
}

func dpuTestAssignedHost() Machine {
	return Machine{ID: "host-1", SiteID: dpuTestSiteID, InstanceID: "instance-1", TenantID: "tenant-1", Instance: &Instance{ID: "instance-1", TenantID: "tenant-1"}}
}

func dpuTestMachine() DpuMachine {
	return DpuMachine{ID: "dpu-1", HostMachineID: "host-1", SiteID: dpuTestSiteID}
}

func dpuTestRequest() DpuTargetRequest {
	return DpuTargetRequest{HostMachineID: "host-1", DpuMachineID: "dpu-1"}
}
