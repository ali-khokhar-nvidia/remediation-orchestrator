// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestDpuPendingReprovisionRestartStarlarkRevalidatesBeforeMutation(t *testing.T) {
	tests := []struct {
		name           string
		enabled        bool
		secondHost     Machine
		secondDpu      DpuMachine
		wantError      string
		wantHostReads  int32
		wantDpuReads   int32
		wantPatchCount int32
	}{
		{
			name: "stable unassigned target", enabled: true,
			secondHost: dpuTestHost(), secondDpu: dpuTestMachine(),
			wantHostReads: 2, wantDpuReads: 2, wantPatchCount: 1,
		},
		{
			name: "DPU moves to another host after validation", enabled: true,
			secondHost: dpuTestHost(),
			secondDpu:  DpuMachine{ID: "dpu-1", SiteID: dpuTestSiteID, HostMachineID: "other-host"},
			wantError:  "host relation", wantHostReads: 2, wantDpuReads: 2,
		},
		{
			name: "host gains an attached instance after validation", enabled: true,
			secondHost: dpuTestAssignedHost(), secondDpu: dpuTestMachine(),
			wantError: "attached instance requires", wantHostReads: 2, wantDpuReads: 2,
		},
		{
			name: "remediation disabled", secondHost: dpuTestHost(), secondDpu: dpuTestMachine(),
			wantError: "disabled",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.EnableDPURemediation = tt.enabled
			worker := workertest.NewRecordingWorker()
			mod, err := NewModule(&cfg, worker)
			if err != nil {
				t.Fatalf("NewModule() error = %v", err)
			}
			t.Cleanup(func() {
				if err := mod.Close(); err != nil {
					t.Errorf("Close() error = %v", err)
				}
			})

			var hostReads, dpuReads, patches atomic.Int32
			mod.activities.halls[0].client = restClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v2/org/test/nico/machine/host-1":
					if r.Method != http.MethodGet {
						t.Errorf("host method = %s, want GET", r.Method)
					}
					host := dpuTestHost()
					if hostReads.Add(1) > 1 {
						host = tt.secondHost
					}
					if err := json.NewEncoder(w).Encode(host); err != nil {
						t.Errorf("encode host: %v", err)
					}
				case "/v2/org/test/nico/dpu/dpu-1":
					if r.Method != http.MethodGet || r.URL.Query().Get("siteId") != dpuTestSiteID {
						t.Errorf("unexpected DPU read: %s %s", r.Method, r.URL.String())
					}
					dpu := dpuTestMachine()
					if dpuReads.Add(1) > 1 {
						dpu = tt.secondDpu
					}
					if err := json.NewEncoder(w).Encode(dpu); err != nil {
						t.Errorf("encode DPU: %v", err)
					}
				case "/v2/org/test/nico/machine/host-1/dpu/reprovision":
					patches.Add(1)
					if r.Method != http.MethodPatch {
						t.Errorf("reprovision method = %s, want PATCH", r.Method)
					}
					var body DpuReprovisionRequest
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("decode reprovision request: %v", err)
					}
					if body.Mode != "Restart" || !body.UpdateFirmware || body.AcknowledgeAttachedInstance {
						t.Errorf("unexpected reprovision request: %+v", body)
					}
					w.WriteHeader(http.StatusAccepted)
				default:
					t.Errorf("unexpected NICo request: %s %s", r.Method, r.URL.String())
					w.WriteHeader(http.StatusNotFound)
				}
			})

			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			for _, name := range []string{"validate_dpu_target", "dpu_reprovision_restart"} {
				registered, ok := worker.Activities["nico/"+name]
				if !ok {
					t.Fatalf("missing nico/%s activity", name)
				}
				env.RegisterActivityWithOptions(registered, activity.RegisterOptions{Name: "nico/" + name})
			}
			runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				repl := scriptrt.NewREPLSession(runtime, nil, scriptrt.WithTemporalThreadModifier(ctx))
				if tt.enabled {
					value, _, err := repl.Execute(`nico.validate_dpu_target("dh1", "host-1", "dpu-1", site_id="` + dpuTestSiteID + `").success`)
					if err != nil || value.String() != "True" {
						return fmt.Errorf("initial target validation = %v, error = %v", value, err)
					}
				}
				value, _, err := repl.Execute(`nico.dpu_reprovision_restart("dh1", "host-1", "dpu-1", site_id="` + dpuTestSiteID + `").success`)
				if tt.wantError != "" {
					if err == nil || !strings.Contains(err.Error(), tt.wantError) {
						return fmt.Errorf("restart error = %v, want %q", err, tt.wantError)
					}
					return nil
				}
				if err != nil || value.String() != "True" {
					return fmt.Errorf("restart result = %v, error = %v", value, err)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if got := hostReads.Load(); got != tt.wantHostReads {
				t.Errorf("host GETs = %d, want %d", got, tt.wantHostReads)
			}
			if got := dpuReads.Load(); got != tt.wantDpuReads {
				t.Errorf("DPU GETs = %d, want %d", got, tt.wantDpuReads)
			}
			if got := patches.Load(); got != tt.wantPatchCount {
				t.Errorf("reprovision PATCHes = %d, want %d", got, tt.wantPatchCount)
			}
		})
	}
}
