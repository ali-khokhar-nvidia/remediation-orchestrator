// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dpulivetest"
)

type liveRunnerFixture struct {
	*dpulivetest.Live
	sim *dpuContractNICo
	cfg dpulivetest.Config
	tc  dpulivetest.Case
	t   *testing.T
}

func (f *liveRunnerFixture) Adapter(_ context.Context, r dpulivetest.AdapterRequest) (dpulivetest.Snapshot, error) {
	powers, sets, reads := f.sim.counts()
	s := dpulivetest.Snapshot{Revision: f.cfg.DeploymentRevision, DataHall: f.tc.DataHall, SiteID: f.tc.SiteID, HostID: f.tc.HostID, DpuIDs: f.tc.DpuIDs, ObservedAt: time.Now().UTC(), Protected: true, Enabled: true, PowerSubmissions: powers, FirmwareSubmissions: sets, Ready: reads >= 4}
	if r.Operation == "prepare" {
		s.Event = dpuFailurePayload(f.t, time.Now().UTC(), time.Now().UTC())
	}
	return s, nil
}

func TestDpuLiveRunnerAgainstRealServices(t *testing.T) {
	// This is transport validation of the live runner, not evidence that a
	// particular deployed site satisfies its NICo lifecycle/health contract.
	for _, tc := range []struct {
		name, action string
		dynamic      bool
	}{
		{"restart", "restart", false},
		{"firmware", "firmware", false},
		{"restart_dynamic", "restart", true},
		{"firmware_dynamic", "firmware", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var options []TestOption
			if tc.dynamic {
				options = append(options, WithDynamicModuleLoading(), func(env *TestEnvironment) {
					// Dynamic scripts need an explicit tenant's runtime at upload.
					delete(env.Config.Scripts, "integration_dpu.star")
				})
			}
			env, broker, sim := newDpuContractEnvironment(t, tc.action, "", options...)
			defer env.Cleanup()
			tenantID, tenantUUID := "default", "00000000-0000-0000-0000-000000000001"
			if tc.dynamic {
				tenantID = "dpu-live-test"
				tenantUUID = env.CreateTestTenant(tenantID).String()
				if err := env.AddScriptWithTenant("integration_dpu.star", strings.ReplaceAll(dpuContractScript, "__ACTION__", tc.action), tenantUUID); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
			defer cancel()
			if !tc.dynamic {
				waitForDpuSubscription(t, ctx, broker)
			}
			t.Setenv("DPU_LIVE_TRANSPORT_DATABASE", env.Pool.Config().ConnString())
			cfg := dpulivetest.Config{ApprovalReference: "simulator-test-only", ApprovedUntil: time.Now().Add(time.Hour), DeploymentRevision: "simulator-revision", TemporalAddress: env.TemporalService.GetAddress(), TemporalNamespace: env.TemporalService.GetNamespace(), WorkflowMode: "single", DatabaseEnv: "DPU_LIVE_TRANSPORT_DATABASE", MQTTBroker: broker.Address(), Adapter: []string{"unused-fixture-adapter"}, Timeout: "30s", PollInterval: "1s"}
			scenarios := []string{"recovery", "duplicates", "stale", "assigned", "disabled", "nico_failure", "ambiguous", "unsuccessful_recovery", "worker_failover", "mqtt_reconnect", "deployment_restart"}
			for _, branch := range []string{"restart", "firmware"} {
				for _, scenario := range scenarios {
					cfg.Cases = append(cfg.Cases, liveRunnerCase(branch, scenario))
				}
			}
			cfg.Cases = append(cfg.Cases, liveRunnerCase("firmware", "wrong_version"))
			if tc.dynamic {
				cfg.WorkflowMode = "multi"
				for i := range cfg.Cases {
					cfg.Cases[i].TenantID, cfg.Cases[i].TenantUUID = tenantID, tenantUUID
				}
			}
			testCase := liveRunnerCase(tc.action, "recovery")
			testCase.TenantID, testCase.TenantUUID = tenantID, tenantUUID
			live, err := dpulivetest.Connect(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer live.Close()
			var observedHistory dpulivetest.History
			var claimState dpulivetest.ClaimState
			var workflowID, runID string
			if tc.dynamic {
				// The dynamic harness has no persistent MQTT listener. Start the
				// incident directly to exercise native-child loading and inspection.
				run := env.RunWorkflow("integration_dpu.star", "remediate", map[string]any{
					"machine_id": "dpu-1", "host_machine_id": "host-1", "machine_incident_key": "dynamic-incident",
				}, WithTenantUUID(tenantUUID))
				if err = run.Get(ctx, nil); err != nil {
					t.Fatal(err)
				}
				workflowID, runID = run.GetID(), run.GetRunID()
				observedHistory, err = live.Inspect(ctx, testCase, workflowID)
				if err != nil {
					t.Fatal(err)
				}
				claimState, err = live.Claim(ctx, testCase)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				backend := &liveRunnerFixture{Live: live, sim: sim, cfg: cfg, tc: testCase, t: t}
				report, runErr := dpulivetest.RunCase(ctx, cfg, testCase, backend)
				if runErr != nil {
					t.Fatalf("live runner error: %v; history=%+v", runErr, report.History)
				}
				if !report.Passed {
					t.Fatal("live runner did not pass")
				}
				observedHistory, claimState = report.History, report.Claim
				workflowID, runID = report.WorkflowID, report.RunID
			}
			if !observedHistory.Completed || observedHistory.Accepted != 1 || observedHistory.Completions != 1 || claimState.WorkflowID != "" || claimState.CompletedWorkflowID != workflowID {
				t.Fatalf("incomplete evidence: history=%+v claim=%+v", observedHistory, claimState)
			}
			if tc.dynamic {
				// Prove this exercised the dynamic observer's setup, rather than
				// accidentally dispatching a statically registered implementation.
				client := env.TemporalService.GetClient()
				history := client.GetWorkflowHistory(ctx, workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				foundSetup := false
				for history.HasNext() {
					event, historyErr := history.Next()
					if historyErr != nil {
						t.Fatal(historyErr)
					}
					child := event.GetChildWorkflowExecutionStartedEventAttributes()
					if child == nil {
						continue
					}
					execution := child.GetWorkflowExecution()
					childHistory := client.GetWorkflowHistory(ctx, execution.GetWorkflowId(), execution.GetRunId(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					for childHistory.HasNext() {
						childEvent, childErr := childHistory.Next()
						if childErr != nil {
							t.Fatal(childErr)
						}
						if childEvent.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName() == moduleloader.DynamicConfigActivityName {
							foundSetup = true
						}
					}
				}
				if !foundSetup {
					t.Fatal("dynamic observer did not fetch configuration")
				}
			}
		})
	}
}

func liveRunnerCase(action, scenario string) dpulivetest.Case {
	c := dpulivetest.Case{Action: action, Scenario: scenario, DataHall: "test-hall", SiteID: dpuTestSite, HostID: "host-1", DpuIDs: []string{"dpu-1"}, TenantID: "default", TenantUUID: "00000000-0000-0000-0000-000000000001", Script: "integration_dpu.star", Entrypoint: "dpu_contract", NICoModule: "nico", ContractReference: "simulator-contract", HostReadyStates: []string{"Ready"}, ReadyStates: []string{"Ready"}, DownStates: []string{"Down"}, HealthSource: "test-health", RequiredProbes: []string{"network-ready"}, StableFor: "2s", MaxHealthAge: "3s"}
	if action == "firmware" {
		c.ExpectedVersions = map[string]string{"nic": "test-version"}
	}
	return c
}
