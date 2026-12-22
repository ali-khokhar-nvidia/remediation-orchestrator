// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/claim"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dpurecovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func recoveryTestArgs(action string) DpuRecoveryArgs {
	args := DpuRecoveryArgs{
		DataHall: "dh1", SiteID: "site-1", HostMachineID: "host-1", DpuMachineIDs: []string{"dpu-1"},
		IncidentKey: "incident-1", Action: action, Policy: &DpuRecoveryPolicy{
			ContractReference: "approved-contract",
			HostReadyStates:   []string{"Ready"}, DpuReadyStates: []string{"Ready"}, DpuDownStates: []string{"Down"},
			TerminalStates: []string{"Failed"}, HealthSource: "dpu-health", RequiredProbes: []string{"network-ready"},
			Timeout: 10 * time.Second, PollInterval: time.Second, StableFor: 2 * time.Second, MaxHealthAge: 3 * time.Second, MaxReadFailures: 3,
		},
	}
	if action == "firmware" {
		args.ExpectedVersions = map[string]string{"nic": "approved-version"}
		at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		args.FirmwareRequest = &DpuReprovisionResult{
			Cluster: args.DataHall, SiteID: args.SiteID, HostMachineID: args.HostMachineID,
			DpuMachineID: "dpu-1", Mode: dpuReprovisionSet, IncidentKey: args.IncidentKey, SubmittedAt: at, AcceptedAt: at.Add(time.Minute),
		}
	}
	return args
}

func recoveryTestSample(at time.Time) *DpuRecoverySample {
	return &DpuRecoverySample{HostState: "Ready", Dpus: []DpuRecoveryDpu{{
		ID: "dpu-1", State: "Ready", ObservedAt: at, PendingRequestedAt: at, PendingFirmware: true,
		Versions: map[string]string{"nic": "approved-version"}, HealthReports: []*MachineHealthReport{{Source: "dpu-health", ObservedAt: at.Format(time.RFC3339Nano), Successes: []*HealthProbe{{ID: "network-ready"}}}},
	}}}
}

func TestDpuRecoveryRejectsCachedDownTransition(t *testing.T) {
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	args := recoveryTestArgs("restart")
	tracker := &dpuRecoveryTracker{}
	old := recoveryTestSample(started.Add(-time.Second))
	old.Dpus[0].State = "Down"
	tracker.observe(old, args, started, started.Add(time.Second))
	for _, seconds := range []int{2, 4, 6} {
		at := started.Add(time.Duration(seconds) * time.Second)
		if recovered, reason := tracker.observe(recoveryTestSample(at), args, started, at); recovered || reason != "down_transition_not_observed" {
			t.Fatalf("cached down observation accepted: recovered=%v reason=%s", recovered, reason)
		}
	}
}

func TestDpuRecoveryRequiresFreshStableEvidence(t *testing.T) {
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, action := range []string{"restart", "firmware"} {
		t.Run(action, func(t *testing.T) {
			args := recoveryTestArgs(action)
			tracker := &dpuRecoveryTracker{}
			sample := recoveryTestSample(started.Add(time.Second))
			if recovered, _ := tracker.observe(sample, args, started, sample.Dpus[0].ObservedAt); recovered {
				t.Fatal("success without observing the action")
			}
			if action == "restart" {
				sample.Dpus[0].State = "Down"
			} else {
				sample.Dpus[0].Pending = true
			}
			tracker.observe(sample, args, started, sample.Dpus[0].ObservedAt)
			at := started.Add(2 * time.Second)
			sample = recoveryTestSample(at)
			if recovered, _ := tracker.observe(sample, args, started, at); recovered {
				t.Fatal("first healthy observation completed the stable window")
			}
			if recovered, _ := tracker.observe(sample, args, started, at.Add(2*time.Second)); recovered {
				t.Fatal("repeated cached health completed the stable window")
			}
			sample = recoveryTestSample(at.Add(2 * time.Second))
			if recovered, reason := tracker.observe(sample, args, started, sample.Dpus[0].ObservedAt); !recovered || reason != "stable_health" {
				t.Fatalf("fresh stable evidence = %v, %s", recovered, reason)
			}
		})
	}
}

func TestDpuRecoveryRequiresMatchingFirmwareRequest(t *testing.T) {
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name          string
		modify        func(*DpuRecoveryDpu)
		wantRecovered bool
	}{
		{name: "current firmware request", wantRecovered: true},
		{name: "earlier request", modify: func(d *DpuRecoveryDpu) { d.PendingRequestedAt = started.Add(9 * time.Second) }},
		{name: "missing timestamp", modify: func(d *DpuRecoveryDpu) { d.PendingRequestedAt = time.Time{} }},
		{name: "future timestamp", modify: func(d *DpuRecoveryDpu) { d.PendingRequestedAt = started.Add(12 * time.Second) }},
		{name: "later request", modify: func(d *DpuRecoveryDpu) { d.PendingRequestedAt = started.Add(13 * time.Second) }},
		{name: "non-firmware request", modify: func(d *DpuRecoveryDpu) { d.PendingFirmware = false }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			args := recoveryTestArgs("firmware")
			args.FirmwareRequest.SubmittedAt = started.Add(10 * time.Second)
			args.FirmwareRequest.AcceptedAt = started.Add(12 * time.Second)
			tracker := &dpuRecoveryTracker{}
			pending := recoveryTestSample(started.Add(11 * time.Second))
			pending.Dpus[0].Pending = true
			if tt.modify != nil {
				tt.modify(&pending.Dpus[0])
			}
			if recovered, reason := tracker.observe(pending, args, started, started.Add(11*time.Second)); recovered || (!tt.wantRecovered && reason != "unmatched_reprovision_request") {
				t.Fatalf("pending observation=%v,%s", recovered, reason)
			}
			for _, seconds := range []int{14, 16} {
				at := started.Add(time.Duration(seconds) * time.Second)
				recovered, _ := tracker.observe(recoveryTestSample(at), args, started, at)
				if recovered != (tt.wantRecovered && seconds == 16) {
					t.Fatalf("recovered=%v at %ds; want current request=%v", recovered, seconds, tt.wantRecovered)
				}
			}
		})
	}
}

func TestDpuRecoveryRejectsForeignFirmwareReceipt(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	cfg := validConfig()
	m, err := NewModule(&cfg, workertest.NewRecordingWorker(), WithTenantWorkflowExecutor(workflowexec.NewTenantExecutor(workflowexec.ModeSingle)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	env.RegisterWorkflowWithOptions(m.dpuRecoveryObserver, workflow.RegisterOptions{Name: dpuRecoveryObserverName})
	env.ExecuteWorkflow(func(ctx workflow.Context) (*dpurecovery.Result, error) {
		args := recoveryTestArgs("firmware")
		args.FirmwareRequest.WorkflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
		args.FirmwareRequest.RunID = "different-run"
		return m.waitForDpuRecovery(ctx, args)
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "different workflow run") {
		t.Fatalf("error=%v; want foreign receipt rejected before reads", err)
	}
}

func TestDpuRecoveryRejectsIncompleteAndUnhealthyEvidence(t *testing.T) {
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name, reason string
		modify       func(*DpuRecoverySample)
	}{
		{"missing source", "missing_health_source", func(s *DpuRecoverySample) { s.Dpus[0].HealthReports = nil }},
		{"missing probe", "missing_health_probe", func(s *DpuRecoverySample) { s.Dpus[0].HealthReports[0].Successes = nil }},
		{"health alert", "health_alerts", func(s *DpuRecoverySample) { s.Dpus[0].HealthReports[0].Alerts = []*Alert{{ID: "network-down"}} }},
		{"regressing DPU observation", "out_of_order_dpu_observation", func(s *DpuRecoverySample) { s.Dpus[0].ObservedAt = started.Add(500 * time.Millisecond) }},
		{"regressing health report", "out_of_order_health_report", func(s *DpuRecoverySample) {
			s.Dpus[0].HealthReports[0].ObservedAt = started.Add(500 * time.Millisecond).Format(time.RFC3339Nano)
		}},
		{"stale health", "stale_health_report", func(s *DpuRecoverySample) { s.Dpus[0].HealthReports[0].ObservedAt = started.Format(time.RFC3339Nano) }},
		{"future health", "stale_health_report", func(s *DpuRecoverySample) {
			s.Dpus[0].HealthReports[0].ObservedAt = started.Add(time.Hour).Format(time.RFC3339Nano)
		}},
		{"stale DPU", "stale_dpu_observation", func(s *DpuRecoverySample) { s.Dpus[0].ObservedAt = started }},
		{"unknown state", "dpu_not_ready", func(s *DpuRecoverySample) { s.Dpus[0].State = "Unknown" }},
		{"terminal state", "terminal_state", func(s *DpuRecoverySample) { s.Dpus[0].State = "Failed" }},
		{"pending request", "reprovision_pending", func(s *DpuRecoverySample) { s.Dpus[0].Pending = true }},
		{"wrong version", "version_mismatch", func(s *DpuRecoverySample) { s.Dpus[0].Versions["nic"] = "wrong" }},
		{"missing version", "version_mismatch", func(s *DpuRecoverySample) { s.Dpus[0].Versions = nil }},
		{"duplicate health source", "ambiguous_health_source", func(s *DpuRecoverySample) {
			s.Dpus[0].HealthReports = append(s.Dpus[0].HealthReports, s.Dpus[0].HealthReports[0])
		}},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			args := recoveryTestArgs("firmware")
			tracker := &dpuRecoveryTracker{down: map[string]bool{}, pending: map[string]bool{"dpu-1": true}}
			sample := recoveryTestSample(started.Add(time.Second))
			tracker.observe(sample, args, started, started.Add(time.Second))
			sample = recoveryTestSample(started.Add(3 * time.Second))
			tt.modify(sample)
			recovered, reason := tracker.observe(sample, args, started, started.Add(3*time.Second))
			if recovered || reason != tt.reason || !tracker.firstHealthy.IsZero() {
				t.Fatalf("observation = %v, %s, first=%v; want false, %s, reset", recovered, reason, tracker.firstHealthy, tt.reason)
			}
		})
	}
}

func TestDpuRecoveryHealthFlapAndGapResetWindow(t *testing.T) {
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, gap := range []bool{false, true} {
		tracker := &dpuRecoveryTracker{down: map[string]bool{"dpu-1": true}, pending: map[string]bool{}}
		args := recoveryTestArgs("restart")
		tracker.observe(recoveryTestSample(started.Add(time.Second)), args, started, started.Add(time.Second))
		if gap {
			if ok, _ := tracker.observe(recoveryTestSample(started.Add(5*time.Second)), args, started, started.Add(5*time.Second)); ok {
				t.Fatal("health gap counted toward stability")
			}
		} else {
			bad := recoveryTestSample(started.Add(2 * time.Second))
			bad.Dpus[0].HealthReports = nil
			tracker.observe(bad, args, started, started.Add(2*time.Second))
			if ok, _ := tracker.observe(recoveryTestSample(started.Add(3*time.Second)), args, started, started.Add(3*time.Second)); ok {
				t.Fatal("health flap counted toward stability")
			}
		}
	}
}

func TestDpuRecoveryPolicyValidation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*DpuRecoveryArgs)
	}{
		{"missing contract", func(a *DpuRecoveryArgs) { a.Policy.ContractReference = "" }},
		{"missing source", func(a *DpuRecoveryArgs) { a.Policy.HealthSource = "" }},
		{"missing probes", func(a *DpuRecoveryArgs) { a.Policy.RequiredProbes = nil }},
		{"overlapping states", func(a *DpuRecoveryArgs) { a.Policy.DpuDownStates = []string{"Ready"} }},
		{"no down contract", func(a *DpuRecoveryArgs) { a.Policy.DpuDownStates = nil }},
		{"zero stable window", func(a *DpuRecoveryArgs) { a.Policy.StableFor = 0 }},
		{"no failure bound", func(a *DpuRecoveryArgs) { a.Policy.MaxReadFailures = 0 }},
		{"duplicate DPUs", func(a *DpuRecoveryArgs) { a.Action = "firmware"; a.DpuMachineIDs = []string{"dpu-1", "dpu-1"} }},
		{"no firmware baseline", func(a *DpuRecoveryArgs) { a.Action = "firmware" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := recoveryTestArgs("restart")
			tt.mutate(&args)
			if err := args.validate(); err == nil {
				t.Fatal("unsafe policy accepted")
			}
		})
	}
}

func TestDpuRecoveryRejectsInvalidFirmwareReceipt(t *testing.T) {
	for _, tt := range []struct {
		name   string
		modify func(*DpuRecoveryArgs)
	}{
		{"missing receipt", func(a *DpuRecoveryArgs) { a.FirmwareRequest = nil }},
		{"wrong incident", func(a *DpuRecoveryArgs) { a.FirmwareRequest.IncidentKey = "another-incident" }},
		{"wrong host", func(a *DpuRecoveryArgs) { a.FirmwareRequest.HostMachineID = "other-host" }},
		{"wrong site", func(a *DpuRecoveryArgs) { a.FirmwareRequest.SiteID = "other-site" }},
		{"wrong data hall", func(a *DpuRecoveryArgs) { a.FirmwareRequest.Cluster = "other-hall" }},
		{"wrong DPU", func(a *DpuRecoveryArgs) { a.FirmwareRequest.DpuMachineID = "other-dpu" }},
		{"Clear receipt", func(a *DpuRecoveryArgs) { a.FirmwareRequest.Mode = dpuReprovisionClear }},
		{"missing submission time", func(a *DpuRecoveryArgs) { a.FirmwareRequest.SubmittedAt = time.Time{} }},
		{"reversed window", func(a *DpuRecoveryArgs) {
			a.FirmwareRequest.AcceptedAt = a.FirmwareRequest.SubmittedAt.Add(-time.Second)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			args := recoveryTestArgs("firmware")
			tt.modify(&args)
			if err := args.validate(); err == nil {
				t.Fatal("invalid firmware receipt accepted")
			}
		})
	}
}

func TestDpuRecoveryWorkflowBoundsReadsAndEscalates(t *testing.T) {
	tests := []struct {
		name                            string
		failReads                       int
		permanent, neverDown, cancelled bool
		invalidPolicy                   bool
		wantRecovered                   bool
		wantReason                      string
		wantCalls                       int
		wantOutcome                     dpuRecoveryOutcome
	}{
		{name: "invalid policy", invalidPolicy: true, wantOutcome: dpuRecoveryRejected},
		{name: "stable restart", wantRecovered: true, wantReason: "stable_health", wantCalls: 4, wantOutcome: dpuRecoveryRecovered},
		{name: "transient read retry", failReads: 1, wantRecovered: true, wantReason: "stable_health", wantCalls: 5, wantOutcome: dpuRecoveryRecovered},
		{name: "read budget exhausted", failReads: 100, wantReason: "read_failure", wantCalls: 3, wantOutcome: dpuRecoveryEscalated},
		{name: "permission failure", failReads: 1, permanent: true, wantReason: "terminal_read_failure", wantCalls: 1, wantOutcome: dpuRecoveryEscalated},
		{name: "accepted without restart", neverDown: true, wantReason: "timeout: down_transition_not_observed", wantCalls: 10, wantOutcome: dpuRecoveryTimeout},
		{name: "cancelled", cancelled: true, neverDown: true, wantCalls: 2, wantOutcome: dpuRecoveryCancelled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			w := workertest.NewRecordingWorker()
			m, err := NewModule(&cfg, w, WithTenantWorkflowExecutor(workflowexec.NewTenantExecutor(workflowexec.ModeSingle)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			if _, ok := w.Activities["nico/read_dpu_recovery"]; !ok {
				t.Fatal("observer not registered")
			}
			reader, meter := dpuMetricReader(t)
			suite := &testsuite.WorkflowTestSuite{}
			suite.SetMetricsHandler(opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{Meter: meter}))
			env := suite.NewTestWorkflowEnvironment()
			calls := 0
			env.RegisterActivityWithOptions(func(_ context.Context, args DpuRecoveryArgs) (*DpuRecoverySample, error) {
				calls++
				if calls <= tt.failReads {
					if tt.permanent {
						return nil, temporal.NewNonRetryableApplicationError("forbidden", "nico", nil)
					}
					return nil, errors.New("temporary outage")
				}
				sample := recoveryTestSample(env.Now())
				if !tt.neverDown && calls == tt.failReads+1 {
					sample.Dpus[0].State = "Down"
				}
				return sample, nil
			}, activity.RegisterOptions{Name: "nico/read_dpu_recovery"})
			if tt.cancelled {
				env.RegisterDelayedCallback(env.CancelWorkflow, 1500*time.Millisecond)
			}
			env.RegisterWorkflowWithOptions(m.dpuRecoveryObserver, workflow.RegisterOptions{Name: dpuRecoveryObserverName})
			env.ExecuteWorkflow(func(ctx workflow.Context) (*dpurecovery.Result, error) {
				args := recoveryTestArgs("restart")
				if tt.invalidPolicy {
					args.Policy = nil
				}
				return m.waitForDpuRecovery(ctx, args)
			})
			assertDpuCounter(t, reader, "maestro_nico_dpu_recovery_results_total", map[string]string{"action": "restart", "outcome": string(tt.wantOutcome)})
			assertDpuRecoveryTimer(t, reader, string(tt.wantOutcome))
			if tt.cancelled || tt.invalidPolicy {
				if env.GetWorkflowError() == nil {
					t.Fatal("expected workflow error disappeared")
				}
				if calls != tt.wantCalls {
					t.Fatalf("read calls=%d; want %d", calls, tt.wantCalls)
				}
				return
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var result dpurecovery.Result
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatal(err)
			}
			if result.Recovered != tt.wantRecovered || result.Reason != tt.wantReason || calls != tt.wantCalls {
				t.Fatalf("result=%+v calls=%d; want recovered=%v reason=%s calls=%d", result, calls, tt.wantRecovered, tt.wantReason, tt.wantCalls)
			}
			if result.Recovered && (result.WorkflowID == "" || result.RunID == "" || !result.ValidUntil.After(result.VerifiedAt)) {
				t.Fatalf("missing owner-bound evidence: %+v", result)
			}
		})
	}
}

func TestDpuRecoveryMetricsUseOutcomeInsteadOfReason(t *testing.T) {
	for _, tt := range []struct {
		outcome dpuRecoveryOutcome
		reason  string
	}{
		{outcome: dpuRecoveryTimeout, reason: "recovery deadline elapsed"},
		{outcome: dpuRecoveryEscalated, reason: "timeout: provider read failed"},
	} {
		t.Run(string(tt.outcome), func(t *testing.T) {
			reader, meter := dpuMetricReader(t)
			suite := &testsuite.WorkflowTestSuite{}
			suite.SetMetricsHandler(opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{Meter: meter}))
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				recordDpuRecovery(ctx, recoveryTestArgs("restart"), workflow.Now(ctx), tt.outcome, &dpurecovery.Result{Reason: tt.reason}, nil)
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			assertDpuCounter(t, reader, "maestro_nico_dpu_recovery_results_total", map[string]string{"action": "restart", "outcome": string(tt.outcome)})
			assertDpuRecoveryTimer(t, reader, string(tt.outcome))
		})
	}
}

func TestDpuRecoveryReadFailureRequiresNewStableWindow(t *testing.T) {
	for _, action := range []string{"restart", "firmware"} {
		t.Run(action, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			cfg := validConfig()
			m, err := NewModule(&cfg, workertest.NewRecordingWorker(), WithTenantWorkflowExecutor(workflowexec.NewTenantExecutor(workflowexec.ModeSingle)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			args := recoveryTestArgs(action)
			args.Policy.Timeout = time.Minute
			args.Policy.PollInterval = 5 * time.Second
			args.Policy.StableFor = 10 * time.Second
			args.Policy.MaxHealthAge = 30 * time.Second
			calls := 0
			var cached *DpuRecoverySample
			env.RegisterActivityWithOptions(func(_ context.Context, _ DpuRecoveryArgs) (*DpuRecoverySample, error) {
				calls++
				sample := recoveryTestSample(env.Now())
				switch calls {
				case 1:
					if action == "restart" {
						sample.Dpus[0].State = "Down"
					} else {
						sample.Dpus[0].Pending = true
					}
				case 2:
					cached = sample
				case 3:
					return nil, errors.New("temporary read failure")
				case 4:
					return cached, nil
				}
				return sample, nil
			}, activity.RegisterOptions{Name: "nico/read_dpu_recovery"})
			env.RegisterWorkflowWithOptions(m.dpuRecoveryObserver, workflow.RegisterOptions{Name: dpuRecoveryObserverName})
			env.ExecuteWorkflow(func(ctx workflow.Context) (*dpurecovery.Result, error) {
				if action == "firmware" {
					info := workflow.GetInfo(ctx)
					args.FirmwareRequest.WorkflowID = info.WorkflowExecution.ID
					args.FirmwareRequest.RunID = info.WorkflowExecution.RunID
					args.FirmwareRequest.SubmittedAt = workflow.Now(ctx).Add(-time.Second)
					args.FirmwareRequest.AcceptedAt = workflow.Now(ctx)
				}
				return m.waitForDpuRecovery(ctx, args)
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var result dpurecovery.Result
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatal(err)
			}
			if !result.Recovered || calls != 7 || result.VerifiedAt.Sub(result.StartedAt) != 30*time.Second {
				t.Fatalf("result=%+v calls=%d; want recovery at 30s after 7 reads", result, calls)
			}
		})
	}
}

// API acceptance and repeated ready observations cannot replace a missing
// down transition, even when every health probe is green.
func TestDpuRecoveryTimeoutDoesNotProduceEvidence(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	cfg := validConfig()
	m, err := NewModule(&cfg, workertest.NewRecordingWorker(), WithTenantWorkflowExecutor(workflowexec.NewTenantExecutor(workflowexec.ModeSingle)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	calls := 0
	env.RegisterActivityWithOptions(func(_ context.Context, _ DpuRecoveryArgs) (*DpuRecoverySample, error) {
		calls++
		return recoveryTestSample(env.Now()), nil
	}, activity.RegisterOptions{Name: "nico/read_dpu_recovery"})
	env.RegisterWorkflowWithOptions(m.dpuRecoveryObserver, workflow.RegisterOptions{Name: dpuRecoveryObserverName})
	env.ExecuteWorkflow(func(ctx workflow.Context) (*dpurecovery.Result, error) {
		args := recoveryTestArgs("restart")
		args.Policy.Timeout = 3 * time.Second
		return m.waitForDpuRecovery(ctx, args)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var result dpurecovery.Result
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}
	if result.Recovered || !strings.HasPrefix(result.Reason, "timeout:") || calls != 3 {
		t.Fatalf("unexpected result=%+v calls=%d", result, calls)
	}
}

func TestDpuRecoveryStarlarkEvidenceCompletesOnlyOnSuccess(t *testing.T) {
	for _, tt := range []struct {
		name, action      string
		success, attached bool
	}{
		{"restart success", "restart", true, false},
		{"attached restart success", "restart", true, true},
		{"restart escalation", "restart", false, false},
		{"firmware success", "firmware", true, false},
		{"earlier firmware request", "firmware", false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			success := tt.success
			attachedIDs := ""
			if tt.attached {
				attachedIDs = `, expected_instance_id="instance-1", expected_tenant_id="tenant-1"`
			}
			cfg := validConfig()
			m, err := NewModule(&cfg, workertest.NewRecordingWorker(), WithTenantWorkflowExecutor(workflowexec.NewTenantExecutor(workflowexec.ModeSingle)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			claims, err := claim.New(&claim.ModuleConfig{}, worker.NewMockWorker(), nil, slogt.New(t))
			if err != nil {
				t.Fatal(err)
			}
			reader, meter := dpuMetricReader(t)
			suite := &testsuite.WorkflowTestSuite{}
			suite.SetMetricsHandler(opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{Meter: meter}))
			env := suite.NewTestWorkflowEnvironment()
			calls, completions := 0, 0
			env.RegisterActivityWithOptions(func(_ context.Context, args DpuReprovisionArgs) (*DpuReprovisionResult, error) {
				return &DpuReprovisionResult{
					Cluster: args.DataHall, SiteID: args.SiteID, HostMachineID: args.HostMachineID,
					DpuMachineID: args.DpuMachineID, Mode: args.Mode, SubmittedAt: env.Now().Add(-time.Second), AcceptedAt: env.Now(),
				}, nil
			}, activity.RegisterOptions{Name: "nico/dpu_reprovision"})
			env.RegisterActivityWithOptions(func(_ context.Context, args DpuRecoveryArgs) (*DpuRecoverySample, error) {
				calls++
				if tt.attached != (args.ExpectedInstanceID == "instance-1" && args.ExpectedTenantID == "tenant-1") {
					t.Errorf("recovery args = %+v", args)
				}
				sample := recoveryTestSample(env.Now())
				if calls == 1 {
					if tt.action == "firmware" {
						sample.Dpus[0].Pending = true
						if !success {
							sample.Dpus[0].PendingRequestedAt = env.Now().Add(-2 * time.Second)
						}
					} else if success {
						sample.Dpus[0].State = "Down"
					}
				}
				return sample, nil
			}, activity.RegisterOptions{Name: "nico/read_dpu_recovery"})
			env.RegisterActivityWithOptions(func(ctx context.Context, args struct{ Evidence *dpurecovery.Result }) (*struct{ Completed bool }, error) {
				completions++
				info := activity.GetInfo(ctx)
				if err := args.Evidence.ValidateOwner(info.WorkflowExecution.ID, info.WorkflowExecution.RunID, env.Now()); err != nil {
					return nil, err
				}
				return &struct{ Completed bool }{Completed: true}, nil
			}, activity.RegisterOptions{Name: "claim/complete_dpu_recovery"})
			env.RegisterWorkflowWithOptions(m.dpuRecoveryObserver, workflow.RegisterOptions{Name: dpuRecoveryObserverName})
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", m), scriptrt.WithModule("claim", claims)))
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
				_, _, err := repl.Execute(`
def main():
    policy = nico.dpu_recovery_policy("approved-contract", ["Ready"], ["Ready"], "dpu-health", ["network-ready"], "10s", "1s", "2s", "3s", dpu_down_states=["Down"])
    action = "` + tt.action + `"
    receipt = None
    versions = {}
    if action == "firmware":
        receipt = nico.dpu_reprovision_set("dh1", "host-1", "dpu-1", site_id="site-1", incident_key="incident-1")
        versions = {"nic": "approved-version"}
    recovery = nico.wait_for_dpu_recovery("dh1", "site-1", "host-1", ["dpu-1"], "incident-1", action, policy, firmware_request=receipt, expected_versions=versions` + attachedIDs + `)
    if not recovery.recovered:
        fail(recovery.reason)
    return claim.complete_dpu_recovery(recovery)
main()
`)
				return err
			})
			if success {
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				assertDpuCounter(t, reader, "maestro_dpu_claim_completions_total", map[string]string{"outcome": "completed"})
				if completions != 1 {
					t.Fatalf("completion calls=%d", completions)
				}
			} else {
				if env.GetWorkflowError() == nil || completions != 0 {
					t.Fatalf("failed recovery error=%v completion calls=%d", env.GetWorkflowError(), completions)
				}
			}
		})
	}
}
