// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

type dcgmFeatureFlagGetter struct {
	*featureflags.MockFeatureFlags
	enabled bool
	err     error
	names   []string
}

func (getter *dcgmFeatureFlagGetter) IsEnabled(_ workflow.Context, name string) (bool, error) {
	getter.names = append(getter.names, name)
	return getter.enabled, getter.err
}

func TestDCGMValidationDefaultsToSSHWithoutFeatureFlagLookup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		enabled bool
		err     error
	}{
		{name: "missing or disabled flag"},
		{name: "enabled flag", enabled: true},
		{name: "unavailable flag store", err: errors.New("feature flag unavailable")},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			flags := &dcgmFeatureFlagGetter{enabled: tc.enabled, err: tc.err}
			executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
				result: &command.ExecuteCommandResult{Stdout: dcgmPublicationPassOutput},
			}}}
			module := directDCGMTestModule(executor)
			module.featureFlags = flags
			legacyCalls := 0
			module.wfrunExecImpl = func(workflow.Context, *Module, *wfrunExecArgs) (*wfrunExecResult, error) {
				legacyCalls++
				return &wfrunExecResult{resultsReport: report.NewReport(report.Report{Result: "PASS"})}, nil
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			// Do not mock GetVersion: this must exercise the route selected by
			// newly recorded histories, not just a manually selected version.
			env.ExecuteWorkflow(func(ctx workflow.Context) (*DcgmValidationResult, error) {
				return dcgmValidationImpl(ctx, module, dcgmReplayArgs())
			})
			var result *DcgmValidationResult
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatal(err)
			}
			if result == nil || result.Results == nil || result.Results.Result != "PASS" || result.StartedAt.IsZero() {
				t.Fatalf("result = %#v, want direct SSH PASS with execution timestamp", result)
			}
			if legacyCalls != 0 || len(executor.calls) != 1 || len(flags.names) != 0 {
				t.Fatalf("legacy/SSH/flag calls = %d/%d/%d, want 0/1/0", legacyCalls, len(executor.calls), len(flags.names))
			}
		})
	}
}

func TestDCGMValidationVersionOneUsesUIFeatureFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		flagEnabled     bool
		flagErr         error
		wantLegacyCalls int
		wantSSHCalls    int
		wantFallbacks   int
	}{
		{
			name:            "disabled flag uses legacy wfrun",
			wantLegacyCalls: 1,
		},
		{
			name:         "enabled flag uses direct SSH",
			flagEnabled:  true,
			wantSSHCalls: 1,
		},
		{
			name:            "lookup failure falls back to legacy wfrun",
			flagErr:         errors.New("feature flag unavailable"),
			wantLegacyCalls: 1,
			wantFallbacks:   1,
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			metrics := &dcgmRecordingMetricsState{}
			featureFlags := &dcgmFeatureFlagGetter{MockFeatureFlags: featureflags.NewMockFeatureFlags(nil), enabled: test.flagEnabled, err: test.flagErr}
			executor := &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
				result: &command.ExecuteCommandResult{Stdout: `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`},
			}}}
			legacyCalls := 0
			module := directDCGMTestModule(executor)
			module.featureFlags = featureFlags
			module.wfrunExecImpl = func(workflow.Context, *Module, *wfrunExecArgs) (*wfrunExecResult, error) {
				legacyCalls++
				return &wfrunExecResult{resultsReport: report.NewReport(report.Report{Result: "PASS"})}, nil
			}

			testSuite := &testsuite.WorkflowTestSuite{}
			testSuite.SetMetricsHandler(dcgmRecordingMetricsHandler{state: metrics})
			env := testSuite.NewTestWorkflowEnvironment()
			env.OnGetVersion("runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 4).Return(workflow.Version(1))
			env.ExecuteWorkflow(func(ctx workflow.Context) (*DcgmValidationResult, error) {
				return dcgmValidationImpl(ctx, module, &DcgmValidationArgs{
					config: &ClusterConfig{DcgmImage: &ImageConfig{
						Host: "registry.example.test", Org: "fake-org", Team: "fake-team", Name: "dcgm", Tag: "latest",
					}},
					nodeID: "fake-node", runLevel: 2,
				})
			})

			var result *DcgmValidationResult
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatalf("dcgmValidationImpl() error = %v", err)
			}
			if result == nil || result.Results == nil || result.Results.Result != "PASS" {
				t.Fatalf("dcgmValidationImpl() result = %#v, want PASS", result)
			}
			if len(featureFlags.names) != 1 || featureFlags.names[0] != dcgmDirectSSHFeatureFlag {
				t.Errorf("feature flag lookups = %#v, want [%s]", featureFlags.names, dcgmDirectSSHFeatureFlag)
			}
			if legacyCalls != test.wantLegacyCalls {
				t.Errorf("legacy calls = %d, want %d", legacyCalls, test.wantLegacyCalls)
			}
			if len(executor.calls) != test.wantSSHCalls {
				t.Errorf("SSH calls = %d, want %d", len(executor.calls), test.wantSSHCalls)
			}

			metrics.mu.Lock()
			defer metrics.mu.Unlock()
			fallbacks := 0
			for _, metric := range metrics.counters {
				if metric.name == dcgmFeatureFlagFallbackMetric {
					fallbacks++
				}
			}
			if fallbacks != test.wantFallbacks {
				t.Errorf("feature flag fallback metrics = %d, want %d", fallbacks, test.wantFallbacks)
			}
		})
	}
}
