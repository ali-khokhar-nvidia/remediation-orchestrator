// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

func TestDCGMValidationLegacyPreservesExactWfrunContractAndReportPointer(t *testing.T) {
	t.Parallel()

	legacyReport := withReportMetadata(report.NewReport(report.Report{
		Result: "PASS", Category: "legacy", Message: "preserve synthetic metadata",
		Attempts: []report.Attempt{{Attempt: 9, Result: "PASS"}},

		Schema: "fake-legacy-schema",
	}), map[string]any{"wfrun": map[string]any{"name": "dcgm", "trace": "fake-trace"}, "shoreline": map[string]any{"notebook_run_id": "fake-notebook-run"}, "temporal": map[string]any{"workflow_id": "fake-workflow"}})

	config := &ClusterConfig{
		DcgmImage:              &ImageConfig{Host: "registry.example.test", Org: "fake-org", Team: "fake-team", Name: "dcgm", Tag: "latest"},
		MellanoxVisibleDevices: "0,1",
	}
	wfrunCalls := 0
	module := &Module{wfrunExecImpl: func(_ workflow.Context, _ *Module, got *wfrunExecArgs) (*wfrunExecResult, error) {
		wfrunCalls++
		wantCommand := `PATH=/opt/bin/shims:$PATH; dcgmi diag -r 4 -p "nvbandwidth.is_allowed=false" -j -v > /logs/dcgmi.json; python3 /opt/dcgm_diag/dcgmdiag.py -v -r 4`
		if got.nodeID != "fake-node" || got.config != config || got.options.Name != "dcgm" || got.options.Command != wantCommand ||
			got.options.Image != "docker://registry.example.test/fake-org/fake-team/dcgm:latest" || got.options.Timeout != 180*time.Minute ||
			len(got.options.EnvironmentVars) != 1 || got.options.EnvironmentVars["MELLANOX_VISIBLE_DEVICES"] != "0,1" {
			return nil, fmt.Errorf("legacy wfrun args = %#v", got)
		}
		return &wfrunExecResult{resultsReport: legacyReport}, nil
	}}

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.OnGetVersion("runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 4).Return(workflow.DefaultVersion)
	var got *DcgmValidationResult
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var err error
		got, err = dcgmValidationImpl(ctx, module, &DcgmValidationArgs{
			config: config, nodeID: "fake-node", runLevel: 4,
		})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("dcgmValidationImpl() error = %v", err)
	}
	if wfrunCalls != 1 || got == nil || got.Results != legacyReport || !got.StartedAt.IsZero() {
		t.Errorf("legacy result/calls = %#v/%d, want exact pointer, zero timing, and one call", got, wfrunCalls)
	}
}
