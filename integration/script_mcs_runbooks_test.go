// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
)

const runbooksValidationScript = `
def config():
    return runbooks.cluster_config("mcs-test", feature_flags = ["healthcheck"], gpus_per_node = "8")

def repair_and_validate(node_id):
    """Repair a node with gpu_reset, then run single-node validation.

    Args:
        node_id: string, the node to repair and validate.

    Returns:
        dict[string, bool]: reset_success, validated.
    """
    reset = runbooks.gpu_reset(config(), node_id, fail_on_error = False, additional_services = ["provider-collector"])
    result = runbooks.single_node_validation(config(), node_id, fail_fast = False)
    return {"reset_success": reset.success, "validated": result.success}

def health_check(node_id):
    """Run health_check on a node.

    Args:
        node_id: string, the node to check.

    Returns:
        string: PASS or FAIL.
    """
    return runbooks.health_check(config(), node_id).result
`

func TestMCSRunbooksRepairAndValidate(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		mode          mcs.OutcomeMode
		wantValidated bool
		wantFault     bool
	}{
		"reset clears the fault":     {mode: mcs.OutcomeModeFixedSuccess, wantValidated: true, wantFault: false},
		"fault survives a GPU reset": {mode: mcs.OutcomeModeFixedFailure, wantValidated: false, wantFault: true},
	} {
		tc := tc
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env, cluster := newMCSRunbooksTestEnvironment(t, gpuResetScenario(tc.mode), WithScript("runbooks.star", runbooksValidationScript))
			got, err := ExecuteStarlarkFunction[map[string]any](t, env, "runbooks.star", "repair_and_validate", map[string]any{"node_id": "gpu-node-01"})
			if err != nil {
				t.Fatalf("repair_and_validate: %v", err)
			}
			if got["reset_success"] != true {
				t.Errorf("reset_success = %v, want true", got["reset_success"])
			}
			if got["validated"] != tc.wantValidated {
				t.Errorf("validated = %v, want %v", got["validated"], tc.wantValidated)
			}
			node, _ := cluster.GetNode("gpu-node-01")
			if got := node.HasFault("gpu.xid_149"); got != tc.wantFault {
				t.Errorf("gpu.xid_149 fault = %v, want %v", got, tc.wantFault)
			}
		})
	}
}

func TestMCSRunbooksHealthCheck(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		scenario *mcs.Scenario
		want     string
	}{
		"failing checks fail": {scenario: gpuResetScenario(mcs.OutcomeModeFixedFailure), want: "FAIL"},
		"healthy node passes": {want: "PASS"},
	} {
		tc := tc
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env, _ := newMCSRunbooksTestEnvironment(t, tc.scenario, WithScript("runbooks.star", runbooksValidationScript))
			got, err := ExecuteStarlarkFunction[string](t, env, "runbooks.star", "health_check", map[string]any{"node_id": "gpu-node-01"})
			if err != nil {
				t.Fatalf("health_check: %v", err)
			}
			if got != tc.want {
				t.Errorf("health_check = %q, want %q", got, tc.want)
			}
		})
	}
}
