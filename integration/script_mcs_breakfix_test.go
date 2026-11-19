// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	mcsrender "github.com/dsx-ai-factory/remediation-orchestrator/mcs/render"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
)

// loadMCSScript reads a script from mcs/testdata/. MCS-specific test scripts
// live there (rather than under workflow_scripts/) because they are fixtures for
// the simulator, not real production cluster scripts.
func loadMCSScript(t *testing.T, name string) string {
	t.Helper()
	location, err := runfiles.Rlocation(filepath.Join("nv_maestro", "mcs", "testdata", name))
	if err != nil {
		t.Fatalf("failed to locate MCS script %s: %v", name, err)
	}
	content, err := os.ReadFile(location)
	if err != nil {
		t.Fatalf("failed to read MCS script %s: %v", name, err)
	}
	return string(content)
}

func TestMCSBreakfixGPUResetHappyPath(t *testing.T) {
	cluster := mcs.NewClusterState("gpu-node-01", "gpu-node-02", "gpu-node-03", "gpu-node-04")
	mcsrender.RegisterDefaults(cluster)

	scenario := &mcs.Scenario{
		ID:           "gpu-xid-149-transient",
		InitialState: "triage",
		OutcomeMode:  mcs.OutcomeModeFixedSuccess,
		NodeState: mcs.NodeTemplate{
			SlurmState:    mcs.SlurmDrained,
			DrainReason:   "[FACT] GPU XID 149 error on GPU3",
			GPUCount:      8,
			GPUModel:      "NVIDIA H100",
			FaultedGPUs:   []int{3},
			FailingChecks: []string{"hw_drv_gpu_ecc_error", "hw_drv_gpu_topology"},
			Reservations:  []string{"oos_triage_breakfix"},
			Faults: []mcs.Fault{{
				ID:        "gpu.xid_149",
				Kind:      "gpu",
				Component: "GPU3",
			}},
		},
		Actions: []mcs.Action{
			{
				Name:          "gpu reset",
				Kind:          mcs.ActionGPUReset,
				From:          []mcs.StateID{"triage"},
				To:            "post_gpu_reset",
				CommandsAny:   []string{"nvidia-smi -r"},
				RequireFaults: []string{"gpu.xid_149"},
				ClearFaults:   []string{"gpu.xid_149"},
				ClearChecks:   []string{"hw_drv_gpu_ecc_error"},
				RecordAttempt: "gpu_reset",
			},
			{
				Name:          "healthcheck validation",
				Kind:          mcs.ActionHealthcheck,
				From:          []mcs.StateID{"post_gpu_reset"},
				To:            "validated",
				CommandsAny:   []string{"healthcheck"},
				ClearChecks:   []string{"hw_drv_gpu_topology"},
				RecordAttempt: "healthcheck",
			},
		},
	}
	scenario.Normalize()

	if err := cluster.InjectScenario("gpu-node-03", scenario); err != nil {
		t.Fatalf("InjectScenario: %v", err)
	}

	env := newMCSTestEnvironment(t, cluster, WithScript("breakfix.star", loadMCSScript(t, "breakfix.star")))

	node := &slurm.Node{
		NodeID: "gpu-node-03",
		Reason: "[FACT] GPU XID 149 error on GPU3",
	}

	run := env.RunWorkflow("breakfix.star", "breakfix", map[string]interface{}{
		"node":    node,
		"dry_run": false,
	})
	if run == nil {
		t.Fatal("workflow run was nil")
	}

	var result interface{}
	if err := run.Get(env.ctx, &result); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	finalNode, ok := cluster.GetNode("gpu-node-03")
	if !ok {
		t.Fatal("gpu-node-03 not found in cluster")
	}
	if finalNode.HasFault("gpu.xid_149") {
		t.Error("gpu.xid_149 fault should be cleared after gpu reset action")
	}
	if finalNode.IsCheckFailing("hw_drv_gpu_ecc_error") {
		t.Error("hw_drv_gpu_ecc_error should be cleared after gpu reset action")
	}
	if finalNode.IsCheckFailing("hw_drv_gpu_topology") {
		t.Error("hw_drv_gpu_topology should be cleared after healthcheck validation action")
	}
	if finalNode.State != "validated" {
		t.Errorf("final State = %q, want validated", finalNode.State)
	}
	if state := mcsrender.SlurmStateParts(finalNode); slices.Contains(state, "DRAIN") {
		t.Errorf("Slurm state = %v, want the node resumed", state)
	}

	t.Log("MCS breakfix happy path completed successfully")
}

// hcArgsHelper calls command.execute with the healthcheck script in args (not
// cmd), the way the lepton breakfix scripts do. If the command module dropped
// args, MCS would see only "sudo" and misclassify, so the healthcheck renderer
// would never fire.
const hcArgsHelper = `
def run_healthcheck(hostname):
    """Run a lepton-style healthcheck via command.execute with args.

    Args:
        hostname: string, the node hostname
    Returns:
        string: the healthcheck stdout
    """
    res = command.execute(hostname, "sudo", args = ["/home/utils/healthcheck/healthcheck.py", "-v", "--no-slurm"])
    return res.stdout
`

// TestMCSCommandModuleThreadsArgsToClassifier proves command.execute args reach
// MCS's command classifier. The lepton family passes the discriminating token
// (healthcheck.py) in args; only then does ClassifySSHCommand route to the
// healthcheck renderer, whose fail_count must reflect the node's failing checks.
func TestMCSCommandModuleThreadsArgsToClassifier(t *testing.T) {
	const hostname = "hc-node-01"

	cluster := mcs.NewClusterState(hostname)
	mcsrender.RegisterDefaults(cluster)

	scenario := &mcs.Scenario{
		ID:           "healthcheck-failing",
		InitialState: "triage",
		NodeState: mcs.NodeTemplate{
			FailingChecks: []string{"hw_drv_gpu_ecc_error"},
		},
	}
	scenario.Normalize()
	if err := cluster.InjectScenario(hostname, scenario); err != nil {
		t.Fatalf("InjectScenario: %v", err)
	}

	env := newMCSTestEnvironment(t, cluster, WithScript("hc.star", hcArgsHelper))

	stdout, err := ExecuteStarlarkFunction[string](t, env, "hc.star", "run_healthcheck", map[string]any{
		"hostname": hostname,
	})
	if err != nil {
		t.Fatalf("run_healthcheck failed: %v", err)
	}

	// args threaded -> classified as healthcheck -> renderer emitted JSON that
	// reflects the one failing check. If args were dropped, stdout would be the
	// unmatched-command response (empty), so Unmarshal fails.
	var hc struct {
		FailCount int    `json:"fail_count"`
		Status    string `json:"status"`
	}
	if err := json.Unmarshal([]byte(stdout), &hc); err != nil {
		t.Fatalf("healthcheck stdout is not JSON (args likely dropped): %v; stdout=%q", err, stdout)
	}
	if hc.FailCount != 1 {
		t.Errorf("expected fail_count 1 for one failing check, got %d; stdout=%q", hc.FailCount, stdout)
	}
	if hc.Status != "FAIL" {
		t.Errorf("expected status FAIL for a failing check, got %q; stdout=%q", hc.Status, stdout)
	}
}
