// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	mcsrender "github.com/dsx-ai-factory/remediation-orchestrator/mcs/render"
	"github.com/dsx-ai-factory/remediation-orchestrator/mcs/simcore"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/mcsenv"
)

// newMCSTestEnvironment creates a test environment whose real ssh, command and
// slurm modules run against cluster, and runs the first Slurm sync.
func newMCSTestEnvironment(t *testing.T, cluster *mcs.ClusterState, opts ...TestOption) *TestEnvironment {
	t.Helper()
	simulator := &mcsenv.Cluster{State: cluster, SyncInterval: "1s"}
	env := NewTestEnvironment(t, append([]TestOption{func(env *TestEnvironment) {
		env.Simulators["ssh"] = &mcsenv.Bridge{Handler: simcore.NewClusterCommandHandler(cluster), Logger: slogt.New(t)}
		env.Simulators["mcs"] = simulator
		env.Config.SetupEnvBeforeWorkerStartHook = func(env *TestEnvironment) error { return simulator.SeedRegistry(env.Environment) }
		env.Config.ActivityHook = mcsenv.SyncOnWait(func(context.Context, string, int32, []any) error { return nil })
	}}, opts...)...)
	if err := mcsenv.Sync(env.ctx, env.TemporalService.GetClient()); err != nil {
		t.Fatalf("first Slurm sync: %v", err)
	}
	return env
}

// gpuResetScenario puts a node in a GPU fault that a GPU reset clears when
// mode is fixed_success and leaves in place when it is fixed_failure.
func gpuResetScenario(mode mcs.OutcomeMode) *mcs.Scenario {
	scenario := &mcs.Scenario{
		ID:           "gpu-xid-149",
		InitialState: "triage",
		OutcomeMode:  mode,
		NodeState: mcs.NodeTemplate{
			GPUCount:      8,
			FaultedGPUs:   []int{3},
			FailingChecks: []string{"hw_drv_gpu_ecc_error"},
			Faults:        []mcs.Fault{{ID: "gpu.xid_149", Kind: "gpu", Component: "GPU3"}},
		},
		Actions: []mcs.Action{{
			Name:          "gpu reset",
			Kind:          mcs.ActionGPUReset,
			From:          []mcs.StateID{"triage"},
			To:            "post_gpu_reset",
			RequireFaults: []string{"gpu.xid_149"},
			ClearFaults:   []string{"gpu.xid_149"},
			ClearChecks:   []string{"hw_drv_gpu_ecc_error"},
			RecordAttempt: "gpu_reset",
		}},
	}
	scenario.Normalize()
	return scenario
}

// newMCSRunbooksTestEnvironment runs the real runbooks module against a
// one-node cluster, with scenario on the node when it is not nil.
func newMCSRunbooksTestEnvironment(t *testing.T, scenario *mcs.Scenario, opts ...TestOption) (*TestEnvironment, *mcs.ClusterState) {
	t.Helper()
	cluster := mcs.NewClusterState("gpu-node-01")
	mcsrender.RegisterDefaults(cluster)
	if scenario != nil {
		if err := cluster.InjectScenario("gpu-node-01", scenario); err != nil {
			t.Fatalf("InjectScenario: %v", err)
		}
	}
	return newMCSTestEnvironment(t, cluster, append([]TestOption{
		WithModuleConfig("featureflags", ""),
		WithModuleConfig("runbooks", `healthcheck_script_path = "/opt/operator/healthcheck.py"`),
		WithSecrets(map[string]string{"RUNBOOKS_REDFISH_PASSWORD": "#redfish-password#"}),
	}, opts...)...), cluster
}
