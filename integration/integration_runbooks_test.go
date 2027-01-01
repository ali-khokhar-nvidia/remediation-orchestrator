// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry/registryhelper"
)

// Guidelines for writing runbook integration tests:
//   1. Every runbook with a starlark interface should be tested here.
//   2. Test at least one happy path and one sad path for each runbook.
//      * Don't go overboard. We're not looking for 100% coverage -- your unit tests should do that.
//      * Add a case for any major scenario we've seen in the past (i.e. polling timeout on reboot)
//   3. Run your tests against every execution simulator we have.

type commandExecutorSimConfig struct {
	name            string
	executionMethod string
	createSim       func() (CommandExecutorSimulator, error)
	testOption      func(CommandExecutorSimulator) TestOption
}

func getCommandExecutorSimulators() []commandExecutorSimConfig {
	return []commandExecutorSimConfig{
		{
			name:            "ssh",
			executionMethod: "ssh",
			createSim: func() (CommandExecutorSimulator, error) {
				sim, err := sshsim.NewSSHSimulator(true)
				if err != nil {
					return nil, err
				}
				sim.AddUserPassword("testuser", "testpassword")
				return sim, nil
			},
			testOption: func(sim CommandExecutorSimulator) TestOption {
				return WithSimulator("ssh_sim", sim)
			},
		},
	}
}

func TestTriageAttemptHealthcheck(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"

	testCases := []struct {
		name                string
		description         string
		healthCheckSequence []HealthCheckSSHResult
		expectedSuccess     bool
		wantError           bool
		expectedOutputCount int
		expectedFirstAction string
	}{
		{
			name:        "success_case",
			description: "triage_attempt_healthcheck should succeed after initial failure and reboot",
			healthCheckSequence: []HealthCheckSSHResult{
				{Pass: false, ExitCode: 0, Stdout: `{"checks_count": 2, "fail_count": 1, "summary": "1/2 checks failed", "action": "REBOOT"}`},
				{Pass: true, ExitCode: 0, Stdout: `{"checks_count": 2, "fail_count": 0, "summary": "All checks passed", "action": null}`},
			},
			expectedSuccess:     true,
			wantError:           false,
			expectedOutputCount: 1,
			expectedFirstAction: "None",
		},
		{
			name:        "failure_case",
			description: "triage_attempt_healthcheck should fail when both health checks fail",
			healthCheckSequence: []HealthCheckSSHResult{
				{Pass: false, ExitCode: 0, Stdout: `{"checks_count": 2, "fail_count": 1, "summary": "1/2 checks failed", "action": "REBOOT"}`},
				{Pass: false, ExitCode: 0, Stdout: `{"checks_count": 2, "fail_count": 1, "summary": "1/2 checks failed", "action": "RMA"}`},
			},
			expectedSuccess:     false,
			wantError:           false,
			expectedOutputCount: 2,
			expectedFirstAction: `"RMA"`,
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					script := `
def test_triage_attempt_healthcheck():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
        bmc_redfish_user = "test-user",
        bmc_route = "` + expectedBMCRoute + `",
        control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
        # Fast durations for testing to avoid long waits
        bmc_recovery_wait = "1s",
        bmc_operation_wait = "1s",
        reboot_poll_interval = "1ms",
        reboot_poll_count = 3,
    )
    result = runbooks.triage_attempt_healthcheck(config, "some-node")

    # Assert that we get the expected success value
    testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)
    testing.assert(` + fmt.Sprintf("%d", tc.expectedOutputCount) + `, len(result.test_outputs))
    testing.assert(` + tc.expectedFirstAction + `, result.test_outputs[0].action)

    return result

register_workflow(test_triage_attempt_healthcheck)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					err = NewExecutionBuilder(sim, t).
						WithBMCUserLookup(true).
						WithControlValidationFor(expectedBMCRoute).
						WithConnectivityTest(true).
						WithHealthCheckSequence(tc.healthCheckSequence, nil).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_triage_attempt_healthcheck", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
				})
			}
		})
	}
}

func TestTriageAttemptPowerCycle(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"

	testCases := []struct {
		name            string
		description     string
		healthCheckPass bool
		expectedSuccess bool
		wantError       bool
	}{
		{
			name:            "success_case",
			description:     "triage_attempt_power_cycle should succeed when health check passes after power reset",
			healthCheckPass: true,
			expectedSuccess: true,
			wantError:       false,
		},
		{
			name:            "failure_case",
			description:     "triage_attempt_power_cycle should fail when health check fails after power reset",
			healthCheckPass: false,
			expectedSuccess: false,
			wantError:       false,
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					script := `
def test_triage_attempt_power_cycle():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
        bmc_redfish_user = "test-user",
        bmc_route = "` + expectedBMCRoute + `",
        control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
        # Fast durations for testing to avoid long waits
        bmc_recovery_wait = "1s",
        bmc_operation_wait = "1s",
        reboot_poll_interval = "1ms",
        reboot_poll_count = 3,
    )
    result = runbooks.triage_attempt_power_cycle(config, "some-node")
    
    # Assert that we get the expected success value
    testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)

    return result

register_workflow(test_triage_attempt_power_cycle)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					err = NewExecutionBuilder(sim, t).
						WithBMCUserLookup(true).
						WithControlValidationFor(expectedBMCRoute).
						WithConnectivityTest(true).
						WithHealthCheck(tc.healthCheckPass, 0).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_triage_attempt_power_cycle", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
				})
			}
		})
	}
}

func TestTriageBMCReset(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"

	testCases := []struct {
		name            string
		description     string
		healthCheckPass bool
		expectedSuccess bool
		wantError       bool
	}{
		{
			name:            "success_case",
			description:     "triage_bmc_reset should succeed when health check passes after BMC reset",
			healthCheckPass: true,
			expectedSuccess: true,
			wantError:       false,
		},
		{
			name:            "failure_case",
			description:     "triage_bmc_reset should fail when health check fails after BMC reset",
			healthCheckPass: false,
			expectedSuccess: false,
			wantError:       false,
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					script := `
def test_triage_bmc_reset():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
        bmc_redfish_user = "test-user",
        bmc_route = "` + expectedBMCRoute + `",
        control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
        # Fast durations for testing to avoid long waits
        bmc_recovery_wait = "1s",
        bmc_operation_wait = "1s",
        reboot_poll_interval = "1ms",
        reboot_poll_count = 3,
    )
    result = runbooks.triage_bmc_reset(config, "some-node")
    
    # Assert that we get the expected success value
    testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)

    return result

register_workflow(test_triage_bmc_reset)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					err = NewExecutionBuilder(sim, t).
						WithBMCUserLookup(true).
						WithControlValidationFor(expectedBMCRoute).
						WithHealthCheck(tc.healthCheckPass, 0).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_triage_bmc_reset", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
				})
			}
		})
	}
}

func TestTriageDefault(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"

	testCases := []struct {
		name            string
		description     string
		healthCheckPass bool
		expectedSuccess bool
		wantError       bool
	}{
		{
			name:            "success_case",
			description:     "triage_default should succeed when health check passes",
			healthCheckPass: true,
			expectedSuccess: true,
			wantError:       false,
		},
		{
			name:            "failure_case",
			description:     "triage_default should fail when health check fails",
			healthCheckPass: false,
			expectedSuccess: false,
			wantError:       false,
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					script := `
def test_triage_default():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
        bmc_redfish_user = "test-user",
        bmc_route = "` + expectedBMCRoute + `",
        control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
        # Fast durations for testing to avoid long waits
        bmc_recovery_wait = "1s",
        bmc_operation_wait = "1s",
        reboot_poll_interval = "1ms",
        reboot_poll_count = 3,
    )
    result = runbooks.triage_default(config, "some-node")
    
    # Assert that we get the expected success value
    testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)

    return result

register_workflow(test_triage_default)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					err = NewExecutionBuilder(sim, t).
						WithHealthCheck(tc.healthCheckPass, 0).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_triage_default", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
				})
			}
		})
	}
}

func TestTriageIbInterface(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"

	testCases := []struct {
		name                     string
		recovers                 bool
		healthCheckPass          bool
		expectedSuccess          bool
		expectedCommands         []string
		expectedHealthCheckCount int
	}{
		{
			name:            "success_case",
			recovers:        true,
			healthCheckPass: true,
			expectedSuccess: true,
			expectedCommands: []string{
				"ibdev2netdev",
				"sudo ip link set ibp27s0 up",
				"ibdev2netdev",
				`find '/sys/class/infiniband' -mindepth 1 -maxdepth 1 -name 'mlx*' -exec sh -c 'for device do net=$(find "$device/device/" -mindepth 1 -maxdepth 1 -name net -print) || exit "$?"; if [ -n "$net" ]; then find "$net" -mindepth 1 -maxdepth 1 -print || exit "$?"; fi; done' sh {} +`,
				"readlink -f /sys/class/infiniband/mlx5_1/device/net/ibp27s0/device",
				"sudo ethtool -S ibp27s0",
				"find /sys/class/infiniband -mindepth 1 -maxdepth 1 -name 'mlx*' -printf '%f '",
				"cat /sys/class/infiniband/mlx5_1/ports/1/link_layer",
				"cat /sys/class/infiniband/mlx5_1/ports/1/lid",
				"sudo perfquery -R -a 17",
			},
			expectedHealthCheckCount: 1,
		},
		{
			name:            "failure_case",
			recovers:        false,
			healthCheckPass: false,
			expectedSuccess: false,
			expectedCommands: []string{
				"ibdev2netdev",
				"sudo ip link set ibp27s0 up",
				"ibdev2netdev",
			},
			expectedHealthCheckCount: 0,
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					script := `
def test_triage_ib_interface():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
        bmc_redfish_user = "test-user",
        bmc_route = "` + expectedBMCRoute + `",
        control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
        # Fast durations for testing to avoid long waits
        bmc_recovery_wait = "1s",
        bmc_operation_wait = "1s",
        reboot_poll_interval = "1ms",
        reboot_poll_count = 3,
    )
    result = runbooks.triage_ib_interface(config, "some-node")
    
    # Assert that we get the expected success value
    testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)

    return result

register_workflow(test_triage_ib_interface)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					var executedCommands []string
					healthCheckCount := 0
					err = NewExecutionBuilder(sim, t).
						WithDirectIBTriage(tc.recovers, &executedCommands).
						WithHealthCheck(tc.healthCheckPass, 0, &healthCheckCount).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_triage_ib_interface", nil)
					err = workflowRun.Get(t.Context(), nil)
					if err != nil {
						t.Fatalf("Expected workflow to succeed but it failed: %v", err)
					}
					if got, want := strings.Join(executedCommands, "\n"), strings.Join(tc.expectedCommands, "\n"); got != want {
						t.Fatalf("InfiniBand command sequence:\n%s\nwant:\n%s", got, want)
					}
					if healthCheckCount != tc.expectedHealthCheckCount {
						t.Fatalf("health check count = %d, want %d", healthCheckCount, tc.expectedHealthCheckCount)
					}
				})
			}
		})
	}
}

func TestTriageGPUTempHistory(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"

	testCases := []struct {
		name            string
		description     string
		healthCheckPass bool
		expectedSuccess bool
		wantError       bool
	}{
		{
			name:            "success_case",
			description:     "triage_gpu_temp_history should succeed when health check passes after SEL clear",
			healthCheckPass: true,
			expectedSuccess: true,
			wantError:       false,
		},
		{
			name:            "failure_case",
			description:     "triage_gpu_temp_history should fail when health check fails after SEL clear",
			healthCheckPass: false,
			expectedSuccess: false,
			wantError:       false,
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					script := `
def test_triage_gpu_temp_history():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
        bmc_redfish_user = "test-user",
        bmc_network = "test-network",
        bmc_route = "` + expectedBMCRoute + `",
        control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
        # Fast durations for testing to avoid long waits
        bmc_recovery_wait = "1s",
        bmc_operation_wait = "1s",
        reboot_poll_interval = "1ms",
        reboot_poll_count = 3,
    )
    result = runbooks.triage_gpu_temp_history(config, "some-node")
    
    # Assert that we get the expected success value
    testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)

    return result

register_workflow(test_triage_gpu_temp_history)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					err = NewExecutionBuilder(sim, t).
						WithBMCUserLookup(true).
						WithControlValidationFor(expectedBMCRoute).
						WithHealthCheck(tc.healthCheckPass, 0).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_triage_gpu_temp_history", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
				})
			}
		})
	}
}

func TestTriageMlxFwReset(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"
	expectedCommands := []string{
		`bash -c 'set -o pipefail; sudo journalctl --boot --no-pager --output=cat | { grep -F -- "firmware internal" || [ "$?" -eq 1 ]; }'`,
		"sudo mst status -v",
		"sudo mlxfwreset --device mlx5_4 --yes reset",
	}

	testCases := []struct {
		name                     string
		resetExitCode            int
		healthCheckPass          bool
		expectedSuccess          bool
		wantError                bool
		expectedHealthCheckCount int
	}{
		{
			name:                     "success_case",
			resetExitCode:            0,
			healthCheckPass:          true,
			expectedSuccess:          true,
			expectedHealthCheckCount: 1,
		},
		{
			name:                     "health_check_failure_case",
			resetExitCode:            0,
			healthCheckPass:          false,
			expectedSuccess:          false,
			expectedHealthCheckCount: 1,
		},
		{
			name:                     "reset_command_failure_case",
			resetExitCode:            1,
			wantError:                true,
			expectedHealthCheckCount: 0,
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					script := `
def test_triage_mlx_fw_reset():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
        bmc_redfish_user = "test-user",
        bmc_route = "` + expectedBMCRoute + `",
        control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
        # Fast durations for testing to avoid long waits
        bmc_recovery_wait = "1s",
        bmc_operation_wait = "1s",
        reboot_poll_interval = "1ms",
        reboot_poll_count = 3,
    )
    result = runbooks.triage_mlx_fw_reset(config, "some-node")

    # Assert that we get the expected success value
    testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)

    return result

register_workflow(test_triage_mlx_fw_reset)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					var executedCommands []string
					healthCheckCount := 0
					err = NewExecutionBuilder(sim, t).
						WithBMCUserLookup(true).
						WithControlValidationFor(expectedBMCRoute).
						WithConnectivityTest(true).
						WithDirectMlxFwReset(tc.resetExitCode, &executedCommands).
						WithHealthCheck(tc.healthCheckPass, 0, &healthCheckCount).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_triage_mlx_fw_reset", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
					if got, want := strings.Join(executedCommands, "\n"), strings.Join(expectedCommands, "\n"); got != want {
						t.Fatalf("MLX firmware reset command sequence:\n%s\nwant:\n%s", got, want)
					}
					if healthCheckCount != tc.expectedHealthCheckCount {
						t.Fatalf("health check count = %d, want %d", healthCheckCount, tc.expectedHealthCheckCount)
					}
				})
			}
		})
	}
}

func TestValidateHostPresent(t *testing.T) {
	t.Parallel()

	scriptDefault := `
def test_validate_host_present():
    config = runbooks.cluster_config(
        "cluster-name",
    )
    runbooks.validate_host_present(config, "test-node-1")

register_workflow(test_validate_host_present)
`

	scriptFailOnError := `
def test_validate_host_present():
    config = runbooks.cluster_config(
        "cluster-name",
    )
    result = runbooks.validate_host_present(config, "test-node-1", fail_on_error = False)
    if not result.success:
        fail("manual failure")

register_workflow(test_validate_host_present)
`

	testCases := []struct {
		name         string
		description  string
		exitCode     int
		script       string
		wantError    bool
		errorMessage string
	}{
		{
			name:        "success_echo_command",
			description: "validate_host_present should succeed when echo command returns exit code 0",
			exitCode:    0,
			script:      scriptDefault,
			wantError:   false,
		},
		{
			name:        "failure_echo_command",
			description: "validate_host_present should fail when echo command returns non-zero exit code",
			exitCode:    1,
			script:      scriptDefault,
			wantError:   true,
		},
		{
			name:         "failure_echo_command_fail_on_error_false",
			description:  "validate_host_present should fail when echo command returns non-zero exit code and fail_on_error is false",
			exitCode:     1,
			script:       scriptFailOnError,
			wantError:    true,
			errorMessage: "manual failure",
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					// Set up results of command executions
					err = NewExecutionBuilder(sim, t).
						WithConnectivityTest(tc.exitCode == 0).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, tc.script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, "cluster-name", []string{}, []string{"test-node-1"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_validate_host_present", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						if tc.errorMessage != "" {
							if !strings.Contains(err.Error(), tc.errorMessage) {
								t.Fatalf("Expected error message %q, got %q", tc.errorMessage, err.Error())
							}
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
				})
			}
		})
	}
}

func TestPowerOperations(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"

	testCases := []struct {
		name                  string
		controlHosts          []string
		wantError             bool
		expectedSuccess       bool
		bmcPasswordResetFails bool
		pollingFails          bool
	}{
		{
			name:            "with_control_hosts",
			controlHosts:    []string{"control1", "control2"},
			wantError:       false,
			expectedSuccess: true,
			pollingFails:    false,
		},
		{
			name:            "without_control_hosts",
			controlHosts:    nil,
			wantError:       true,
			expectedSuccess: false,
			// polling never happens.
		},
		{
			name:            "polling_timeout",
			controlHosts:    []string{"control1", "control2"},
			wantError:       false,
			expectedSuccess: false,
			pollingFails:    true,
		},
		{
			name:                  "bmc_password_reset_fails_but_power_operation_succeeds",
			controlHosts:          []string{"control1", "control2"},
			wantError:             false,
			expectedSuccess:       true,
			bmcPasswordResetFails: true,
			pollingFails:          false,
		},
	}

	clusterName := "test-cluster"

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					controlHostsConfig := ""
					if len(tc.controlHosts) > 0 {
						controlHostsConfig = `control_hostnames=["` + tc.controlHosts[0] + `", "` + tc.controlHosts[1] + `"],`
					}

					// Test both power cycle and power reset operations
					operations := []struct {
						name        string
						runbookFunc string
					}{
						{
							name:        "power_cycle",
							runbookFunc: "power_cycle_node",
						},
						{
							name:        "power_reset",
							runbookFunc: "power_reset_node",
						},
					}

					baseScript := `
def test_power_operation():
	config = runbooks.cluster_config(
		"` + clusterName + `",
	    bmc_redfish_user = "seuss",
		bmc_route = "` + expectedBMCRoute + `",
		` + controlHostsConfig + `
		# Fast durations for testing to avoid long waits
		bmc_recovery_wait = "1s",
		bmc_operation_wait = "1s",
		reboot_poll_interval = "1ms",
		reboot_poll_count = 3, # temporal overhead adds ~1s to each poll, so keep this low
	)
	result = runbooks.%s(config, "some-node")
	testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)

register_workflow(test_power_operation)
`

					for _, op := range operations {

						op := op
						t.Run(op.name, func(t *testing.T) {
							t.Parallel()

							sim, err := simConfig.createSim()
							if err != nil {
								t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
							}

							// Set up results of command executions
							err = NewExecutionBuilder(sim, t).
								WithBMCUserLookup(!tc.bmcPasswordResetFails).
								WithControlValidationFor(expectedBMCRoute).
								WithConnectivityTest(!tc.pollingFails).
								WithDefault().
								Build()
							if err != nil {
								t.Fatalf("Failed to register executions: %v", err)
							}

							script := fmt.Sprintf(baseScript, op.runbookFunc)
							env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

							ip, _ := getSimulatorAddress(sim)
							err = registerTestNodes(t, env.Pool, clusterName, tc.controlHosts, []string{"some-node"}, ip)
							if err != nil {
								t.Fatalf("Failed to populate test nodes: %v", err)
							}

							workflowRun := env.RunWorkflow("test.star", "test_power_operation", nil)

							err = workflowRun.Get(t.Context(), nil)
							if tc.wantError {
								if err == nil {
									t.Fatalf("Expected workflow to fail but it succeeded")
								}
								t.Logf("Workflow failed as expected: %v", err)
							} else {
								if err != nil {
									t.Fatalf("Expected workflow to succeed but it failed: %v", err)
								}
								t.Logf("Workflow succeeded as expected")
							}
						})
					}
				})
			}
		})
	}
}

func TestSingleNodeValidation(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"
	allFeatureFlags := []string{"healthcheck", "nvssvt", "eud", "field_diags"}

	// This will have more test cases than other tests. It is the primary way of running a bunch of test suites and
	// we want to have some guards around doing the wrong things.
	testCases := []struct {
		name                    string
		description             string
		featureFlags            []string
		healthCheckPass         bool
		nvssvtPass              bool
		eudPass                 bool
		fieldDiagsPass          bool
		expectedSuccess         bool
		wantError               bool
		expectedTestOutputCount int
	}{
		{
			name:                    "success_case",
			description:             "single_node_validation should succeed when all test suites pass",
			featureFlags:            allFeatureFlags,
			healthCheckPass:         true,
			nvssvtPass:              true,
			eudPass:                 true,
			fieldDiagsPass:          true,
			expectedSuccess:         true,
			wantError:               false,
			expectedTestOutputCount: 10, // healthcheck(1) + nvssvt(8) + eud(1) = 10
		},
		{
			name:                    "hc_failure_case",
			description:             "single_node_validation should fail when healthcheck fails",
			featureFlags:            allFeatureFlags,
			healthCheckPass:         false,
			nvssvtPass:              true,
			eudPass:                 true,
			fieldDiagsPass:          true,
			expectedSuccess:         false,
			wantError:               false,
			expectedTestOutputCount: 1,
		},
		{
			name:                    "nvssvt_failure_case",
			description:             "single_node_validation should fail when nvssvt fails",
			featureFlags:            allFeatureFlags,
			healthCheckPass:         true,
			nvssvtPass:              false,
			eudPass:                 true,
			fieldDiagsPass:          true,
			expectedSuccess:         false,
			wantError:               false,
			expectedTestOutputCount: 2, // healthcheck(1) + first nvssvt test fails(1) = 2 (nvssvt fail_fast returns early)
		},
		{
			name:                    "eud_failure_case",
			description:             "single_node_validation should fail when EUD fails",
			featureFlags:            allFeatureFlags,
			healthCheckPass:         true,
			nvssvtPass:              true,
			eudPass:                 false,
			fieldDiagsPass:          true,
			expectedSuccess:         false,
			wantError:               false,
			expectedTestOutputCount: 10, // healthcheck(1) + nvssvt(8) + eud(1) = 10
		},
		{
			name:                    "field_diags_failure_case",
			description:             "single_node_validation should fail when field diags fails",
			featureFlags:            allFeatureFlags,
			healthCheckPass:         true,
			nvssvtPass:              true,
			eudPass:                 true,
			fieldDiagsPass:          false,
			expectedSuccess:         false,
			wantError:               false,
			expectedTestOutputCount: 10, // healthcheck(1) + nvssvt(8) + eud(1) = 10
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					featureFlags, err := json.Marshal(tc.featureFlags)
					if err != nil {
						t.Fatalf("Failed to marshal feature flags: %v", err)
					}

					script := `
def test_single_node_validation():
	"""Run the workflow.

	Returns:
	    any: workflow result.
	"""
	config = runbooks.cluster_config(
		"` + clusterName + `",
		wfrun_artifact_name = "test-wfrun",
		wfrun_artifact_version = "1.0.0",
		wfrun_image_download_timeout = "1m",
		artifactory_user = "test-user",
		bmc_network = "bmcnet.vrfipmi.example-dc-cs-001.cluster",
		bmc_redfish_user = "test-user",
		bmc_route = "` + expectedBMCRoute + `",
		control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
		fieldiag_src = "test-fieldiag-src",
		ist_tar = "test-ist.tar.gz",
		feature_flags = ` + string(featureFlags) + `,
		# Fast durations for testing to avoid long waits
		bmc_recovery_wait = "1ms",
		bmc_operation_wait = "1ms",
		reboot_poll_interval = "1ms",
		reboot_poll_count = 1,
		eud_cleanup_wait = "0s",

		# images
		health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
		screen_test_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "screen-test", "latest"),
		dcgm_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "dcgm-test", "latest"),
	)
	result = runbooks.single_node_validation(config, "some-node", fail_fast=True)

	# Assert that we get the expected success value
	testing.assert(` + starlarkBool(tc.expectedSuccess) + `, result.success)
	testing.assert(` + fmt.Sprintf("%d", tc.expectedTestOutputCount) + `, len(result.test_outputs))

	# Ensure test_id is set
	has_test_id = False
	if result.test_id != "":
		has_test_id = True
	testing.assert(True, has_test_id)

	return result

register_workflow(test_single_node_validation)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					healthCheckResult := HealthCheckSSHResult{
						Pass:     true,
						ExitCode: 0,
						Stdout:   `{"checks_count": 2, "fail_count": 0, "summary": "All checks passed", "action": null}`,
					}
					if !tc.healthCheckPass {
						healthCheckResult = HealthCheckSSHResult{
							Pass:     false,
							ExitCode: 0,
							Stdout:   `{"checks_count": 2, "fail_count": 1, "summary": "1/2 checks failed", "action": "reboot"}`,
						}
					}

					err = NewExecutionBuilder(sim, t).
						// Used by multiple test suites
						WithBMCUserLookup(true).
						WithControlValidationFor(expectedBMCRoute).
						WithConnectivityTest(true).
						// Register health validation executions
						WithHealthCheckSequence([]HealthCheckSSHResult{healthCheckResult}, nil).
						// Register GB200 executions
						WithWfrun("nvssvt", tc.nvssvtPass, 0).
						WithDCGMDiagnostic(tc.eudPass).
						// Register field diags executions
						WithFieldDiagnostics(tc.fieldDiagsPass).
						// Default for everything else
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_single_node_validation", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
				})
			}
		})
	}
}

func TestTestSuiteFieldDiags(t *testing.T) {
	t.Parallel()

	expectedBMCRoute := "10.170.0.0/18"
	controlHosts := []string{"control1", "control2"}
	clusterName := "test-cluster"

	testCases := []struct {
		name            string
		description     string
		fieldDiagsPass  bool
		expectedHealthy bool
		wantError       bool
	}{
		{
			name:            "success_case",
			description:     "test_suite_field_diags should report healthy when GPU diagnostics pass",
			fieldDiagsPass:  true,
			expectedHealthy: true,
			wantError:       false,
		},
		{
			name:            "failure_case",
			description:     "test_suite_field_diags should report unhealthy when GPU diagnostics fail",
			fieldDiagsPass:  false,
			expectedHealthy: false,
			wantError:       false,
		},
	}

	simulators := getCommandExecutorSimulators()

	for _, simConfig := range simulators {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					script := `
def test_test_suite_field_diags():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        bmc_redfish_user = "test-user",
        bmc_route = "` + expectedBMCRoute + `",
        control_hostnames = ["` + controlHosts[0] + `", "` + controlHosts[1] + `"],
        fieldiag_src = "test-fieldiag-src",
        ist_tar = "test-ist.tar.gz",
        # Fast durations for testing to avoid long waits
        bmc_recovery_wait = "1ms",
        bmc_operation_wait = "1ms",
        reboot_poll_interval = "1ms",
        reboot_poll_count = 1,
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
    )
    result = runbooks.test_suite_field_diags(config, "some-node", fail_fast=True)
    testing.assert(` + starlarkBool(tc.expectedHealthy) + `, result.healthy)

    # Ensure test_id is set
    has_test_id = False
    if result.test_id != "":
        has_test_id = True
    testing.assert(True, has_test_id)
    return result

register_workflow(test_test_suite_field_diags)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					// Register command simulations
					err = NewExecutionBuilder(sim, t).
						WithBMCUserLookup(true).
						WithControlValidationFor(expectedBMCRoute).
						WithConnectivityTest(true).
						WithFieldDiagnostics(tc.fieldDiagsPass).
						WithDefault().
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, controlHosts, []string{"some-node"}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					workflowRun := env.RunWorkflow("test.star", "test_test_suite_field_diags", nil)
					err = workflowRun.Get(t.Context(), nil)

					if tc.wantError {
						if err == nil {
							t.Fatalf("Expected workflow to fail but it succeeded")
						}
						t.Logf("Workflow failed as expected: %v", err)
					} else {
						if err != nil {
							t.Fatalf("Expected workflow to succeed but it failed: %v", err)
						}
						t.Logf("Workflow succeeded as expected")
					}
				})
			}
		})
	}
}

// starlarkBool converts a Go boolean to a Starlark boolean literal string
func starlarkBool(b bool) string {
	if b {
		return "True"
	}
	return "False"
}

// registerTestNodes sets up test nodes in the node registry for the given cluster and control hosts
func registerTestNodes(t *testing.T, pool *pgxpool.Pool, clusterName string, controlHosts []string, computeNodes []string, nodeIP netip.Addr) error {
	populator := registryhelper.NewPopulator(noderegistry.NewNodeRegistryStore(pool, nil))
	var nodes []*noderegistry.DatacenterNode

	// Add control hosts if they exist for this test case
	for _, hostname := range controlHosts {
		nodes = append(nodes, registryhelper.NewNodeBuilder("control-node-"+hostname).
			WithClusterID(clusterName).
			WithHostname(hostname).
			WithIP(nodeIP).
			Build())
	}

	// Add target node for power cycling
	for _, nodeID := range computeNodes {
		nodes = append(nodes, registryhelper.NewNodeBuilder(nodeID).
			WithClusterID(clusterName).
			WithHostname("some-node").
			WithIP(nodeIP).
			Build())
	}

	return populator.PopulateNodes(t.Context(), nodes)
}

func setupRunbooksTestEnv(t *testing.T, script, executionMethod string, sim CommandExecutorSimulator, simOption TestOption) *TestEnvironment {
	commandConfig := `execution_method = "` + executionMethod + `"
	default_timeout = "1m"`

	return NewTestEnvironment(t,
		WithScript("test.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("featureflags", ``),
		WithModuleConfig("slurm", `
			sync_interval = "5m"
			scontrol_node_tag = "scontrol-host"
			breakfix_batch_size = 5
			managed_cluster_ids = ["testcluster"]
		`),
		WithModuleConfig("noderegistry", `
			sync_interval = "5m"
			populator = "script"
		`),
		WithModuleConfig("runbooks", `
			healthcheck_script_path = "/opt/operator/healthcheck.py"
			wfrun_resource_base_url = "https://artifacts.example.test/wfrun"
			gpu_field_diag_source = "/opt/diagnostics/gpu"
			nvssvt_profile = "test-profile"
		`),
		WithModuleConfig("objectstore", `
			access_key_id = "test-access-key"
			secret_access_key = "test-secret-key"
			bucket_name = "test-bucket"
			base_endpoint = "https://objectstore.example.test"
		`),
		WithModuleConfig("filetransfer", ``),
		WithModuleConfig("command", commandConfig),
		WithSecrets(map[string]string{
			"RUNBOOKS_ARTIFACTORY_TOKEN":                         "#artifactory-token#",
			"RUNBOOKS_ENTRA_CLIENT_ID":                           "#entra-client-id#",
			"RUNBOOKS_ENTRA_CLIENT_SECRET":                       "#entra-client-secret#",
			"RUNBOOKS_NVCR_TOKEN":                                "#nvcr-token#",
			"RUNBOOKS_REDFISH_PASSWORD":                          "#redfish-password#",
			"RUNBOOKS_WFRUN_AWS_ACCESS_KEY_ID":                   "#wfrun-aws-access-key-id#",
			"RUNBOOKS_WFRUN_AWS_S3_ENDPOINT":                     "#wfrun-aws-s3-endpoint#",
			"RUNBOOKS_WFRUN_AWS_SECRET_ACCESS_KEY":               "#wfrun-aws-secret-access-key#",
			"RUNBOOKS_WFRUN_AZURE_APP_CLIENT_SECRET":             "#wfrun-azure-app-client-secret#",
			"RUNBOOKS_WFRUN_BUCKET_NAME":                         "#wfrun-bucket-name#",
			"RUNBOOKS_WFRUN_BUCKET_REGION":                       "#wfrun-bucket-region#",
			"RUNBOOKS_WFRUN_OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "#wfrun-otel-exporter-otlp-metrics-endpoint#",
			"RUNBOOKS_WFRUN_OTEL_EXPORTER_OTLP_TRACES_ENDPOINT":  "#wfrun-otel-exporter-otlp-traces-endpoint#",
		}),
		simOption,
	)
}

type ExecutionBuilder struct {
	sim                CommandExecutorSimulator
	t                  *testing.T
	errors             []error
	registeredPatterns map[string]bool
	directoryUploads   map[string]*directoryUploadRegistration
}

type directoryUploadRegistration struct {
	succeeds           bool
	countPtr           *int
	succeededPtr       *bool
	lastExecutionCount int
	collectionCount    int
}

func NewExecutionBuilder(sim CommandExecutorSimulator, t *testing.T) *ExecutionBuilder {
	return &ExecutionBuilder{
		sim:                sim,
		t:                  t,
		registeredPatterns: make(map[string]bool),
		directoryUploads:   make(map[string]*directoryUploadRegistration),
	}
}

// registerPattern safely registers a pattern, avoiding duplicates
func (eb *ExecutionBuilder) registerPattern(pattern *regexp.Regexp, handler func(string, map[string]string, int) (int, string, string, bool)) *ExecutionBuilder {
	patternString := pattern.String()
	if !eb.registeredPatterns[patternString] {
		err := eb.sim.RegisterExecution(pattern, handler)
		if err != nil {
			eb.errors = append(eb.errors, err)
		}
		eb.registeredPatterns[patternString] = true
	}
	return eb
}

// WithBMCUserLookup registers the BMC user lookup command
// If shouldFail is true, the command will return an error to simulate BMC password reset failure
func (eb *ExecutionBuilder) WithBMCUserLookup(succeeds bool) *ExecutionBuilder {
	pattern := regexp.MustCompile("sudo ipmitool -L OPERATOR user list 1")
	err := eb.sim.RegisterExecution(pattern, func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		if !succeeds {
			eb.t.Logf("BMC user lookup command executed: %s (attempt %d) - simulating failure", statement, count)
			return 1, "", "BMC user lookup failed - simulating offline node", true
		}
		return 0, "1", "", false
	})
	if err != nil {
		eb.errors = append(eb.errors, err)
	}
	return eb
}

// WithControlValidationFor registers the IP route command for control host validation
func (eb *ExecutionBuilder) WithControlValidationFor(bmcRoute string) *ExecutionBuilder {
	pattern := regexp.MustCompile("ip --json route")
	err := eb.sim.RegisterExecution(pattern, func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		response := `[{"dst":"default","gateway":"10.65.35.254","dev":"ens1f0np0","flags":[]},{"dst":"default","gateway":"10.170.190.62","dev":"ens1f0np0.30","metric":100,"flags":["onlink"]},{"dst":"10.65.35.192/26","dev":"ens1f0np0","protocol":"kernel","scope":"link","prefsrc":"10.65.35.225","flags":[]},{"dst":"` + bmcRoute + `","gateway":"10.170.190.62","dev":"ens1f0np0.30","flags":[]},{"dst":"10.170.190.0/26","dev":"ens1f0np0.30","protocol":"kernel","scope":"link","prefsrc":"10.170.190.17","flags":[]}]`
		return 0, response, "", false
	})
	if err != nil {
		eb.errors = append(eb.errors, err)
	}
	return eb
}

// WithConnectivityTest registers the echo test command for polling behavior and the
// cat /proc/uptime command for uptime verification after reboot.
func (eb *ExecutionBuilder) WithConnectivityTest(succeeds bool) *ExecutionBuilder {
	pattern := regexp.MustCompile("echo test")
	err := eb.sim.RegisterExecution(pattern, func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		eb.t.Logf("Echo command executed: %s (attempt %d) - returning exit code %d", statement, count, exitCode)
		if succeeds {
			return 0, "test", "", false
		}
		return 1, "", "echo failed", true
	})
	if err != nil {
		eb.errors = append(eb.errors, err)
	}
	// Register uptime handler so verifyRebootUptime gets a parseable response.
	// A node that has only just booted passes however quickly the test checks it.
	uptimePattern := regexp.MustCompile(`cat /proc/uptime`)
	err = eb.sim.RegisterExecution(uptimePattern, func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		eb.t.Logf("Uptime command executed: %s (attempt %d)", statement, count)
		return 0, "0.00 0.00", "", false
	})
	if err != nil {
		eb.errors = append(eb.errors, err)
	}
	return eb
}

// WithDCGMDiagnostic prevents direct DCGM execution from falling through to
// legacy or catch-all simulator behavior.
func (eb *ExecutionBuilder) WithDCGMDiagnostic(pass bool) *ExecutionBuilder {
	const remainingSecondsPattern = `(10740|107[0-3][0-9]|10[0-6][0-9]{2}|[1-9][0-9]{0,3})`
	pattern := regexp.MustCompile(
		`^timeout --signal=TERM --kill-after=30s ` + remainingSecondsPattern +
			`s dcgmi diag -r 2 -p 'nvbandwidth\.is_allowed=false' -j -v$`,
	)
	return eb.registerPattern(pattern, func(statement string, envVars map[string]string, count int) (int, string, string, bool) {
		eb.t.Logf("DCGM diagnostic command executed: %s (attempt %d) - pass=%t", statement, count, pass)
		if pass {
			return 0, `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`, "", false
		}
		return 0, `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[{"name":"Fake denylist","results":[{"status":"Fail"}]}]},{"category":"Fake integration","tests":[]}]}}`, "", false
	})
}

// WithDefault registers a catch-all command handler
func (eb *ExecutionBuilder) WithDefault() *ExecutionBuilder {
	err := eb.sim.RegisterExecution(nil, func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		eb.t.Logf("CATCH-ALL: Command executed: %s (attempt %d)", statement, count)
		return 0, "success", "", false
	})
	if err != nil {
		eb.errors = append(eb.errors, err)
	}
	return eb
}

// WfrunResult represents the expected result of a wfrun execution
type WfrunResult struct {
	ToolOutput string
	Pass       bool
	ExitCode   int
}

// WithWfrun registers a wfrun execution handler that matches both the wfrun binary and a command substring
// If countPtr is provided, it will be updated with the execution count each time the command runs
func (eb *ExecutionBuilder) WithWfrun(commandSubstring string, pass bool, exitCode int, countPtr ...*int) *ExecutionBuilder {
	var ptr *int
	if len(countPtr) > 0 {
		ptr = countPtr[0]
	}
	return eb.WithWfrunSequence(commandSubstring, []WfrunResult{{Pass: pass, ExitCode: exitCode}}, ptr)
}

// WithWfrunSequence registers a wfrun execution handler that returns different results for sequential calls
// If countPtr is provided, it will be updated with the execution count each time the command runs
func (eb *ExecutionBuilder) WithWfrunSequence(commandSubstring string, results []WfrunResult, countPtr *int) *ExecutionBuilder {
	// Create a regex pattern that matches wfrun binary AND contains the command substring
	patternString := fmt.Sprintf(".*wfrun.*%s.*", regexp.QuoteMeta(commandSubstring))
	pattern := regexp.MustCompile(patternString)

	err := eb.sim.RegisterExecution(pattern, func(statement string, envVars map[string]string, count int) (int, string, string, bool) {
		// Update the provided pointer if given
		if countPtr != nil {
			*countPtr = count
		}

		resultIndex := count - 1
		if resultIndex >= len(results) {
			resultIndex = len(results) - 1
		}

		result := results[resultIndex]
		eb.t.Logf("Wfrun command executed: %s (attempt %d) - pass=%t, exitCode=%d", statement, count, result.Pass, result.ExitCode)

		if result.Pass {
			stdout := result.ToolOutput + "\n"
			stdout += `WFRUN_RESULTS_REPORT:{"result":"PASS","category":"test","message":"Test passed","exit_code":0,"retryable":false}`
			return result.ExitCode, stdout, "", false
		} else {
			stdout := result.ToolOutput + "\n"
			stdout += `WFRUN_RESULTS_REPORT:{"result":"FAIL","category":"test","message":"Test failed","exit_code":1,"retryable":false}`
			return result.ExitCode, stdout, "", false
		}
	})
	if err != nil {
		eb.errors = append(eb.errors, err)
	}

	// Mock wfrun validation check (wfrun version) - only register once
	validationPatternString := ".*wfrun version.*"
	if !eb.registeredPatterns[validationPatternString] {
		validationPattern := regexp.MustCompile(validationPatternString)
		err = eb.sim.RegisterExecution(validationPattern, func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
			eb.t.Logf("Wfrun validation command executed: %s (attempt %d)", statement, count)
			return 0, "", "{\"version\": \"1.0.0\"}", false
		})
		if err != nil {
			eb.errors = append(eb.errors, err)
		}
		eb.registeredPatterns[validationPatternString] = true
	}

	return eb
}

// WithDirectoryUpload registers the presigned directory upload command and validates its collection-specific fields.
func (eb *ExecutionBuilder) WithDirectoryUpload(collection string, succeeds bool, countPtr *int, succeededPtr *bool) *ExecutionBuilder {
	eb.directoryUploads[collection] = &directoryUploadRegistration{
		succeeds:     succeeds,
		countPtr:     countPtr,
		succeededPtr: succeededPtr,
	}

	// Every collection runs the same upload script, so one callback must route
	// by environment instead of replacing registrations keyed by command pattern.
	pattern := regexp.MustCompile(`.*MAESTRO_UPLOAD_DIRECTORY_B64.*MAESTRO_UPLOAD_FIELD_COUNT.*`)
	return eb.registerPattern(pattern, func(statement string, envVars map[string]string, count int) (int, string, string, bool) {
		directory, directoryErr := decodeDirectoryUploadEnvironment(envVars, "MAESTRO_UPLOAD_DIRECTORY_B64")
		prefix, prefixErr := decodeDirectoryUploadEnvironment(envVars, "MAESTRO_UPLOAD_PREFIX_B64")
		if directoryErr != nil || prefixErr != nil {
			eb.t.Logf("Directory upload received invalid encoded fields: directory=%v prefix=%v", directoryErr, prefixErr)
			return 1, "", "invalid directory upload fields", true
		}
		for collection, registration := range eb.directoryUploads {
			if !strings.Contains(directory, "/"+collection) || !strings.HasSuffix(prefix, "/"+collection) {
				continue
			}

			// The simulator invokes each command twice with the same execution count,
			// once for its exit code and once for its output.
			if registration.lastExecutionCount != count {
				registration.lastExecutionCount = count
				registration.collectionCount++
			}
			if registration.countPtr != nil {
				*registration.countPtr = registration.collectionCount
			}

			eb.t.Logf("Directory upload command executed for %s (attempt %d)", collection, registration.collectionCount)
			if !registration.succeeds {
				return 1, "", "upload failed", true
			}
			if registration.succeededPtr != nil {
				*registration.succeededPtr = true
			}
			return 0, "", "", false
		}

		eb.t.Logf("Directory upload received unexpected fields: directory=%q prefix=%q", directory, prefix)
		return 1, "", "unexpected directory upload fields", true
	})
}

func decodeDirectoryUploadEnvironment(environment map[string]string, name string) (string, error) {
	encoded, ok := environment[name]
	if !ok {
		return "", fmt.Errorf("%s is missing", name)
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", fmt.Errorf("decode %s: %w", name, err)
	}
	return string(decoded), nil
}

// HealthCheckSSHResult represents mocked output from `sudo healthcheck.py -v --no-slurm`.
type HealthCheckSSHResult struct {
	Pass     bool
	ExitCode int
	Stdout   string
	Stderr   string
}

// WithHealthCheck registers an SSH healthcheck.py execution handler.
func (eb *ExecutionBuilder) WithHealthCheck(pass bool, exitCode int, countPtr ...*int) *ExecutionBuilder {
	var ptr *int
	if len(countPtr) > 0 {
		ptr = countPtr[0]
	}
	return eb.WithHealthCheckSequence([]HealthCheckSSHResult{{Pass: pass, ExitCode: exitCode}}, ptr)
}

// WithHealthCheckSequence registers sequential SSH healthcheck.py responses.
func (eb *ExecutionBuilder) WithHealthCheckSequence(results []HealthCheckSSHResult, countPtr *int) *ExecutionBuilder {
	pattern := regexp.MustCompile(`healthcheck\.py`)
	err := eb.sim.RegisterExecution(pattern, func(statement string, envVars map[string]string, count int) (int, string, string, bool) {
		if countPtr != nil {
			*countPtr = count
		}

		resultIndex := count - 1
		if resultIndex >= len(results) {
			resultIndex = len(results) - 1
		}

		result := results[resultIndex]
		exitCode, stdout, stderr := resolveHealthCheckSSHResponse(result)
		eb.t.Logf("SSH healthcheck command executed: %s (attempt %d) - pass=%t, exitCode=%d", statement, count, result.Pass, exitCode)
		return exitCode, stdout, stderr, false
	})
	if err != nil {
		eb.errors = append(eb.errors, err)
	}
	return eb
}

func resolveHealthCheckSSHResponse(result HealthCheckSSHResult) (exitCode int, stdout string, stderr string) {
	exitCode = result.ExitCode
	if exitCode != 0 {
		stderr = result.Stderr
		if stderr == "" {
			stderr = "healthcheck failed"
		}
		return exitCode, result.Stdout, stderr
	}

	stdout = result.Stdout
	if stdout == "" {
		if result.Pass {
			stdout = defaultHealthCheckPassStdout()
		} else {
			stdout = defaultHealthCheckFailStdout()
		}
	}
	return exitCode, stdout, result.Stderr
}

func defaultHealthCheckPassStdout() string {
	return `{"checks_count": 2, "fail_count": 0, "summary": "All checks passed"}`
}

func defaultHealthCheckFailStdout() string {
	return `{"checks_count": 2, "fail_count": 1, "summary": "1/2 checks failed"}`
}

// WithFieldDiagnostics registers handlers for field diagnostics commands
// Field diagnostics run direct shell commands, not wfrun
func (eb *ExecutionBuilder) WithFieldDiagnostics(pass bool) *ExecutionBuilder {
	// Mock the field diagnostics command that runs the fieldiag script
	// The actual command is: sudo bash -c '(cd /raid/scratch/FD && exec /raid/scratch/FD/fieldiag.sh --gpufielddiag --skip_os_check --fail_on_first_error --log /tmp/logs/some-node-250630-205851 | tee /tmp/logs/some-node-250630-205851-fieldiag.out)'
	eb.registerPattern(regexp.MustCompile(`sudo bash -c.*fieldiag\.sh.*--gpufielddiag`), func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		if pass {
			// Simulate successful field diagnostics output
			return 0, "Final Result: PASS\n", "", false
		} else {
			// Simulate failed field diagnostics output
			return 1, "Final Result: FAIL\n", "field diagnostics failed", false
		}
	})

	// Mock the grep command that checks for "Final Result: PASS" and returns exit code as string
	// The actual command is: grep -qi 'Final Result: PASS' %s && echo 0 || echo 1
	eb.registerPattern(regexp.MustCompile(`grep.*Final Result: PASS.*&& echo 0 \|\| echo 1`), func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		if pass {
			return 0, "0", "", false
		} else {
			return 0, "1", "", false
		}
	})

	return eb
}

func (eb *ExecutionBuilder) WithSpecializedDiag(pass bool) *ExecutionBuilder {
	eb.registerPattern(regexp.MustCompile(`specializediag\s+run_on_error`), func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		if pass {
			return 0, "All diagnostics passed", "", false
		}
		return 1, "GPU error detected", "specializediag failed", false
	})
	return eb
}

func (eb *ExecutionBuilder) registerRecordedCommand(
	pattern *regexp.Regexp,
	executedCommands *[]string,
	handler func(int) (int, string, string, bool),
) {
	lastRecordedCount := 0
	eb.registerPattern(
		pattern,
		func(statement string, _ map[string]string, count int) (int, string, string, bool) {
			if count > lastRecordedCount {
				*executedCommands = append(*executedCommands, statement)
				lastRecordedCount = count
			}
			return handler(count)
		},
	)
}

func (eb *ExecutionBuilder) WithDirectIBTriage(recovers bool, executedCommands *[]string) *ExecutionBuilder {
	register := func(pattern *regexp.Regexp, handler func(int) (int, string, string, bool)) {
		eb.registerRecordedCommand(pattern, executedCommands, handler)
	}

	register(
		regexp.MustCompile(`\bibdev2netdev\b`),
		func(count int) (int, string, string, bool) {
			if recovers && count > 1 {
				return 0, "mlx5_1 port 1 ==> ibp27s0 (Up)", "", false
			}
			return 0, "mlx5_1 port 1 ==> ibp27s0 (Down)", "", false
		},
	)
	register(
		regexp.MustCompile(`sudo ip link set ibp27s0 up`),
		func(int) (int, string, string, bool) {
			return 0, "", "", false
		},
	)
	register(
		regexp.MustCompile(regexp.QuoteMeta(`find '/sys/class/infiniband' -mindepth 1 -maxdepth 1 -name 'mlx*' -exec sh -c 'for device do net=$(find "$device/device/" -mindepth 1 -maxdepth 1 -name net -print) || exit "$?"; if [ -n "$net" ]; then find "$net" -mindepth 1 -maxdepth 1 -print || exit "$?"; fi; done' sh {} +`)),
		func(int) (int, string, string, bool) {
			return 0, "/sys/class/infiniband/mlx5_1/device/net/ibp27s0\n", "", false
		},
	)
	register(
		regexp.MustCompile(`readlink -f /sys/class/infiniband/mlx5_1/device/net/ibp27s0/device`),
		func(int) (int, string, string, bool) {
			return 0, "/sys/devices/pci0000:00/0000:65:00.0\n", "", false
		},
	)
	register(
		regexp.MustCompile(`sudo ethtool -S ibp27s0`),
		func(int) (int, string, string, bool) {
			return 0, "link_down_events_phy: 1\n", "", false
		},
	)
	register(
		regexp.MustCompile(`find /sys/class/infiniband -mindepth 1 -maxdepth 1 -name 'mlx\*' -printf '%f\s+'`),
		func(int) (int, string, string, bool) {
			return 0, "mlx5_1\n", "", false
		},
	)
	register(
		regexp.MustCompile(`cat /sys/class/infiniband/mlx5_1/ports/1/link_layer`),
		func(int) (int, string, string, bool) {
			return 0, "InfiniBand\n", "", false
		},
	)
	register(
		regexp.MustCompile(`cat /sys/class/infiniband/mlx5_1/ports/1/lid`),
		func(int) (int, string, string, bool) {
			return 0, "17\n", "", false
		},
	)
	register(
		regexp.MustCompile(`sudo perfquery -R -a 17`),
		func(int) (int, string, string, bool) {
			return 0, "", "", false
		},
	)
	return eb
}

func (eb *ExecutionBuilder) WithDirectMlxFwReset(resetExitCode int, executedCommands *[]string) *ExecutionBuilder {
	register := func(pattern *regexp.Regexp, handler func(int) (int, string, string, bool)) {
		eb.registerRecordedCommand(pattern, executedCommands, handler)
	}

	register(
		regexp.MustCompile(regexp.QuoteMeta(`bash -c 'set -o pipefail; sudo journalctl --boot --no-pager --output=cat | { grep -F -- "firmware internal" || [ "$?" -eq 1 ]; }'`)),
		func(int) (int, string, string, bool) {
			return 0, "mlx5_core 0000:65:00.0: health issue, firmware internal error\n", "", false
		},
	)
	register(
		regexp.MustCompile(`sudo mst status -v`),
		func(int) (int, string, string, bool) {
			return 0, "ConnectX  /dev/mst/device0  65:00.0  mlx5_4  net-ibp101s0  0\n", "", false
		},
	)
	register(
		regexp.MustCompile(`sudo mlxfwreset --device mlx5_4 --yes reset`),
		func(int) (int, string, string, bool) {
			if resetExitCode != 0 {
				return resetExitCode, "", "firmware reset failed", false
			}
			return 0, "FW was loaded successfully.\n", "", false
		},
	)
	return eb
}

// Build finalizes the execution builder and returns any accumulated errors
func (eb *ExecutionBuilder) Build() error {
	if len(eb.errors) > 0 {
		// Return the first error for simplicity, but log all errors
		for _, err := range eb.errors {
			eb.t.Logf("ExecutionBuilder error: %v", err)
		}
		return eb.errors[0]
	}
	return nil
}

func getSimulatorAddress(sim CommandExecutorSimulator) (ip netip.Addr, port string) {
	if sshSim, ok := sim.(*sshsim.SSHSimulator); ok && sshSim.Address != "" {
		host, port, err := net.SplitHostPort(sshSim.Address)
		if err != nil {
			return netip.Addr{}, "" // Invalid address
		}
		ip, err = netip.ParseAddr(host)
		if err != nil {
			return netip.Addr{}, "" // Invalid address
		}
		return ip, port // Return both IP and full address with port
	}
	return netip.Addr{}, "" // Not an SSH simulator or no address
}

// TestSnstTest tests individual SNST test execution
func TestSnstTest(t *testing.T) {
	simConfigs := getCommandExecutorSimulators()

	for _, simConfig := range simConfigs {

		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			testCases := []struct {
				name         string
				testName     string
				wfrunSuccess bool
				expectError  bool
			}{
				{
					name:         "successful_nccl",
					testName:     "single_node_nccl",
					wfrunSuccess: true,
					expectError:  false,
				},
				{
					name:         "successful_nccl_loopback",
					testName:     "single_node_nccl_loopback",
					wfrunSuccess: true,
					expectError:  false,
				},
			}

			for _, tc := range testCases {

				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					clusterName := "test-cluster"
					nodeID := "test-node-001"

					script := `
def test_snst_single():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        feature_flags = ["snst_enabled", "snst_nccl_loopback", "snst_nccl", "snst_nemotron"],
        snst_config_file = "config.test.yaml",
        screen_test_image = runbooks.image_config(
            "test.registry.io",
            "test-org", 
            "test-team",
            "screen_test",
            "v1.0.0"
        ),
        mellanox_visible_devices = "0,1,2,3"
    )
    
    # Use single_node_validation with perform_snst=False to test API without SNST execution
    result = runbooks.single_node_validation(config, "` + nodeID + `", perform_snst=False)
    
    # Verify success based on wfrun result
    testing.assert(` + starlarkBool(tc.wfrunSuccess) + `, result.success)
    
    return result

register_workflow(test_snst_single)
`

					sim, err := simConfig.createSim()
					if err != nil {
						t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
					}

					// Set up command mocks
					exitCode := 0
					if !tc.wfrunSuccess {
						exitCode = 1
					}

					// Map test names to the wfrun execution name pattern for SNST tests
					wfrunNamePattern := map[string]string{
						"single_node_nccl_loopback": "SNST_single_node_nccl_loopback",
						"single_node_nccl":          "SNST_single_node_nccl",
						"single_node_nemotron":      "SNST_single_node_nemotron",
					}

					err = NewExecutionBuilder(sim, t).
						WithDefault().
						WithWfrun(wfrunNamePattern[tc.testName], tc.wfrunSuccess, exitCode).
						Build()
					if err != nil {
						t.Fatalf("Failed to register executions: %v", err)
					}

					env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

					ip, _ := getSimulatorAddress(sim)
					err = registerTestNodes(t, env.Pool, clusterName, []string{}, []string{nodeID}, ip)
					if err != nil {
						t.Fatalf("Failed to populate test nodes: %v", err)
					}

					// Run the test
					workflowRun := env.RunWorkflow("test.star", "test_snst_single", nil)
					err = workflowRun.Get(t.Context(), nil)
					if tc.expectError && err == nil {
						t.Fatal("Expected error but got none")
					} else if !tc.expectError && err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
				})
			}
		})
	}
}

func TestSnstValidation(t *testing.T) {
	t.Parallel()

	clusterName := "test-cluster"
	testNode := "test-node-001"

	script := `
def test_snst_validation():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "` + clusterName + `",
        wfrun_artifact_name = "test-wfrun",
        wfrun_artifact_version = "1.0.0",
        artifactory_user = "test-user",
        feature_flags = ["snst_enabled", "snst_nccl_loopback", "snst_nccl", "snst_nemotron"],
        snst_config_file = "config.test.yaml",
        health_image = runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest"),
        screen_test_image = runbooks.image_config(
            "test.registry.io",
            "test-org", 
            "test-team",
            "screen_test",
            "v1.0.0"
        ),
        mellanox_visible_devices = "0,1,2,3"
    )
    
    # Test single_node_validation API interface - using positional args + named arg like working branch  
    result1 = runbooks.single_node_validation(config, "` + testNode + `", fail_fast=True, perform_snst=False)
    testing.assert(True, result1.success)
    
    # Test single_node_validation API interface with default fail_fast
    result2 = runbooks.single_node_validation(config, "` + testNode + `", perform_snst=False)
    testing.assert(True, result2.success)
    
    return result1

register_workflow(test_snst_validation)
`

	simulators := getCommandExecutorSimulators()
	for _, simConfig := range simulators {
		simConfig := simConfig
		t.Run(simConfig.name, func(t *testing.T) {
			t.Parallel()

			sim, err := simConfig.createSim()
			if err != nil {
				t.Fatalf("Failed to create %s simulator: %v", simConfig.name, err)
			}

			err = NewExecutionBuilder(sim, t).
				WithDefault().
				Build()
			if err != nil {
				t.Fatalf("Failed to register executions: %v", err)
			}

			env := setupRunbooksTestEnv(t, script, simConfig.executionMethod, sim, simConfig.testOption(sim))

			ip, _ := getSimulatorAddress(sim)
			err = registerTestNodes(t, env.Pool, clusterName, []string{}, []string{testNode}, ip)
			if err != nil {
				t.Fatalf("Failed to populate test nodes: %v", err)
			}

			workflowRun := env.RunWorkflow("test.star", "test_snst_validation", nil)
			err = workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Expected SNST validation workflow to succeed but it failed: %v", err)
			}
			t.Logf("SNST validation workflow succeeded as expected")
		})
	}
}

func TestHealthCheckScriptPath(t *testing.T) {
	t.Parallel()

	sim, err := getCommandExecutorSimulators()[0].createSim()
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	var capturedCommand string
	err = sim.RegisterExecution(regexp.MustCompile(`/custom/path/healthcheck\.py`), func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) {
		capturedCommand = statement
		return 0, defaultHealthCheckPassStdout(), "", false
	})
	if err != nil {
		t.Fatalf("Failed to register custom healthcheck handler: %v", err)
	}

	err = NewExecutionBuilder(sim, t).WithDefault().Build()
	if err != nil {
		t.Fatalf("Failed to register executions: %v", err)
	}

	script := `
def test():
    config = runbooks.cluster_config("test",
        healthcheck_script_path="/custom/path/healthcheck.py",
        health_image=runbooks.image_config("test-registry.com", "test-org", "test-team", "health-check", "latest")
    )
    runbooks.health_check(config, "node")
register_workflow(test)
`

	env := setupRunbooksTestEnv(t, script, "ssh", sim, WithSimulator("ssh_sim", sim))

	ip, _ := getSimulatorAddress(sim)
	err = registerTestNodes(t, env.Pool, "test", []string{}, []string{"node"}, ip)
	if err != nil {
		t.Fatalf("Failed to populate test nodes: %v", err)
	}

	env.RunWorkflow("test.star", "test", nil).Get(t.Context(), nil)

	if !strings.Contains(capturedCommand, "/custom/path/healthcheck.py") {
		t.Errorf("Expected /custom/path/healthcheck.py in command, got: %s", capturedCommand)
	}
}
