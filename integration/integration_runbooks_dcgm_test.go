// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry/registryhelper"
)

func TestSingleNodeValidationEUDDirectSSH(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		stdout      string
		wantSuccess bool
		wantResult  string
		disableFlag bool
	}{
		{
			name:        "pass",
			stdout:      `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`,
			wantSuccess: true,
			wantResult:  "PASS",
		},
		{
			name:        "classified failure",
			stdout:      `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[{"name":"Fake denylist","results":[{"status":"Fail"}]}]},{"category":"Fake integration","tests":[]}]}}`,
			wantResult:  "FAIL",
			disableFlag: true,
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			simulator, err := sshsim.NewSSHSimulator(false)
			if err != nil {
				t.Fatalf("NewSSHSimulator() error = %v", err)
			}
			simulator.AddUserPassword("testuser", "testpassword")
			if registerErr := simulator.RegisterExecution(regexp.MustCompile(`^echo test$`), func(string, map[string]string, int) (int, string, string, bool) {
				return 0, "test", "", false
			}); registerErr != nil {
				t.Fatalf("RegisterExecution(echo) error = %v", registerErr)
			}
			if registerErr := simulator.RegisterExecution(regexp.MustCompile(`^timeout '--signal=TERM' '--kill-after=1s' '1s' 'true'$`), func(string, map[string]string, int) (int, string, string, bool) {
				return 0, "test", "", false
			}); registerErr != nil {
				t.Fatalf("RegisterExecution(timeout preflight) error = %v", registerErr)
			}
			if registerErr := simulator.RegisterExecution(regexp.MustCompile(`^timeout '--signal=TERM' '--kill-after=30s' '10740s' 'dcgmi' 'diag' '-r' '2' '-p' 'nvbandwidth\.is_allowed=false' '-j' '-v'$`), func(string, map[string]string, int) (int, string, string, bool) {
				return 17, test.stdout, "synthetic diagnostic process exit", false
			}); registerErr != nil {
				t.Fatalf("RegisterExecution(dcgmi) error = %v", registerErr)
			}

			wantSuccess := "False"
			if test.wantSuccess {
				wantSuccess = "True"
			}
			script := fmt.Sprintf(`
def test_single_node_eud():
    """Run the workflow.

    Returns:
        any: workflow result.
    """
    config = runbooks.cluster_config(
        "fake-scope",
        feature_flags = ["eud"],
        dcgm_run_level = 2,
        eud_cleanup_wait = "0s",
    )
    result = runbooks.single_node_validation(config, "fake-node", fail_fast=True, perform_snst=False)
    testing.assert(%s, result.success)
    testing.assert(1, len(result.test_outputs))
    testing.assert("EUD", result.test_outputs[0].category)
    testing.assert("%s", result.test_outputs[0].result)
    testing.assert("dcgmi", result.test_outputs[0].test_name)
    testing.assert(0.0, result.test_outputs[0].exit_code)
    testing.assert(17.0, result.test_outputs[0].execution_evidence["process_exit_code"])
    testing.assert("synthetic diagnostic process exit", result.test_outputs[0].execution_evidence["stderr_summary"])
    testing.assert(True, result.test_outputs[0].started_at != "")
    return result

register_workflow(test_single_node_eud)
`, wantSuccess, test.wantResult)
			env := newDirectDCGMIntegrationEnvironment(t, script, simulator)
			if test.disableFlag {
				if setErr := env.Store.SetFeatureFlag(t.Context(), "dcgm_validation_via_ssh", false); setErr != nil {
					t.Fatalf("SetFeatureFlag(dcgm_validation_via_ssh) error = %v", setErr)
				}
			}
			host, _, err := net.SplitHostPort(simulator.Address)
			if err != nil {
				t.Fatalf("SplitHostPort() error = %v", err)
			}
			ip, err := netip.ParseAddr(host)
			if err != nil {
				t.Fatalf("ParseAddr() error = %v", err)
			}
			populator := registryhelper.NewPopulator(noderegistry.NewNodeRegistryStore(env.Pool, nil))
			node := registryhelper.NewNodeBuilder("fake-node").WithHostname("fake-node").WithIP(ip).Build()
			if err := populator.PopulateNodes(t.Context(), []*noderegistry.DatacenterNode{node}); err != nil {
				t.Fatalf("PopulateNodes() error = %v", err)
			}

			workflowRun := env.RunWorkflow("dcgm.star", "test_single_node_eud", nil)
			if err := workflowRun.Get(t.Context(), nil); err != nil {
				t.Fatalf("single-node EUD workflow error = %v", err)
			}
		})
	}
}

func newDirectDCGMIntegrationEnvironment(t *testing.T, script string, simulator *sshsim.SSHSimulator) *TestEnvironment {
	t.Helper()
	return NewTestEnvironment(t,
		WithScript("dcgm.star", script),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("featureflags", ``),
		WithModuleConfig("noderegistry", `sync_interval = "5m"
populator = "script"`),
		WithModuleConfig("runbooks", ``),
		WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`),
		WithSimulator("ssh_sim", simulator),
	)
}
