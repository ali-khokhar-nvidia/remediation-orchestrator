// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshdockersim"
	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshsim"
)

func TestSSHModule_Configs(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(
		sshdockersim.WithContainers("target"),
	)
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	err = sim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	commonConfig := `
user = "testuser"
password = "testpass123"
allow_insecure_host_key = true
default_port = "22"
connect_timeout = "30s"
`
	testCases := []struct {
		name              string
		additionalConfig  string
		expectedErrString string
	}{
		{
			name: "user not in group",
			additionalConfig: `
group_name = "non-existent-group"
execution_management_directory = "/tmp/wrong-group"
`,
			expectedErrString: "user not in group", // sshexec.ErrUserNotInGroup
		},
		{
			name: "existing management base and legacy activity directories are safe",
			additionalConfig: `
group_name = "maestro-svc-users"
execution_management_directory = "/tmp/tampered"
`,
			expectedErrString: "",
		},
		{
			name: "parent directory not writable",
			additionalConfig: `
group_name = "maestro-svc-users"
execution_management_directory = "/root/no/way"
`,
			expectedErrString: "parent directory not writable", // sshexec.ErrParentDirectoryNotWritable
		},
		{
			name: "successful",
			additionalConfig: `
group_name = "maestro-svc-users"
execution_management_directory = "/tmp/ssh-success"
`,
			expectedErrString: "",
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			env := NewTestEnvironment(t,
				WithMockDB(),
				WithScript("ssh_test.star", `
def test_bash(host):
    """
    This is the main workflow function that will be captured by the hook.

    Args:
       host: string, The host to execute the command on
    """
    # New commands use unique execution handles, so directories left by the
    # legacy activity-ID layout must not collide with later commands.
    ssh.bash(host, "for i in $(seq 1 1000); do mkdir -p /tmp/tampered/%s/$i; done" % temporal.run_id())

    # Normal SSH calls.
    res = ssh.bash(host, "echo 'hello'")
    testing.assert(res.stdout.strip(), "hello")
    testing.assert(res.exit_code, 0)

    res = ssh.bash(host, "echo 'world' >&2")
    testing.assert(res.stderr.strip(), "world")
    testing.assert(res.exit_code, 0)

    res = ssh.bash(host, "echoooo 'oh no, typo'")
    testing.assert("command not found" in res.stderr, True)
    testing.assert(res.exit_code, 127)

    res = ssh.bash(host, """
echo "Good night..."
sleep 10
echo "Good morning!"
""")
    testing.assert(res.stdout.strip(), "Good night...\nGood morning!")
    testing.assert(res.exit_code, 0)

register_workflow(test_bash)
`),
				WithModuleConfig("testing", ""),
				WithModuleConfig("ssh", commonConfig+tt.additionalConfig),
			)

			workflowRun := env.RunWorkflow("ssh_test.star", "test_bash", map[string]interface{}{
				"host": sim.GetContainerAddress("target"),
			})
			err := workflowRun.Get(t.Context(), nil)
			if tt.expectedErrString == "" {
				if err != nil {
					t.Fatalf("Workflow failed when it should have succeeded: %v", err)
				}
			} else {
				if err == nil {
					t.Fatalf("Workflow succeeded when it should have failed")
				} else if !strings.Contains(err.Error(), tt.expectedErrString) {
					t.Fatalf("Expected error message %q, got %q", tt.expectedErrString, err.Error())
				}
			}
		})
	}
}

// TestSSHModule_PasswordAuth tests basic password authentication and command execution.
func TestSSHModule_PasswordAuth(t *testing.T) {
	t.Parallel()

	sshSim, err := sshsim.NewSSHSimulator(false)
	if err != nil {
		t.Fatalf("Failed to create SSH simulator: %v", err)
	}
	// Ensure the simulator has started and Address is populated
	simulatorAddr, err := sshSim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start SSH simulator: %v", err)
	}

	script := fmt.Sprintf(`
def test_ssh_password():
	res = ssh.execute("%s", "echo hello")
	testing.assert(res.stdout.strip(), "hello")
	testing.assert(res.exit_code, 0)

register_workflow(test_ssh_password)
`, simulatorAddr)

	sshSim.AddCommandHandler("^echo hello$", sshsim.CommandHandler{Stdout: "hello\n", ExitCode: 0})
	sshSim.AddUserPassword("testuser", "testpassword")

	env := NewTestEnvironment(t,
		WithMockDB(), // Using mock DB for simplicity in this test
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),      // For testing.assert
		WithModuleConfig("noderegistry", ""), // For testing.assert
		WithSimulator("ssh", sshSim),         // Simulator name should be unique if needed
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_ssh_password", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}
}
