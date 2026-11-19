// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshdockersim"
)

// This test demonstrates a Remediation Orchestrator configuration where the workflow/script is
// only able to reference a secret by its name, yet the activity is able to
// correctly retrieve and use the secret value.
//
// This test generates a random secret value (per test invocation), and embeds
// it inside a "check-secret.sh" script in a container acting as a remote
// machine. This is intended to simulate interactivity with an external system,
// in that the system that verifies the secret is not part of Remediation Orchestrator.
//
// This exercises that:
//  1. When the MACHINE_SECRET is declared in the Remediation Orchestrator secrets configuration,
//  2. ssh.bash is able to accept the "{secret:MACHINE_SECRET}" syntax at the
//     script/workflow level, and
//  3. The actual "ssh/bash" activity is able to correctly retrieve and use the
//     secret value.
func TestSecretsTransport(t *testing.T) {
	t.Parallel()

	// Generate a random secret value.
	secretOnMachine := uuid.New().String()

	// Create a container, adding a "check-secret.sh" script which checks if its
	// input matches the randomly generated secret value.
	sim, err := sshdockersim.NewSSHDockerSimulator(
		sshdockersim.WithContainers("target"),
		sshdockersim.WithInitScript(fmt.Sprintf(`
cat << 'EOF' > /usr/bin/check-secret.sh
#!/bin/bash
if [[ "$1" == "%s" ]]; then
    echo "correct"
    exit 0
else
    echo "incorrect"
    exit 1
fi
EOF
chmod +x /usr/bin/check-secret.sh
`, secretOnMachine)),
	)
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	err = sim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSecrets(map[string]string{
			"MACHINE_SECRET":    secretOnMachine,
			"SOME_OTHER_SECRET": "some-other-secret",
		}),
		WithScript("secrets_test.star", `
def test_secret(host, secret_name):
    """
    This is the main workflow function that will be captured by the hook.

    Args:
        host: string, The host to execute the command on
        secret_name: string, The name of the secret to check
    """
    res = ssh.bash(host, '/usr/bin/check-secret.sh "$SECRET_TO_CHECK"', env={
        "SECRET_TO_CHECK": "{secret:%s}" % secret_name,
    })
    testing.assert("correct", res.stdout.strip())
    testing.assert(0, res.exit_code)

register_workflow(test_secret)
`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpass123"
allow_insecure_host_key = true
default_port = "22"
connect_timeout = "30s"
execution_management_directory = "/tmp/ssh-secrets"
`),
		WithModuleConfig("testing", ""),
	)

	testCases := []struct {
		secretName    string
		expectSuccess bool
	}{
		{secretName: "MACHINE_SECRET", expectSuccess: true},
		{secretName: "SOME_OTHER_SECRET", expectSuccess: false},
		{secretName: "NON_EXISTENT_SECRET", expectSuccess: false},
	}

	for _, testCase := range testCases {
		workflowRun := env.RunWorkflow("secrets_test.star", "test_secret", map[string]interface{}{
			"host":        sim.GetContainerAddress("target"),
			"secret_name": testCase.secretName,
		})
		err = workflowRun.Get(t.Context(), nil)
		if testCase.expectSuccess && err != nil {
			t.Fatalf("Workflow expected to succeed, but failed: %v", err)
		} else if !testCase.expectSuccess && err == nil {
			t.Fatalf("Workflow expected to fail, but succeeded")
		}
	}
}
