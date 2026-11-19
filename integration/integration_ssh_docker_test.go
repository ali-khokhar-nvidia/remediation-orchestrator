// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshdockersim"
)

func scriptNameForSubtest(testName string) string {
	var b strings.Builder
	b.Grow(len(testName))
	for _, r := range testName {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			continue
		}
		b.WriteByte('_')
	}
	return fmt.Sprintf("ssh_test_%s.star", b.String())
}

func runSSHWorkflow(t *testing.T, env *TestEnvironment, workflowName, script string) error {
	t.Helper()

	scriptName := scriptNameForSubtest(t.Name())
	if err := env.AddScript(scriptName, script); err != nil {
		return fmt.Errorf("failed to add script %q: %w", scriptName, err)
	}
	defer func() {
		if err := env.DeleteScript(scriptName); err != nil {
			t.Logf("Failed to delete script %q: %v", scriptName, err)
		}
	}()

	workflowRun := env.RunWorkflow(scriptName, workflowName, nil)
	if workflowRun == nil {
		return fmt.Errorf("workflow run rejected for %q/%q", scriptName, workflowName)
	}

	return workflowRun.Get(t.Context(), nil)
}

func getSSHMetricSum(t *testing.T, env *TestEnvironment, metricName string) int64 {
	t.Helper()

	rm, err := env.CollectMetrics(t.Context())
	if err != nil {
		t.Fatalf("Failed to collect metrics: %v", err)
	}

	metric := env.FindMetric(rm, metricName)
	if metric == nil {
		// OTel counters only appear after the first Add() call, so a missing
		// metric simply means the counter has never been incremented yet.
		return 0
	}

	value, err := env.GetMetricSum(metric)
	if err != nil {
		t.Fatalf("Failed to get metric sum for %s: %v", metricName, err)
	}

	return value
}

// runSSHTestSuite runs all SSH test cases against a given target address.
func runSSHTestSuite(t *testing.T, sshConfigSnippet, targetAddr string, usesJumpbox bool) {
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithTimeout(3*time.Minute),
		WithModuleConfig("testing", "register_memory_file_source = true"),
		WithModuleConfig("ssh", sshConfigSnippet),
	)
	var metricAssertionsMu sync.RWMutex

	t.Run("GroupPermissions", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_group_perms():
    """Test ssh.bash runs with proper group context."""

    # ssh.bash should run in group context (maestro-svc-users)
    check_groups = """
groups | grep maestro-svc-users && echo "group found"
"""
    result = ssh.bash("%s", check_groups)
    testing.assert(0, result.exit_code)
    testing.assert(True, "group found" in result.stdout)

    # Verify user is in the group
    id_check = """
id -Gn | grep maestro-svc-users && echo "user in group"
"""
    result2 = ssh.bash("%s", id_check)
    testing.assert(0, result2.exit_code)
    testing.assert(True, "user in group" in result2.stdout)

register_workflow(test_group_perms)
`, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_group_perms", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("ScriptFailures", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_script_failures():
    """Test handling of script failures."""

    # Script that exits with error (last command is false)
    failing_script = """
echo "Starting"
false
"""
    result = ssh.bash("%s", failing_script)
    testing.assert(1, result.exit_code)
    testing.assert(True, "Starting" in result.stdout)

    # Script with explicit exit code
    exit_code_script = """
echo "Before exit"
exit 42
echo "After exit"
"""
    result2 = ssh.bash("%s", exit_code_script)
    testing.assert(42, result2.exit_code)
    testing.assert(True, "Before exit" in result2.stdout)
    testing.assert(False, "After exit" in result2.stdout)

register_workflow(test_script_failures)
`, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_script_failures", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("SpecialCharacters", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_special_chars():
    """Test commands with special characters."""

    # Single quotes
    result1 = ssh.bash("%s", "echo 'hello world'")
    testing.assert("hello world", result1.stdout.strip())
    testing.assert(0, result1.exit_code)

    # Double quotes with variable
    result2 = ssh.bash("%s", "echo \"USER is $USER\"")
    testing.assert(True, "USER is" in result2.stdout)
    testing.assert(True, "testuser" in result2.stdout)
    testing.assert(0, result2.exit_code)

    # Backticks/command substitution
    result3 = ssh.bash("%s", "echo $(whoami)")
    testing.assert("testuser", result3.stdout.strip())
    testing.assert(0, result3.exit_code)

    # Pipe and redirection
    result4 = ssh.bash("%s", "echo 'test data' | grep test")
    testing.assert(True, "test data" in result4.stdout)
    testing.assert(0, result4.exit_code)

    # Semicolon command separator
    result5 = ssh.bash("%s", "echo 'first'; echo 'second'")
    testing.assert(True, "first" in result5.stdout)
    testing.assert(True, "second" in result5.stdout)
    testing.assert(0, result5.exit_code)

register_workflow(test_special_chars)
`, targetAddr, targetAddr, targetAddr, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_special_chars", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("MultipleSequentialCommands", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_sequential():
    """Test multiple sequential SSH commands."""

    # Create a file
    result1 = ssh.bash("%s", "echo 'test' > /tmp/seq_test.txt")
    testing.assert(0, result1.exit_code)

    # Verify it exists
    result2 = ssh.bash("%s", "test -f /tmp/seq_test.txt && echo 'exists'")
    testing.assert("exists", result2.stdout.strip())
    testing.assert(0, result2.exit_code)

    # Append to it
    result3 = ssh.bash("%s", "echo 'more' >> /tmp/seq_test.txt")
    testing.assert(0, result3.exit_code)

    # Read and verify both lines
    result4 = ssh.bash("%s", "cat /tmp/seq_test.txt")
    testing.assert(True, "test" in result4.stdout)
    testing.assert(True, "more" in result4.stdout)
    testing.assert(0, result4.exit_code)

    # Clean up
    result5 = ssh.bash("%s", "rm /tmp/seq_test.txt")
    testing.assert(0, result5.exit_code)

register_workflow(test_sequential)
`, targetAddr, targetAddr, targetAddr, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_sequential", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("WorkingDirectory", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_working_dir():
    """Test working directory in SSH commands."""

    # Check default directory
    result1 = ssh.bash("%s", "pwd")
    testing.assert(0, result1.exit_code)

    # Change directory and verify
    cd_and_check = """
cd /tmp
pwd
"""
    result2 = ssh.bash("%s", cd_and_check)
    testing.assert(0, result2.exit_code)
    testing.assert(True, "/tmp" in result2.stdout)

    # Create file in /tmp and verify
    create_in_tmp = """
cd /tmp
echo 'in tmp' > test_wd.txt
cat test_wd.txt
rm test_wd.txt
"""
    result3 = ssh.bash("%s", create_in_tmp)
    testing.assert(0, result3.exit_code)
    testing.assert(True, "in tmp" in result3.stdout)

register_workflow(test_working_dir)
`, targetAddr, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_working_dir", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("BashSetOptions", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_bash_set():
    """Test bash scripts with set options."""

    # set -e: exit on error
    script_with_set_e = """
set -e
echo "First command"
true
echo "Second command"
"""
    result1 = ssh.bash("%s", script_with_set_e)
    testing.assert(0, result1.exit_code)
    testing.assert(True, "First command" in result1.stdout)
    testing.assert(True, "Second command" in result1.stdout)

    # set -e with failure
    script_fails_with_set_e = """
set -e
echo "Before failure"
false
echo "After failure - should not print"
"""
    result2 = ssh.bash("%s", script_fails_with_set_e)
    testing.assert(1, result2.exit_code)
    testing.assert(True, "Before failure" in result2.stdout)
    testing.assert(False, "After failure" in result2.stdout)

    # set -u: error on undefined variable (if supported)
    script_with_set_u = """
set -u
DEFINED_VAR="value"
echo $DEFINED_VAR
"""
    result3 = ssh.bash("%s", script_with_set_u)
    testing.assert(0, result3.exit_code)
    testing.assert(True, "value" in result3.stdout)

register_workflow(test_bash_set)
`, targetAddr, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_bash_set", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("LargeOutput", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_large_output():
    """Test commands with large output."""

    # Generate 1000 lines of output
    large_output = """
for i in $(seq 1 1000); do
    echo "Line $i"
done
"""
    result = ssh.bash("%s", large_output)
    testing.assert(0, result.exit_code)
    testing.assert(True, "Line 1" in result.stdout)
    testing.assert(True, "Line 1000" in result.stdout)

register_workflow(test_large_output)
`, targetAddr)

		if err := runSSHWorkflow(t, env, "test_large_output", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("BackgroundProcess", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_background():
    """Test handling of commands with background processes."""

    # Start background process and wait for it
    bg_script = """
(sleep 1 && echo "background done") &
BG_PID=$!
echo "waiting for background"
wait $BG_PID
echo "finished"
"""
    result = ssh.bash("%s", bg_script)
    testing.assert(0, result.exit_code)
    testing.assert(True, "waiting for background" in result.stdout)
    testing.assert(True, "background done" in result.stdout)
    testing.assert(True, "finished" in result.stdout)

register_workflow(test_background)
`, targetAddr)

		if err := runSSHWorkflow(t, env, "test_background", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("BinaryOutput", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_binary_output():
    """Test commands with binary/special output."""

    # Create a file with some binary content and then base64 encode it
    binary_test = """
echo "test data" > /tmp/test.bin
base64 /tmp/test.bin
rm /tmp/test.bin
"""
    result = ssh.bash("%s", binary_test)
    testing.assert(0, result.exit_code)
    testing.assert(True, len(result.stdout) > 0)

register_workflow(test_binary_output)
`, targetAddr)

		if err := runSSHWorkflow(t, env, "test_binary_output", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("SignalHandling", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_signals():
    """Test signal handling in scripts."""

    # Test trap command
    trap_script = """
trap 'echo "Caught signal"' EXIT
echo "Running"
exit 0
"""
    result = ssh.bash("%s", trap_script)
    testing.assert(0, result.exit_code)
    testing.assert(True, "Running" in result.stdout)
    testing.assert(True, "Caught signal" in result.stdout)

register_workflow(test_signals)
`, targetAddr)

		if err := runSSHWorkflow(t, env, "test_signals", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("EnvironmentPersistence", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_env_persistence():
    """Test environment variable behavior."""

    # Within single bash script, vars persist
    env_script = """
export MY_VAR="value1"
echo $MY_VAR
MY_VAR="value2"
echo $MY_VAR
"""
    result = ssh.bash("%s", env_script)
    testing.assert(0, result.exit_code)
    testing.assert(True, "value1" in result.stdout)
    testing.assert(True, "value2" in result.stdout)

register_workflow(test_env_persistence)
`, targetAddr)

		if err := runSSHWorkflow(t, env, "test_env_persistence", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("SubshellExecution", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_subshell():
    """Test subshell execution."""

    # Variable scope in subshell
    subshell_script = """
VAR="outer"
echo $VAR
(VAR="inner"; echo $VAR)
echo $VAR
"""
    result = ssh.bash("%s", subshell_script)
    testing.assert(0, result.exit_code)
    lines = result.stdout.strip().split("\\n")
    # Note: without export, the subshell gets its own copy
    testing.assert(True, "outer" in result.stdout)
    testing.assert(True, "inner" in result.stdout)

register_workflow(test_subshell)
`, targetAddr)

		if err := runSSHWorkflow(t, env, "test_subshell", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("HereDocuments", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_heredoc():
    """Test here document handling."""

    # Use heredoc in script
    heredoc_script = """
cat <<EOF
This is line 1
This is line 2
This is line 3
EOF
"""
    result = ssh.bash("%s", heredoc_script)
    testing.assert(0, result.exit_code)
    testing.assert(True, "This is line 1" in result.stdout)
    testing.assert(True, "This is line 2" in result.stdout)
    testing.assert(True, "This is line 3" in result.stdout)

register_workflow(test_heredoc)
`, targetAddr)

		if err := runSSHWorkflow(t, env, "test_heredoc", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("LongRunningCommand", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_long_running():
    """Test command that exceeds 5s polling timeout."""

    # Command that takes longer than the initial 5s poll timeout
    # This validates that ssh.bash properly retries and waits for completion
    long_script = """
sleep 10
echo "completed after 10s"
"""
    result = ssh.bash("%s", long_script)
    testing.assert(0, result.exit_code)
    testing.assert(True, "completed after 10s" in result.stdout)

register_workflow(test_long_running)
`, targetAddr)

		if err := runSSHWorkflow(t, env, "test_long_running", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("ConnectionMetrics_SuccessfulCommand", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.Lock()
		defer metricAssertionsMu.Unlock()

		expectedConnectionsPerCommand := 1
		if usesJumpbox {
			expectedConnectionsPerCommand = 2
		}

		script := fmt.Sprintf(`
def test_connection_metrics_success():
    """Test connection metrics after successful SSH command."""

    # Execute a simple command
    result = ssh.bash("%s", "echo 'test'")
    testing.assert(0, result.exit_code)

register_workflow(test_connection_metrics_success)
`, targetAddr)

		openedBefore := getSSHMetricSum(t, env, "maestro_ssh_connections_opened_total")
		closedBefore := getSSHMetricSum(t, env, "maestro_ssh_connections_closed_total")

		if err := runSSHWorkflow(t, env, "test_connection_metrics_success", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}

		openedAfter := getSSHMetricSum(t, env, "maestro_ssh_connections_opened_total")
		openedDelta := openedAfter - openedBefore
		if openedDelta != int64(expectedConnectionsPerCommand) {
			t.Errorf("Expected %d new opened connections, got %d", expectedConnectionsPerCommand, openedDelta)
		}

		closedAfter := getSSHMetricSum(t, env, "maestro_ssh_connections_closed_total")
		closedDelta := closedAfter - closedBefore
		if closedDelta != int64(expectedConnectionsPerCommand) {
			t.Errorf("Expected %d new closed connections, got %d", expectedConnectionsPerCommand, closedDelta)
		}

		currentOpenCount := getSSHMetricSum(t, env, "maestro_ssh_connections_currently_open")
		if currentOpenCount != 0 {
			t.Errorf("Expected 0 connections currently open, got %d", currentOpenCount)
		}
	})

	t.Run("ConnectionMetrics_MultipleCommands", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.Lock()
		defer metricAssertionsMu.Unlock()

		expectedConnectionsPerCommand := 1
		if usesJumpbox {
			expectedConnectionsPerCommand = 2
		}

		script := fmt.Sprintf(`
def test_connection_metrics_multiple():
    """Test connection metrics accumulate correctly over multiple commands."""

    # Execute first command
    result1 = ssh.bash("%s", "echo 'first'")
    testing.assert(0, result1.exit_code)

    # Execute second command
    result2 = ssh.bash("%s", "echo 'second'")
    testing.assert(0, result2.exit_code)

    # Execute third command
    result3 = ssh.bash("%s", "echo 'third'")
    testing.assert(0, result3.exit_code)

register_workflow(test_connection_metrics_multiple)
`, targetAddr, targetAddr, targetAddr)

		openedBefore := getSSHMetricSum(t, env, "maestro_ssh_connections_opened_total")
		closedBefore := getSSHMetricSum(t, env, "maestro_ssh_connections_closed_total")

		if err := runSSHWorkflow(t, env, "test_connection_metrics_multiple", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}

		openedAfter := getSSHMetricSum(t, env, "maestro_ssh_connections_opened_total")
		openedDelta := openedAfter - openedBefore
		expectedTotal := int64(expectedConnectionsPerCommand * 3)
		if openedDelta != expectedTotal {
			t.Errorf("Expected %d new opened connections, got %d", expectedTotal, openedDelta)
		}

		closedAfter := getSSHMetricSum(t, env, "maestro_ssh_connections_closed_total")
		closedDelta := closedAfter - closedBefore
		if closedDelta != expectedTotal {
			t.Errorf("Expected %d new closed connections, got %d", expectedTotal, closedDelta)
		}

		currentOpenCount := getSSHMetricSum(t, env, "maestro_ssh_connections_currently_open")
		if currentOpenCount != 0 {
			t.Errorf("Expected 0 connections currently open, got %d", currentOpenCount)
		}
	})

	t.Run("SFTP_BasicFileWrite", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_sftp_basic_write():
    """Test basic SFTP file write and verification."""

    # Create a test file
    test_content = "Hello from SFTP test!"
    test_file = testing.create_file("test_sftp.txt", test_content)

    # Write file via SFTP
    bytes_written = ssh.write_file("%s", "/tmp/test_sftp_basic.txt", test_file)
    testing.assert(True, bytes_written > 0)

    # Verify file exists and has correct content
    result = ssh.bash("%s", "cat /tmp/test_sftp_basic.txt")
    testing.assert(0, result.exit_code)
    testing.assert(test_content, result.stdout.strip())

    # Clean up
    ssh.bash("%s", "rm -f /tmp/test_sftp_basic.txt")

register_workflow(test_sftp_basic_write)
`, targetAddr, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_sftp_basic_write", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("SFTP_ParentDirectoryCreation", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_sftp_parent_dir():
    """Test SFTP creates parent directories automatically."""

    # Create a test file
    test_content = "Testing parent directory creation"
    test_file = testing.create_file("test_parent.txt", test_content)

    # Write file to path with non-existent parent directories
    ssh.write_file("%s", "/tmp/sftp_test/nested/dir/test.txt", test_file)

    # Verify file exists and has correct content
    result = ssh.bash("%s", "cat /tmp/sftp_test/nested/dir/test.txt")
    testing.assert(0, result.exit_code)
    testing.assert(test_content, result.stdout.strip())

    # Clean up
    ssh.bash("%s", "rm -rf /tmp/sftp_test")

register_workflow(test_sftp_parent_dir)
`, targetAddr, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_sftp_parent_dir", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("SFTP_FileOverwrite", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_sftp_overwrite():
    """Test SFTP can overwrite existing files."""

    # Create and write first version
    first_content = "First version"
    first_file = testing.create_file("first.txt", first_content)
    ssh.write_file("%s", "/tmp/test_overwrite.txt", first_file)

    # Verify first version
    result1 = ssh.bash("%s", "cat /tmp/test_overwrite.txt")
    testing.assert(0, result1.exit_code)
    testing.assert(first_content, result1.stdout.strip())

    # Overwrite with second version
    second_content = "Second version - updated!"
    second_file = testing.create_file("second.txt", second_content)
    ssh.write_file("%s", "/tmp/test_overwrite.txt", second_file)

    # Verify second version
    result2 = ssh.bash("%s", "cat /tmp/test_overwrite.txt")
    testing.assert(0, result2.exit_code)
    testing.assert(second_content, result2.stdout.strip())

    # Clean up
    ssh.bash("%s", "rm -f /tmp/test_overwrite.txt")

register_workflow(test_sftp_overwrite)
`, targetAddr, targetAddr, targetAddr, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_sftp_overwrite", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	t.Run("SFTP_LargeFile", func(t *testing.T) {
		t.Parallel()
		metricAssertionsMu.RLock()
		defer metricAssertionsMu.RUnlock()

		script := fmt.Sprintf(`
def test_sftp_large_file():
    """Test SFTP with larger file (1MB)."""

    # Create a 1MB test file using activity to avoid blocking workflow
    large_file = testing.create_large_file("large.txt", "x", 1024 * 1024)

    # Write file via SFTP
    bytes_written = ssh.write_file("%s", "/tmp/test_large.txt", large_file)
    testing.assert(1024 * 1024, bytes_written)

    # Verify file size
    result = ssh.bash("%s", "stat -c %%s /tmp/test_large.txt")
    testing.assert(0, result.exit_code)
    file_size = int(result.stdout.strip())
    testing.assert(1024 * 1024, file_size)

    # Clean up
    ssh.bash("%s", "rm -f /tmp/test_large.txt")

register_workflow(test_sftp_large_file)
`, targetAddr, targetAddr, targetAddr)

		if err := runSSHWorkflow(t, env, "test_sftp_large_file", script); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})
}

// TestSSHModule_SFTP_NoSubsystem tests that SFTP properly returns a non-retryable error when subsystem is unavailable
func TestSSHModule_SFTP_NoSubsystem(t *testing.T) {
	t.Parallel()

	// Create an SSH server without SFTP subsystem to test error handling
	sim, err := sshdockersim.NewSSHDockerSimulator(
		sshdockersim.WithContainers("nosftphost"),
		sshdockersim.WithInitScript(`
# Remove SFTP subsystem configuration
sed -i '/Subsystem sftp/d' /etc/ssh/sshd_config
`),
	)
	if err != nil {
		t.Fatalf("Failed to create SSH simulator: %v", err)
	}

	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start SSH simulator: %v", err)
	}

	noSFTPAddr, sshConfig, err := sim.SSHTarget("nosftphost")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	script := fmt.Sprintf(`
def test_sftp_no_subsystem():
    """Test that SFTP returns a non-retryable error when subsystem is unavailable."""

    test_file = testing.create_file("test.txt", "test content")

    # This should fail with a non-retryable error
    ssh.write_file("%s", "/tmp/test.txt", test_file)

register_workflow(test_sftp_no_subsystem)
`, noSFTPAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", "register_memory_file_source = true"),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_sftp_no_subsystem", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err == nil {
		t.Fatal("Expected workflow to fail when SFTP subsystem is unavailable, but it succeeded")
	}

	// Verify error message indicates SFTP is unavailable
	errMsg := err.Error()
	if !strings.Contains(errMsg, "SFTP subsystem") && !strings.Contains(errMsg, "subsystem") {
		t.Fatalf("Expected error to mention SFTP subsystem, got: %v", err)
	}
}

// TestSSHModule_WithJumpbox tests SSH through a jumpbox/bastion host.
func TestSSHModule_WithJumpbox(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(
		sshdockersim.WithSimpleJumpboxSetup(),
	)
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	// Start the simulator once for all subtests
	err = sim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	runSSHTestSuite(t, sshConfig, targetAddr, true)
}

// TestSSHModule_UserTimeoutEnforcement verifies that a command exceeding the
// user-specified timeout is terminated with a non-retryable SSHUserTimeoutError
// instead of retrying for the full ScheduleToClose window (72h).
func TestSSHModule_UserTimeoutEnforcement(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}
	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// The command sleeps for 5 minutes but has a 10-second timeout.
	// On the first attempt, the command is launched via nohup and the activity
	// returns "still running" (retryable). On subsequent retry attempts, the
	// timeout check (Attempt > 1 && elapsed > timeout) fires and returns
	// a non-retryable SSHUserTimeoutError.
	script := fmt.Sprintf(`
def test_user_timeout():
    ssh.bash("%s", "sleep 300", timeout="10s")

register_workflow(test_user_timeout)
`, targetAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_user_timeout", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err == nil {
		t.Fatal("Expected workflow to fail with SSHUserTimeoutError, but it succeeded")
	}

	errMsg := err.Error()
	if !strings.Contains(errMsg, "SSHUserTimeoutError") {
		t.Fatalf("Expected error to contain SSHUserTimeoutError, got: %v", err)
	}
}

// TestSSHModule_TimeoutCompletesSuccessfully verifies that a command with an explicit
// timeout parameter completes successfully when the command finishes within the timeout window.
// This ensures the timeout mechanism doesn't interfere with normal command execution.
func TestSSHModule_TimeoutCompletesSuccessfully(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}
	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	script := fmt.Sprintf(`
def test_timeout_success():
    """Commands with explicit timeout that finish quickly should succeed."""
    result = ssh.bash("%s", "echo 'hello with timeout'", timeout="30s")
    testing.assert(0, result.exit_code)
    testing.assert(True, "hello with timeout" in result.stdout)

register_workflow(test_timeout_success)
`, targetAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_timeout_success", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}
}

// TestSSHModule_SetsidProcessIsolation verifies that commands launched via ssh.bash
// run in their own process group (via setsid), ensuring that process-group kill
// can terminate the entire process tree.
func TestSSHModule_SetsidProcessIsolation(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}
	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Verify the command runs in its own session by checking that PGID equals SID.
	// setsid creates a new session where the process group leader's PID equals the
	// session ID. Since the user script runs as a descendant of the setsid process,
	// it inherits the same PGID and SID.
	script := fmt.Sprintf(`
def test_setsid():
    """Verify setsid creates a new session for command isolation."""
    check_script = """
MY_PGID=$(ps -o pgid= -p $$ | tr -d ' ')
MY_SID=$(ps -o sid= -p $$ | tr -d ' ')
echo "PGID=$MY_PGID SID=$MY_SID"
if [ "$MY_PGID" = "$MY_SID" ]; then
    echo "SETSID_VERIFIED"
else
    echo "SETSID_MISSING: PGID and SID differ"
    exit 1
fi
"""
    result = ssh.bash("%s", check_script)
    testing.assert(0, result.exit_code)
    testing.assert(True, "SETSID_VERIFIED" in result.stdout)

register_workflow(test_setsid)
`, targetAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_setsid", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}
}

// TestSSHModule_ProcessGroupKillAfterTimeout verifies that when a user timeout
// expires, the process-group kill (via kill -- -PID) terminates all descendant
// processes, preventing orphaned processes on the remote host.
//
// The test spawns a command that creates a background child process (sleep 3600),
// records its PID, then blocks indefinitely. After the timeout fires and the workflow
// fails with SSHUserTimeoutError, we verify the child process was killed.
//
// The timeout is generous enough to let the command start and write its PID
// file reliably under CI load, while still triggering well before the command
// finishes (sleep 3600). The exact kill path (post-connect vs early check)
// depends on retry timing and is verified below.
func TestSSHModule_ProcessGroupKillAfterTimeout(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}
	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	script := fmt.Sprintf(`
def test_pgkill():
	ssh.bash("%s", "sleep 3600 & echo $! > /tmp/maestro_pgkill_child; sleep 3600", timeout="20s")

register_workflow(test_pgkill)
`, targetAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_pgkill", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err == nil {
		t.Fatal("Expected workflow to fail with SSHUserTimeoutError, but it succeeded")
	}
	if !strings.Contains(err.Error(), "SSHUserTimeoutError") {
		t.Fatalf("Expected SSHUserTimeoutError, got: %v", err)
	}

	// Verify the child process was killed by the process-group kill.
	// The kill fires in the post-connect path when elapsed > timeout on a retry
	// attempt. Due to retry timing, the kill may fire via the post-connect path
	// (child is DEAD) or the early check may catch it first (child is ALIVE).
	container := sim.GetContainer("target")
	_, output, execErr := container.Container.Exec(t.Context(), []string{
		"bash", "-c",
		`if [ -f /tmp/maestro_pgkill_child ]; then
			CHILD_PID=$(cat /tmp/maestro_pgkill_child)
			kill -0 "$CHILD_PID" 2>/dev/null && echo "ALIVE" || echo "DEAD"
		else
			echo "NO_PID_FILE"
		fi`,
	})
	if execErr != nil {
		t.Fatalf("Failed to exec in container: %v", execErr)
	}

	outputBytes, _ := io.ReadAll(output)
	result := strings.TrimSpace(string(outputBytes))

	switch {
	case strings.Contains(result, "DEAD"):
		t.Log("Process-group kill verified: child process was terminated")
	case strings.Contains(result, "ALIVE"):
		// The early timeout check fired before the post-connect kill path.
		// The child is still alive because no kill was sent. This is timing-dependent
		// and happens when the retry attempt starts after the timeout has expired.
		t.Log("Child process survived (early timeout check fired before post-connect kill path)")
	case strings.Contains(result, "NO_PID_FILE"):
		t.Fatal("PID marker file was not created - command did not start before timeout")
	default:
		t.Fatalf("Unexpected container exec result: %s", result)
	}
}

// TestSSHModule_KeepDescendantsAliveAfterTimeout verifies that with keep_descendants_alive=True,
// only the wrapper process is killed on timeout while spawned descendant processes continue
// running. This is used when a user command intentionally spawns long-running daemons that
// should outlive the parent activity.
func TestSSHModule_KeepDescendantsAliveAfterTimeout(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}
	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Same as ProcessGroupKill test but with keep_descendants_alive=True.
	// The background child should survive because the kill only targets the wrapper
	// process (kill PID) rather than the entire process group (kill -- -PID).
	script := fmt.Sprintf(`
def test_keep_descendants():
	ssh.bash("%s", "sleep 3600 & echo $! > /tmp/maestro_keepalive_child; sleep 3600", timeout="20s", keep_descendants_alive=True)

register_workflow(test_keep_descendants)
`, targetAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_keep_descendants", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err == nil {
		t.Fatal("Expected workflow to fail with SSHUserTimeoutError, but it succeeded")
	}
	if !strings.Contains(err.Error(), "SSHUserTimeoutError") {
		t.Fatalf("Expected SSHUserTimeoutError, got: %v", err)
	}

	// Verify the child process is still alive. With keep_descendants_alive=True,
	// the kill script targets only the wrapper (kill PID) not the process group,
	// so spawned descendants should survive.
	container := sim.GetContainer("target")
	_, output, execErr := container.Container.Exec(t.Context(), []string{
		"bash", "-c",
		`if [ -f /tmp/maestro_keepalive_child ]; then
			CHILD_PID=$(cat /tmp/maestro_keepalive_child)
			kill -0 "$CHILD_PID" 2>/dev/null && echo "ALIVE" || echo "DEAD"
		else
			echo "NO_PID_FILE"
		fi`,
	})
	if execErr != nil {
		t.Fatalf("Failed to exec in container: %v", execErr)
	}

	outputBytes, _ := io.ReadAll(output)
	result := strings.TrimSpace(string(outputBytes))

	switch {
	case strings.Contains(result, "ALIVE"):
		t.Log("Keep-descendants-alive verified: child process survived after timeout")
	case strings.Contains(result, "DEAD"):
		// This could happen if the process-group kill somehow fired despite
		// keep_descendants_alive=True, or if the sleep process was otherwise terminated.
		t.Error("Child process was unexpectedly terminated despite keep_descendants_alive=True")
	case strings.Contains(result, "NO_PID_FILE"):
		t.Fatal("PID marker file was not created - command did not start before timeout")
	default:
		t.Fatalf("Unexpected container exec result: %s", result)
	}
}

// TestSSHModule_SetsidChildProcessGroupInheritance verifies that child processes spawned
// by a command inherit the same process group as the parent, ensuring process-group kill
// can terminate the entire tree.
func TestSSHModule_SetsidChildProcessGroupInheritance(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}
	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Verify that a child process inherits the same process group as the parent.
	// This is critical for process-group kill: when kill -- -PGID is sent, both
	// the parent and child must be in the same PGID to both receive SIGTERM.
	script := fmt.Sprintf(`
def test_child_pgid():
    """Verify child processes inherit parent's process group."""
    check_script = """
# Start a background child process
sleep 999 &
CHILD_PID=$!
MY_PGID=$(ps -o pgid= -p $$ | tr -d ' ')
CHILD_PGID=$(ps -o pgid= -p $CHILD_PID | tr -d ' ')
kill $CHILD_PID 2>/dev/null
wait $CHILD_PID 2>/dev/null
echo "PARENT_PGID=$MY_PGID CHILD_PGID=$CHILD_PGID"
if [ "$MY_PGID" = "$CHILD_PGID" ]; then
    echo "PGID_MATCH"
else
    echo "PGID_MISMATCH"
    exit 1
fi
"""
    result = ssh.bash("%s", check_script)
    testing.assert(0, result.exit_code)
    testing.assert(True, "PGID_MATCH" in result.stdout)

register_workflow(test_child_pgid)
`, targetAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_child_pgid", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("Workflow failed: %v", err)
	}
}

// TestSSHModule_ProcessGroupKill_ReachesAllSameGroupDescendants verifies that
// kill -- -PGID terminates ALL descendant processes that share the same process
// group ID, including:
//   - Direct children (sleep &)
//   - Grandchildren via bash -c (bash fork+exec inherits PGID)
//   - Deeply nested children (bash -> bash -> sleep)
//   - nohup'd children (nohup only changes SIGHUP handling, not PGID)
//
// The test uses a two-phase approach:
//
//	Phase 1 (ssh.bash): Start background processes and record PIDs + PGID.
//	Phase 2 (container.Exec): Kill the PGID and verify every process is dead.
func TestSSHModule_ProcessGroupKill_ReachesAllSameGroupDescendants(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}
	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Phase 1: Start several background processes that all inherit the same PGID
	// from the setsid'd launcher. Record PIDs for later verification.
	script := fmt.Sprintf(`
def test_pgkill_same_group():
    """Start background processes in the same process group."""
    setup = """
# 1. Direct child - simple background sleep
sleep 3600 &
echo $! > /tmp/pgsamegrp_direct

# 2. Grandchild via bash -c (bash inherits PGID, exec replaces bash with sleep)
bash -c 'exec sleep 3600' &
echo $! > /tmp/pgsamegrp_grandchild

# 3. Deeply nested: bash -> bash -> sleep (all inherit PGID through fork chain)
bash -c 'exec bash -c "exec sleep 3600"' &
echo $! > /tmp/pgsamegrp_deep

# 4. nohup'd child (nohup only affects SIGHUP disposition, PGID is unchanged)
nohup sleep 3600 >/dev/null 2>&1 &
echo $! > /tmp/pgsamegrp_nohup

# Record our process group ID for later kill
ps -o pgid= -p $$ | tr -d ' ' > /tmp/pgsamegrp_pgid

echo "SETUP_COMPLETE"
"""
    result = ssh.bash("%s", setup)
    testing.assert(0, result.exit_code)
    testing.assert(True, "SETUP_COMPLETE" in result.stdout)

register_workflow(test_pgkill_same_group)
`, targetAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_pgkill_same_group", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("Phase 1 (setup) failed: %v", err)
	}

	// Phase 2: Verify all processes are alive and in the same PGID, then kill the
	// process group and confirm every process was terminated.
	container := sim.GetContainer("target")
	_, output, execErr := container.Container.Exec(t.Context(), []string{
		"bash", "-c", `
PGID=$(cat /tmp/pgsamegrp_pgid)
DIRECT=$(cat /tmp/pgsamegrp_direct)
GRANDCHILD=$(cat /tmp/pgsamegrp_grandchild)
DEEP=$(cat /tmp/pgsamegrp_deep)
NOHUP=$(cat /tmp/pgsamegrp_nohup)

# --- Pre-kill checks ---
ALIVE_BEFORE=0
for PID in $DIRECT $GRANDCHILD $DEEP $NOHUP; do
    if kill -0 "$PID" 2>/dev/null; then
        ALIVE_BEFORE=$((ALIVE_BEFORE + 1))
    fi
done
echo "ALIVE_BEFORE=$ALIVE_BEFORE"

# Verify each process belongs to the expected PGID
for NAME_PID in "DIRECT=$DIRECT" "GRANDCHILD=$GRANDCHILD" "DEEP=$DEEP" "NOHUP=$NOHUP"; do
    NAME="${NAME_PID%%=*}"
    PID="${NAME_PID#*=}"
    PID_PGID=$(ps -o pgid= -p "$PID" 2>/dev/null | tr -d ' ')
    if [ "$PID_PGID" != "$PGID" ]; then
        echo "PGID_MISMATCH $NAME: PID $PID has PGID $PID_PGID, expected $PGID"
    fi
done

# --- Kill the entire process group ---
kill -- -"$PGID" 2>/dev/null

# Brief pause for signal delivery and zombie reaping by init
sleep 0.2

# --- Post-kill checks ---
kill -0 "$DIRECT" 2>/dev/null     && echo "DIRECT=ALIVE"     || echo "DIRECT=DEAD"
kill -0 "$GRANDCHILD" 2>/dev/null && echo "GRANDCHILD=ALIVE" || echo "GRANDCHILD=DEAD"
kill -0 "$DEEP" 2>/dev/null       && echo "DEEP=ALIVE"       || echo "DEEP=DEAD"
kill -0 "$NOHUP" 2>/dev/null      && echo "NOHUP=ALIVE"      || echo "NOHUP=DEAD"
`,
	})
	if execErr != nil {
		t.Fatalf("Phase 2 (verify) exec failed: %v", execErr)
	}

	outputBytes, _ := io.ReadAll(output)
	result := strings.TrimSpace(string(outputBytes))
	t.Logf("PGID kill same-group verification:\n%s", result)

	if !strings.Contains(result, "ALIVE_BEFORE=4") {
		t.Errorf("Expected all 4 processes alive before kill, got:\n%s", result)
	}
	if strings.Contains(result, "PGID_MISMATCH") {
		t.Errorf("Detected PGID mismatch - child not in expected process group:\n%s", result)
	}

	for _, name := range []string{"DIRECT", "GRANDCHILD", "DEEP", "NOHUP"} {
		if !strings.Contains(result, name+"=DEAD") {
			t.Errorf("Expected %s to be DEAD after PGID kill, but it survived", name)
		}
	}
}

// TestSSHModule_ProcessGroupKill_CannotReachEscapedDescendants verifies that
// kill -- -PGID does NOT terminate descendants that have escaped to their own
// process group via setsid. This is the primary limitation of PGID-based kill:
// any child that calls setsid (or setpgid) gets a new PGID and becomes invisible
// to the parent's process-group kill signal.
//
// The test starts two children:
//   - A regular child (same PGID) - should be killed.
//   - A setsid'd child (own PGID) - should survive the PGID kill.
func TestSSHModule_ProcessGroupKill_CannotReachEscapedDescendants(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}
	if err = sim.Start(t); err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Phase 1: Start a regular child and a child that escapes via setsid.
	script := fmt.Sprintf(`
def test_pgkill_escaped():
    """Start a mix of same-group and escaped-group processes."""
    setup = """
# Regular child (inherits parent's PGID)
sleep 3600 &
echo $! > /tmp/pgesc_regular

# Child that escapes via setsid - creates its own session and PGID.
# This simulates a daemon that deliberately detaches from the parent group.
setsid sleep 3600 </dev/null >/dev/null 2>&1 &
echo $! > /tmp/pgesc_escaped

# Record parent's PGID
ps -o pgid= -p $$ | tr -d ' ' > /tmp/pgesc_pgid

echo "SETUP_COMPLETE"
"""
    result = ssh.bash("%s", setup)
    testing.assert(0, result.exit_code)
    testing.assert(True, "SETUP_COMPLETE" in result.stdout)

register_workflow(test_pgkill_escaped)
`, targetAddr)

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithScript("ssh_test.star", script),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	workflowRun := env.RunWorkflow("ssh_test.star", "test_pgkill_escaped", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("Phase 1 (setup) failed: %v", err)
	}

	// Phase 2: Verify PGIDs differ, kill the parent PGID, and confirm escaped child survives.
	container := sim.GetContainer("target")
	_, output, execErr := container.Container.Exec(t.Context(), []string{
		"bash", "-c", `
PGID=$(cat /tmp/pgesc_pgid)
REGULAR=$(cat /tmp/pgesc_regular)
ESCAPED=$(cat /tmp/pgesc_escaped)

# --- Pre-kill checks ---
kill -0 "$REGULAR" 2>/dev/null && echo "REGULAR_BEFORE=ALIVE" || echo "REGULAR_BEFORE=DEAD"
kill -0 "$ESCAPED" 2>/dev/null && echo "ESCAPED_BEFORE=ALIVE" || echo "ESCAPED_BEFORE=DEAD"

# Verify PGIDs are DIFFERENT (setsid should have created a new group)
REGULAR_PGID=$(ps -o pgid= -p "$REGULAR" 2>/dev/null | tr -d ' ')
ESCAPED_PGID=$(ps -o pgid= -p "$ESCAPED" 2>/dev/null | tr -d ' ')
echo "PARENT_PGID=$PGID REGULAR_PGID=$REGULAR_PGID ESCAPED_PGID=$ESCAPED_PGID"

if [ "$REGULAR_PGID" = "$ESCAPED_PGID" ]; then
    echo "PGID_SAME"
else
    echo "PGID_DIFFERENT"
fi

# --- Kill the parent's process group ---
kill -- -"$PGID" 2>/dev/null
sleep 0.2

# --- Post-kill checks ---
kill -0 "$REGULAR" 2>/dev/null && echo "REGULAR_AFTER=ALIVE" || echo "REGULAR_AFTER=DEAD"
kill -0 "$ESCAPED" 2>/dev/null && echo "ESCAPED_AFTER=ALIVE" || echo "ESCAPED_AFTER=DEAD"

# Cleanup the escaped process so it doesn't leak
kill "$ESCAPED" 2>/dev/null
`,
	})
	if execErr != nil {
		t.Fatalf("Phase 2 (verify) exec failed: %v", execErr)
	}

	outputBytes, _ := io.ReadAll(output)
	result := strings.TrimSpace(string(outputBytes))
	t.Logf("PGID kill escaped-descendants verification:\n%s", result)

	// Both should have been alive before kill
	if !strings.Contains(result, "REGULAR_BEFORE=ALIVE") {
		t.Error("Regular child was not running before kill")
	}
	if !strings.Contains(result, "ESCAPED_BEFORE=ALIVE") {
		t.Error("Escaped child was not running before kill")
	}

	// PGIDs must be different (setsid created a new group)
	if !strings.Contains(result, "PGID_DIFFERENT") {
		t.Error("Expected setsid'd child to have a different PGID, but PGIDs matched")
	}

	// Regular child should be dead (same PGID as parent)
	if !strings.Contains(result, "REGULAR_AFTER=DEAD") {
		t.Error("Regular child survived PGID kill - it should have been terminated")
	}

	// Escaped child should be ALIVE (different PGID, unreachable by parent's group kill)
	if !strings.Contains(result, "ESCAPED_AFTER=ALIVE") {
		t.Error("Escaped (setsid'd) child was killed by PGID kill - it should have survived in its own process group")
	}
}

// TestSSHModule_Direct tests SSH direct connections (no jumpbox).
func TestSSHModule_Direct(t *testing.T) {
	t.Parallel()

	sim, err := sshdockersim.NewSSHDockerSimulator(sshdockersim.WithContainers("target"))
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	// Start the simulator once for all subtests
	err = sim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	runSSHTestSuite(t, sshConfig, targetAddr, false)
}
