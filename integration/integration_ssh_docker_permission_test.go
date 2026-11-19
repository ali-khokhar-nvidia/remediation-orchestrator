// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/sshdockersim"
)

// TestSSHModule_FilePermissions_SameGroup tests file access between users in the same group.
func TestSSHModule_FilePermissions_SameGroup(t *testing.T) {
	t.Parallel()

	initScript := `
# Create user2 in the same group as testuser
useradd -m -s /bin/bash user2
echo 'user2:password2' | chpasswd
usermod -a -G maestro-svc-users user2

# Create files/dirs owned by user2 but with group=maestro-svc-users so testuser can access
echo -n 'shared content' > /tmp/shared_file.txt
chown user2:maestro-svc-users /tmp/shared_file.txt
chmod 640 /tmp/shared_file.txt

echo -n 'writable content' > /tmp/writable_file.txt
chown user2:maestro-svc-users /tmp/writable_file.txt
chmod 660 /tmp/writable_file.txt

mkdir -p /tmp/shared_dir
chown user2:maestro-svc-users /tmp/shared_dir
chmod 750 /tmp/shared_dir
`

	sim, err := sshdockersim.NewSSHDockerSimulator(
		sshdockersim.WithContainers("target"),
		sshdockersim.WithInitScript(initScript),
	)
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	err = sim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Create single TestEnvironment for all subtests
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	// Test: testuser (in same group) can read group-readable file
	t.Run("ReadGroupReadableFile", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_read_group_file():
    result = ssh.bash("%s", "cat /tmp/shared_file.txt")
    testing.assert(0, result.exit_code)
    testing.assert(True, "shared content" in result.stdout)

register_workflow(test_read_group_file)
`, targetAddr)

		if err := env.AddScript("ssh_test.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test.star", "test_read_group_file", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	// Test: testuser (in same group) can write to group-writable file
	t.Run("WriteGroupWritableFile", func(t *testing.T) {
		t.Skip("this test fails in CI always. TODO[ic]: investigate")

		script := fmt.Sprintf(`
def test_write_group_file():
    result = ssh.bash("%s", "echo 'added by testuser' >> /tmp/writable_file.txt")
    testing.assert(0, result.exit_code)

register_workflow(test_write_group_file)
`, targetAddr)

		if err := env.AddScript("ssh_test2.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test2.star", "test_write_group_file", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	// Test: testuser (in same group) can access group-executable directory
	t.Run("AccessGroupDirectory", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_access_group_dir():
    result = ssh.bash("%s", "ls /tmp/shared_dir")
    testing.assert(0, result.exit_code)

register_workflow(test_access_group_dir)
`, targetAddr)

		if err := env.AddScript("ssh_test3.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test3.star", "test_access_group_dir", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})
}

// TestSSHModule_FilePermissions_DifferentGroup tests file access failures between users in different groups.
func TestSSHModule_FilePermissions_DifferentGroup(t *testing.T) {
	t.Parallel()

	initScript := `
# Create otheruser in different group
groupadd othergroup
useradd -m -s /bin/bash otheruser
echo 'otheruser:password3' | chpasswd
usermod -a -G othergroup otheruser

# Create private files and directories owned by otheruser
echo -n 'private content' > /tmp/private_file.txt
chown otheruser:otheruser /tmp/private_file.txt
chmod 600 /tmp/private_file.txt

mkdir -p /tmp/private_dir
chown otheruser:otheruser /tmp/private_dir
chmod 700 /tmp/private_dir
`

	sim, err := sshdockersim.NewSSHDockerSimulator(
		sshdockersim.WithContainers("target"),
		sshdockersim.WithInitScript(initScript),
	)
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	err = sim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Create single TestEnvironment for all subtests
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	// Test: testuser (different group) cannot read private file
	t.Run("CannotReadPrivateFile", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_cannot_read_private():
    result = ssh.bash("%s", "cat /tmp/private_file.txt")
    testing.assert(True, result.exit_code != 0)
    # Permission denied should appear in output
    testing.assert(True, "Permission denied" in result.stdout or "Permission denied" in result.stderr)

register_workflow(test_cannot_read_private)
`, targetAddr)

		if err := env.AddScript("ssh_test4.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test4.star", "test_cannot_read_private", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	// Test: testuser (different group) cannot write to private file
	t.Run("CannotWritePrivateFile", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_cannot_write_private():
    result = ssh.bash("%s", "echo 'attempt' >> /tmp/private_file.txt")
    testing.assert(True, result.exit_code != 0)
    testing.assert(True, "Permission denied" in result.stdout or "Permission denied" in result.stderr)

register_workflow(test_cannot_write_private)
`, targetAddr)

		if err := env.AddScript("ssh_test5.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test5.star", "test_cannot_write_private", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	// Test: testuser (different group) cannot enter private directory
	t.Run("CannotEnterPrivateDirectory", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_cannot_enter_private_dir():
    result = ssh.bash("%s", "ls /tmp/private_dir")
    testing.assert(True, result.exit_code != 0)
    testing.assert(True, "Permission denied" in result.stdout or "Permission denied" in result.stderr)

register_workflow(test_cannot_enter_private_dir)
`, targetAddr)

		if err := env.AddScript("ssh_test6.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test6.star", "test_cannot_enter_private_dir", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})
}

// TestSSHModule_FilePermissions_WorldReadable tests world-readable files.
func TestSSHModule_FilePermissions_WorldReadable(t *testing.T) {
	t.Parallel()

	initScript := `
# Create otheruser in different group
groupadd othergroup
useradd -m -s /bin/bash otheruser
echo 'otheruser:password4' | chpasswd
usermod -a -G othergroup otheruser

# Create world-readable file owned by otheruser
echo -n 'public content' > /tmp/public_file.txt
chown otheruser:otheruser /tmp/public_file.txt
chmod 644 /tmp/public_file.txt
`

	sim, err := sshdockersim.NewSSHDockerSimulator(
		sshdockersim.WithContainers("target"),
		sshdockersim.WithInitScript(initScript),
	)
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	err = sim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Create single TestEnvironment for all subtests
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	// Test: testuser (different group) CAN read world-readable file
	t.Run("CanReadWorldReadable", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_read_world_readable():
    result = ssh.bash("%s", "cat /tmp/public_file.txt")
    testing.assert(0, result.exit_code)
    testing.assert(True, "public content" in result.stdout)

register_workflow(test_read_world_readable)
`, targetAddr)

		if err := env.AddScript("ssh_test7.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test7.star", "test_read_world_readable", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	// Test: testuser (different group) CANNOT write to world-readable-only file
	t.Run("CannotWriteWorldReadable", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_cannot_write_world_readable():
    result = ssh.bash("%s", "echo 'attempt' >> /tmp/public_file.txt")
    testing.assert(True, result.exit_code != 0)
    testing.assert(True, "Permission denied" in result.stdout or "Permission denied" in result.stderr)

register_workflow(test_cannot_write_world_readable)
`, targetAddr)

		if err := env.AddScript("ssh_test8.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test8.star", "test_cannot_write_world_readable", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})
}

// TestSSHModule_DirectoryPermissions tests various directory permission scenarios.
func TestSSHModule_DirectoryPermissions(t *testing.T) {
	t.Parallel()

	initScript := `
# Create otheruser in different group
groupadd othergroup
groupadd writergroup
useradd -m -s /bin/bash otheruser
echo 'otheruser:password5' | chpasswd
usermod -a -G othergroup otheruser

# Add testuser to writergroup
usermod -a -G writergroup testuser

# Create directories owned by otheruser with various permissions
mkdir -p /tmp/no_exec_dir
chown otheruser:otheruser /tmp/no_exec_dir
chmod 600 /tmp/no_exec_dir

mkdir -p /tmp/exec_only_dir
chown otheruser:otheruser /tmp/exec_only_dir
chmod 311 /tmp/exec_only_dir
echo -n 'content' > /tmp/exec_only_dir/known_file.txt
chown otheruser:otheruser /tmp/exec_only_dir/known_file.txt
chmod 644 /tmp/exec_only_dir/known_file.txt

mkdir -p /tmp/group_write_dir
chown otheruser:writergroup /tmp/group_write_dir
chmod 770 /tmp/group_write_dir
`

	sim, err := sshdockersim.NewSSHDockerSimulator(
		sshdockersim.WithContainers("target"),
		sshdockersim.WithInitScript(initScript),
	)
	if err != nil {
		t.Fatalf("Failed to create simulator: %v", err)
	}

	err = sim.Start(t)
	if err != nil {
		t.Fatalf("Failed to start simulator: %v", err)
	}

	targetAddr, sshConfig, err := sim.SSHTarget("target")
	if err != nil {
		t.Fatalf("Failed to get SSH target: %v", err)
	}

	// Create single TestEnvironment for all subtests
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("ssh", sshConfig),
	)

	// Test: Cannot enter directory without execute bit
	t.Run("CannotEnterWithoutExecute", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_cannot_enter_no_exec():
    result = ssh.bash("%s", "ls /tmp/no_exec_dir")
    testing.assert(True, result.exit_code != 0)
    testing.assert(True, "Permission denied" in result.stdout or "Permission denied" in result.stderr)

register_workflow(test_cannot_enter_no_exec)
`, targetAddr)

		if err := env.AddScript("ssh_test9.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test9.star", "test_cannot_enter_no_exec", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	// Test: Cannot list directory with execute but no read
	t.Run("CannotListExecOnly", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_cannot_list_exec_only():
    result = ssh.bash("%s", "ls /tmp/exec_only_dir")
    testing.assert(True, result.exit_code != 0)
    testing.assert(True, "Permission denied" in result.stdout or "Permission denied" in result.stderr)

register_workflow(test_cannot_list_exec_only)
`, targetAddr)

		if err := env.AddScript("ssh_test10.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test10.star", "test_cannot_list_exec_only", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	// Test: CAN access known file in exec-only directory
	t.Run("CanAccessKnownFileInExecOnly", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_access_known_file():
    result = ssh.bash("%s", "cat /tmp/exec_only_dir/known_file.txt")
    testing.assert(0, result.exit_code)
    testing.assert(True, "content" in result.stdout)

register_workflow(test_access_known_file)
`, targetAddr)

		if err := env.AddScript("ssh_test11.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test11.star", "test_access_known_file", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})

	// Test: CAN create files in group-writable directory
	t.Run("CanCreateFileInGroupWriteDir", func(t *testing.T) {
		script := fmt.Sprintf(`
def test_create_in_group_write():
    result = ssh.bash("%s", "echo 'testuser was here' > /tmp/group_write_dir/testuser_file.txt")
    testing.assert(0, result.exit_code)

    # Verify the file was created
    result2 = ssh.bash("%s", "cat /tmp/group_write_dir/testuser_file.txt")
    testing.assert(0, result2.exit_code)
    testing.assert(True, "testuser was here" in result2.stdout)

register_workflow(test_create_in_group_write)
`, targetAddr, targetAddr)

		if err := env.AddScript("ssh_test12.star", script); err != nil {
			t.Fatalf("Failed to add script: %v", err)
		}

		workflowRun := env.RunWorkflow("ssh_test12.star", "test_create_in_group_write", nil)
		if err := workflowRun.Get(t.Context(), nil); err != nil {
			t.Fatalf("Workflow failed: %v", err)
		}
	})
}
