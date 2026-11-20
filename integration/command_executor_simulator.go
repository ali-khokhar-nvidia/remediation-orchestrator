// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import "regexp"

// CommandExecutorSimulator defines the interface for simulators that can execute commands
// and allow registering executions for testing purposes. Every simulator representing a
// CommandExecutor should implement this interface.
type CommandExecutorSimulator interface {
	ManagedSimulator

	// RegisterExecution registers a callback that will be called when a simulated
	// command execution matches the specified regex pattern. Use nil as the
	// pattern to match any statement that doesn't match other registered patterns (wildcard).
	// The callback receives the statement, environment variables, and count of how many times
	// this particular pattern has been matched. The callback should return the exit code,
	// stdout, and stderr for the simulated command execution. The fatal flag indicates
	// whether the command execution is fatal and should cause the simulated execution to fail.
	// Returns an error if a callback is already registered for the same pattern.
	RegisterExecution(pattern *regexp.Regexp, callback func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool)) error
}
