// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

var (
	pciBusPattern    = regexp.MustCompile(`^[0-9A-Fa-f]{2}$`)
	mlxDevicePattern = regexp.MustCompile(`^mlx[0-9]+_[0-9]+$`)
	pciTokenPattern  = regexp.MustCompile(`(?:[0-9A-Fa-f]{4}:)?([0-9A-Fa-f]{2}):[0-9A-Fa-f]{2}\.[0-7]`)
)

type TriageMlxFwResetArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type TriageMlxFwResetResult struct {
	Success bool
}

const mlxFirmwareJournalFilterScript = `set -o pipefail; sudo journalctl --boot --no-pager --output=cat | { grep -F -- "firmware internal" || [ "$?" -eq 1 ]; }`

func parseFirmwareErrorPCIBus(output string) (string, error) {
	for _, line := range strings.Split(output, "\n") {
		if !strings.Contains(line, "firmware internal") {
			continue
		}
		match := pciTokenPattern.FindStringSubmatch(line)
		if len(match) != 2 || !pciBusPattern.MatchString(match[1]) {
			return "", fmt.Errorf("firmware error does not contain a valid PCI bus")
		}
		return strings.ToLower(match[1]), nil
	}
	return "", nil
}

func parseMlxDeviceName(output, pciBus string) (string, error) {
	if !pciBusPattern.MatchString(pciBus) {
		return "", fmt.Errorf("invalid PCI bus")
	}
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		pciParts := strings.SplitN(fields[2], ":", 2)
		if len(pciParts) != 2 || !strings.EqualFold(pciParts[0], pciBus) {
			continue
		}
		if !mlxDevicePattern.MatchString(fields[3]) {
			return "", fmt.Errorf("invalid MLX device name")
		}
		return fields[3], nil
	}
	return "", fmt.Errorf("MLX device not found for PCI bus")
}

func validateMlxResetOutput(output string) error {
	if !strings.Contains(output, "FW was loaded successfully.") {
		return fmt.Errorf("firmware reset success marker not found in output: %s", output)
	}
	return nil
}

func triageMlxFwResetProdRunbook(ctx workflow.Context, runbookModule *Module, args *TriageMlxFwResetArgs) (*TriageMlxFwResetResult, error) {
	if args == nil {
		return nil, fmt.Errorf("arguments cannot be nil")
	}
	if args.config == nil {
		return nil, fmt.Errorf("config cannot be nil")
	}
	if args.nodeID == "" {
		return nil, fmt.Errorf("nodeID cannot be empty")
	}

	return triageMlxFwResetDirect(ctx, runbookModule, args)
}

func triageMlxFwResetDirect(
	ctx workflow.Context,
	m *Module,
	args *TriageMlxFwResetArgs,
) (*TriageMlxFwResetResult, error) {
	if m.ssh == nil {
		return nil, fmt.Errorf("SSH module is required for firmware-reset triage")
	}
	// Reject unknown hosts before SSH so invalid input cannot trigger remote commands.
	if _, err := m.validateHostPresentImpl(ctx, m, &validateHostPresentArgs{
		config: args.config,
		nodeID: args.nodeID,
	}); err != nil {
		return nil, fmt.Errorf("validate host before firmware triage: %w", err)
	}
	nodeID := string(args.nodeID)
	run := func(operation, executable string, commandArgs ...string) (*command.ExecuteCommandResult, error) {
		return executeTriageSSH(ctx, m.ssh, operation, command.ExecuteCommandArgs{
			NodeID:  nodeID,
			Command: executable,
			Args:    commandArgs,
			Timeout: 15 * time.Minute,
		})
	}

	// Current-boot messages determine whether the reported fault needs firmware recovery.
	journal, err := run(
		"read current-boot firmware messages",
		"bash",
		"-c", mlxFirmwareJournalFilterScript,
	)
	if err != nil {
		return nil, err
	}
	pciBus, err := parseFirmwareErrorPCIBus(journal.Stdout)
	if err != nil {
		return nil, fmt.Errorf("parse firmware error PCI bus: %w", err)
	}

	// A missing firmware-error bus is a false alarm, so firmware commands can be skipped.
	if pciBus != "" {
		// Resolve the validated PCI bus to an MLX device before constructing reset arguments.
		mst, mstErr := run(
			"enumerate MLX devices",
			"sudo",
			"mst", "status", "-v",
		)
		if mstErr != nil {
			return nil, mstErr
		}
		deviceName, parseErr := parseMlxDeviceName(mst.Stdout, pciBus)
		if parseErr != nil {
			return nil, fmt.Errorf("parse MLX device: %w", parseErr)
		}
		// Structured arguments prevent device data from being interpreted as shell syntax.
		reset, resetErr := run(
			"reset MLX firmware",
			"sudo",
			"mlxfwreset", "--device", deviceName, "--yes", "reset",
		)
		if resetErr != nil {
			return nil, resetErr
		}
		// A zero exit alone is insufficient because mlxfwreset reports completion in stdout.
		if err = validateMlxResetOutput(reset.Stdout); err != nil {
			return nil, fmt.Errorf("validate MLX firmware reset: %w", err)
		}
	}

	// Preserve the legacy contract that completed triage, including false alarms, resets power.
	if _, err = m.powerResetNodeImpl(ctx, m, &PowerResetNodeArgs{
		config: args.config,
		nodeID: args.nodeID,
	}); err != nil {
		return nil, fmt.Errorf("power reset after firmware triage: %w", err)
	}
	// Final health determines success after the node returns from the power reset.
	health, err := m.healthCheckImpl(ctx, m, &HealthCheckArgs{
		config: args.config,
		nodeID: args.nodeID,
	})
	if err != nil {
		return nil, fmt.Errorf("run health check after firmware triage: %w", err)
	}
	success := health != nil &&
		health.Results != nil &&
		health.Results.Result == "PASS"
	return &TriageMlxFwResetResult{Success: success}, nil
}
