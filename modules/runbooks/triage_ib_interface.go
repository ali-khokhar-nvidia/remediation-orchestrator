// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

var (
	ibInterfacePattern = regexp.MustCompile(`^ib[A-Za-z0-9_.-]+$`)
	ibDevicePattern    = regexp.MustCompile(`^mlx[0-9]+_[0-9]+$`)
	pciAddressPattern  = regexp.MustCompile(`^(?:[0-9A-Fa-f]{4}:)?[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}\.[0-7]$`)
	lidPattern         = regexp.MustCompile(`^(?:0x[0-9A-Fa-f]+|[0-9]+)$`)
)

type ibNetworkDevice struct {
	deviceName    string
	interfaceName string
	sysfsPath     string
}

func parseDownIBInterfaces(output string) ([]string, error) {
	var down []string
	seenDown := make(map[string]bool)
	seenMapping := false
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 6 || fields[3] != "==>" ||
			(fields[5] != "(Up)" && fields[5] != "(Down)") {
			continue
		}
		seenMapping = true
		interfaceName := fields[4]
		if strings.HasPrefix(interfaceName, "ib") && !ibInterfacePattern.MatchString(interfaceName) {
			return nil, fmt.Errorf("invalid InfiniBand interface name")
		}
		if fields[5] == "(Down)" && ibInterfacePattern.MatchString(interfaceName) && !seenDown[interfaceName] {
			seenDown[interfaceName] = true
			down = append(down, interfaceName)
		}
	}
	if !seenMapping {
		return nil, fmt.Errorf("InfiniBand interface status not found")
	}
	return down, nil
}

func parseIBNetworkDevices(output string) ([]ibNetworkDevice, error) {
	if strings.TrimSpace(output) == "" {
		return nil, fmt.Errorf("InfiniBand network device paths not found")
	}

	devices := []ibNetworkDevice{}
	seen := make(map[string]bool)
	for _, sysfsPath := range strings.Fields(output) {
		parts := strings.Split(sysfsPath, "/")
		if len(parts) != 8 || parts[0] != "" ||
			parts[1] != "sys" || parts[2] != "class" || parts[3] != "infiniband" ||
			parts[5] != "device" || parts[6] != "net" ||
			!ibDevicePattern.MatchString(parts[4]) {
			return nil, fmt.Errorf("invalid InfiniBand network device path")
		}
		if !strings.HasPrefix(parts[7], "ib") {
			continue
		}
		if !ibInterfacePattern.MatchString(parts[7]) {
			return nil, fmt.Errorf("invalid InfiniBand network device path")
		}
		key := parts[4] + "/" + parts[7]
		if seen[key] {
			continue
		}
		seen[key] = true
		devices = append(devices, ibNetworkDevice{
			deviceName:    parts[4],
			interfaceName: parts[7],
			sysfsPath:     sysfsPath,
		})
	}
	return devices, nil
}

func parsePCIAddress(output string) (string, error) {
	output = strings.TrimSpace(output)
	if strings.ContainsAny(output, "\r\n") {
		return "", fmt.Errorf("invalid PCI address")
	}
	address := path.Base(output)
	if !pciAddressPattern.MatchString(address) {
		return "", fmt.Errorf("invalid PCI address")
	}
	return address, nil
}

func parseLinkDownEventCount(output string) (int, error) {
	var found bool
	var count int
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) == 0 || fields[0] != "link_down_events_phy:" {
			continue
		}
		if found || len(fields) != 2 {
			return 0, fmt.Errorf("invalid link-down-event output")
		}
		parsed, err := strconv.Atoi(fields[1])
		if err != nil || parsed < 0 {
			return 0, fmt.Errorf("invalid link-down-event count")
		}
		found = true
		count = parsed
	}
	if !found {
		return 0, fmt.Errorf("link-down-event count not found")
	}
	return count, nil
}

func parseIBDeviceNames(output string) ([]string, error) {
	var names []string
	seen := make(map[string]bool)
	for _, name := range strings.Fields(output) {
		if !ibDevicePattern.MatchString(name) {
			return nil, fmt.Errorf("invalid InfiniBand device name")
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("InfiniBand device names not found")
	}
	return names, nil
}

func parseIBLinkLayer(output string) (bool, error) {
	switch strings.TrimSpace(output) {
	case "InfiniBand":
		return true, nil
	case "Ethernet":
		return false, nil
	default:
		return false, fmt.Errorf("invalid InfiniBand link layer")
	}
}

func parseIBLID(output string) (string, error) {
	lid := strings.TrimSpace(output)
	if !lidPattern.MatchString(lid) {
		return "", fmt.Errorf("invalid InfiniBand LID")
	}
	value, err := strconv.ParseUint(lid, 0, 32)
	if err != nil || value == 0 {
		return "", fmt.Errorf("invalid InfiniBand LID")
	}
	return lid, nil
}

type TriageIbInterfaceArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type TriageIbInterfaceResult struct {
	Success bool
}

func triageIbInterface(ctx workflow.Context, m *Module, args *TriageIbInterfaceArgs) (*TriageIbInterfaceResult, error) {
	if args == nil {
		return nil, fmt.Errorf("arguments cannot be nil")
	}
	if args.nodeID == "" {
		return nil, fmt.Errorf("invalid node ID")
	}
	if args.config == nil {
		return nil, fmt.Errorf("invalid config")
	}

	return triageIbInterfaceDirect(ctx, m, args)
}

func executeTriageSSH(
	ctx workflow.Context,
	executor command.CommandExecutor,
	operation string,
	args command.ExecuteCommandArgs,
) (*command.ExecuteCommandResult, error) {
	result, err := executor.ExecuteCommand(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("%s: SSH command failed: %w", operation, err)
	}
	if result == nil {
		return nil, fmt.Errorf("%s: command returned no result", operation)
	}
	if result.ExitCode != 0 {
		return nil, fmt.Errorf(
			"%s: command exited with code %d, stdout: %s, stderr: %s",
			operation,
			result.ExitCode,
			result.Stdout,
			result.Stderr,
		)
	}
	return result, nil
}

func triageIbInterfaceDirect(
	ctx workflow.Context,
	m *Module,
	args *TriageIbInterfaceArgs,
) (*TriageIbInterfaceResult, error) {
	if m.ssh == nil {
		return nil, fmt.Errorf("SSH module is required for InfiniBand triage")
	}
	// Reject unknown hosts before SSH so invalid input cannot trigger remote commands.
	if _, err := m.validateHostPresentImpl(ctx, m, &validateHostPresentArgs{
		config: args.config,
		nodeID: args.nodeID,
	}); err != nil {
		return nil, fmt.Errorf("validate host before InfiniBand triage: %w", err)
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

	// Limit recovery attempts to interfaces that the node currently reports as down.
	first, err := run("inspect InfiniBand interfaces", "ibdev2netdev")
	if err != nil {
		return nil, err
	}
	down, err := parseDownIBInterfaces(first.Stdout)
	if err != nil {
		return nil, fmt.Errorf("parse InfiniBand interface status: %w", err)
	}
	// Recovery remains best-effort because the follow-up probe determines the outcome.
	for _, interfaceName := range down {
		_, _ = run(
			"attempt InfiniBand interface recovery",
			"sudo",
			"ip", "link", "set", interfaceName, "up",
		)
	}

	// Recheck observed link state instead of assuming that recovery commands succeeded.
	second, err := run("recheck InfiniBand interfaces", "ibdev2netdev")
	if err != nil {
		return nil, err
	}
	down, err = parseDownIBInterfaces(second.Stdout)
	if err != nil {
		return nil, fmt.Errorf("parse rechecked InfiniBand interface status: %w", err)
	}
	if len(down) != 0 {
		return &TriageIbInterfaceResult{Success: false}, nil
	}

	// Evaluate link instability across every InfiniBand network device on the node.
	netDevicesResult, err := run(
		"enumerate InfiniBand network devices",
		"find",
		"/sys/class/infiniband",
		"-path",
		"/sys/class/infiniband/mlx*/device/net/*",
		"-print",
	)
	if err != nil {
		return nil, err
	}
	netDevices, err := parseIBNetworkDevices(netDevicesResult.Stdout)
	if err != nil {
		return nil, fmt.Errorf("parse InfiniBand network devices: %w", err)
	}

	nonzeroCounters := 0
	for _, device := range netDevices {
		// Reject malformed sysfs targets before using the device's PCI address.
		var pciResult *command.ExecuteCommandResult
		pciResult, err = run(
			"read InfiniBand PCI address",
			"readlink",
			"-f",
			path.Join(device.sysfsPath, "device"),
		)
		if err != nil {
			return nil, err
		}
		if _, err = parsePCIAddress(pciResult.Stdout); err != nil {
			return nil, fmt.Errorf("parse InfiniBand PCI address: %w", err)
		}

		// Physical link-down counters distinguish isolated events from broader instability.
		var stats *command.ExecuteCommandResult
		stats, err = run(
			"read InfiniBand link statistics",
			"sudo",
			"ethtool",
			"-S",
			device.interfaceName,
		)
		if err != nil {
			return nil, err
		}
		var count int
		count, err = parseLinkDownEventCount(stats.Stdout)
		if err != nil {
			return nil, fmt.Errorf("parse InfiniBand link statistics: %w", err)
		}
		if count > 0 {
			nonzeroCounters++
		}
	}
	// Multiple nonzero counters indicate broader link instability.
	if nonzeroCounters > 1 {
		return &TriageIbInterfaceResult{Success: false}, nil
	}

	// Clear accepted counters so later triage observes only newly accumulated events.
	deviceResult, err := run(
		"enumerate InfiniBand devices",
		"find",
		"/sys/class/infiniband",
		"-mindepth", "1",
		"-maxdepth", "1",
		"-name", "mlx*",
		"-printf", "%f\n",
	)
	if err != nil {
		return nil, err
	}
	deviceNames, err := parseIBDeviceNames(deviceResult.Stdout)
	if err != nil {
		return nil, fmt.Errorf("parse InfiniBand device names: %w", err)
	}
	for _, deviceName := range deviceNames {
		portRoot := path.Join("/sys/class/infiniband", deviceName, "ports", "1")
		var linkLayer *command.ExecuteCommandResult
		linkLayer, err = run(
			"read InfiniBand link layer",
			"cat",
			path.Join(portRoot, "link_layer"),
		)
		if err != nil {
			return nil, err
		}
		var isInfiniBand bool
		isInfiniBand, err = parseIBLinkLayer(linkLayer.Stdout)
		if err != nil {
			return nil, fmt.Errorf("parse InfiniBand link layer: %w", err)
		}
		// Ethernet-mode ports have no InfiniBand LID to reset with perfquery.
		if !isInfiniBand {
			continue
		}
		// Validate the LID before using remote output as a perfquery argument.
		var lidResult *command.ExecuteCommandResult
		lidResult, err = run(
			"read InfiniBand LID",
			"cat",
			path.Join(portRoot, "lid"),
		)
		if err != nil {
			return nil, err
		}
		var lid string
		lid, err = parseIBLID(lidResult.Stdout)
		if err != nil {
			return nil, fmt.Errorf("parse InfiniBand LID: %w", err)
		}
		if _, err = run(
			"reset InfiniBand link-down counters",
			"sudo",
			"perfquery", "-R", "-a", lid,
		); err != nil {
			return nil, err
		}
	}

	// Retain the legacy contract that successful triage still requires a passing health check.
	health, err := m.healthCheckImpl(ctx, m, &HealthCheckArgs{
		config: args.config,
		nodeID: args.nodeID,
	})
	if err != nil {
		return nil, fmt.Errorf("run health check after InfiniBand triage: %w", err)
	}
	success := health != nil &&
		health.Results != nil &&
		health.Results.Result == "PASS"
	return &TriageIbInterfaceResult{Success: success}, nil
}
