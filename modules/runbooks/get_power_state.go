// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// GetPowerStateArgs contains the arguments for getting chassis power state.
type GetPowerStateArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

// GetPowerStateResult contains the result of the power state query.
type GetPowerStateResult struct {
	// State is the current power state: "On", "Off", or "Unknown"
	State string
}

func (r *GetPowerStateResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"state": scriptrt.MakeStarValue("The current power state: On, Off, or Unknown.", r.State),
	}
}

// getPowerStateImpl queries the chassis power state via IPMI.
// Returns "On", "Off", or an error if the state cannot be determined.
func getPowerStateImpl(ctx workflow.Context, m *Module, args *GetPowerStateArgs) (*GetPowerStateResult, error) {
	if m.nodeRegistry == nil {
		return nil, fmt.Errorf("node registry is not set")
	}

	node, err := m.nodeRegistry.GetNode(ctx, string(args.nodeID))
	if err != nil {
		return nil, fmt.Errorf("failed to get node from noderegistry: %w", err)
	}
	hostname := node.Hostname

	controlHost, err := m.getControlHostImpl(ctx, m, &getControlHostArgs{
		config: args.config,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get control host: %w", err)
	}

	// Query power state via ipmitool
	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    []string{fmt.Sprintf("%s.%s", hostname, args.config.BmcNetwork), args.config.BmcRedfishUser, "chassis", "power", "status"},
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute power status command: %w", err)
	}
	if result == nil {
		return nil, fmt.Errorf("power status command returned nil result")
	}

	if result.ExitCode != 0 {
		return nil, fmt.Errorf("chassis power status failed with exit code %d: %s", result.ExitCode, result.Stderr)
	}

	// Parse the output - typically "Chassis Power is on" or "Chassis Power is off"
	state := "Unknown"
	stdout := strings.ToLower(result.Stdout)
	if strings.Contains(stdout, "is on") {
		state = "On"
	} else if strings.Contains(stdout, "is off") {
		state = "Off"
	}

	return &GetPowerStateResult{
		State: state,
	}, nil
}
