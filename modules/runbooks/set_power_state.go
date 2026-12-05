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

// ValidPowerStates lists the valid power states that can be set.
var ValidPowerStates = []string{"On", "Off", "ForceOff", "GracefulShutdown", "ForceRestart"}

// SetPowerStateArgs contains the arguments for setting chassis power state.
type SetPowerStateArgs struct {
	config *ClusterConfig
	nodeID NodeID
	// State is the desired power state: "On", "Off", "ForceOff", "GracefulShutdown", "ForceRestart"
	State string
}

// SetPowerStateResult contains the result of the power state change.
type SetPowerStateResult struct {
	// StateSet indicates whether the power state was successfully set
	StateSet bool
}

func (r *SetPowerStateResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"state_set": scriptrt.MakeStarValue("Whether the power state was successfully set.", r.StateSet),
	}
}

// setPowerStateImpl sets the chassis power state via IPMI.
// Valid states: On, Off, ForceOff, GracefulShutdown, ForceRestart
func setPowerStateImpl(ctx workflow.Context, m *Module, args *SetPowerStateArgs) (*SetPowerStateResult, error) {
	// Validate the requested state
	if !isValidPowerState(args.State) {
		return nil, fmt.Errorf("invalid power state: %s. Valid values are: %v", args.State, ValidPowerStates)
	}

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

	// Map the state to ipmitool command
	ipmiCommand := mapStateToIPMICommand(args.State)

	// Execute the power state change
	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    []string{fmt.Sprintf("%s.%s", hostname, args.config.BmcNetwork), args.config.BmcRedfishUser, "chassis", "power", ipmiCommand},
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute power %s command: %w", ipmiCommand, err)
	}
	if result == nil {
		return nil, fmt.Errorf("power %s command returned nil result", ipmiCommand)
	}

	if result.ExitCode != 0 {
		return nil, fmt.Errorf("chassis power %s failed with exit code %d: %s", ipmiCommand, result.ExitCode, result.Stderr)
	}

	return &SetPowerStateResult{
		StateSet: true,
	}, nil
}

// isValidPowerState checks if the given state is a valid power state.
func isValidPowerState(state string) bool {
	for _, valid := range ValidPowerStates {
		if strings.EqualFold(state, valid) {
			return true
		}
	}
	return false
}

// mapStateToIPMICommand maps a power state to the corresponding ipmitool command.
func mapStateToIPMICommand(state string) string {
	switch strings.ToLower(state) {
	case "on":
		return "on"
	case "off", "forceoff":
		return "off"
	case "gracefulshutdown":
		return "soft"
	case "forcerestart":
		return "reset"
	default:
		return "status"
	}
}
