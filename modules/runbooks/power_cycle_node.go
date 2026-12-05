// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
)

type PowerCycleNodeArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type PowerCycleNodeResult struct {
	Success bool
}

func powerCycleNodeImpl(ctx workflow.Context, m *Module, args *PowerCycleNodeArgs) (*PowerCycleNodeResult, error) {
	wfVersion := workflow.GetVersion(ctx, "power_ops_feature_flag", workflow.DefaultVersion, 1)
	if wfVersion == 1 {
		err := m.featureFlags.PollUntilFlagDisabled(ctx, featureflags.NoPowerOpsFlag)
		if err != nil {
			return nil, fmt.Errorf("failed to check if no power ops flag is disabled: %w", err)
		}
	}

	// Reset the BMC to ensure the node is in a known state.
	_, err := bmcResetImpl(ctx, m, &BmcResetArgs{
		config: args.config,
		nodeID: args.nodeID,
	})
	if err != nil {
		return nil, err
	}

	// Get the node hostname and control host IDs ready.
	if m.nodeRegistry == nil {
		return nil, fmt.Errorf("module does not have a nodeRegistry set")
	}
	nodeResult, err := m.nodeRegistry.GetNode(ctx, string(args.nodeID))
	if err != nil {
		return nil, fmt.Errorf("failed to get node from noderegistry: %w", err)
	}
	nodeHostname := NodeHostname(nodeResult.Hostname)

	controlHost, err := m.getControlHostImpl(ctx, m, &getControlHostArgs{config: args.config})
	if err != nil {
		return nil, fmt.Errorf("failed to get control host: %w", err)
	}

	// Power cycle the node using ipmitool.
	baseIpmitoolArgs := []string{fmt.Sprintf("%s.%s", nodeHostname, args.config.BmcNetwork), args.config.BmcRedfishUser}

	rebootIssuedAt := workflow.Now(ctx)

	// Wait before powering off the node.
	workflow.Sleep(ctx, args.config.GetBmcOperationWait())

	// "chassis power off"
	powerOffResult, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    append(baseIpmitoolArgs, "chassis", "power", "off"),
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, err
	}
	if powerOffResult.ExitCode != 0 {
		return nil, fmt.Errorf("chassis power off failed")
	}

	// Wait before powering on the node.
	workflow.Sleep(ctx, args.config.GetBmcOperationWait())

	// "chassis power on"
	powerOnResult, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    append(baseIpmitoolArgs, "chassis", "power", "on"),
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, err
	}
	if powerOnResult.ExitCode != 0 {
		return nil, fmt.Errorf("chassis power on failed")
	}

	// Now wait for the node to come back online.
	pollResult, err := pollReboot(ctx, m, &PollRebootArgs{
		config:         args.config,
		NodeID:         args.nodeID,
		rebootIssuedAt: rebootIssuedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to poll for reboot: %w", err)
	}

	return &PowerCycleNodeResult{
		Success: pollResult.RebootConfirmed,
	}, nil
}
