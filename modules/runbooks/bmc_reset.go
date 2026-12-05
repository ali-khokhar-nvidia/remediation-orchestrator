// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type BmcResetArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type BmcResetResult struct{}

func bmcResetImpl(ctx workflow.Context, m *Module, args *BmcResetArgs) (*BmcResetResult, error) {
	// Make a best effort to ensure the BMC account has the expected password and user. The node might
	// be offline though, so proceed even if it fails.
	_, _ = m.bmcPasswordResetImpl(ctx, m, &bmcPasswordResetArgs{
		config: args.config,
		nodeID: args.nodeID,
	})

	// Get the node hostname and control host IDs ready.
	if m.nodeRegistry == nil {
		return nil, fmt.Errorf("module does not have a nodeRegistry set")
	}
	nodeResult, err := m.nodeRegistry.GetNode(ctx, string(args.nodeID))
	if err != nil {
		return nil, fmt.Errorf("failed to get node from noderegistry: %w", err)
	}
	if nodeResult.Hostname == "" {
		return nil, fmt.Errorf("no hostname found for node ID %s", args.nodeID)
	}
	nodeHostname := NodeHostname(nodeResult.Hostname)

	controlHost, err := m.getControlHostImpl(ctx, m, &getControlHostArgs{
		config: args.config,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get control host: %w", err)
	}
	// "ipmitool mc reset cold"
	mcResetResult, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    []string{fmt.Sprintf("%s.%s", nodeHostname, args.config.BmcNetwork), args.config.BmcRedfishUser, "mc", "reset", "cold"},
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, err
	}
	if mcResetResult.ExitCode != 0 {
		return nil, fmt.Errorf("mc reset cold failed")
	}

	waitTime := args.config.GetBmcRecoveryWait()
	err = workflow.Sleep(ctx, waitTime)
	if err != nil {
		return nil, fmt.Errorf("failed to sleep after BMC reset: %w", err)
	}

	return &BmcResetResult{}, nil
}
