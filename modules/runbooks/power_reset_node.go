// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"

	"go.temporal.io/sdk/workflow"
)

type PowerResetNodeArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type PowerResetNodeResult struct {
	Success bool
}

func powerResetNode(ctx workflow.Context, runbookModule *Module, args *PowerResetNodeArgs) (*PowerResetNodeResult, error) {
	wfVersion := workflow.GetVersion(ctx, "power_ops_feature_flag", workflow.DefaultVersion, 1)
	if wfVersion == 1 {
		err := runbookModule.featureFlags.PollUntilFlagDisabled(ctx, featureflags.NoPowerOpsFlag)
		if err != nil {
			return nil, fmt.Errorf("failed to check if no power ops flag is disabled: %w", err)
		}
	}

	// Get BMC credentials from config
	redfishUser := args.config.BmcRedfishUser
	bmcNetwork := args.config.BmcNetwork

	if runbookModule.nodeRegistry == nil {
		return nil, fmt.Errorf("node registry is not set")
	}
	node, err := runbookModule.nodeRegistry.GetNode(ctx, string(args.nodeID))
	if err != nil {
		return nil, fmt.Errorf("failed to get node: %w", err)
	}
	hostname := node.Hostname

	controlHost, err := runbookModule.getControlHostImpl(ctx, runbookModule, &getControlHostArgs{
		config: args.config,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get control host: %w", err)
	}

	// Make a best effort to reset the BMC password. The node might be offline, so proceed even if it fails.
	_, _ = runbookModule.bmcPasswordResetImpl(ctx, runbookModule, &bmcPasswordResetArgs{
		nodeID: args.nodeID,
		config: args.config,
	})

	rebootIssuedAt := workflow.Now(ctx)

	// Execute power reset command
	result, err := runbookModule.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    []string{fmt.Sprintf("%s.%s", hostname, bmcNetwork), redfishUser, "chassis", "power", "reset"},
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute power reset command: %w", err)
	}
	if result.ExitCode != 0 {
		return nil, fmt.Errorf("chassis power reset failed with exit code %d INFRA_IPMI", result.ExitCode)
	}

	// Wait to allow the node to start rebooting
	err = workflow.Sleep(ctx, args.config.GetBmcOperationWait())
	if err != nil {
		return nil, fmt.Errorf("failed to wait for reboot: %w", err)
	}

	// Poll for reboot completion
	pollResult, err := pollReboot(ctx, runbookModule, &PollRebootArgs{
		config:         args.config,
		NodeID:         args.nodeID,
		rebootIssuedAt: rebootIssuedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to poll for reboot: %w", err)
	}

	return &PowerResetNodeResult{
		Success: pollResult.RebootConfirmed,
	}, nil
}
