// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type bmcPasswordResetArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type bmcPasswordResetResult struct{}

func bmcPasswordResetProdRunbook(ctx workflow.Context, m *Module, args *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
	userResult, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: `run() { sudo ipmitool -L OPERATOR user list 1 | awk '{print $1 " " $2}' | grep "$1" | awk '{print $1}'; }; run`,
		Args:    []string{args.config.BmcRedfishUser},
	})
	if err != nil {
		return nil, fmt.Errorf("executing ipmitool command: %w", err)
	}

	bmcUserNum := strings.TrimSpace(userResult.Stdout)
	if bmcUserNum == "" {
		return nil, fmt.Errorf("PW Reset: Failed to read BMC account user ID")
	}

	reset, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: `run() { sudo ipmitool -L OPERATOR user set password "$1" $REDFISH_PASSWORD; }; run`,
		Args:    []string{bmcUserNum},
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, fmt.Errorf("executing ipmitool command: %w", err)
	}
	if reset.ExitCode != 0 {
		return nil, fmt.Errorf("PW Reset: Failed to set BMC account password")
	}

	enable, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  string(args.nodeID),
		Command: "sudo",
		Args:    []string{"ipmitool", "-L", "OPERATOR", "user", "enable", bmcUserNum},
	})
	if err != nil {
		return nil, fmt.Errorf("executing ipmitool command: %w", err)
	}
	if enable.ExitCode != 0 {
		return nil, fmt.Errorf("PW Reset: Failed to enable BMC account")
	}

	return &bmcPasswordResetResult{}, nil
}
