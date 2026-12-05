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

// GetPostCodeArgs contains the arguments for getting BIOS POST code.
type GetPostCodeArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

// GetPostCodeResult contains the result of the POST code query.
type GetPostCodeResult struct {
	// PostCode is the current BIOS POST code (e.g., "e3" indicates OS is loading)
	PostCode string
}

func (r *GetPostCodeResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"post_code": scriptrt.MakeStarValue("The current BIOS POST code.", r.PostCode),
	}
}

// Common POST codes and their meanings:
// - "e3" or "E3": OS is loading / boot complete
// - "a0" or "A0": System is in S0 state (fully operational)
// - Various other codes indicate different boot stages

// getPosCodeImpl queries the BIOS POST code via IPMI raw command.
// The POST code helps diagnose boot issues - "e3" indicates the OS is loading.
func getPostCodeImpl(ctx workflow.Context, m *Module, args *GetPostCodeArgs) (*GetPostCodeResult, error) {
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

	// Query POST code via ipmitool raw command
	// This uses the Supermicro OEM command for POST code
	// NetFn 0x30, Cmd 0x9a for Supermicro systems
	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    []string{fmt.Sprintf("%s.%s", hostname, args.config.BmcNetwork), args.config.BmcRedfishUser, "raw", "0x30", "0x9a"},
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute POST code query: %w", err)
	}
	if result == nil {
		return nil, fmt.Errorf("POST code query returned nil result")
	}

	if result.ExitCode != 0 {
		return nil, fmt.Errorf("POST code query failed with exit code %d: %s", result.ExitCode, result.Stderr)
	}

	// Parse the POST code from the output
	// The output is typically a hex value like " e3" or "e3"
	postCode := strings.TrimSpace(result.Stdout)
	postCode = strings.ToLower(postCode)

	return &GetPostCodeResult{
		PostCode: postCode,
	}, nil
}
