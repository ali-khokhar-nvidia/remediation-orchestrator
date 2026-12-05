// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// VerifyBmcOfflineArgs contains the arguments for verifying BMC is offline.
type VerifyBmcOfflineArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

// VerifyBmcOfflineResult contains the result of the BMC offline verification.
type VerifyBmcOfflineResult struct {
	// Offline indicates whether the BMC is confirmed offline (not responding)
	Offline bool
}

func (r *VerifyBmcOfflineResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"offline": scriptrt.MakeStarValue("Whether the BMC is confirmed offline.", r.Offline),
	}
}

// VerifyBmcOnlineArgs contains the arguments for verifying BMC is online.
type VerifyBmcOnlineArgs struct {
	config       *ClusterConfig
	nodeID       NodeID
	pollInterval time.Duration // Time between polling attempts (default 10s)
	maxAttempts  int           // Maximum number of polling attempts (default 30)
}

// VerifyBmcOnlineResult contains the result of the BMC online verification.
type VerifyBmcOnlineResult struct {
	// Online indicates whether the BMC is confirmed online (responding)
	Online bool
}

func (r *VerifyBmcOnlineResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"online": scriptrt.MakeStarValue("Whether the BMC is confirmed online.", r.Online),
	}
}

// verifyBmcOfflineImpl checks that the BMC is NOT responding, confirming a reset was initiated.
// This is useful to verify that a BMC reset actually took effect.
func verifyBmcOfflineImpl(ctx workflow.Context, m *Module, args *VerifyBmcOfflineArgs) (*VerifyBmcOfflineResult, error) {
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

	// Try to query BMC info - we WANT this to fail (indicating BMC is resetting)
	result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    []string{fmt.Sprintf("%s.%s", hostname, args.config.BmcNetwork), args.config.BmcRedfishUser, "bmc", "info"},
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})

	// If the command fails or returns non-zero, the BMC is offline (success for this function)
	if err != nil || result == nil || result.ExitCode != 0 {
		return &VerifyBmcOfflineResult{
			Offline: true,
		}, nil
	}

	// If the command succeeds, the BMC is still responding (not yet offline)
	return &VerifyBmcOfflineResult{
		Offline: false,
	}, nil
}

// verifyBmcOnlineImpl polls until the BMC is responding, confirming it's back online after a reset.
func verifyBmcOnlineImpl(ctx workflow.Context, m *Module, args *VerifyBmcOnlineArgs) (*VerifyBmcOnlineResult, error) {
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

	// Set defaults
	pollInterval := args.pollInterval
	if pollInterval == 0 {
		pollInterval = 10 * time.Second
	}

	maxAttempts := args.maxAttempts
	if maxAttempts == 0 {
		maxAttempts = 30 // 5 minutes with 10s interval
	}

	// Poll until BMC is responding
	for attempt := 0; attempt < maxAttempts; attempt++ {
		result, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  controlHost.node.DatacenterNodeID,
			Command: ipmitoolCommand,
			Args:    []string{fmt.Sprintf("%s.%s", hostname, args.config.BmcNetwork), args.config.BmcRedfishUser, "bmc", "info"},
			Environment: map[string]string{
				"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
			},
		})

		// If command succeeds, BMC is online
		if err == nil && result != nil && result.ExitCode == 0 {
			return &VerifyBmcOnlineResult{
				Online: true,
			}, nil
		}

		// Wait before next attempt
		if err := workflow.Sleep(ctx, pollInterval); err != nil {
			return nil, fmt.Errorf("failed to sleep during BMC online poll: %w", err)
		}
	}

	// BMC never came back online
	return &VerifyBmcOnlineResult{
		Online: false,
	}, nil
}
