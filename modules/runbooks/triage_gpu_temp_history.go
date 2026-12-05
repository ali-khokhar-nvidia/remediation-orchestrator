// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type TriageGpuTempHistoryArgs struct {
	config *ClusterConfig
	nodeID NodeID
}

type TriageGpuTempHistoryResult struct {
	Success bool
}

func triageGpuTempHistoryProdRunbook(ctx workflow.Context, m *Module, args *TriageGpuTempHistoryArgs) (*TriageGpuTempHistoryResult, error) {
	if args.config == nil {
		return nil, fmt.Errorf("config cannot be nil")
	}
	if args.nodeID == "" {
		return nil, fmt.Errorf("nodeId cannot be empty")
	}

	// Perform BMC password reset
	_, err := m.bmcPasswordResetImpl(ctx, m, &bmcPasswordResetArgs{
		config: args.config,
		nodeID: args.nodeID,
	})
	if err != nil {
		return nil, fmt.Errorf("BMC password reset failed: %w", err)
	}

	// Get the node hostname and control host for clearing SEL log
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

	// Clear SEL log using ipmitool
	clearSELResult, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  controlHost.node.DatacenterNodeID,
		Command: ipmitoolCommand,
		Args:    []string{fmt.Sprintf("%s.%s", nodeHostname, args.config.BmcNetwork), args.config.BmcRedfishUser, "sel", "clear"},
		Environment: map[string]string{
			"REDFISH_PASSWORD": "{secret:RUNBOOKS_REDFISH_PASSWORD}",
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute ipmitool sel clear command: %w", err)
	}
	if clearSELResult.ExitCode != 0 {
		return nil, fmt.Errorf("ipmitool sel clear failed with exit code %d", clearSELResult.ExitCode)
	}

	// Run health check
	healthCheckResult, err := m.healthCheckImpl(ctx, m, &HealthCheckArgs{
		config: args.config,
		nodeID: args.nodeID,
	})
	if err != nil {
		return nil, fmt.Errorf("health check failed with error: %w", err)
	}

	result := &TriageGpuTempHistoryResult{
		Success: false,
	}

	// Check if health check passed
	if healthCheckResult != nil && healthCheckResult.Results != nil && healthCheckResult.Results.Result == "PASS" {
		result.Success = true
	}
	// Note: The Shoreline runbook sets a message about RMA required if HC fails,
	// but in Remediation Orchestrator this would be handled by the caller based on the Success flag

	return result, nil
}
