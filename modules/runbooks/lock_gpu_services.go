// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type lockGPUServicesArgs struct {
	nodeID   NodeID
	services []string
}

type lockGPUServicesResult struct {
	lockedServices []string
}

// lockGPUServicesImpl attempts to stop, disable, and mask the given services.
// It will retry up to 3 times for each service if the operation fails.
// Returns a list of successfully locked services and any error that occurred.
func lockGPUServicesImpl(ctx workflow.Context, m *Module, args *lockGPUServicesArgs) (*lockGPUServicesResult, error) {
	var lockedServices []string

	// Check which services are loaded
	var runningServices []string
	for _, service := range args.services {
		_, err := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  string(args.nodeID),
			Command: `run() { systemctl | grep loaded | grep "$1"; }; run`,
			Args:    []string{service},
		})
		if err != nil {
			// If grep doesn't find a match, it returns error code 1, which is expected
			if strings.Contains(err.Error(), "exit status 1") {
				continue
			}
			return nil, fmt.Errorf("failed to check service %s status on node %s: %w", service, args.nodeID, err)
		}

		// If we get here, the service was found
		runningServices = append(runningServices, service)
	}

	// Lock each running service
	for _, service := range runningServices {
		var locked bool
		for i := 1; i <= 3; i++ {
			// Check if the service is running
			_, stopErr := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
				NodeID:  string(args.nodeID),
				Command: "sudo",
				Args:    []string{"systemctl", "stop", service},
			})
			if stopErr != nil {
				if err := workflow.Sleep(ctx, time.Duration(i)*time.Second); err != nil {
					return nil, fmt.Errorf("failed to wait between service stop attempts for %s on node %s: %w", service, args.nodeID, err)
				}
				continue
			}

			// Disable the service
			_, disableErr := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
				NodeID:  string(args.nodeID),
				Command: "sudo",
				Args:    []string{"systemctl", "disable", service},
			})
			if disableErr != nil {
				if err := workflow.Sleep(ctx, time.Duration(i)*time.Second); err != nil {
					return nil, fmt.Errorf("failed to wait between service disable attempts for %s on node %s: %w", service, args.nodeID, err)
				}
				continue
			}

			// Mask the service
			_, maskErr := m.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
				NodeID:  string(args.nodeID),
				Command: "sudo",
				Args:    []string{"systemctl", "mask", service},
			})
			if maskErr != nil {
				if err := workflow.Sleep(ctx, time.Duration(i)*time.Second); err != nil {
					return nil, fmt.Errorf("failed to wait between service mask attempts for %s on node %s: %w", service, args.nodeID, err)
				}
				continue
			}

			locked = true
			lockedServices = append(lockedServices, service)
			break
		}

		if !locked {
			return nil, fmt.Errorf("failed to lock service %s on node %s after 3 attempts (stop/disable/mask operations failed)", service, args.nodeID)
		}
	}

	return &lockGPUServicesResult{
		lockedServices: lockedServices,
	}, nil
}
