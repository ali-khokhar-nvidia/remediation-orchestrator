// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebius

import (
	"fmt"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"go.temporal.io/sdk/workflow"
)

func (nm *module) waitForMaintenanceEventFilter(ctx workflow.Context, args signalstore.SignalFilterArgs) (*signalstore.SignalFilterResult, error) {
	l := workflow.GetLogger(ctx)

	filtered := make([]signalstore.Signal, 0)

	maintenanceSet := make(map[string]any)

	// Call the activity to list instances
	instances, err := nm.listInstancesFn(ctx, listInstancesArgs{}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list instances: %w", err)
	}

	// Build a set of instance IDs that have maintenance events.
	for _, instance := range instances.Instances {
		if instance.Status.MaintenanceEventId == "" {
			continue
		}

		maintenanceSet[instance.Metadata.Id] = true
	}

	l.Debug("Listed Nebius instances", "count", len(instances.Instances))

	for _, signal := range args.Signals {
		instanceId, ok := signal.Metadata["instance_id"]
		if !ok {
			l.Warn("Signal does not have instance_id metadata", "signal", signal)
			continue
		}

		instanceIdStr, ok := instanceId.(string)
		if !ok {
			l.Warn("Signal instance_id metadata is not a string", "signal", signal)
			continue
		}

		// Are we inverting the logic, eg waiting for the instance to NOT be
		// in maintenance?
		inverted := false

		// Get the raw value of the invert flag.
		invert, ok := signal.Metadata["invert"]
		if !ok {
			l.Info("Signal does not have invert metadata, defaulting to NOT inverted", "signal", signal)
			inverted = false
		}

		// If the invert flag is present, check if it's a boolean.
		inverted, ok = invert.(bool)
		if !ok {
			l.Warn("Signal invert metadata is not a boolean, defaulting to NOT inverted", "signal", signal)
			inverted = false
		}

		_, exists := maintenanceSet[instanceIdStr]

		if inverted {
			// If inverted, we want to skip the signal if the instance is in maintenance.
			if exists {
				l.Debug("Skipping signal because instance is in maintenance set", "instance_id", instanceIdStr, "inverted", inverted)
				continue
			}
		} else {
			// If not inverted, we want to skip the signal if the instance is NOT in maintenance.
			if !exists {
				l.Debug("Skipping signal because instance is not in maintenance set", "instance_id", instanceIdStr)
				continue
			}
		}
		filtered = append(filtered, signal)
		l.Debug("Signal passed maintenance filter", "signal", signal, "inverted", inverted)
	}

	return &signalstore.SignalFilterResult{
		Filtered: filtered,
		Args:     nil,
	}, nil
}

func waitForMaintEvtStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Wait for a Nebius maintenance event on a specific instance.",
		[]scriptrt.Param{
			{Name: "instance_id", Doc: "The ID of the instance to wait for maintenance events on."},
			{Name: "invert", Doc: "If true, wait for the instance to NOT be in maintenance.", Default: false, Optional: true},
			{Name: "timeout", Doc: "The maximum time to wait for the maintenance event.", Optional: true, Default: "1h"},
		},
		[]scriptrt.Return{},
		func(wctx workflow.Context, instanceID string, invert bool, timeout string) error {
			dur, err := time.ParseDuration(timeout)
			if err != nil {
				return fmt.Errorf("invalid timeout duration: %w", err)
			}

			res, err := nm.sigstoreCreatePollerFn(
				wctx,
				signalstore.CreatePollerSignalArgs{
					Metadata: map[string]any{
						"instance_id": instanceID,
						"invert":      invert,
					},
				},
			).Get(wctx)
			if err != nil {
				return fmt.Errorf("failed to create poller for instance %s: %w", instanceID, err)
			}

			// Get the signal channel
			channel := workflow.GetSignalChannel(wctx, res.SignalName)

			// Wait for the signal or timeout.  This returns true if a signal
			// was received, false if timed out.
			ok2, _ := channel.ReceiveWithTimeout(wctx, dur, nil)
			if !ok2 {
				// Attempt to clean up the poller if we timed out.
				nm.sigstoreRemovePollerFn(wctx, signalstore.RemoveSignalArgs{
					SignalName: res.SignalName,
				}).Get(wctx)

				return fmt.Errorf("wait for maintenance event signal timed out for instance %s", instanceID)
			}

			_, err = nm.sigstoreRemovePollerFn(
				wctx,
				signalstore.RemoveSignalArgs{
					SignalName: res.SignalName,
				}).Get(wctx)
			if err != nil {
				return fmt.Errorf("failed to remove poller for instance %s: %w", instanceID, err)
			}

			return nil
		},
	)
}
