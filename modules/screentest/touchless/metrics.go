// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The metrics wrapper: pipeline counters through the metrics module
package touchless

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
)

// metricsModule is the slice of the metrics module the wrapper performs
// against
type metricsModule interface {
	DefineIntCounter(name, description string) error
	IncrementIntCounterFromWorkflow(ctx workflow.Context, args metrics.IncrementIntCounterArgs) (*metrics.IncrementIntCounterResult, error)
}

var touchlessCounterDefs = []struct {
	name        string
	description string
}{
	{name: "touchless_launches_performed", description: "Number of screen test launches performed by the touchless pipeline."},
	{name: "touchless_records_written", description: "Number of pipeline run records written by the touchless pipeline."},
	{name: "touchless_launches_refused", description: "Number of screen test launches refused by the touchless pipeline."},
	{name: "touchless_launches_unknown", description: "Number of screen test launches with an unknown outcome in the touchless pipeline."},
	{name: "touchless_node_transitions", description: "Number of node state transitions recorded by the touchless pipeline."},
	{name: "touchless_phase_ticks", description: "Number of phase ticks completed by the touchless pipeline."},
	{name: "touchless_notification_sends_failed", description: "Number of notification sends that failed in the touchless pipeline."},
	{name: "touchless_reconcile_actions", description: "Number of reconciliation actions performed by the touchless pipeline."},
	{name: "touchless_reconcile_ticks", description: "Number of reconciliation ticks completed by the touchless pipeline."},
}

func declareTouchlessCounters(module metricsModule) error {
	if module == nil {
		return nil
	}
	for _, def := range touchlessCounterDefs {
		if err := module.DefineIntCounter(def.name, def.description); err != nil {
			return fmt.Errorf("define touchless counter %q: %w", def.name, err)
		}
	}
	return nil
}

// counterMetrics implements MetricsCapability over the metrics module
type counterMetrics struct {
	metrics metricsModule
}

var _ MetricsCapability = (*counterMetrics)(nil)

func newCounterMetrics(module metricsModule) *counterMetrics {
	return &counterMetrics{metrics: module}
}

func (c *counterMetrics) Increment(ctx workflow.Context, name string, labels map[string]string) error {
	if _, err := c.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
		CounterName:     name,
		IncrementValue:  1,
		AttributeValues: labels,
	}); err != nil {
		return fmt.Errorf("increment %s: %w", name, err)
	}
	return nil
}
