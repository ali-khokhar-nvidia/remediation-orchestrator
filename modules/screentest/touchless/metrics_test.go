// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the metrics wrapper
package touchless

import (
	"context"
	"testing"

	"github.com/neilotoole/slogt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type fakeMetrics struct {
	defined    map[string]string
	increments []metrics.IncrementIntCounterArgs
	err        error
}

func (f *fakeMetrics) DefineIntCounter(name, description string) error {
	if f.defined == nil {
		f.defined = map[string]string{}
	}
	f.defined[name] = description
	return nil
}

func (f *fakeMetrics) IncrementIntCounterFromWorkflow(_ workflow.Context, args metrics.IncrementIntCounterArgs) (*metrics.IncrementIntCounterResult, error) {
	if f.err != nil {
		return nil, f.err
	}
	f.increments = append(f.increments, args)
	return &metrics.IncrementIntCounterResult{Count: 1}, nil
}

func TestMetricsIncrement(t *testing.T) {
	fake := &fakeMetrics{}
	err := newCounterMetrics(fake).Increment(nil, "launches_total", map[string]string{"phase": "SNST"})
	if err != nil {
		t.Fatalf("Increment: %v", err)
	}
	if len(fake.increments) != 1 {
		t.Fatalf("increments = %d, want 1", len(fake.increments))
	}
	got := fake.increments[0]
	if got.CounterName != "launches_total" || got.IncrementValue != 1 || got.AttributeValues["phase"] != "SNST" {
		t.Errorf("increment = %+v, want the counter, one, and the labels", got)
	}
}

func TestMetricsIncrementPropagatesErrors(t *testing.T) {
	if err := newCounterMetrics(&fakeMetrics{err: errBoom}).Increment(nil, "x", nil); err == nil {
		t.Error("a metrics error was swallowed")
	}
}

func TestTouchless_CountersDeclaredOnMetricsModule(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	m := metrics.NewModule(worker.NewMockWorker(), mp, "test-dc", slogt.New(t))

	if err := declareTouchlessCounters(m); err != nil {
		t.Fatalf("declareTouchlessCounters: %v", err)
	}

	wantCounters := []string{
		"touchless_launches_performed",
		"touchless_records_written",
		"touchless_launches_refused",
		"touchless_launches_unknown",
		"touchless_node_transitions",
		"touchless_phase_ticks",
		"touchless_notification_sends_failed",
		"touchless_reconcile_actions",
		"touchless_reconcile_ticks",
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	cm := newCounterMetrics(m)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		for _, name := range wantCounters {
			if err := cm.Increment(ctx, name, map[string]string{"phase": "SNST"}); err != nil {
				return err
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	collected := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, metric := range sm.Metrics {
			collected[metric.Name] = metric
		}
	}
	for _, name := range wantCounters {
		got, ok := collected[name]
		if !ok {
			t.Errorf("counter %q was not emitted; missing native DefineIntCounter declaration", name)
			continue
		}
		if got.Description == "" {
			t.Errorf("counter %q has empty description", name)
		}
	}
}
