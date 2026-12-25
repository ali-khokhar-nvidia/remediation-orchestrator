// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// datacenter_name carries the tenant's configured datacenter, which is neither
// the tenant's identity nor unique across tenants. tenant is emitted alongside
// it so consumers can attribute a script metric to the tenant that recorded it.
func TestScriptMetricsEmitTenantAlongsideDatacenterName(t *testing.T) {
	tenantcontext.ConfigureMetricTenant("configured-default", "", "")
	t.Cleanup(func() { tenantcontext.ConfigureMetricTenant("", "", "") })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	m := NewModule(meterProvider, "test-datacenter", logger)
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenant.DefaultTenantUUID.String())
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenant.DefaultTenantID)

	if _, err := m.IncrementIntCounter(ctx, IncrementIntCounterArgs{
		CounterName:    "maestro_test_counter",
		IncrementValue: 1,
	}); err != nil {
		t.Fatalf("IncrementIntCounter() error = %v", err)
	}
	if _, err := m.RecordFloatHistogram(ctx, RecordFloatHistogramArgs{
		HistogramName:       "maestro_test_histogram",
		HistogramBoundaries: []float64{1},
		Value:               1,
	}); err != nil {
		t.Fatalf("RecordFloatHistogram() error = %v", err)
	}
	// The gauge writes a companion "<name>_last_updated_timestamp" series, so
	// both halves have to carry the label or the freshness join in the alerts
	// drops the tenant dimension.
	if _, err := m.SetIntGauge(ctx, SetIntGaugeArgs{
		GaugeName:  "maestro_test_gauge",
		GaugeValue: 1,
	}); err != nil {
		t.Fatalf("SetIntGauge() error = %v", err)
	}

	assertTenantAndDatacenter(t, collectMetricAttrs(t, reader), "configured-default", []string{
		"maestro_test_counter",
		"maestro_test_histogram",
		"maestro_test_gauge",
		"maestro_test_gauge" + telemetry.TimestampMetricSuffix,
	})
}

// A workflow reads the tenant from propagated workflow context values. That is a separate
// code path, so it is asserted separately.
func TestScriptMetricsEmitTenantFromWorkflow(t *testing.T) {
	tenantcontext.ConfigureMetricTenant("configured-default", "", "")
	t.Cleanup(func() { tenantcontext.ConfigureMetricTenant("", "", "") })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	m := NewModule(meterProvider, "test-datacenter", logger)

	// A histogram recorded by name needs a definition from Go. The counter and the gauge
	// have one only to keep their own description.
	if err := m.DefineIntCounter("maestro_workflow_counter", "counter used to assert label injection"); err != nil {
		t.Fatalf("DefineIntCounter() error = %v", err)
	}
	if err := m.DefineFloatHistogram("maestro_workflow_histogram", "histogram used to assert label injection", []float64{1}); err != nil {
		t.Fatalf("DefineFloatHistogram() error = %v", err)
	}
	if err := m.DefineIntGauge("maestro_workflow_gauge", "gauge used to assert label injection"); err != nil {
		t.Fatalf("DefineIntGauge() error = %v", err)
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	workflowFn := func(ctx workflow.Context) error {
		ctx = tenantcontext.WithTenantUUID(ctx, tenant.DefaultTenantUUID.String())
		ctx = tenantcontext.WithTenantID(ctx, tenant.DefaultTenantID)

		if _, err := m.IncrementIntCounterFromWorkflow(ctx, IncrementIntCounterArgs{
			CounterName:    "maestro_workflow_counter",
			IncrementValue: 1,
		}); err != nil {
			return err
		}
		if _, err := m.RecordFloatHistogramFromWorkflow(ctx, RecordFloatHistogramArgs{
			HistogramName: "maestro_workflow_histogram",
			Value:         1,
		}); err != nil {
			return err
		}
		_, err := m.SetIntGaugeFromWorkflow(ctx, SetIntGaugeArgs{
			GaugeName:  "maestro_workflow_gauge",
			GaugeValue: 1,
		})
		return err
	}

	env.ExecuteWorkflow(workflowFn)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	assertTenantAndDatacenter(t, collectMetricAttrs(t, reader), "configured-default", []string{
		"maestro_workflow_counter",
		"maestro_workflow_histogram",
		"maestro_workflow_gauge",
		"maestro_workflow_gauge" + telemetry.TimestampMetricSuffix,
	})
}

// collectMetricAttrs flushes the reader and returns the attribute set of each
// collected metric's first data point, keyed by metric name.
func collectMetricAttrs(t *testing.T, reader *sdkmetric.ManualReader) map[string]map[string]string {
	t.Helper()

	var resourceMetrics metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &resourceMetrics); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}

	seen := map[string]map[string]string{}
	for _, scopeMetrics := range resourceMetrics.ScopeMetrics {
		for _, collected := range scopeMetrics.Metrics {
			var points []attribute.Set
			switch data := collected.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					points = append(points, dp.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					points = append(points, dp.Attributes)
				}
			case metricdata.Gauge[int64]:
				for _, dp := range data.DataPoints {
					points = append(points, dp.Attributes)
				}
			case metricdata.Gauge[float64]:
				for _, dp := range data.DataPoints {
					points = append(points, dp.Attributes)
				}
			default:
				t.Fatalf("%s has unexpected data type %T", collected.Name, collected.Data)
			}
			if len(points) == 0 {
				t.Fatalf("%s collected no data points", collected.Name)
			}
			attrs := map[string]string{}
			for _, attr := range points[0].ToSlice() {
				attrs[string(attr.Key)] = attr.Value.AsString()
			}
			seen[collected.Name] = attrs
		}
	}
	return seen
}

func assertTenantAndDatacenter(t *testing.T, seen map[string]map[string]string, wantTenant string, names []string) {
	t.Helper()

	for _, name := range names {
		attrs, ok := seen[name]
		if !ok {
			t.Fatalf("metric %s not collected", name)
		}
		if got := attrs["tenant"]; got != wantTenant {
			t.Errorf("%s tenant = %q, want %q", name, got, wantTenant)
		}
		if got := attrs["datacenter_name"]; got != "test-datacenter" {
			t.Errorf("%s datacenter_name = %q, want %q", name, got, "test-datacenter")
		}
	}
}
