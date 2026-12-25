// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// starlarkHistogramBounds text-parses the bucket list out of a
// metrics.record_histogram call. Executing the Starlark would need the
// full script runtime.
func starlarkHistogramBounds(t *testing.T, template, metricName string) []float64 {
	t.Helper()
	call := regexp.MustCompile(
		`metrics\.record_histogram\(\s*"` + regexp.QuoteMeta(metricName) + `"\s*,[^\[]*boundaries = \[([^\]]*)\]`,
	)
	m := call.FindStringSubmatch(template)
	if m == nil {
		t.Fatalf("no record_histogram call for %q in duration_histograms.star", metricName)
	}

	var bounds []float64
	for _, field := range strings.Split(m[1], ",") {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		v, err := strconv.ParseFloat(field, 64)
		if err != nil {
			t.Fatalf("bucket %q for %q is not a number: %v", field, metricName, err)
		}
		bounds = append(bounds, v)
	}
	if len(bounds) == 0 {
		t.Fatalf("no buckets parsed for %q", metricName)
	}
	return bounds
}

// goHistogramBounds reads boundaries off the registered instruments rather than
// a restated constant, so the comparison sees what the SDK actually exports.
func goHistogramBounds(t *testing.T) map[string][]float64 {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	m, err := initMetrics(provider.Meter("test"), "test-datacenter")
	if err != nil {
		t.Fatalf("initMetrics() failed: %v", err)
	}

	// A histogram with no observations exports no data point to read bounds from.
	m.recordPhaseDuration("SNST", "example_screen_test.star", "screen_test_single_node", 1, "completed")
	m.recordTotalDuration("example_screen_test.star", "screen_test_single_node", 1, "completed")

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}

	bounds := map[string][]float64{}
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			h, ok := md.Data.(metricdata.Histogram[float64])
			if !ok || len(h.DataPoints) == 0 {
				continue
			}
			bounds[md.Name] = h.DataPoints[0].Bounds
		}
	}
	return bounds
}

// TestHistogramBucketParity pins the Go bucket boundaries to the Starlark ones.
// Both sides emit the same metric names, so differing boundaries make a
// dashboard that sums across phases return a wrong quantile instead of failing.
func TestHistogramBucketParity(t *testing.T) {
	template := readWorkflowTemplate(t, durationHistogramsPath)
	goBounds := goHistogramBounds(t)

	for _, name := range []string{
		MetricScreenTestPhaseDurationSeconds,
		MetricScreenTestTotalDurationSeconds,
	} {
		t.Run(name, func(t *testing.T) {
			got, ok := goBounds[name]
			if !ok {
				t.Fatalf("go instrument %q exported no histogram data point", name)
			}
			want := starlarkHistogramBounds(t, template, name)
			if !slices.Equal(got, want) {
				t.Errorf("bucket boundaries differ:\n  go:       %v\n  starlark: %v", got, want)
			}
		})
	}
}
