// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	otelprometheus "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/sdk/metric"
)

func TestMetricsPageWorksWithAClashingMetric(t *testing.T) {
	registry := prometheus.NewRegistry()
	exporter, err := otelprometheus.New(otelprometheus.WithRegisterer(registry))
	if err != nil {
		t.Fatal(err)
	}
	meter := metric.NewMeterProvider(metric.WithReader(exporter)).Meter("test")
	for _, name := range []string{"clash_total", "healthy_total"} {
		counter, counterErr := meter.Int64Counter(name)
		if counterErr != nil {
			t.Fatal(counterErr)
		}
		counter.Add(t.Context(), 1)
	}
	gauge, err := meter.Int64Gauge("clash_total")
	if err != nil {
		t.Fatal(err)
	}
	gauge.Record(t.Context(), 7)

	var logs bytes.Buffer
	page := httptest.NewRecorder()
	metricsHandler(registry, registry, slog.New(slog.NewTextHandler(&logs, nil))).
		ServeHTTP(page, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if page.Code != http.StatusOK || !strings.Contains(page.Body.String(), "\nhealthy_total{") || !strings.Contains(page.Body.String(), "\nclash_total{") {
		t.Errorf("status %d, page:\n%s", page.Code, page.Body)
	}
	if !strings.Contains(page.Body.String(), "\npromhttp_metric_handler_errors_total{") {
		t.Errorf("the page doesn't count its errors:\n%s", page.Body)
	}
	if !strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("the clash was not logged: %q", logs.String())
	}
}
