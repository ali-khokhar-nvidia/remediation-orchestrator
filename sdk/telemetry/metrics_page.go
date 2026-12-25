// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"log/slog"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// MetricsHandler serves the metrics of the default Prometheus registry. Scripts choose
// metric names, so one of them can clash with another metric, such as a gauge with the name
// of a counter. The page then shows the first one and logs an error for the other. That error
// has no name in it, but OpenTelemetry writes one with the name to stderr.
func MetricsHandler(logger *slog.Logger) http.Handler {
	return metricsHandler(prometheus.DefaultRegisterer, prometheus.DefaultGatherer, logger)
}

func metricsHandler(registerer prometheus.Registerer, gatherer prometheus.Gatherer, logger *slog.Logger) http.Handler {
	return promhttp.InstrumentMetricHandler(registerer, promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{
		ErrorHandling: promhttp.ContinueOnError,
		ErrorLog:      slog.NewLogLogger(logger.Handler(), slog.LevelError),
		Registry:      registerer,
	}))
}
