// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestMetricDocumentationWithoutSession(t *testing.T) {
	logger := slogt.New(t)
	m := NewModule(noop.NewMeterProvider(), "test", logger)
	runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
	module := runtime.StarModules()["metrics"]
	if module == nil {
		t.Fatal("metrics module missing from documentation")
	}
	for _, name := range []string{"define_int_gauge", "define_int_counter", "define_float_histogram"} {
		if _, ok := module.Functions[name]; !ok {
			t.Errorf("metric declaration %q missing from documentation", name)
		}
	}
}

func TestMetadataValidationChecksMetricArguments(t *testing.T) {
	for _, script := range []string{
		`metrics.define_int_gauge("gauge")`,
		`metrics.define_int_counter("counter")`,
		`metrics.define_float_histogram("histogram", "description")`,
	} {
		t.Run(script, func(t *testing.T) {
			logger := slogt.New(t)
			m := NewModule(noop.NewMeterProvider(), "test", logger)
			runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "invalid.star", Contents: script}, scriptrt.WithMetadataValidationSession())
			if err == nil || strings.Contains(err.Error(), "not allowed while collecting script metadata") {
				t.Fatalf("expected argument validation, got %v", err)
			}
		})
	}
}

func TestMetadataValidationStillRejectsMetricWrites(t *testing.T) {
	for _, script := range []string{
		`metrics.set_int_gauge("gauge", 1)`,
		`metrics.increment_int_counter("counter", 1)`,
		`metrics.record_float_histogram("histogram", 1)`,
		`metrics.record_histogram("histogram", 1, [1])`,
	} {
		t.Run(script, func(t *testing.T) {
			logger := slogt.New(t)
			m := NewModule(noop.NewMeterProvider(), "test", logger)
			runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "write.star", Contents: script}, scriptrt.WithMetadataValidationSession())
			if err == nil || !strings.Contains(err.Error(), "not allowed while collecting script metadata") {
				t.Fatalf("expected metric write to be blocked, got %v", err)
			}
		})
	}
}
