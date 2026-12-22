// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func newTestRuntime(t *testing.T, logger *slog.Logger, modules *scriptrt.Modules) *scriptrt.Runtime {
	t.Helper()
	rt, err := scriptrt.NewRuntimeWithModules(logger, modules)
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

func TestMetricDocumentationWithoutSession(t *testing.T) {
	logger := slogt.New(t)
	m := NewModule(worker.NewMockWorker(), noop.NewMeterProvider(), "test", logger)
	runtime := newTestRuntime(t, logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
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

func TestValidationMetricDefinitionsLeaveLiveModuleUnchanged(t *testing.T) {
	for name, option := range map[string]scriptrt.SessionOption{
		"metadata": scriptrt.WithMetadataValidationSession(),
		"legacy":   scriptrt.WithValidationSession(),
	} {
		t.Run(name, func(t *testing.T) {
			logger := slogt.New(t)
			m := NewModule(worker.NewMockWorker(), noop.NewMeterProvider(), "test", logger)
			if err := m.DefineIntGauge("existing", "live description"); err != nil {
				t.Fatal(err)
			}
			runtime := newTestRuntime(t, logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "definitions.star", Contents: `
metrics.define_int_gauge("existing", "validation description")
metrics.define_int_gauge("gauge", "validation description")
metrics.define_int_counter("counter", "validation description")
metrics.define_float_histogram("histogram", "validation description", [1, 2])
`}, option)
			if err != nil {
				t.Fatalf("validate definitions: %v", err)
			}
			if len(m.definedIntGauges) != 1 || m.definedIntGauges["existing"].description != "live description" ||
				len(m.definedIntCounters) != 0 || len(m.definedFloatHistograms) != 0 {
				t.Fatal("validation changed the live metric definitions")
			}
			if len(m.intGauges) != 0 || len(m.intCounters) != 0 || len(m.floatHistograms) != 0 {
				t.Fatal("validation registered telemetry instruments")
			}

			_, err = runtime.LoadScript(&scriptrt.Script{Name: "active.star", Contents: `
metrics.define_int_gauge("gauge", "active description")
metrics.define_int_counter("counter", "active description")
metrics.define_float_histogram("histogram", "active description", [3, 4])
`})
			if err != nil {
				t.Fatalf("load active definitions: %v", err)
			}
			if m.definedIntGauges["gauge"].description != "active description" ||
				m.definedIntCounters["counter"].description != "active description" ||
				m.definedFloatHistograms["histogram"].description != "active description" {
				t.Fatal("active definitions were replaced by validation state")
			}
		})
	}
}

func TestMetadataValidationChecksMetricArguments(t *testing.T) {
	for _, script := range []string{
		`metrics.define_int_gauge("gauge")`,
		`metrics.define_int_counter("counter")`,
		`metrics.define_float_histogram("histogram", "description", [])`,
	} {
		t.Run(script, func(t *testing.T) {
			logger := slogt.New(t)
			m := NewModule(worker.NewMockWorker(), noop.NewMeterProvider(), "test", logger)
			runtime := newTestRuntime(t, logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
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
	} {
		t.Run(script, func(t *testing.T) {
			logger := slogt.New(t)
			m := NewModule(worker.NewMockWorker(), noop.NewMeterProvider(), "test", logger)
			runtime := newTestRuntime(t, logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "write.star", Contents: script}, scriptrt.WithMetadataValidationSession())
			if err == nil || !strings.Contains(err.Error(), "not allowed while collecting script metadata") {
				t.Fatalf("expected metric write to be blocked, got %v", err)
			}
		})
	}
}
