// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestMetricDocumentationWithoutSession(t *testing.T) {
	logger := slogt.New(t)
	m := NewModule(worker.NewMockWorker(), noop.NewMeterProvider(), "test", logger)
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
			runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "definitions.star", Contents: `
metrics.define_int_gauge("existing", "validation description")
metrics.define_int_gauge("gauge", "validation description")
metrics.define_int_counter("counter", "validation description")
metrics.define_float_histogram("histogram", "validation description", [1, 2])
`}, option)
			if err != nil {
				t.Fatalf("validate definitions: %v", err)
			}
			if len(m.defs.intGauges) != 1 || m.defs.intGauges["existing"].description != "live description" ||
				len(m.defs.intCounters) != 0 || len(m.defs.floatHistograms) != 0 {
				t.Fatal("validation changed the live metric definitions")
			}
			if len(m.intGauges) != 0 || len(m.intCounters) != 0 || len(m.floatHistograms) != 0 {
				t.Fatal("validation registered telemetry instruments")
			}

			// A subsequent active session must not inherit definitions declared during validation.
			activeSession, err := runtime.LoadScript(&scriptrt.Script{Name: "active.star", Contents: `
metrics.define_int_gauge("active_gauge", "active description")
metrics.define_int_counter("active_counter", "active description")
metrics.define_float_histogram("active_histogram", "active description", [3, 4])
`})
			if err != nil {
				t.Fatalf("load active definitions: %v", err)
			}
			activeDefs := m.starlarkDefinitions(activeSession)
			if _, ok := activeDefs.lookupIntGauge("gauge"); ok {
				t.Fatal("validation gauge leaked into subsequent active session")
			}
			if _, ok := activeDefs.lookupIntCounter("counter"); ok {
				t.Fatal("validation counter leaked into subsequent active session")
			}
			if _, ok := activeDefs.lookupFloatHistogram("histogram"); ok {
				t.Fatal("validation histogram leaked into subsequent active session")
			}
			if len(m.defs.intGauges) != 1 || m.defs.intGauges["existing"].description != "live description" ||
				len(m.defs.intCounters) != 0 || len(m.defs.floatHistograms) != 0 {
				t.Fatal("active Starlark load mutated Go-module metric definitions")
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
	} {
		t.Run(script, func(t *testing.T) {
			logger := slogt.New(t)
			m := NewModule(worker.NewMockWorker(), noop.NewMeterProvider(), "test", logger)
			runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "write.star", Contents: script}, scriptrt.WithMetadataValidationSession())
			if err == nil || !strings.Contains(err.Error(), "not allowed while collecting script metadata") {
				t.Fatalf("expected metric write to be blocked, got %v", err)
			}
		})
	}
}
