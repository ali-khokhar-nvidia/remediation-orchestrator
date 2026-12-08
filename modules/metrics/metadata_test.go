// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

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
			if len(m.definedIntGauges) != 1 || m.definedIntGauges["existing"].description != "live description" ||
				len(m.definedIntCounters) != 0 || len(m.definedFloatHistograms) != 0 {
				t.Fatal("validation changed the live metric definitions")
			}
			if len(m.registry.instruments) != 0 {
				t.Fatal("validation registered telemetry instruments")
			}

			// Even non-validation Starlark sessions keep their define_* declarations
			// scoped to the root session and leave Go-native m.defined* untouched.
			_, err = runtime.LoadScript(&scriptrt.Script{Name: "active.star", Contents: `
metrics.define_int_gauge("gauge", "active description")
metrics.define_int_counter("counter", "active description")
metrics.define_float_histogram("histogram", "active description", [3, 4])
`})
			if err != nil {
				t.Fatalf("load active definitions: %v", err)
			}
			if len(m.definedIntGauges) != 1 || m.definedIntGauges["existing"].description != "live description" ||
				len(m.definedIntCounters) != 0 || len(m.definedFloatHistograms) != 0 {
				t.Fatal("Starlark active definitions mutated Go-native module definitions")
			}
		})
	}
}

func TestMetadataValidationChecksMetricArguments(t *testing.T) {
	for _, script := range []string{
		`metrics.define_int_gauge("gauge")`,
		`metrics.define_int_counter("counter")`,
		`metrics.define_float_histogram("histogram", "description", [])`,
		`metrics.define_float_histogram("histogram", "description", [2, 1])`,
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

func TestMetrics_SessionScopedIsolation(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	m := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	scriptA := &scriptrt.Script{
		Name: "session_a.star",
		Contents: `
metrics.define_int_counter("only_in_a", "declared in session A")

def run_a():
    return metrics.increment_int_counter("only_in_a", 1)
`,
	}
	scriptB := &scriptrt.Script{
		Name: "session_b.star",
		Contents: `
def run_b():
    return metrics.increment_int_counter("only_in_a", 1)
`,
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		sA, err := rt.LoadScript(scriptA, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		sB, err := rt.LoadScript(scriptB, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}

		// Session B cannot see Session A's Starlark declaration: on bypass path it
		// skips emission without establishing an OTel instrument.
		fnB, err := sB.GetGlobal("run_b")
		if err != nil {
			return err
		}
		if _, err = sB.Execute(fnB, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx)); err != nil {
			return err
		}

		var rm metricdata.ResourceMetrics
		if err = reader.Collect(context.Background(), &rm); err != nil {
			return err
		}
		if len(rm.ScopeMetrics) != 0 {
			t.Fatalf("session B emitted session A's metric: %+v", rm.ScopeMetrics)
		}

		// Session A can emit its own declared metric.
		fnA, err := sA.GetGlobal("run_a")
		if err != nil {
			return err
		}
		if _, err = sA.Execute(fnA, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx)); err != nil {
			return err
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	if len(m.definedIntCounters) != 0 {
		t.Fatalf("Starlark session mutated Go-native m.definedIntCounters: %+v", m.definedIntCounters)
	}

	// REPL sessions also leave m.defined* untouched.
	repl := scriptrt.NewREPLSession(rt, nil)
	if _, _, err := repl.Execute(`metrics.define_int_counter("repl_only", "from repl")`); err != nil {
		t.Fatalf("REPL Execute error = %v", err)
	}
	if len(m.definedIntCounters) != 0 {
		t.Fatalf("REPL mutated Go-native m.definedIntCounters: %+v", m.definedIntCounters)
	}

	collected := collectMetricsByName(t, reader)
	if _, ok := collected["only_in_a"]; !ok {
		t.Fatal("expected session A metric only_in_a to be collected")
	}
}

func TestMetrics_LoadedDepSharesRootSessionScope(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	m := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	depA := &scriptrt.Script{
		Name: "dep_a.star",
		Contents: `
metrics.define_int_counter("dep_counter", "defined in dep A")

def emit_from_dep_a():
    return metrics.increment_int_counter("root_counter", 1)
`,
	}
	depB := &scriptrt.Script{
		Name: "dep_b.star",
		Contents: `
def emit_dep_a_from_sibling():
    return metrics.increment_int_counter("dep_counter", 1)
`,
	}
	rootScript := &scriptrt.Script{
		Name: "root.star",
		Contents: `
load("dep_a.star", "emit_from_dep_a")
load("dep_b.star", "emit_dep_a_from_sibling")

metrics.define_int_counter("root_counter", "defined in root")

def run():
    metrics.increment_int_counter("dep_counter", 1)
    emit_dep_a_from_sibling()
    emit_from_dep_a()
`,
	}
	otherScript := &scriptrt.Script{
		Name: "other.star",
		Contents: `
def run_other():
    metrics.increment_int_counter("dep_counter", 1)
`,
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		sRoot, err := rt.LoadScript(rootScript,
			scriptrt.WithWorkflowContext(ctx),
			scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{
				"dep_a.star": depA,
				"dep_b.star": depB,
			}),
		)
		if err != nil {
			return err
		}
		fn, err := sRoot.GetGlobal("run")
		if err != nil {
			return err
		}
		if _, err = sRoot.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx)); err != nil {
			return err
		}

		// Another session on the same runtime cannot see dep_counter.
		sOther, err := rt.LoadScript(otherScript, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		fnOther, err := sOther.GetGlobal("run_other")
		if err != nil {
			return err
		}
		_, err = sOther.Execute(fnOther, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	collected := collectMetricsByName(t, reader)
	depSum := sumCounterPoints(t, collected["dep_counter"])
	if depSum != 2 {
		t.Fatalf("dep_counter sum = %d, want 2 (root + sibling dep only, excluding other session)", depSum)
	}
	rootSum := sumCounterPoints(t, collected["root_counter"])
	if rootSum != 1 {
		t.Fatalf("root_counter sum = %d, want 1 (emitted from dep_a)", rootSum)
	}
}

func TestMetrics_NativeFallback(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	m := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)

	if err := m.DefineIntGauge("native_gauge", "native gauge desc"); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineIntCounter("native_counter", "native counter desc"); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineFloatHistogram("native_hist", "native hist desc", []float64{1, 5}); err != nil {
		t.Fatal(err)
	}

	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
	script := &scriptrt.Script{
		Name: "native_fallback.star",
		Contents: `
def run():
    metrics.set_int_gauge("native_gauge", 11)
    metrics.increment_int_counter("native_counter", 3)
    metrics.record_float_histogram("native_hist", 2.5)
`,
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s, err := rt.LoadScript(script, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		fn, err := s.GetGlobal("run")
		if err != nil {
			return err
		}
		_, err = s.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	collected := collectMetricsByName(t, reader)
	if collected["native_gauge"].Description != "native gauge desc" {
		t.Errorf("native_gauge description = %q, want %q", collected["native_gauge"].Description, "native gauge desc")
	}
	if collected["native_counter"].Description != "native counter desc" {
		t.Errorf("native_counter description = %q, want %q", collected["native_counter"].Description, "native counter desc")
	}
	if collected["native_hist"].Description != "native hist desc" {
		t.Errorf("native_hist description = %q, want %q", collected["native_hist"].Description, "native hist desc")
	}
}

func TestMetrics_NativePrecedenceOverStarlark(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	m := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)

	if err := m.DefineIntGauge("shared_gauge", "native gauge description"); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineIntCounter("shared_counter", "native counter description"); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineFloatHistogram("shared_hist", "native hist description", []float64{1, 10}); err != nil {
		t.Fatal(err)
	}

	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
	script := &scriptrt.Script{
		Name: "override_attempt.star",
		Contents: `
metrics.define_int_gauge("shared_gauge", "starlark gauge description")
metrics.define_int_counter("shared_counter", "starlark counter description")
metrics.define_float_histogram("shared_hist", "starlark hist description", [2, 20])

def run():
    metrics.set_int_gauge("shared_gauge", 7)
    metrics.increment_int_counter("shared_counter", 2)
    metrics.record_float_histogram("shared_hist", 5.0)
`,
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s, err := rt.LoadScript(script, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		fn, err := s.GetGlobal("run")
		if err != nil {
			return err
		}
		_, err = s.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	collected := collectMetricsByName(t, reader)
	if got := collected["shared_gauge"].Description; got != "native gauge description" {
		t.Errorf("shared_gauge description = %q, want native description", got)
	}
	if got := collected["shared_counter"].Description; got != "native counter description" {
		t.Errorf("shared_counter description = %q, want native description", got)
	}
	if got := collected["shared_hist"].Description; got != "native hist description" {
		t.Errorf("shared_hist description = %q, want native description", got)
	}
}
