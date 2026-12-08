// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func metricsRuntime(provider *sdkmetric.MeterProvider) (*scriptrt.Runtime, *Module) {
	m := NewModule(worker.NewMockWorker(), provider, "test", slog.Default())
	return scriptrt.NewRuntimeWithModules(slog.Default(), scriptrt.NewModules(scriptrt.WithModule("metrics", m))), m
}

func runMetricScript(ctx workflow.Context, session *scriptrt.Session) error {
	fn, err := session.GetGlobal("record")
	if err != nil {
		return err
	}
	_, err = session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
	return err
}

func TestScriptHistogramUsesRootDeclaration(t *testing.T) {
	for _, tc := range []struct {
		name              string
		shared, emitFirst bool
	}{
		{name: "fresh declarations"},
		{name: "shared declarations", shared: true},
		{name: "fresh instruments", emitFirst: true},
		{name: "shared instruments", shared: true, emitFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			a, _ := metricsRuntime(provider)
			b := a
			if !tc.shared {
				b, _ = metricsRuntime(provider)
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				firstScript := `metrics.define_float_histogram("duration", "A", [1, 2])
def record():
    return metrics.record_float_histogram("duration", 5.0)
`
				first, err := a.LoadScript(&scriptrt.Script{Name: "a.star", Contents: firstScript}, scriptrt.WithWorkflowContext(ctx))
				if err != nil {
					return err
				}
				if tc.emitFirst {
					if err = runMetricScript(ctx, first); err != nil {
						return err
					}
				}
				description := "B"
				if tc.emitFirst {
					description = "A" // Same OTel identity as the previously recorded instrument.
				}
				root, err := b.LoadScript(&scriptrt.Script{Name: "b.star", Contents: fmt.Sprintf(`
metrics.define_float_histogram("duration", %q, [10, 20])
metrics.define_float_histogram("duration", "duplicate", [30, 40])
def record():
    return metrics.record_float_histogram("duration", 5.0)
`, description)}, scriptrt.WithWorkflowContext(ctx))
				if err != nil {
					return err
				}
				return runMetricScript(ctx, root)
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var collected metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &collected); err != nil {
				t.Fatal(err)
			}
			for _, scope := range collected.ScopeMetrics {
				for _, m := range scope.Metrics {
					if m.Name != "duration" {
						continue
					}
					point := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
					wantDescription, wantBounds, wantCounts := "B", []float64{10, 20}, []uint64{1, 0, 0}
					if tc.emitFirst {
						wantDescription, wantBounds, wantCounts = "A", []float64{1, 2}, []uint64{0, 0, 2}
					}
					if m.Description != wantDescription || !slices.Equal(point.Bounds, wantBounds) || !slices.Equal(point.BucketCounts, wantCounts) {
						t.Errorf("duration description = %q, bounds = %v, buckets = %v", m.Description, point.Bounds, point.BucketCounts)
					}
					return
				}
			}
			t.Fatal("duration was not recorded")
		})
	}
}

func TestWorkflowMetricsShareDeclarationsWithImports(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	rt, _ := metricsRuntime(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	deps := map[string]*scriptrt.Script{
		"leaf.star": {Name: "leaf.star", Contents: `
metrics.define_int_counter("counter", "from leaf")
def write_gauge():
    return metrics.set_int_gauge("gauge", 4)
`},
		"middle.star": {Name: "middle.star", Contents: `
load("leaf.star", "write_gauge")
def write_both():
    return [write_gauge(), metrics.increment_int_counter("counter", 2)]
`},
	}
	owner := &scriptrt.Script{Name: "owner.star", Contents: `
load("middle.star", "write_both")
metrics.define_int_gauge("gauge", "from root")
metrics.define_float_histogram("hist", "from root", [1, 2])
def record():
    if write_both() != [4, 2]:
        fail("unexpected imported result")
    return metrics.record_float_histogram("hist", 4.0)
`}
	other := &scriptrt.Script{Name: "other.star", Contents: `
def record():
    values = [metrics.set_int_gauge("gauge", 9), metrics.increment_int_counter("counter", 9), metrics.record_float_histogram("hist", 9.0)]
    if values != [9, 9, 9.0]:
        fail("unexpected result for undeclared metric")
`}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		root, err := rt.LoadScript(owner, scriptrt.WithWorkflowContext(ctx), scriptrt.WithDependencyScripts(deps))
		if err != nil {
			return err
		}
		independent, err := rt.LoadScript(other, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		if err := runMetricScript(ctx, root); err != nil {
			return err
		}
		// The first root has already populated all three instrument caches.
		return runMetricScript(ctx, independent)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Gauge[int64]:
				got[m.Name] = data.DataPoints[0].Value
			case metricdata.Sum[int64]:
				got[m.Name] = data.DataPoints[0].Value
			case metricdata.Histogram[float64]:
				got[m.Name] = int64(data.DataPoints[0].Count)
			}
		}
	}
	if got["gauge"] != 4 || got["counter"] != 2 || got["hist"] != 1 {
		t.Fatalf("collected metric values = %v", got)
	}
}

func TestWorkflowMetricDefaults(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	rt, module := metricsRuntime(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	repl := scriptrt.NewREPLSession(rt, nil)
	if _, _, err := repl.Execute(`metrics.define_int_gauge("repl_gauge", "interactive")`); err != nil {
		t.Fatal(err)
	}
	legacy := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	legacy.OnGetVersion("script-metric-declaration-scope", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
	legacy.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := rt.LoadScript(&scriptrt.Script{Name: "legacy.star", Contents: `
metrics.define_int_gauge("legacy_gauge", "historic")
metrics.define_int_gauge("native", "historic")
`}, scriptrt.WithWorkflowContext(ctx))
		return err
	})
	if err := legacy.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if err := module.DefineIntGauge("native", "Go default"); err != nil {
		t.Fatal(err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		root, err := rt.LoadScript(&scriptrt.Script{Name: "current.star", Contents: `
metrics.define_int_gauge("native", "script override")
def record():
    metrics.set_int_gauge("repl_gauge", 1)
    metrics.set_int_gauge("legacy_gauge", 2)
    return metrics.set_int_gauge("native", 3)
`}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		return runMetricScript(ctx, root)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatal(err)
	}
	foundNative := false
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "repl_gauge", "legacy_gauge":
				t.Errorf("isolated root emitted %s", m.Name)
			case "native":
				foundNative = true
				if m.Description != "Go default" {
					t.Errorf("native description = %q", m.Description)
				}
			}
		}
	}
	if !foundNative {
		t.Fatal("native gauge missing")
	}
	// A Go caller on the original module still sees the first legacy declaration.
	if got, _ := module.script.gauges.lookup("native"); got != "historic" {
		t.Errorf("legacy description = %q", got)
	}
}

func TestConcurrentWorkflowMetricRoots(t *testing.T) {
	rt, _ := metricsRuntime(sdkmetric.NewMeterProvider())
	for i := range 4 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion("metrics-bypass-activity", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
			env.RegisterActivityWithOptions(func(_ context.Context, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
				if args.GaugeDescription != t.Name() {
					t.Errorf("activity description = %q, want %q", args.GaugeDescription, t.Name())
				}
				return &SetIntGaugeResult{Count: args.GaugeValue}, nil
			}, activity.RegisterOptions{Name: "metrics/set_int_gauge"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				root, err := rt.LoadScript(&scriptrt.Script{Name: "root.star", Contents: fmt.Sprintf(`
metrics.define_int_gauge("shared_name", %q)
def record():
    return metrics.set_int_gauge("shared_name", 1)
`, t.Name())}, scriptrt.WithWorkflowContext(ctx))
				if err != nil {
					return err
				}
				return runMetricScript(ctx, root)
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRootModuleOverrideKeepsImportScope(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	rt, module := metricsRuntime(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	override := scriptrt.ModuleFunc("root override", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{"tag": scriptrt.MakeStarValue("", "override")}
	})
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s, err := rt.LoadScript(&scriptrt.Script{Name: "root.star", Contents: `
load("dep.star", "write")
def record():
    if metrics.tag != "override":
        fail("expected root module override")
    return write()
`}, scriptrt.WithWorkflowContext(ctx), scriptrt.WithAdditionalNamedModules(map[string]scriptrt.Module{"metrics": override}),
			scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{"dep.star": {Name: "dep.star", Contents: `
metrics.define_int_counter("imported", "imported counter")
def write():
    return metrics.increment_int_counter("imported", 1)
`}}))
		if err != nil {
			return err
		}
		return runMetricScript(ctx, s)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if _, ok := collectMetricAttrs(t, reader)["imported"]; !ok {
		t.Fatal("imported function did not record its counter")
	}
	if _, ok := module.script.counters.lookup("imported"); ok {
		t.Fatal("import declared a counter on the shared module")
	}
}

func TestScopedMetricRejectsNegativeCounter(t *testing.T) {
	rt, _ := metricsRuntime(sdkmetric.NewMeterProvider())
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s, err := rt.LoadScript(&scriptrt.Script{Name: "counter.star", Contents: `
metrics.define_int_counter("counter", "count")
def record():
    return metrics.increment_int_counter("counter", -1)
`}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		return runMetricScript(ctx, s)
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "cannot be decremented") {
		t.Fatalf("negative counter error = %v", err)
	}
}
