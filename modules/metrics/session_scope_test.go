// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func registerMetricsActivities(env *testsuite.TestWorkflowEnvironment, rw *workertest.RecordingWorker) {
	for name, fn := range rw.Activities {
		env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
	}
}

func runStarlarkWorkflow(
	t *testing.T,
	rw *workertest.RecordingWorker,
	preGate bool,
	rt *scriptrt.Runtime,
	script *scriptrt.Script,
	fnName string,
	opts ...scriptrt.SessionOption,
) error {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	registerMetricsActivities(env, rw)
	if preGate {
		env.OnGetVersion("metrics-bypass-activity", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		session, err := rt.LoadScript(script, append([]scriptrt.SessionOption{scriptrt.WithWorkflowContext(ctx)}, opts...)...)
		if err != nil {
			return err
		}
		fn, err := session.GetGlobal(fnName)
		if err != nil {
			return err
		}
		_, err = session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	return env.GetWorkflowError()
}

func TestStarlarkMetricDeclarationsIsolatedPerRootSession(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rw := workertest.NewRecordingWorker()
	m := NewModule(rw, mp, "test-dc", logger)

	if err := m.DefineIntGauge("go_only_gauge", "go metric"); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineIntCounter("go_only_counter", "go counter"); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineFloatHistogram("go_only_hist", "go hist", []float64{1, 2}); err != nil {
		t.Fatal(err)
	}

	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	// Session A defines and records metrics on pre-gate, including duplicate define
	// (first-write-wins) and rejecting empty histogram boundaries.
	scriptA := &scriptrt.Script{
		Name: "a.star",
		Contents: `
metrics.define_int_gauge("session_a_gauge", "first desc")
metrics.define_int_gauge("session_a_gauge", "second desc")
metrics.define_int_counter("session_a_counter", "counter desc")
metrics.define_float_histogram("session_a_hist", "hist desc", [1.0, 5.0])
def run():
    metrics.set_int_gauge("session_a_gauge", 7)
    metrics.increment_int_counter("session_a_counter", 2)
    metrics.record_float_histogram("session_a_hist", 2.5)
`,
	}
	if err := runStarlarkWorkflow(t, rw, true, rt, scriptA, "run"); err != nil {
		t.Fatalf("session A failed: %v", err)
	}

	// Starlark load must leave Go-module m.defined* untouched.
	if len(m.definedIntGauges) != 1 || len(m.definedIntCounters) != 1 || len(m.definedFloatHistograms) != 1 {
		t.Fatalf("Starlark mutated m.defined*: gauges=%d counters=%d histograms=%d",
			len(m.definedIntGauges), len(m.definedIntCounters), len(m.definedFloatHistograms))
	}

	// Empty histogram boundaries still error.
	badHist := &scriptrt.Script{
		Name:     "bad_hist.star",
		Contents: `metrics.define_float_histogram("bad", "desc", [])`,
	}
	if _, err := rt.LoadScript(badHist); err == nil || !strings.Contains(err.Error(), "boundaries must be set") {
		t.Fatalf("expected boundaries error, got %v", err)
	}

	// Sibling session B must not see session A's declarations or Go-module declarations.
	for name, body := range map[string]string{
		"sibling_gauge":     `metrics.set_int_gauge("session_a_gauge", 1)`,
		"sibling_counter":   `metrics.increment_int_counter("session_a_counter", 1)`,
		"sibling_histogram": `metrics.record_float_histogram("session_a_hist", 1.0)`,
		"go_only_gauge":     `metrics.set_int_gauge("go_only_gauge", 1)`,
		"go_only_counter":   `metrics.increment_int_counter("go_only_counter", 1)`,
		"go_only_histogram": `metrics.record_float_histogram("go_only_hist", 1.0)`,
	} {
		t.Run(name, func(t *testing.T) {
			s := &scriptrt.Script{Name: name + ".star", Contents: "def run():\n    " + body + "\n"}
			err := runStarlarkWorkflow(t, rw, true, rt, s, "run")
			if err == nil || !strings.Contains(err.Error(), "not defined") {
				t.Fatalf("expected not defined error for %s, got %v", name, err)
			}
		})
	}

	// Go modules continue recording via m.*FromWorkflow against m.defined*.
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if _, err := m.SetIntGaugeFromWorkflow(ctx, SetIntGaugeArgs{GaugeName: "go_only_gauge", GaugeValue: 3}); err != nil {
			return err
		}
		if _, err := m.IncrementIntCounterFromWorkflow(ctx, IncrementIntCounterArgs{CounterName: "go_only_counter", IncrementValue: 1}); err != nil {
			return err
		}
		_, err := m.RecordFloatHistogramFromWorkflow(ctx, RecordFloatHistogramArgs{HistogramName: "go_only_hist", Value: 1.5})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("Go module workflow recording failed: %v", err)
	}
	collected := collectMetricAttrs(t, reader)
	for _, metricName := range []string{"go_only_gauge", "go_only_counter", "go_only_hist"} {
		if _, ok := collected[metricName]; !ok {
			t.Errorf("Go metric %q was not collected", metricName)
		}
	}
}

func TestStarlarkMetricsAcrossLoadChainAndNilSession(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rw := workertest.NewRecordingWorker()
	m := NewModule(rw, mp, "test-dc", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	deps := map[string]*scriptrt.Script{
		"mid.star": {
			Name: "mid.star",
			Contents: `
load("leaf.star", "emit_leaf")
def emit_all():
    metrics.set_int_gauge("root_gauge", 11)
    emit_leaf()
`,
		},
		"leaf.star": {
			Name: "leaf.star",
			Contents: `
metrics.define_int_counter("leaf_counter", "defined in leaf")
def emit_leaf():
    metrics.increment_int_counter("root_counter", 4)
    metrics.record_float_histogram("root_hist", 3.5)
`,
		},
	}

	root := &scriptrt.Script{
		Name: "root.star",
		Contents: `
metrics.define_int_gauge("root_gauge", "gauge from root")
metrics.define_int_counter("root_counter", "counter from root")
metrics.define_float_histogram("root_hist", "hist from root", [1.0, 5.0])
load("mid.star", "emit_all")
def run():
    emit_all()
    metrics.increment_int_counter("leaf_counter", 1)
`,
	}

	if err := runStarlarkWorkflow(t, rw, false, rt, root, "run", scriptrt.WithDependencyScripts(deps)); err != nil {
		t.Fatalf("bypass load-chain workflow failed: %v", err)
	}

	collected := collectMetricAttrs(t, reader)
	for _, name := range []string{"root_gauge", "root_counter", "root_hist", "leaf_counter"} {
		if _, ok := collected[name]; !ok {
			t.Errorf("metric %q not collected across load chain", name)
		}
	}

	// Nil-session docs path isolates cleanly without touching m.defined*.
	dict := m.ToStarDict(nil, logger)
	if len(dict) == 0 {
		t.Fatal("ToStarDict(nil, logger) returned empty dict")
	}
	if rt.StarModules()["metrics"] == nil {
		t.Fatal("StarModules missing metrics")
	}
	if len(m.definedIntGauges) != 0 || len(m.definedIntCounters) != 0 || len(m.definedFloatHistograms) != 0 {
		t.Fatal("nil-session or Starlark load mutated m.defined*")
	}
}

func TestStarlarkMetricPreGateBypassAndEmptyDescription(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rw := workertest.NewRecordingWorker()
	m := NewModule(rw, mp, "test-dc", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	// Session A defines and records on bypass (including empty descriptions),
	// populating m's OTel instrument caches.
	scriptA := &scriptrt.Script{
		Name: "a.star",
		Contents: `
metrics.define_int_gauge("empty_desc_gauge", "")
metrics.define_int_counter("empty_desc_counter", "")
metrics.define_float_histogram("empty_desc_hist", "", [1.0, 2.0])
def run():
    metrics.set_int_gauge("empty_desc_gauge", 5, attrs={"owner": "a"})
    metrics.increment_int_counter("empty_desc_counter", 1, attrs={"owner": "a"})
    metrics.record_float_histogram("empty_desc_hist", 1.5, attrs={"owner": "a"})
`,
	}
	if err := runStarlarkWorkflow(t, rw, false, rt, scriptA, "run"); err != nil {
		t.Fatalf("session A bypass failed: %v", err)
	}

	collected := collectMetricAttrs(t, reader)
	for _, name := range []string{"empty_desc_gauge", "empty_desc_counter", "empty_desc_hist"} {
		if got := collected[name]["owner"]; got != "a" {
			t.Fatalf("metric %q owner = %q, want %q", name, got, "a")
		}
	}

	// Session B does NOT define those metrics, even though m's OTel instrument cache
	// now holds all three. On bypass, Session B must log-and-skip without recording.
	scriptB := &scriptrt.Script{
		Name: "b.star",
		Contents: `
def run():
    metrics.set_int_gauge("empty_desc_gauge", 99, attrs={"owner": "b"})
    metrics.increment_int_counter("empty_desc_counter", 1, attrs={"owner": "b"})
    metrics.record_float_histogram("empty_desc_hist", 1.5, attrs={"owner": "b"})
`,
	}
	if err := runStarlarkWorkflow(t, rw, false, rt, scriptB, "run"); err != nil {
		t.Fatalf("session B bypass expected non-error skip, got %v", err)
	}
	// Reset reader already drained Session A's data? ManualReader is cumulative; verify no
	// datapoint carries owner=b.
	if hasAttrValue(t, reader, "owner", "b") {
		t.Fatal("session B emitted metrics by reusing session A's cached OTel instruments")
	}

	// On pre-gate, Session B must return "not defined".
	if err := runStarlarkWorkflow(t, rw, true, rt, scriptB, "run"); err == nil || !strings.Contains(err.Error(), "not defined") {
		t.Fatalf("session B pre-gate expected not defined error, got %v", err)
	}

	// Negative counter increment on bypass still errors before the definition lookup.
	negScript := &scriptrt.Script{
		Name: "neg.star",
		Contents: `
def run():
    metrics.increment_int_counter("never_defined_counter", -1)
`,
	}
	if err := runStarlarkWorkflow(t, rw, false, rt, negScript, "run"); err == nil || !strings.Contains(err.Error(), "negative value") {
		t.Fatalf("expected negative counter error on bypass, got %v", err)
	}
}

func hasAttrValue(t *testing.T, reader *sdkmetric.ManualReader, key, want string) bool {
	t.Helper()
	for _, points := range collectAllMetricAttrs(t, reader) {
		for _, attrs := range points {
			if attrs[key] == want {
				return true
			}
		}
	}
	return false
}

func collectAllMetricAttrs(t *testing.T, reader *sdkmetric.ManualReader) map[string][]map[string]string {
	t.Helper()
	var resourceMetrics metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &resourceMetrics); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	seen := map[string][]map[string]string{}
	for _, scopeMetrics := range resourceMetrics.ScopeMetrics {
		for _, collected := range scopeMetrics.Metrics {
			var sets []attribute.Set
			switch data := collected.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					sets = append(sets, dp.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					sets = append(sets, dp.Attributes)
				}
			case metricdata.Gauge[int64]:
				for _, dp := range data.DataPoints {
					sets = append(sets, dp.Attributes)
				}
			case metricdata.Gauge[float64]:
				for _, dp := range data.DataPoints {
					sets = append(sets, dp.Attributes)
				}
			}
			for _, set := range sets {
				attrs := map[string]string{}
				for _, attr := range set.ToSlice() {
					attrs[string(attr.Key)] = attr.Value.AsString()
				}
				seen[collected.Name] = append(seen[collected.Name], attrs)
			}
		}
	}
	return seen
}

func TestREPLSessionMetricsScopeAndReset(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rw := workertest.NewRecordingWorker()
	m := NewModule(rw, mp, "test-dc", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	source := func(_ context.Context, name string) (*scriptrt.Script, error) {
		switch name {
		case "helper.star":
			return &scriptrt.Script{
				Name: name,
				Contents: `
def emit():
    metrics.set_int_gauge("repl_gauge", 42, attrs={"phase": "before"})
`,
			}, nil
		default:
			t.Fatalf("unexpected script %q", name)
			return nil, nil
		}
	}

	repl := scriptrt.NewREPLSession(rt, source)
	if _, _, err := repl.Execute(`
metrics.define_int_gauge("repl_gauge", "repl metric")
load("helper.star", "emit")
`); err != nil {
		t.Fatalf("define and load in REPL: %v", err)
	}

	// Record inside a workflow thread modifier (bypass path).
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, _, err := repl.Execute(`emit()`, scriptrt.WithREPLThreadModifiers(scriptrt.WithTemporalThreadModifier(ctx)))
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("REPL emit before Reset failed: %v", err)
	}
	if !hasAttrValue(t, reader, "phase", "before") {
		t.Fatal("REPL emit before Reset did not record metric")
	}

	if err := repl.Reset(); err != nil {
		t.Fatalf("REPL Reset failed: %v", err)
	}

	// After Reset, reloading helper.star without redefining repl_gauge must NOT see
	// the pre-Reset declaration (errors on pre-gate).
	env2 := suite.NewTestWorkflowEnvironment()
	registerMetricsActivities(env2, rw)
	env2.OnGetVersion("metrics-bypass-activity", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	env2.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, _, err := repl.Execute(`
load("helper.star", "emit")
emit()
`, scriptrt.WithREPLThreadModifiers(scriptrt.WithTemporalThreadModifier(ctx)))
		return err
	})
	if err := env2.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "not defined") {
		t.Fatalf("after Reset expected not defined error, got %v", err)
	}

	// Also verify REPL did not leak to m.defined*.
	if len(m.definedIntGauges) != 0 {
		t.Fatalf("REPL mutated m.definedIntGauges: %d", len(m.definedIntGauges))
	}
}
