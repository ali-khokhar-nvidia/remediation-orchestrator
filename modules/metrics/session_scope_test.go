// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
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

type collectedMetricMeta struct {
	description string
	bounds      []float64
}

func collectMetricMeta(t *testing.T, reader *sdkmetric.ManualReader) map[string]collectedMetricMeta {
	t.Helper()
	var resourceMetrics metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &resourceMetrics); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	meta := map[string]collectedMetricMeta{}
	for _, scopeMetrics := range resourceMetrics.ScopeMetrics {
		for _, collected := range scopeMetrics.Metrics {
			entry := collectedMetricMeta{description: collected.Description}
			if h, ok := collected.Data.(metricdata.Histogram[float64]); ok && len(h.DataPoints) > 0 {
				entry.bounds = slices.Clone(h.DataPoints[0].Bounds)
			}
			meta[collected.Name] = entry
		}
	}
	return meta
}

func TestStarlarkMetricDeclarationsIsolatedPerRootSession(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rw := workertest.NewRecordingWorker()
	m := NewModule(rw, mp, "test-dc", logger)

	if err := m.DefineIntGauge("go_native_gauge", "go gauge desc"); err != nil {
		t.Fatal(err)
	}
	if err := m.DefineIntCounter("go_native_counter", "go counter desc"); err != nil {
		t.Fatal(err)
	}
	goBounds := []float64{1, 2}
	if err := m.DefineFloatHistogram("go_native_hist", "go hist desc", goBounds); err != nil {
		t.Fatal(err)
	}
	// Mutating the caller slice after DefineFloatHistogram must not alter stored boundaries.
	goBounds[0] = 999

	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	// Session A defines and records metrics on pre-gate, including duplicate define
	// (first-write-wins) and re-declaring a Go-native metric name (Go-native must win).
	scriptA := &scriptrt.Script{
		Name: "a.star",
		Contents: `
metrics.define_int_gauge("session_a_gauge", "first desc")
metrics.define_int_gauge("session_a_gauge", "second desc")
metrics.define_int_counter("session_a_counter", "first counter desc")
metrics.define_int_counter("session_a_counter", "second counter desc")
metrics.define_float_histogram("session_a_hist", "first hist desc", [1.0, 5.0])
metrics.define_float_histogram("session_a_hist", "second hist desc", [10.0, 20.0])
metrics.define_int_gauge("go_native_gauge", "starlark override desc")
metrics.define_float_histogram("go_native_hist", "starlark hist override", [50.0, 100.0])
def run():
    metrics.set_int_gauge("session_a_gauge", 7)
    metrics.increment_int_counter("session_a_counter", 2)
    metrics.record_float_histogram("session_a_hist", 2.5)
    metrics.set_int_gauge("go_native_gauge", 4)
    metrics.increment_int_counter("go_native_counter", 1)
    metrics.record_float_histogram("go_native_hist", 1.5)
`,
	}
	if err := runStarlarkWorkflow(t, rw, true, rt, scriptA, "run"); err != nil {
		t.Fatalf("session A failed: %v", err)
	}

	// Verify first-write-wins descriptions/boundaries and Go-native precedence.
	meta := collectMetricMeta(t, reader)
	if got := meta["session_a_gauge"].description; got != "first desc" {
		t.Errorf("session_a_gauge description = %q, want %q", got, "first desc")
	}
	if got := meta["session_a_counter"].description; got != "first counter desc" {
		t.Errorf("session_a_counter description = %q, want %q", got, "first counter desc")
	}
	if got := meta["session_a_hist"].description; got != "first hist desc" {
		t.Errorf("session_a_hist description = %q, want %q", got, "first hist desc")
	}
	if got := meta["session_a_hist"].bounds; !slices.Equal(got, []float64{1, 5}) {
		t.Errorf("session_a_hist bounds = %v, want [1 5]", got)
	}
	if got := meta["go_native_gauge"].description; got != "go gauge desc" {
		t.Errorf("go_native_gauge description = %q, want Go-native %q", got, "go gauge desc")
	}
	if got := meta["go_native_hist"].description; got != "go hist desc" {
		t.Errorf("go_native_hist description = %q, want Go-native %q", got, "go hist desc")
	}
	if got := meta["go_native_hist"].bounds; !slices.Equal(got, []float64{1, 2}) {
		t.Errorf("go_native_hist bounds = %v, want cloned Go-native [1 2]", got)
	}

	// Starlark load must leave Go-module m.defs untouched.
	if len(m.defs.intGauges) != 1 || len(m.defs.intCounters) != 1 || len(m.defs.floatHistograms) != 1 {
		t.Fatalf("Starlark mutated m.defs: gauges=%d counters=%d histograms=%d",
			len(m.defs.intGauges), len(m.defs.intCounters), len(m.defs.floatHistograms))
	}

	// Empty histogram boundaries still error.
	badHist := &scriptrt.Script{
		Name:     "bad_hist.star",
		Contents: `metrics.define_float_histogram("bad", "desc", [])`,
	}
	if _, err := rt.LoadScript(badHist); err == nil || !strings.Contains(err.Error(), "boundaries must be set") {
		t.Fatalf("expected boundaries error, got %v", err)
	}

	// Sibling session B must not see session A's Starlark declarations.
	for name, body := range map[string]string{
		"sibling_gauge":     `metrics.set_int_gauge("session_a_gauge", 1)`,
		"sibling_counter":   `metrics.increment_int_counter("session_a_counter", 1)`,
		"sibling_histogram": `metrics.record_float_histogram("session_a_hist", 1.0)`,
	} {
		t.Run(name, func(t *testing.T) {
			s := &scriptrt.Script{Name: name + ".star", Contents: "def run():\n    " + body + "\n"}
			err := runStarlarkWorkflow(t, rw, true, rt, s, "run")
			if err == nil || !strings.Contains(err.Error(), "not defined") {
				t.Fatalf("expected not defined error for %s, got %v", name, err)
			}
		})
	}

	// Go-native workflow recording sees m.defs but must NOT emit Starlark-only metrics
	// even though session A already populated m's OTel instrument cache.
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if _, err := m.SetIntGaugeFromWorkflow(ctx, SetIntGaugeArgs{GaugeName: "go_native_gauge", GaugeValue: 3, AttributeValues: map[string]string{"src": "go"}}); err != nil {
			return err
		}
		if _, err := m.SetIntGaugeFromWorkflow(ctx, SetIntGaugeArgs{GaugeName: "session_a_gauge", GaugeValue: 9, AttributeValues: map[string]string{"src": "go_leak"}}); err != nil {
			return err
		}
		if _, err := m.IncrementIntCounterFromWorkflow(ctx, IncrementIntCounterArgs{CounterName: "go_native_counter", IncrementValue: 1, AttributeValues: map[string]string{"src": "go"}}); err != nil {
			return err
		}
		_, err := m.RecordFloatHistogramFromWorkflow(ctx, RecordFloatHistogramArgs{HistogramName: "go_native_hist", Value: 1.5, AttributeValues: map[string]string{"src": "go"}})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("Go module workflow recording failed: %v", err)
	}
	if hasAttrValue(t, reader, "src", "go_leak") {
		t.Fatal("Go bypass path emitted Starlark-only metric via warmed OTel instrument cache")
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

	// Nil-session docs path isolates cleanly without touching m.defs.
	dict := m.ToStarDict(nil, logger)
	if len(dict) == 0 {
		t.Fatal("ToStarDict(nil, logger) returned empty dict")
	}
	if rt.StarModules()["metrics"] == nil {
		t.Fatal("StarModules missing metrics")
	}
	if len(m.defs.intGauges) != 0 || len(m.defs.intCounters) != 0 || len(m.defs.floatHistograms) != 0 {
		t.Fatal("nil-session or Starlark load mutated m.defs")
	}
}

func TestStarlarkMetricPreGateBypassAndEmptyDescription(t *testing.T) {
	tenantcontext.ConfigureMetricTenant("configured-default", "", "")
	t.Cleanup(func() { tenantcontext.ConfigureMetricTenant("", "", "") })

	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rw := workertest.NewRecordingWorker()
	m := NewModule(rw, mp, "test-datacenter", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	// Session A defines and records on bypass (including empty descriptions),
	// populating m's OTel instrument caches and carrying datacenter_name + tenant labels.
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
	var suite testsuite.WorkflowTestSuite
	envA := suite.NewTestWorkflowEnvironment()
	envA.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = tenantcontext.WithTenantUUID(ctx, tenant.DefaultTenantUUID.String())
		ctx = tenantcontext.WithTenantID(ctx, tenant.DefaultTenantID)
		session, err := rt.LoadScript(scriptA, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		fn, err := session.GetGlobal("run")
		if err != nil {
			return err
		}
		_, err = session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := envA.GetWorkflowError(); err != nil {
		t.Fatalf("session A bypass failed: %v", err)
	}

	collected := collectMetricAttrs(t, reader)
	assertTenantAndDatacenter(t, collected, "configured-default", []string{
		"empty_desc_gauge",
		"empty_desc_gauge" + telemetry.TimestampMetricSuffix,
		"empty_desc_counter",
		"empty_desc_hist",
	})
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

	// Nil *Module receiver skips recording cleanly on the Starlark path.
	var nilMod *Module
	nilRT := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", nilMod)))
	nilScript := &scriptrt.Script{
		Name: "nil_mod.star",
		Contents: `
metrics.define_int_gauge("g", "d")
metrics.define_int_counter("c", "d")
metrics.define_float_histogram("h", "d", [1.0])
def run():
    metrics.set_int_gauge("g", 1)
    metrics.increment_int_counter("c", 1)
    metrics.record_float_histogram("h", 1.0)
`,
	}
	if err := runStarlarkWorkflow(t, rw, false, nilRT, nilScript, "run"); err != nil {
		t.Fatalf("nil *Module Starlark recording returned error: %v", err)
	}
}

func TestStarlarkMetricsConcurrentSessionsIsolation(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rw := workertest.NewRecordingWorker()
	m := NewModule(rw, mp, "test-dc", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	const workers = 8
	errs := make(chan error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			ownMetric := fmt.Sprintf("concurrent_gauge_%d", id)
			otherMetric := fmt.Sprintf("concurrent_gauge_%d", (id+1)%workers)
			script := &scriptrt.Script{
				Name: fmt.Sprintf("worker_%d.star", id),
				Contents: fmt.Sprintf(`
metrics.define_int_gauge(%q, "desc %d")
def run():
    metrics.set_int_gauge(%q, %d, attrs={"worker": %q})
    metrics.set_int_gauge(%q, 999, attrs={"leaked": "true"})
`, ownMetric, id, ownMetric, id+1, fmt.Sprintf("w%d", id), otherMetric),
			}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				session, err := rt.LoadScript(script, scriptrt.WithWorkflowContext(ctx))
				if err != nil {
					return err
				}
				fn, err := session.GetGlobal("run")
				if err != nil {
					return err
				}
				_, err = session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
				return err
			})
			errs <- env.GetWorkflowError()
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent session workflow failed: %v", err)
		}
	}
	if hasAttrValue(t, reader, "leaked", "true") {
		t.Fatal("concurrent session recorded another session's metric")
	}
	collected := collectMetricAttrs(t, reader)
	for i := range workers {
		name := fmt.Sprintf("concurrent_gauge_%d", i)
		if _, ok := collected[name]; !ok {
			t.Errorf("concurrent metric %q not collected", name)
		}
	}
}

func TestBypassReplaySkipsInstrumentRegistration(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	rw := workertest.NewRecordingWorker()
	m := NewModule(rw, mp, "test-dc", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	script := &scriptrt.Script{
		Name: "replay.star",
		Contents: `
metrics.define_int_gauge("replay_gauge", "g")
metrics.define_int_counter("replay_counter", "c")
metrics.define_float_histogram("replay_hist", "h", [1.0, 2.0])
def run():
    metrics.set_int_gauge("replay_gauge", 1)
    metrics.increment_int_counter("replay_counter", 1)
    metrics.record_float_histogram("replay_hist", 1.5)
`,
	}

	const (
		workflowName = "metrics-bypass-replay"
		taskQueue    = "metrics-replay-tq"
	)
	payloads := func(v any) *commonpb.Payloads {
		p, err := converter.GetDefaultDataConverter().ToPayloads(v)
		if err != nil {
			t.Fatalf("ToPayloads(%v): %v", v, err)
		}
		return p
	}
	history := &historypb.History{Events: []*historypb.HistoryEvent{
		{
			EventId:   1,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
					WorkflowType: &commonpb.WorkflowType{Name: workflowName},
					TaskQueue:    &taskqueuepb.TaskQueue{Name: taskQueue},
				},
			},
		},
		{
			EventId:   2,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
				WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{
					TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue},
				},
			},
		},
		{
			EventId:   3,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{
				WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{
					ScheduledEventId: 2,
				},
			},
		},
		{
			EventId:   4,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{
				WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
					ScheduledEventId: 2,
					StartedEventId:   3,
				},
			},
		},
		{
			EventId:   5,
			EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
			Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{
				MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
					MarkerName:                   "Version",
					WorkflowTaskCompletedEventId: 4,
					Details: map[string]*commonpb.Payloads{
						"change-id": payloads("metrics-bypass-activity"),
						"version":   payloads(1),
					},
				},
			},
		},
		{
			EventId:   6,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
				WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
					WorkflowTaskCompletedEventId: 4,
				},
			},
		},
	}}

	replayer := temporalworker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		session, err := rt.LoadScript(script, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		fn, err := session.GetGlobal("run")
		if err != nil {
			return err
		}
		_, err = session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	}, workflow.RegisterOptions{Name: workflowName})

	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(logger), history); err != nil {
		t.Fatalf("ReplayWorkflowHistory failed: %v", err)
	}
	if len(m.intGauges) != 0 || len(m.intCounters) != 0 || len(m.floatHistograms) != 0 {
		t.Fatalf("bypass replay lazily registered OTel instruments: gauges=%d counters=%d histograms=%d",
			len(m.intGauges), len(m.intCounters), len(m.floatHistograms))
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
		case "define_helper.star":
			return &scriptrt.Script{
				Name: name,
				Contents: `
metrics.define_int_gauge("repl_gauge", "repl metric")
def emit(phase):
    metrics.set_int_gauge("repl_gauge", 42, attrs={"phase": phase})
`,
			}, nil
		case "emit_only.star":
			return &scriptrt.Script{
				Name: name,
				Contents: `
def emit_only():
    metrics.set_int_gauge("repl_gauge", 42, attrs={"phase": "after_missing"})
`,
			}, nil
		default:
			t.Fatalf("unexpected script %q", name)
			return nil, nil
		}
	}

	// Production REPL cells run with WithTemporalThreadModifier, so metrics.define_*
	// enters through load()ed helper scripts and emits from REPL cells.
	repl := scriptrt.NewREPLSession(rt, source)

	var suite testsuite.WorkflowTestSuite
	env1 := suite.NewTestWorkflowEnvironment()
	env1.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, _, err := repl.Execute(`
load("define_helper.star", "emit")
emit("before")
`, scriptrt.WithREPLThreadModifiers(scriptrt.WithTemporalThreadModifier(ctx)))
		return err
	})
	if err := env1.GetWorkflowError(); err != nil {
		t.Fatalf("REPL load+emit before Reset failed: %v", err)
	}
	if !hasAttrValue(t, reader, "phase", "before") {
		t.Fatal("REPL emit before Reset did not record metric")
	}

	if err := repl.Reset(); err != nil {
		t.Fatalf("REPL Reset failed: %v", err)
	}

	// After Reset, emitting without reloading define_helper.star must NOT see the
	// pre-Reset declaration (errors on pre-gate).
	env2 := suite.NewTestWorkflowEnvironment()
	registerMetricsActivities(env2, rw)
	env2.OnGetVersion("metrics-bypass-activity", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	env2.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, _, err := repl.Execute(`
load("emit_only.star", "emit_only")
emit_only()
`, scriptrt.WithREPLThreadModifiers(scriptrt.WithTemporalThreadModifier(ctx)))
		return err
	})
	if err := env2.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "not defined") {
		t.Fatalf("after Reset without re-defining expected not defined error, got %v", err)
	}

	// Reloading define_helper.star after Reset re-evaluates it against the fresh
	// root session (because Reset allocates a fresh dependencyScriptLoader).
	env3 := suite.NewTestWorkflowEnvironment()
	env3.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, _, err := repl.Execute(`
load("define_helper.star", "emit")
emit("after_reload")
`, scriptrt.WithREPLThreadModifiers(scriptrt.WithTemporalThreadModifier(ctx)))
		return err
	})
	if err := env3.GetWorkflowError(); err != nil {
		t.Fatalf("REPL reload+emit after Reset failed: %v", err)
	}
	if !hasAttrValue(t, reader, "phase", "after_reload") {
		t.Fatal("REPL emit after Reset+reload did not record metric")
	}

	// Verify REPL did not leak to m.defs.
	if len(m.defs.intGauges) != 0 {
		t.Fatalf("REPL mutated m.defs.intGauges: %d", len(m.defs.intGauges))
	}
}
