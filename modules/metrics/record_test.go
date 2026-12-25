// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type fixture struct {
	t      *testing.T
	module *Module
	rt     *scriptrt.Runtime
	reader *sdkmetric.ManualReader
}

func newFixture(t *testing.T, define func(*Module)) *fixture {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	m := NewModule(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), "test-datacenter", slogt.New(t))
	if define != nil {
		define(m)
	}
	return &fixture{
		t: t, module: m, reader: reader,
		rt: scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("metrics", m))),
	}
}

// workflow returns a workflow that runs one line of a script.
func (f *fixture) workflow(name, line string) func(workflow.Context) error {
	f.t.Helper()
	session, err := f.rt.LoadScript(&scriptrt.Script{Name: name, Contents: definitions + "\ndef main():\n    " + line + "\n"})
	if err != nil {
		f.t.Fatal(err)
	}
	main, err := session.GetGlobal("main")
	if err != nil {
		f.t.Fatal(err)
	}
	return func(ctx workflow.Context) error {
		_, runErr := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return runErr
	}
}

func (f *fixture) run(name, line string) error {
	f.t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(f.workflow(name, line))
	return env.GetWorkflowError()
}

// wantGoodRecording fails if the name h was taken with other buckets.
func (f *fixture) wantGoodRecording() {
	f.t.Helper()
	if err := f.run("good.star", `metrics.record_histogram("h", 0.5, [1.0, 5.0])`); err != nil {
		f.t.Fatal(err)
	}
	got, ok := f.collect()["h"]
	if !ok {
		f.t.Fatal("the good recording is missing")
	}
	if bounds := buckets(got); !slices.Equal(bounds, []float64{1, 5}) {
		f.t.Errorf("boundaries = %v, want the ones of the good recording", bounds)
	}
}

func (f *fixture) collect() map[string]metricdata.Metrics {
	f.t.Helper()
	var collected metricdata.ResourceMetrics
	if err := f.reader.Collect(f.t.Context(), &collected); err != nil {
		f.t.Fatal(err)
	}
	byName := map[string]metricdata.Metrics{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if _, twice := byName[m.Name]; twice {
				f.t.Errorf("metric %s is there twice", m.Name)
			}
			byName[m.Name] = m
		}
	}
	return byName
}

func buckets(m metricdata.Metrics) []float64 {
	return m.Data.(metricdata.Histogram[float64]).DataPoints[0].Bounds
}

const (
	definitions = `
metrics.define_int_gauge("a_gauge", "Ignored.")
metrics.define_int_counter("a_counter", "Ignored.")
metrics.define_float_histogram("a_histogram", "Ignored.", [7.0])
`
	recordings = `metrics.set_int_gauge("a_gauge", 7)
    metrics.increment_int_counter("a_counter", 2)
    metrics.record_histogram("a_histogram", 0.5, [1.0, 5.0])`
)

func TestScriptsChangeNothingInTheModule(t *testing.T) {
	f := newFixture(t, func(m *Module) {
		if err := m.DefineIntCounter("go_counter", "Defined by Go."); err != nil {
			t.Fatal(err)
		}
	})
	names := func() []string {
		var names []string
		for _, defined := range []*sync.Map{&f.module.gauges, &f.module.counters, &f.module.histograms} {
			defined.Range(func(name, _ any) bool {
				names = append(names, name.(string))
				return true
			})
		}
		return names
	}
	if err := f.run("a.star", recordings); err != nil {
		t.Fatal(err)
	}
	if got := names(); !slices.Equal(got, []string{"go_counter"}) {
		t.Errorf("module holds %v after a script, want only Go's counter", got)
	}
	got := f.collect()
	for _, name := range []string{"a_gauge", "a_counter", "a_histogram"} {
		if _, ok := got[name]; !ok {
			t.Fatalf("%s was not recorded", name)
		}
	}
	if bounds := buckets(got["a_histogram"]); !slices.Equal(bounds, []float64{1, 5}) {
		t.Errorf("boundaries = %v, want the ones of the recording", bounds)
	}
}

// A workflow could never call define_*. A session of the REPL that recorded the error has to get it again when it is replayed.
func TestWorkflowCannotDefine(t *testing.T) {
	for _, call := range []string{`define_int_gauge("a", "A.")`, `define_int_counter("a", "A.")`, `define_float_histogram("a", "A.", [1.0])`} {
		err := newFixture(t, nil).run("a.star", "metrics."+call)
		if err == nil || !strings.Contains(err.Error(), "can only be called while a script loads") {
			t.Errorf("%s in a workflow = %v, want an error", call, err)
		}
	}
}

func TestGoDefinitionCounts(t *testing.T) {
	f := newFixture(t, func(m *Module) {
		if err := m.DefineFloatHistogram("a_histogram", "Defined by Go.", []float64{200, 100}); err == nil {
			t.Error("falling boundaries were accepted")
		}
		if err := m.DefineFloatHistogram("a_histogram", "Defined by Go.", []float64{100, 200}); err != nil {
			t.Fatal(err)
		}
		if err := m.DefineIntCounter("a_counter", "Defined by Go."); err != nil {
			t.Fatal(err)
		}
	})
	if err := f.run("a.star", recordings); err != nil {
		t.Fatal(err)
	}
	got := f.collect()
	if bounds := buckets(got["a_histogram"]); !slices.Equal(bounds, []float64{100, 200}) {
		t.Errorf("boundaries = %v, want Go's", bounds)
	}
	for _, name := range []string{"a_histogram", "a_counter"} {
		if got[name].Description != "Defined by Go." {
			t.Errorf("%s is described as %q", name, got[name].Description)
		}
	}
}

// The metrics page drops a metric without a description when a script records one with the same name.
// Most modules don't check the error of a definition, so it has to be in the log too.
func TestBadGoDefinitionIsAnErrorAndLogged(t *testing.T) {
	var logs bytes.Buffer
	m := NewModule(sdkmetric.NewMeterProvider(), "test-datacenter", slog.New(slog.NewTextHandler(&logs, nil)))
	for name, tt := range map[string]struct {
		err  error
		want string
	}{
		"a_gauge":           {m.DefineIntGauge("a_gauge", ""), "description must be set"},
		"a_counter":         {m.DefineIntCounter("a_counter", ""), "description must be set"},
		"a_histogram":       {m.DefineFloatHistogram("a_histogram", "", []float64{1}), "description must be set"},
		"without_buckets":   {m.DefineFloatHistogram("without_buckets", "A histogram.", nil), "boundaries must be set"},
		"with_bad_buckets":  {m.DefineFloatHistogram("with_bad_buckets", "A histogram.", []float64{2, 1}), "must be finite and rise"},
		"no spaces allowed": {m.DefineIntCounter("no spaces allowed", "A counter."), "no spaces allowed"},
		"defined_twice":     {errors.Join(m.DefineFloatHistogram("defined_twice", "A histogram.", []float64{1}), m.DefineFloatHistogram("defined_twice", "A histogram.", nil)), "boundaries must be set"},
	} {
		if tt.err == nil || !strings.Contains(tt.err.Error(), tt.want) {
			t.Errorf("%s: %v, want %q", name, tt.err, tt.want)
		}
		if !strings.Contains(logs.String(), name) {
			t.Errorf("%s is not in the log: %s", name, logs.String())
		}
	}
}

func TestFirstRecordingDecidesTheBuckets(t *testing.T) {
	f := newFixture(t, nil)
	for _, boundaries := range []string{"[1.0, 5.0]", "[7.0]"} {
		if err := f.run("a.star", `metrics.record_histogram("h", 0.5, `+boundaries+`)`); err != nil {
			t.Fatal(err)
		}
	}
	if bounds := buckets(f.collect()["h"]); !slices.Equal(bounds, []float64{1, 5}) {
		t.Errorf("boundaries = %v, want the ones of the first recording", bounds)
	}
}

// Such a call must not take the name away from a good recording.
func TestCallThatRecordsNothingLeavesTheNameFree(t *testing.T) {
	const notRising = "the boundaries of h must be finite and rise"
	for _, tt := range []struct{ name, call, wantErr string }{
		{name: "old function", call: `metrics.record_float_histogram("h", 0.5)`},
		{name: "no boundaries", call: `metrics.record_histogram("h", 0.5, [])`, wantErr: "the boundaries of h must not be empty"},
		{name: "falling boundaries", call: `metrics.record_histogram("h", 0.5, [5.0, 1.0])`, wantErr: notRising},
		{name: "same boundary twice", call: `metrics.record_histogram("h", 0.5, [1.0, 1.0])`, wantErr: notRising},
		{name: "not a number", call: `metrics.record_histogram("h", 0.5, [float("nan")])`, wantErr: notRising},
		{name: "infinite boundary", call: `metrics.record_histogram("h", 0.5, [1.0, float("inf")])`, wantErr: notRising},
		{name: "attribute le", call: `metrics.record_histogram("h", 0.5, [1.0], attrs = {"le": "a"})`, wantErr: "h can't have the attribute le"},
		{name: "attribute le in the old function", call: `metrics.record_float_histogram("h", 0.5, attrs = {"le": "a"})`, wantErr: "h can't have the attribute le"},
		{name: "negative infinite boundary", call: `metrics.record_histogram("h", 0.5, [float("-inf"), 1.0])`, wantErr: notRising},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, nil)
			err := f.run("first.star", tt.call)
			if tt.wantErr == "" && err != nil || tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Errorf("call returned %v, want %q", err, tt.wantErr)
			}
			f.wantGoodRecording()
		})
	}
}

func TestQueryLeavesTheNameFree(t *testing.T) {
	f := newFixture(t, nil)
	inQuery := f.workflow("query.star", `metrics.record_histogram("h", 0.5, [7.0])`)
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterDelayedCallback(func() {
		if _, err := env.QueryWorkflow("record"); err == nil {
			t.Error("a query recorded a metric")
		}
	}, time.Minute)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if err := workflow.SetQueryHandler(ctx, "record", func() (string, error) { return "", inQuery(ctx) }); err != nil {
			return err
		}
		return workflow.Sleep(ctx, time.Hour)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	f.wantGoodRecording()
}

func TestManyRunsRecordWhileGoDefines(t *testing.T) {
	f := newFixture(t, nil)
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			if err := f.module.DefineIntCounter(fmt.Sprintf("go_counter_%d", i), "Defined by Go."); err != nil {
				t.Error(err)
			}
			if err := f.run("a.star", recordings); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	sum := f.collect()["a_counter"].Data.(metricdata.Sum[int64]).DataPoints
	if len(sum) != 1 || sum[0].Value != 40 {
		t.Errorf("counter = %v, want one series with 40", sum)
	}
}

func BenchmarkIncrementByName(b *testing.B) {
	m := NewModule(sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader())), "test-datacenter", slogt.New(b))
	args := IncrementIntCounterArgs{CounterName: "a_counter", IncrementValue: 1, AttributeValues: map[string]string{"cluster": "a", "node": "b"}}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.IncrementIntCounter(b.Context(), args); err != nil {
			b.Fatal(err)
		}
	}
}
