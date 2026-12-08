// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/neilotoole/slogt"
	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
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
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// datacenter_name carries the tenant's configured datacenter, which is neither
// the tenant's identity nor unique across tenants. tenant is emitted alongside
// it so consumers can attribute a script metric to the tenant that recorded it.
func TestScriptMetricsEmitTenantAlongsideDatacenterName(t *testing.T) {
	tenantcontext.ConfigureMetricTenant("configured-default", "", "")
	t.Cleanup(func() { tenantcontext.ConfigureMetricTenant("", "", "") })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	m := NewModule(worker.NewMockWorker(), meterProvider, "test-datacenter", logger)
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenant.DefaultTenantUUID.String())
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenant.DefaultTenantID)

	if _, err := m.IncrementIntCounter(ctx, IncrementIntCounterArgs{
		CounterName:        "maestro_test_counter",
		CounterDescription: "counter used to assert label injection",
		IncrementValue:     1,
	}); err != nil {
		t.Fatalf("IncrementIntCounter() error = %v", err)
	}
	if _, err := m.RecordFloatHistogram(ctx, RecordFloatHistogramArgs{
		HistogramName:        "maestro_test_histogram",
		HistogramDescription: "histogram used to assert label injection",
		HistogramBoundaries:  []float64{1},
		Value:                1,
	}); err != nil {
		t.Fatalf("RecordFloatHistogram() error = %v", err)
	}
	// The gauge writes a companion "<name>_last_updated_timestamp" series, so
	// both halves have to carry the label or the freshness join in the alerts
	// drops the tenant dimension.
	if _, err := m.SetIntGauge(ctx, SetIntGaugeArgs{
		GaugeName:        "maestro_test_gauge",
		GaugeDescription: "gauge used to assert label injection",
		GaugeValue:       1,
	}); err != nil {
		t.Fatalf("SetIntGauge() error = %v", err)
	}

	assertTenantAndDatacenter(t, collectMetricAttrs(t, reader), "configured-default", []string{
		"maestro_test_counter",
		"maestro_test_histogram",
		"maestro_test_gauge",
		"maestro_test_gauge" + telemetry.TimestampMetricSuffix,
	})
}

// Post-gate script runs bypass activity scheduling and record straight from the
// workflow goroutine via tenantAttrFromWorkflow, which reads propagated
// workflow context values rather than an activity context. That is a separate
// code path from the activity entry points, so it is asserted separately.
func TestScriptMetricsEmitTenantFromWorkflowBypassPaths(t *testing.T) {
	tenantcontext.ConfigureMetricTenant("configured-default", "", "")
	t.Cleanup(func() { tenantcontext.ConfigureMetricTenant("", "", "") })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	m := NewModule(worker.NewMockWorker(), meterProvider, "test-datacenter", logger)

	// The bypass helpers resolve instruments from the defined map rather than
	// registering them, so each has to be defined before it can be recorded.
	if err := m.DefineIntCounter("maestro_bypass_counter", "counter used to assert label injection"); err != nil {
		t.Fatalf("DefineIntCounter() error = %v", err)
	}
	if err := m.DefineFloatHistogram("maestro_bypass_histogram", "histogram used to assert label injection", []float64{1}); err != nil {
		t.Fatalf("DefineFloatHistogram() error = %v", err)
	}
	if err := m.DefineIntGauge("maestro_bypass_gauge", "gauge used to assert label injection"); err != nil {
		t.Fatalf("DefineIntGauge() error = %v", err)
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	workflowFn := func(ctx workflow.Context) error {
		ctx = tenantcontext.WithTenantUUID(ctx, tenant.DefaultTenantUUID.String())
		ctx = tenantcontext.WithTenantID(ctx, tenant.DefaultTenantID)

		if _, err := m.incrementIntCounterBypass(ctx, IncrementIntCounterArgs{
			CounterName:    "maestro_bypass_counter",
			IncrementValue: 1,
		}, nil); err != nil {
			return err
		}
		if _, err := m.recordFloatHistogramBypass(ctx, RecordFloatHistogramArgs{
			HistogramName: "maestro_bypass_histogram",
			Value:         1,
		}, nil); err != nil {
			return err
		}
		_, err := m.setIntGaugeBypass(ctx, SetIntGaugeArgs{
			GaugeName:  "maestro_bypass_gauge",
			GaugeValue: 1,
		}, nil)
		return err
	}

	env.ExecuteWorkflow(workflowFn)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	assertTenantAndDatacenter(t, collectMetricAttrs(t, reader), "configured-default", []string{
		"maestro_bypass_counter",
		"maestro_bypass_histogram",
		"maestro_bypass_gauge",
		"maestro_bypass_gauge" + telemetry.TimestampMetricSuffix,
	})
}

type sharedWarnCapture struct {
	inner slog.Handler
	mu    *sync.Mutex
	warns *[]string
}

func (h sharedWarnCapture) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h sharedWarnCapture) Handle(ctx context.Context, r slog.Record) error {
	if r.Level == slog.LevelWarn {
		h.mu.Lock()
		*h.warns = append(*h.warns, r.Message)
		h.mu.Unlock()
	}
	return h.inner.Handle(ctx, r)
}

func (h sharedWarnCapture) WithAttrs(attrs []slog.Attr) slog.Handler {
	return sharedWarnCapture{inner: h.inner.WithAttrs(attrs), mu: h.mu, warns: h.warns}
}

func (h sharedWarnCapture) WithGroup(name string) slog.Handler {
	return sharedWarnCapture{inner: h.inner.WithGroup(name), mu: h.mu, warns: h.warns}
}

func TestMetrics_SharedProviderDescriptionDriftKeepsScrapeHealthy(t *testing.T) {
	promReg := promclient.NewRegistry()
	promExp, err := otelprom.New(otelprom.WithRegisterer(promReg))
	if err != nil {
		t.Fatalf("otelprom.New() error = %v", err)
	}
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(promExp),
		sdkmetric.WithReader(reader),
	)

	var warnMu sync.Mutex
	var warns []string
	baseLogger := slogt.New(t)
	logger := slog.New(sharedWarnCapture{inner: baseLogger.Handler(), mu: &warnMu, warns: &warns})

	// Two separate modules sharing one Prometheus-backed MeterProvider.
	m1 := NewModule(worker.NewMockWorker(), mp, "dc-1", logger)
	m2 := NewModule(worker.NewMockWorker(), mp, "dc-2", logger)

	ctx := context.Background()
	if _, err := m1.IncrementIntCounter(ctx, IncrementIntCounterArgs{
		CounterName:        "drift_counter",
		CounterDescription: "description version A",
		IncrementValue:     2,
	}); err != nil {
		t.Fatalf("m1 IncrementIntCounter error = %v", err)
	}
	if _, err := m2.IncrementIntCounter(ctx, IncrementIntCounterArgs{
		CounterName:        "drift_counter",
		CounterDescription: "description version B",
		IncrementValue:     3,
	}); err != nil {
		t.Fatalf("m2 IncrementIntCounter error = %v", err)
	}

	if _, err := m1.SetIntGauge(ctx, SetIntGaugeArgs{
		GaugeName:        "drift_gauge",
		GaugeDescription: "gauge desc A",
		GaugeValue:       10,
	}); err != nil {
		t.Fatalf("m1 SetIntGauge error = %v", err)
	}
	if _, err := m2.SetIntGauge(ctx, SetIntGaugeArgs{
		GaugeName:        "drift_gauge",
		GaugeDescription: "gauge desc B",
		GaugeValue:       20,
	}); err != nil {
		t.Fatalf("m2 SetIntGauge error = %v", err)
	}

	if _, err := m1.RecordFloatHistogram(ctx, RecordFloatHistogramArgs{
		HistogramName:        "drift_histogram",
		HistogramDescription: "hist desc A",
		HistogramBoundaries:  []float64{1, 5},
		Value:                2.0,
	}); err != nil {
		t.Fatalf("m1 RecordFloatHistogram error = %v", err)
	}
	if _, err := m2.RecordFloatHistogram(ctx, RecordFloatHistogramArgs{
		HistogramName:        "drift_histogram",
		HistogramDescription: "hist desc B",
		HistogramBoundaries:  []float64{2, 10},
		Value:                4.0,
	}); err != nil {
		t.Fatalf("m2 RecordFloatHistogram error = %v", err)
	}

	// Scrape real Prometheus HTTP handler — must stay HTTP 200 with zero duplicate-family 500s.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	promhttp.HandlerFor(promReg, promhttp.HandlerOpts{}).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("Prometheus GET /metrics status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, metricName := range []string{"drift_counter", "drift_gauge", "drift_histogram"} {
		if !strings.Contains(body, metricName) {
			t.Errorf("Prometheus scrape missing %q:\n%s", metricName, body)
		}
	}

	collected := collectMetricsByName(t, reader)
	if got := sumCounterPoints(t, collected["drift_counter"]); got != 5 {
		t.Errorf("drift_counter sum = %d, want 5", got)
	}
	if got := collected["drift_counter"].Description; got != "description version A" {
		t.Errorf("drift_counter description = %q, want first-established description", got)
	}
	warnMu.Lock()
	warnCount := len(warns)
	warnMu.Unlock()
	if warnCount < 3 {
		t.Errorf("expected at least 3 drift warnings across counter/gauge/histogram, got %d", warnCount)
	}
}

func TestMetrics_ReplayingBypassDoesNotEstablishInstrument(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	m := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

	const workflowName = "replay-bypass-no-establish"
	replayScript := &scriptrt.Script{
		Name: "stale.star",
		Contents: `
metrics.define_int_gauge("replay_gauge", "stale replay description")
metrics.define_int_counter("replay_counter", "stale replay description")
metrics.define_float_histogram("replay_hist", "stale replay description", [1, 2])

def run():
    metrics.set_int_gauge("replay_gauge", 1)
    metrics.increment_int_counter("replay_counter", 1)
    metrics.record_float_histogram("replay_hist", 1.5)
`,
	}

	replayer := temporalworker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		s, err := rt.LoadScript(replayScript, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		fn, err := s.GetGlobal("run")
		if err != nil {
			return err
		}
		_, err = s.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	}, workflow.RegisterOptions{Name: workflowName})

	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(logger), postBypassMetricsHistory(t, workflowName)); err != nil {
		t.Fatalf("replay failed: %v", err)
	}

	// Replaying workflow must not have established any OTel instruments.
	if len(m.registry.instruments) != 0 {
		t.Fatalf("replaying bypass established %d instruments, want 0", len(m.registry.instruments))
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	if len(rm.ScopeMetrics) != 0 {
		t.Fatalf("replaying bypass emitted metrics: %+v", rm.ScopeMetrics)
	}

	// Subsequent live run must establish the instruments with the live definitions.
	liveScript := &scriptrt.Script{
		Name: "live.star",
		Contents: `
metrics.define_int_gauge("replay_gauge", "live description")
metrics.define_int_counter("replay_counter", "live description")
metrics.define_float_histogram("replay_hist", "live description", [10, 20])

def run():
    metrics.set_int_gauge("replay_gauge", 2)
    metrics.increment_int_counter("replay_counter", 3)
    metrics.record_float_histogram("replay_hist", 15.0)
`,
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s, err := rt.LoadScript(liveScript, scriptrt.WithWorkflowContext(ctx))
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
		t.Fatalf("live workflow error = %v", err)
	}

	collected := collectMetricsByName(t, reader)
	for _, name := range []string{"replay_gauge", "replay_counter", "replay_hist"} {
		got := collected[name]
		if got.Description != "live description" {
			t.Errorf("%s description = %q, want %q", name, got.Description, "live description")
		}
	}
	histData, ok := collected["replay_hist"].Data.(metricdata.Histogram[float64])
	if !ok || len(histData.DataPoints) == 0 || !slices.Equal(histData.DataPoints[0].Bounds, []float64{10, 20}) {
		t.Errorf("replay_hist bounds = %+v, want [10 20]", collected["replay_hist"].Data)
	}
}

func TestMetrics_CrossKindConflictRejected(t *testing.T) {
	promReg := promclient.NewRegistry()
	promExp, err := otelprom.New(otelprom.WithRegisterer(promReg))
	if err != nil {
		t.Fatalf("otelprom.New() error = %v", err)
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(promExp))
	logger := slogt.New(t)

	m1 := NewModule(worker.NewMockWorker(), mp, "dc-1", logger)
	m2 := NewModule(worker.NewMockWorker(), mp, "dc-2", logger)

	ctx := context.Background()
	if _, err := m1.IncrementIntCounter(ctx, IncrementIntCounterArgs{
		CounterName:        "shared_family",
		CounterDescription: "counter first",
		IncrementValue:     1,
	}); err != nil {
		t.Fatalf("m1 IncrementIntCounter error = %v", err)
	}

	// Direct activity callers on a different kind must receive an error.
	if _, err := m2.SetIntGauge(ctx, SetIntGaugeArgs{
		GaugeName:        "shared_family",
		GaugeDescription: "gauge conflict",
		GaugeValue:       5,
	}); err == nil {
		t.Fatal("expected cross-kind conflict error from SetIntGauge, got nil")
	}
	if _, err := m2.RecordFloatHistogram(ctx, RecordFloatHistogramArgs{
		HistogramName:        "shared_family",
		HistogramDescription: "histogram conflict",
		HistogramBoundaries:  []float64{1, 2},
		Value:                1.5,
	}); err == nil {
		t.Fatal("expected cross-kind conflict error from RecordFloatHistogram, got nil")
	}

	// Workflow bypass helpers must log and skip without failing the workflow.
	if err := m2.DefineIntGauge("shared_family", "gauge conflict"); err != nil {
		t.Fatal(err)
	}
	if err := m2.DefineFloatHistogram("shared_family", "histogram conflict", []float64{1, 2}); err != nil {
		t.Fatal(err)
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if _, err := m2.SetIntGaugeFromWorkflow(ctx, SetIntGaugeArgs{GaugeName: "shared_family", GaugeValue: 5}); err != nil {
			return err
		}
		_, err := m2.RecordFloatHistogramFromWorkflow(ctx, RecordFloatHistogramArgs{HistogramName: "shared_family", Value: 1.5})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("bypass workflow failed on cross-kind conflict: %v", err)
	}

	// Prometheus scrape must remain HTTP 200 with no duplicate collector registered.
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(promReg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("Prometheus GET /metrics status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
}

func TestMetrics_EmptyDescriptionPreGateActivity(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	// Workflow-side and cold activity-side modules share no Starlark m.defined* entries.
	wfMod := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)
	actMod := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)
	ctx := context.Background()

	if _, err := actMod.SetIntGauge(ctx, SetIntGaugeArgs{
		GaugeName:          "empty_desc_gauge",
		GaugeDescription:   "",
		DescriptionDefined: true,
		GaugeValue:         9,
	}); err != nil {
		t.Fatalf("SetIntGauge with empty defined description failed: %v", err)
	}
	if _, err := actMod.IncrementIntCounter(ctx, IncrementIntCounterArgs{
		CounterName:        "empty_desc_counter",
		CounterDescription: "",
		DescriptionDefined: true,
		IncrementValue:     4,
	}); err != nil {
		t.Fatalf("IncrementIntCounter with empty defined description failed: %v", err)
	}
	if _, err := actMod.RecordFloatHistogram(ctx, RecordFloatHistogramArgs{
		HistogramName:        "empty_desc_hist",
		HistogramDescription: "",
		DescriptionDefined:   true,
		HistogramBoundaries:  []float64{1, 5},
		Value:                2.5,
	}); err != nil {
		t.Fatalf("RecordFloatHistogram with empty defined description failed: %v", err)
	}

	// Legacy direct caller omitting both description and DescriptionDefined still fails if undeclared.
	if _, err := actMod.SetIntGauge(ctx, SetIntGaugeArgs{
		GaugeName:  "undeclared_legacy_gauge",
		GaugeValue: 1,
	}); err == nil {
		t.Fatal("expected undeclared legacy activity call without DescriptionDefined to fail")
	}

	// Verify workflow pre-gate path sets DescriptionDefined=true and executes
	// end-to-end against cold activity worker actMod (which has no Starlark m.defined*).
	var capturedGauge SetIntGaugeArgs
	var capturedCounter IncrementIntCounterArgs
	var capturedHist RecordFloatHistogramArgs

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
		capturedGauge = args
		return actMod.SetIntGauge(ctx, args)
	}, activity.RegisterOptions{Name: "metrics/set_int_gauge"})
	env.RegisterActivityWithOptions(func(ctx context.Context, args IncrementIntCounterArgs) (*IncrementIntCounterResult, error) {
		capturedCounter = args
		return actMod.IncrementIntCounter(ctx, args)
	}, activity.RegisterOptions{Name: "metrics/increment_int_counter"})
	env.RegisterActivityWithOptions(func(ctx context.Context, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
		capturedHist = args
		return actMod.RecordFloatHistogram(ctx, args)
	}, activity.RegisterOptions{Name: "metrics/record_float_histogram"})

	sessionDefs := newMetricDefinitions()
	_ = sessionDefs.defineIntGauge("star_empty_g", "")
	_ = sessionDefs.defineIntCounter("star_empty_c", "")
	_ = sessionDefs.defineFloatHistogram("star_empty_h", "", []float64{1, 2})

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if _, err := wfMod.setIntGaugeActivity(ctx, SetIntGaugeArgs{GaugeName: "star_empty_g", GaugeValue: 3}, sessionDefs); err != nil {
			return err
		}
		if _, err := wfMod.incrementIntCounterActivity(ctx, IncrementIntCounterArgs{CounterName: "star_empty_c", IncrementValue: 2}, sessionDefs); err != nil {
			return err
		}
		_, err := wfMod.recordFloatHistogramActivity(ctx, RecordFloatHistogramArgs{HistogramName: "star_empty_h", Value: 1.5}, sessionDefs)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("pre-gate workflow error = %v", err)
	}
	if !capturedGauge.DescriptionDefined || !capturedCounter.DescriptionDefined || !capturedHist.DescriptionDefined {
		t.Fatalf("expected DescriptionDefined=true on all pre-gate activity args: gauge=%+v counter=%+v hist=%+v",
			capturedGauge, capturedCounter, capturedHist)
	}
}

func TestMetrics_RejectInvalidHistogramBoundaries(t *testing.T) {
	logger := slogt.New(t)
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()))
	m := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)

	invalid := []struct {
		name       string
		boundaries []float64
	}{
		{name: "empty", boundaries: nil},
		{name: "descending", boundaries: []float64{2, 1}},
		{name: "duplicate", boundaries: []float64{1, 1, 2}},
		{name: "nan", boundaries: []float64{1, math.NaN(), 3}},
		{name: "pos_inf", boundaries: []float64{1, math.Inf(1)}},
		{name: "neg_inf", boundaries: []float64{math.Inf(-1), 1}},
	}
	for _, tc := range invalid {
		t.Run("native_"+tc.name, func(t *testing.T) {
			if err := m.DefineFloatHistogram("bad_hist_"+tc.name, "desc", tc.boundaries); err == nil {
				t.Fatalf("DefineFloatHistogram(%v) succeeded, want error", tc.boundaries)
			}
		})
	}

	// Starlark define_float_histogram also rejects invalid boundaries before OTel registration.
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
	for _, script := range []string{
		`metrics.define_float_histogram("h", "d", [])`,
		`metrics.define_float_histogram("h", "d", [2, 1])`,
		`metrics.define_float_histogram("h", "d", [1, 1])`,
		`metrics.define_float_histogram("h", "d", [float("nan")])`,
		`metrics.define_float_histogram("h", "d", [float("inf")])`,
	} {
		if _, err := rt.LoadScript(&scriptrt.Script{Name: "bad_bounds.star", Contents: script}); err == nil {
			t.Fatalf("LoadScript(%s) succeeded, want boundary validation error", script)
		}
	}

	// Failed OTel registration must never be cached in the shared registry.
	failMP := &failingOnceMeterProvider{MeterProvider: mp}
	mFail := NewModule(worker.NewMockWorker(), failMP, "test-dc", logger)
	if _, err := mFail.RecordFloatHistogram(context.Background(), RecordFloatHistogramArgs{
		HistogramName:        "retry_hist",
		HistogramDescription: "desc",
		HistogramBoundaries:  []float64{1, 2},
		Value:                1.5,
	}); err == nil {
		t.Fatal("expected first OTel registration attempt to fail")
	}
	if _, cached := mFail.registry.instruments["retry_hist"]; cached {
		t.Fatal("failed OTel registration was cached in registry")
	}
	if _, err := mFail.RecordFloatHistogram(context.Background(), RecordFloatHistogramArgs{
		HistogramName:        "retry_hist",
		HistogramDescription: "desc",
		HistogramBoundaries:  []float64{1, 2},
		Value:                1.5,
	}); err != nil {
		t.Fatalf("retry after transient OTel registration failure failed: %v", err)
	}
}

type failingOnceMeterProvider struct {
	metric.MeterProvider
	failed bool
}

func (p *failingOnceMeterProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return &failingOnceMeter{Meter: p.MeterProvider.Meter(name, opts...), provider: p}
}

type failingOnceMeter struct {
	metric.Meter
	provider *failingOnceMeterProvider
}

func (m *failingOnceMeter) Float64Histogram(name string, opts ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	if !m.provider.failed {
		m.provider.failed = true
		return nil, context.DeadlineExceeded
	}
	return m.Meter.Float64Histogram(name, opts...)
}

type nonComparableMeterProvider struct {
	metric.MeterProvider
	uncomparable []string
}

type interfaceWrappedNonComparableMeterProvider struct {
	metric.MeterProvider
	payload any
}

func TestMetrics_NonComparableMeterProviderDoesNotPanic(t *testing.T) {
	logger := slogt.New(t)
	reader := sdkmetric.NewManualReader()
	baseMP := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	for name, mp := range map[string]metric.MeterProvider{
		"slice_field":              nonComparableMeterProvider{MeterProvider: baseMP, uncomparable: []string{"a"}},
		"interface_wrapping_slice": interfaceWrappedNonComparableMeterProvider{MeterProvider: baseMP, payload: []int{1}},
	} {
		t.Run(name, func(t *testing.T) {
			m := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)
			ctx := context.Background()
			if _, err := m.IncrementIntCounter(ctx, IncrementIntCounterArgs{
				CounterName:        "nc_counter_" + name,
				CounterDescription: "desc",
				IncrementValue:     1,
			}); err != nil {
				t.Fatalf("IncrementIntCounter error = %v", err)
			}
			if _, err := m.SetIntGauge(ctx, SetIntGaugeArgs{
				GaugeName:        "nc_gauge_" + name,
				GaugeDescription: "desc",
				GaugeValue:       2,
			}); err != nil {
				t.Fatalf("SetIntGauge error = %v", err)
			}
			if _, err := m.RecordFloatHistogram(ctx, RecordFloatHistogramArgs{
				HistogramName:        "nc_hist_" + name,
				HistogramDescription: "desc",
				HistogramBoundaries:  []float64{1, 5},
				Value:                3.0,
			}); err != nil {
				t.Fatalf("RecordFloatHistogram error = %v", err)
			}
		})
	}
}

func postBypassMetricsHistory(t *testing.T, workflowName string) *historypb.History {
	t.Helper()
	payloads := func(v any) *commonpb.Payloads {
		p, err := converter.GetDefaultDataConverter().ToPayloads(v)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	h := &historypb.History{}
	add := func(ev *historypb.HistoryEvent) int64 {
		ev.EventId = int64(len(h.Events) + 1)
		h.Events = append(h.Events, ev)
		return ev.EventId
	}
	add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				WorkflowType: &commonpb.WorkflowType{Name: workflowName},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "metrics-replay"},
			},
		},
	})
	sched := add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
			WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{},
		},
	})
	started := add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED})
	completed := add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{
			WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
				ScheduledEventId: sched,
				StartedEventId:   started,
			},
		},
	})
	add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
		Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{
			MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
				MarkerName:                   "Version",
				WorkflowTaskCompletedEventId: completed,
				Details: map[string]*commonpb.Payloads{
					"change-id": payloads("metrics-bypass-activity"),
					"version":   payloads(1),
				},
			},
		},
	})
	add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
		Attributes: &historypb.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{
			UpsertWorkflowSearchAttributesEventAttributes: &historypb.UpsertWorkflowSearchAttributesEventAttributes{
				WorkflowTaskCompletedEventId: completed,
				SearchAttributes: &commonpb.SearchAttributes{
					IndexedFields: map[string]*commonpb.Payload{
						"TemporalChangeVersion": payloads([]string{"metrics-bypass-activity-1"}).Payloads[0],
					},
				},
			},
		},
	})
	add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
			WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
				WorkflowTaskCompletedEventId: completed,
			},
		},
	})
	return h
}

func collectMetricsByName(t *testing.T, reader *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	out := make(map[string]metricdata.Metrics)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

func sumCounterPoints(t *testing.T, m metricdata.Metrics) int64 {
	t.Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("%s has data type %T, want Sum[int64]", m.Name, m.Data)
	}
	var total int64
	for _, dp := range sum.DataPoints {
		total += dp.Value
	}
	return total
}

// collectMetricAttrs flushes the reader and returns the attribute set of each
// collected metric's first data point, keyed by metric name.
func collectMetricAttrs(t *testing.T, reader *sdkmetric.ManualReader) map[string]map[string]string {
	t.Helper()

	var resourceMetrics metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &resourceMetrics); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}

	seen := map[string]map[string]string{}
	for _, scopeMetrics := range resourceMetrics.ScopeMetrics {
		for _, collected := range scopeMetrics.Metrics {
			var points []attribute.Set
			switch data := collected.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					points = append(points, dp.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					points = append(points, dp.Attributes)
				}
			case metricdata.Gauge[int64]:
				for _, dp := range data.DataPoints {
					points = append(points, dp.Attributes)
				}
			case metricdata.Gauge[float64]:
				for _, dp := range data.DataPoints {
					points = append(points, dp.Attributes)
				}
			default:
				t.Fatalf("%s has unexpected data type %T", collected.Name, collected.Data)
			}
			if len(points) == 0 {
				t.Fatalf("%s collected no data points", collected.Name)
			}
			attrs := map[string]string{}
			for _, attr := range points[0].ToSlice() {
				attrs[string(attr.Key)] = attr.Value.AsString()
			}
			seen[collected.Name] = attrs
		}
	}
	return seen
}

func assertTenantAndDatacenter(t *testing.T, seen map[string]map[string]string, wantTenant string, names []string) {
	t.Helper()

	for _, name := range names {
		attrs, ok := seen[name]
		if !ok {
			t.Fatalf("metric %s not collected", name)
		}
		if got := attrs["tenant"]; got != wantTenant {
			t.Errorf("%s tenant = %q, want %q", name, got, wantTenant)
		}
		if got := attrs["datacenter_name"]; got != "test-datacenter" {
			t.Errorf("%s datacenter_name = %q, want %q", name, got, "test-datacenter")
		}
	}
}
