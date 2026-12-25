// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

/*
The metrics package exposes the ability to define and push metrics via OpenTelemetry.

When defining new metrics, please conform to the naming convention at
https://opentelemetry.io/docs/specs/semconv/general/metrics/
*/
package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// noDescription describes a metric that is recorded without a definition. It can't be empty:
// the metrics page can't show the metric if another one with the same name has a description.
const noDescription = "Recorded without a description."

// Module records metrics by name. OpenTelemetry keeps one metric for each name and description,
// so the module doesn't. It holds only the metrics that Go modules define, with their own
// description and buckets. Scripts can't add to them.
type Module struct {
	gauges     sync.Map // name to *telemetry.TimestampedIntGauge
	counters   sync.Map // name to metric.Int64Counter
	histograms sync.Map // name to metric.Float64Histogram

	meter      metric.Meter
	datacenter string
	logger     *slog.Logger
	// bgCtx is for the OTel calls of the *FromWorkflow methods. It is built in NewModule
	// because workflow code can't call context.Background.
	bgCtx context.Context
}

// NewModule creates a new metrics module
func NewModule(mp metric.MeterProvider, datacenter string, logger *slog.Logger) *Module {
	m := &Module{
		meter:      mp.Meter("maestro-metrics", metric.WithInstrumentationVersion("1.0.0")),
		datacenter: datacenter,
		logger:     logger.With("module", "metrics"),
	}
	// OTel needs a context.Context, and context.Background() has no side effect.
	//constructorcheck:ignore
	m.bgCtx = context.Background()
	return m
}

func (m *Module) Doc() string {
	return "This module provides utilities for recording workflow metrics."
}

func (m *Module) Bindings() scriptrt.StarDict {
	name := scriptrt.Param{Name: "name", Doc: "The name of the metric."}
	description := scriptrt.Param{Name: "description", Doc: "The description of the metric."}
	attrs := scriptrt.Param{Name: "attrs", Doc: "A dict of attribute key-value pairs. Put values that vary here and not into the name, because each name stays in memory until the orchestrator restarts. A histogram can't have the attribute le.", Optional: true, Default: map[string]string{}}
	// define_* list the Declarer so that a workflow still can't call them.
	return scriptrt.StarDict{
		"define_int_gauge": scriptrt.MakeStarFn(
			"Deprecated: does nothing, because set_int_gauge needs only the name of the gauge. No removal release is scheduled.",
			[]scriptrt.Param{name, description}, []scriptrt.Return{},
			func(_ *scriptrt.Declarer, _, _ string) error { return nil },
			scriptrt.AllowDuringValidation(),
		),
		"set_int_gauge": scriptrt.MakeStarFn(
			"Sets the value of an integer gauge metric.",
			[]scriptrt.Param{name, {Name: "value", Doc: "The value to set."}, attrs},
			[]scriptrt.Return{{Name: "count", Doc: "The value of the metric."}},
			func(ctx workflow.Context, name string, value int64, attrs map[string]string) (int64, error) {
				_, err := m.SetIntGaugeFromWorkflow(ctx, SetIntGaugeArgs{GaugeName: name, GaugeValue: value, AttributeValues: attrs})
				return value, err
			},
		),
		"define_int_counter": scriptrt.MakeStarFn(
			"Deprecated: does nothing, because increment_int_counter needs only the name of the counter. No removal release is scheduled.",
			[]scriptrt.Param{name, description}, []scriptrt.Return{},
			func(_ *scriptrt.Declarer, _, _ string) error { return nil },
			scriptrt.AllowDuringValidation(),
		),
		"increment_int_counter": scriptrt.MakeStarFn(
			"Increments an integer counter metric.",
			[]scriptrt.Param{name, {Name: "value", Doc: "The value to increment the metric by."}, attrs},
			[]scriptrt.Return{{Name: "count", Doc: "The count value of the metric."}},
			func(ctx workflow.Context, name string, value int64, attrs map[string]string) (int64, error) {
				if _, err := m.IncrementIntCounterFromWorkflow(ctx, IncrementIntCounterArgs{CounterName: name, IncrementValue: value, AttributeValues: attrs}); err != nil {
					return 0, fmt.Errorf("failed to increment int counter: %w", err)
				}
				return value, nil
			},
		),
		"define_float_histogram": scriptrt.MakeStarFn(
			"Deprecated: does nothing, because record_histogram takes the boundaries. No removal release is scheduled.",
			[]scriptrt.Param{name, description, {Name: "boundaries", Doc: "The boundaries of the histogram."}}, []scriptrt.Return{},
			func(_ *scriptrt.Declarer, _, _ string, _ []float64) error { return nil },
			scriptrt.AllowDuringValidation(),
		),
		"record_float_histogram": scriptrt.MakeStarFn(
			"Deprecated: records only in a histogram that Go code defines in this module. Use record_histogram, which takes the boundaries. No removal release is scheduled.",
			[]scriptrt.Param{name, {Name: "value", Doc: "The value to record."}, attrs},
			[]scriptrt.Return{{Name: "value", Doc: "The value."}},
			func(ctx workflow.Context, name string, value float64, attrs map[string]string) (float64, error) {
				_, err := m.RecordFloatHistogramFromWorkflow(ctx, RecordFloatHistogramArgs{HistogramName: name, Value: value, AttributeValues: attrs})
				return value, err
			},
		),
		"record_histogram": scriptrt.MakeStarFn(
			"Records a value in a histogram metric.",
			[]scriptrt.Param{
				name,
				{Name: "value", Doc: "The value to record."},
				{Name: "boundaries", Doc: "The boundaries of the histogram's buckets, finite and rising. The first recording of a name decides them until the orchestrator restarts, also if another tenant made it. A histogram that Go code defines in this module keeps its own."},
				attrs,
			},
			[]scriptrt.Return{{Name: "value", Doc: "The recorded value."}},
			func(ctx workflow.Context, name string, value float64, boundaries []float64, attrs map[string]string) (float64, error) {
				if len(boundaries) == 0 {
					return 0, fmt.Errorf("the boundaries of %s must not be empty", name)
				}
				_, err := m.RecordFloatHistogramFromWorkflow(ctx, RecordFloatHistogramArgs{HistogramName: name, HistogramBoundaries: boundaries, Value: value, AttributeValues: attrs})
				return value, err
			},
		),
	}
}

// Go modules define their metrics with a description and buckets. Please conform to the
// naming convention at https://opentelemetry.io/docs/specs/semconv/general/metrics/

// DefineIntGauge defines a gauge, whose value can go up or down.
func (m *Module) DefineIntGauge(name, description string) error {
	return m.define(&m.gauges, name, description, func() (any, error) { return m.newGauge(name, description) })
}

// DefineIntCounter defines a counter, whose value can only go up.
func (m *Module) DefineIntCounter(name, description string) error {
	return m.define(&m.counters, name, description, func() (any, error) { return m.newCounter(name, description) })
}

// DefineFloatHistogram defines a histogram, which records the distribution of values over time.
func (m *Module) DefineFloatHistogram(name, description string, boundaries []float64) error {
	return m.define(&m.histograms, name, description, func() (any, error) {
		if len(boundaries) == 0 {
			return nil, errors.New("boundaries must be set")
		}
		if err := checkBoundaries(name, boundaries); err != nil {
			return nil, err
		}
		return m.newHistogram(name, description, boundaries)
	})
}

// define keeps the first definition of a name. It logs an error as well, because most modules
// don't check it.
func (m *Module) define(defined *sync.Map, name, description string, create func() (any, error)) error {
	var created any
	err := errors.New("description must be set")
	if description != "" {
		created, err = create()
	}
	if err != nil {
		m.logger.Error("failed to define metric", "metric", name, "err", err)
		return fmt.Errorf("failed to define metric %q: %w", name, err)
	}
	defined.LoadOrStore(name, created)
	return nil
}

// OpenTelemetry returns the same metric for the same name and description, so these can be
// called for every recording.

func (m *Module) newGauge(name, description string) (*telemetry.TimestampedIntGauge, error) {
	return telemetry.NewTimestampedIntGauge(m.meter, telemetry.TimestampedIntGaugeConfig{GaugeName: name, GaugeDescription: description})
}

func (m *Module) newCounter(name, description string) (metric.Int64Counter, error) {
	return m.meter.Int64Counter(name, metric.WithDescription(description))
}

func (m *Module) newHistogram(name, description string, boundaries []float64) (metric.Float64Histogram, error) {
	return m.meter.Float64Histogram(name, metric.WithDescription(description), metric.WithExplicitBucketBoundaries(boundaries...))
}

func (m *Module) gauge(name string) (*telemetry.TimestampedIntGauge, error) {
	if defined, ok := m.gauges.Load(name); ok {
		return defined.(*telemetry.TimestampedIntGauge), nil
	}
	return m.newGauge(name, noDescription)
}

func (m *Module) counter(name string) (metric.Int64Counter, error) {
	if defined, ok := m.counters.Load(name); ok {
		return defined.(metric.Int64Counter), nil
	}
	return m.newCounter(name, noDescription)
}

func (m *Module) histogram(name string, boundaries []float64) (metric.Float64Histogram, error) {
	if defined, ok := m.histograms.Load(name); ok {
		return defined.(metric.Float64Histogram), nil
	}
	if len(boundaries) == 0 {
		// OpenTelemetry's default buckets would stay for every later recording of the name.
		return nil, errors.New("the histogram needs boundaries")
	}
	return m.newHistogram(name, noDescription, boundaries)
}

// attributes adds the datacenter and the tenant to what the caller recorded. The datacenter is
// configured for the tenant and is not unique across tenants, so both are there.
func (m *Module) attributes(values map[string]string, tenant identity.TenantIdentity) metric.MeasurementOption {
	attrs := make([]attribute.KeyValue, 0, len(values)+2)
	for _, name := range workflow.DeterministicKeys(values) {
		attrs = append(attrs, attribute.String(name, values[name]))
	}
	return metric.WithAttributes(append(attrs, attribute.String("datacenter_name", m.datacenter), attribute.String("tenant", tenantcontext.ResolveMetricTenant(tenant)))...)
}

type (
	SetIntGaugeArgs struct {
		GaugeName       string
		GaugeValue      int64
		AttributeValues map[string]string
	}
	SetIntGaugeResult struct {
		Count int64
	}
	IncrementIntCounterArgs struct {
		CounterName     string
		IncrementValue  int64
		AttributeValues map[string]string
	}
	IncrementIntCounterResult struct {
		Count int64
	}
	RecordFloatHistogramArgs struct {
		HistogramName string
		// HistogramBoundaries are used if no Go module defines the histogram.
		HistogramBoundaries []float64
		Value               float64
		AttributeValues     map[string]string
	}
	RecordFloatHistogramResult struct {
		Value float64
	}
)

// Tests use a nil *Module, which records nothing.

// SetIntGauge records a gauge from Go code outside a workflow.
func (m *Module) SetIntGauge(ctx context.Context, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
	if m != nil {
		gauge, err := m.gauge(args.GaugeName)
		if err != nil {
			return nil, err
		}
		gauge.Record(ctx, args.GaugeValue, m.attributes(args.AttributeValues, tenantcontext.ExecutionTenantIdentityFromContext(ctx)))
	}
	return &SetIntGaugeResult{Count: args.GaugeValue}, nil
}

// IncrementIntCounter increments a counter from Go code outside a workflow.
func (m *Module) IncrementIntCounter(ctx context.Context, args IncrementIntCounterArgs) (*IncrementIntCounterResult, error) {
	if m != nil {
		if err := args.check(); err != nil {
			return nil, err
		}
		counter, err := m.counter(args.CounterName)
		if err != nil {
			return nil, err
		}
		counter.Add(ctx, args.IncrementValue, m.attributes(args.AttributeValues, tenantcontext.ExecutionTenantIdentityFromContext(ctx)))
	}
	return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
}

// RecordFloatHistogram records a histogram value from Go code outside a workflow.
func (m *Module) RecordFloatHistogram(ctx context.Context, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	if m != nil {
		if err := args.check(); err != nil {
			return nil, err
		}
		histogram, err := m.histogram(args.HistogramName, args.HistogramBoundaries)
		if err != nil {
			return nil, err
		}
		histogram.Record(ctx, args.Value, m.attributes(args.AttributeValues, tenantcontext.ExecutionTenantIdentityFromContext(ctx)))
	}
	return &RecordFloatHistogramResult{Value: args.Value}, nil
}

func (a IncrementIntCounterArgs) check() error {
	if a.IncrementValue < 0 {
		return fmt.Errorf("Metric %s is a counter and cannot be decremented, negative value %v is not allowed", a.CounterName, a.IncrementValue)
	}
	return nil
}

func (a RecordFloatHistogramArgs) check() error {
	if _, reserved := a.AttributeValues["le"]; reserved {
		// The metrics page uses it for the boundaries. Prometheus can't read a page that has it twice.
		return fmt.Errorf("the histogram %s can't have the attribute le", a.HistogramName)
	}
	return checkBoundaries(a.HistogramName, a.HistogramBoundaries)
}

// checkBoundaries returns an error for boundaries that don't rise, because OpenTelemetry would
// then refuse the name for later recordings too. A NaN compares with nothing, and the last bucket
// has no upper limit anyway.
func checkBoundaries(name string, boundaries []float64) error {
	for i, boundary := range boundaries {
		if math.IsNaN(boundary) || math.IsInf(boundary, 0) || i > 0 && boundary <= boundaries[i-1] {
			return fmt.Errorf("the boundaries of %s must be finite and rise, got %v", name, boundaries)
		}
	}
	return nil
}

// The *FromWorkflow methods record from a workflow, and nothing while it replays. A metric that
// can't be recorded is only logged: it depends on the worker, so an error could break a replay.

// markForPreviousRelease writes the marker that the previous release looks for. Without it, that
// release schedules an activity for the metric and can't continue the run after a rollback.
//
// TODO: Remove it when no deployment can go back to a release with the metrics activities. A query
// that records a metric fails only because of the marker, so something else has to refuse it then.
func markForPreviousRelease(ctx workflow.Context) {
	workflow.GetVersion(ctx, "metrics-bypass-activity", workflow.DefaultVersion, 1)
}

// SetIntGaugeFromWorkflow records a gauge from a workflow.
func (m *Module) SetIntGaugeFromWorkflow(ctx workflow.Context, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
	if m == nil {
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	markForPreviousRelease(ctx)
	if !workflow.IsReplaying(ctx) {
		if gauge, err := m.gauge(args.GaugeName); err != nil {
			workflow.GetLogger(ctx).Error("cannot record gauge", "name", args.GaugeName, "error", err)
		} else {
			gauge.RecordAt(m.bgCtx, args.GaugeValue, workflow.Now(ctx), m.attributes(args.AttributeValues, tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx)))
		}
	}
	return &SetIntGaugeResult{Count: args.GaugeValue}, nil
}

// IncrementIntCounterFromWorkflow increments a counter from a workflow.
func (m *Module) IncrementIntCounterFromWorkflow(ctx workflow.Context, args IncrementIntCounterArgs) (*IncrementIntCounterResult, error) {
	if m == nil {
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	markForPreviousRelease(ctx)
	if err := args.check(); err != nil {
		return nil, err
	}
	if !workflow.IsReplaying(ctx) {
		if counter, err := m.counter(args.CounterName); err != nil {
			workflow.GetLogger(ctx).Error("cannot increment counter", "name", args.CounterName, "error", err)
		} else {
			counter.Add(m.bgCtx, args.IncrementValue, m.attributes(args.AttributeValues, tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx)))
		}
	}
	return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
}

// RecordFloatHistogramFromWorkflow records a histogram value from a workflow.
func (m *Module) RecordFloatHistogramFromWorkflow(ctx workflow.Context, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	if m == nil {
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	markForPreviousRelease(ctx)
	if err := args.check(); err != nil {
		return nil, err
	}
	if !workflow.IsReplaying(ctx) {
		if histogram, err := m.histogram(args.HistogramName, args.HistogramBoundaries); err != nil {
			workflow.GetLogger(ctx).Error("cannot record histogram", "name", args.HistogramName, "error", err)
		} else {
			histogram.Record(m.bgCtx, args.Value, m.attributes(args.AttributeValues, tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx)))
		}
	}
	return &RecordFloatHistogramResult{Value: args.Value}, nil
}
