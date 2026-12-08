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
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"go.opentelemetry.io/otel/metric"
)

// Per-instrument-type definition records stored in metricDefinitions. Each
// holds the metadata the worker needs to lazily register the OTEL instrument
// on first use.
type (
	intGaugeDef struct {
		description string
	}
	intCounterDef struct {
		description string
	}
	floatHistogramDef struct {
		description string
		boundaries  []float64
	}

	// metricDefinitions holds metric metadata declared either on Module (for
	// Go callers via Define*) or on a root scriptrt.Session (for Starlark
	// scripts via metrics.define_*).
	//
	// Using sync.Mutex here is safe even when accessed from workflow code
	// because the lock is held only briefly across pure-Go map operations with
	// no Temporal scheduling decisions.
	metricDefinitions struct {
		mu              sync.Mutex
		intGauges       map[string]intGaugeDef
		intCounters     map[string]intCounterDef
		floatHistograms map[string]floatHistogramDef
	}

	sessionDefinitionsKey struct {
		mod *Module
	}
)

func newMetricDefinitions() *metricDefinitions {
	return &metricDefinitions{
		intGauges:       map[string]intGaugeDef{},
		intCounters:     map[string]intCounterDef{},
		floatHistograms: map[string]floatHistogramDef{},
	}
}

func (d *metricDefinitions) defineIntGauge(name, description string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, exists := d.intGauges[name]; exists {
		return nil
	}
	d.intGauges[name] = intGaugeDef{description: description}
	return nil
}

func (d *metricDefinitions) lookupIntGauge(name string) (intGaugeDef, bool) {
	if d == nil {
		return intGaugeDef{}, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	def, ok := d.intGauges[name]
	return def, ok
}

func (d *metricDefinitions) defineIntCounter(name, description string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, exists := d.intCounters[name]; exists {
		return nil
	}
	d.intCounters[name] = intCounterDef{description: description}
	return nil
}

func (d *metricDefinitions) lookupIntCounter(name string) (intCounterDef, bool) {
	if d == nil {
		return intCounterDef{}, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	def, ok := d.intCounters[name]
	return def, ok
}

func (d *metricDefinitions) defineFloatHistogram(name, description string, boundaries []float64) error {
	if len(boundaries) == 0 {
		return fmt.Errorf("boundaries must be set")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, exists := d.floatHistograms[name]; exists {
		return nil
	}
	d.floatHistograms[name] = floatHistogramDef{
		description: description,
		boundaries:  slices.Clone(boundaries),
	}
	return nil
}

func (d *metricDefinitions) lookupFloatHistogram(name string) (floatHistogramDef, bool) {
	if d == nil {
		return floatHistogramDef{}, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	def, ok := d.floatHistograms[name]
	return def, ok
}

// Module represents the metrics module.
//
// State is split across two roles:
//
//   - Go-module definition tracking (defs): populated by Go callers via
//     Define* at module construction time and read by *FromWorkflow and
//     activities. Starlark define_* declarations live on the root
//     scriptrt.Session instead so concurrent sessions sharing one runtime stay
//     isolated; Starlark recording checks Go-native defs first to preserve
//     construction-time precedence and visibility, then falls back to the root
//     session's Starlark declarations.
//
//   - OTEL instrument cache (intGauges, intCounters, floatHistograms):
//     populated lazily on first use by activities and workflow bypass helpers.
type Module struct {
	setIntGaugeFn          temporalutil.ExecuteActivityFunc[SetIntGaugeArgs, SetIntGaugeResult]
	incrementIntCounterFn  temporalutil.ExecuteActivityFunc[IncrementIntCounterArgs, IncrementIntCounterResult]
	recordFloatHistogramFn temporalutil.ExecuteActivityFunc[RecordFloatHistogramArgs, RecordFloatHistogramResult]
	defs                   *metricDefinitions

	intGauges       map[string]*telemetry.TimestampedIntGauge
	intCounters     map[string]metric.Int64Counter
	floatHistograms map[string]metric.Float64Histogram
	// instrumentsLock guards the OTEL instrument caches. It is acquired from
	// both the activity path (Set/Increment/Record via ensure*) and, since the
	// *FromWorkflow bypass path also registers instruments through ensure*, from
	// workflow code. Using sync.Mutex from workflow code is safe in practice
	// because the lock is only held briefly across pure-Go map operations plus
	// a one-time instrument registration, with no scheduling decisions; revisit
	// if that changes.
	instrumentsLock sync.Mutex

	meter      metric.Meter
	datacenter string
	logger     *slog.Logger
	// bgCtx is a long-lived background context used by the *FromWorkflow
	// bypass helpers when calling OTel record methods. The context.* call to
	// build it lives in NewModule (not workflow code) so the workflowcheck
	// linter's reportStdContextCalls pass leaves it alone.
	bgCtx context.Context
}

// tenantAttr names the tenant a recording belongs to. datacenter_name carries
// the tenant's configured datacenter, which is not the tenant's identity and is
// not unique across tenants, so tenant is emitted alongside it rather than
// replacing it.
func tenantAttr(ctx context.Context) attribute.KeyValue {
	return attribute.String("tenant", tenantcontext.ResolveMetricTenant(tenantcontext.ExecutionTenantIdentityFromContext(ctx)))
}

// tenantAttrFromWorkflow is the bypass-path counterpart to tenantAttr. It reads
// only propagated workflow context values, so it stays deterministic across
// replays.
func tenantAttrFromWorkflow(ctx workflow.Context) attribute.KeyValue {
	return attribute.String("tenant", tenantcontext.ResolveMetricTenant(tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx)))
}

// NewModule creates a new metrics module
func NewModule(w worker.Worker, mp metric.MeterProvider, datacenter string, logger *slog.Logger) *Module {
	meter := mp.Meter(
		"maestro-metrics",
		metric.WithInstrumentationVersion("1.0.0"),
	)

	m := &Module{
		defs:            newMetricDefinitions(),
		intGauges:       map[string]*telemetry.TimestampedIntGauge{},
		intCounters:     map[string]metric.Int64Counter{},
		floatHistograms: map[string]metric.Float64Histogram{},
		meter:           meter,
		datacenter:      datacenter,
		logger:          logger.With("module", "metrics"),
	}

	// bgCtx backs the *FromWorkflow bypass helpers' OTel record calls, which
	// require a context.Context but must not use the workflow.Context (OTel is
	// not deterministic workflow state). context.Background() is pure and has no
	// side effect; the directive suppresses constructorcheck, which conservatively
	// forbids context.Background() in constructors.
	//constructorcheck:ignore
	m.bgCtx = context.Background()

	// Register the gauge setting activity
	m.setIntGaugeFn = temporalutil.RegisterActivity(w, "metrics", "set_int_gauge", m.SetIntGauge, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	})

	m.incrementIntCounterFn = temporalutil.RegisterActivity(w, "metrics", "increment_int_counter", m.IncrementIntCounter, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	})

	m.recordFloatHistogramFn = temporalutil.RegisterActivity(w, "metrics", "record_float_histogram", m.RecordFloatHistogram, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	})

	return m
}

func (m *Module) Doc() string {
	return "This module provides utilities for recording workflow metrics."
}

func (m *Module) starlarkDefinitions(s *scriptrt.Session) *metricDefinitions {
	return s.LoadOrStoreRootValue(sessionDefinitionsKey{mod: m}, func() any {
		return newMetricDefinitions()
	}).(*metricDefinitions)
}

func (m *Module) resolveIntGauge(sessionDefs *metricDefinitions, name string) (intGaugeDef, bool) {
	if def, ok := m.defs.lookupIntGauge(name); ok {
		return def, true
	}
	return sessionDefs.lookupIntGauge(name)
}

func (m *Module) resolveIntCounter(sessionDefs *metricDefinitions, name string) (intCounterDef, bool) {
	if def, ok := m.defs.lookupIntCounter(name); ok {
		return def, true
	}
	return sessionDefs.lookupIntCounter(name)
}

func (m *Module) resolveFloatHistogram(sessionDefs *metricDefinitions, name string) (floatHistogramDef, bool) {
	if def, ok := m.defs.lookupFloatHistogram(name); ok {
		return def, true
	}
	return sessionDefs.lookupFloatHistogram(name)
}

func (m *Module) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	definitions := m.starlarkDefinitions(s)
	return scriptrt.StarDict{
		"define_int_gauge": scriptrt.MakeStarFn(
			"Defines a new integer gauge metric.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the metric."},
				{Name: "description", Doc: "The description of the metric."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name, description string) error {
				_, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if ok {
					return errors.New("cannot call define_int_gauge from temporal workflow")
				}

				return definitions.defineIntGauge(name, description)
			},
			scriptrt.AllowDuringValidation(),
		),
		"set_int_gauge": scriptrt.MakeStarFn(
			"Sets the value of an integer gauge metric.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the metric."},
				{Name: "value", Doc: "The value to set."},
				{Name: "attrs", Doc: "A dict of attribute key-value pairs.", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{
				{Name: "count", Doc: "The value of the metric."},
			},
			func(ctx workflow.Context, name string, value int64, attrMap map[string]string) (int64, error) {
				resp, err := m.setIntGaugeFromWorkflow(ctx, definitions, SetIntGaugeArgs{
					GaugeName:       name,
					GaugeValue:      value,
					AttributeValues: attrMap,
				})
				if err != nil {
					return 0, fmt.Errorf("failed to set int gauge: %w", err)
				}
				return resp.Count, err
			},
		),
		"define_int_counter": scriptrt.MakeStarFn(
			"Defines a new integer counter metric.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the metric."},
				{Name: "description", Doc: "The description of the metric."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name, description string) error {
				_, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if ok {
					return errors.New("cannot call define_int_counter from temporal workflow")
				}

				return definitions.defineIntCounter(name, description)
			},
			scriptrt.AllowDuringValidation(),
		),
		"increment_int_counter": scriptrt.MakeStarFn(
			"Increments an integer counter metric.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the metric."},
				{Name: "value", Doc: "The value to increment the metric by."},
				{Name: "attrs", Doc: "A dict of attribute key-value pairs.", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{
				{Name: "count", Doc: "The count value of the metric."},
			},
			func(ctx workflow.Context, name string, value int64, attrMap map[string]string) (int64, error) {
				resp, err := m.incrementIntCounterFromWorkflow(ctx, definitions, IncrementIntCounterArgs{
					CounterName:     name,
					IncrementValue:  value,
					AttributeValues: attrMap,
				})
				if err != nil {
					return 0, fmt.Errorf("failed to increment int counter: %w", err)
				}
				return resp.Count, err
			},
		),
		"define_float_histogram": scriptrt.MakeStarFn(
			"Defines a new float histogram metric.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the metric."},
				{Name: "description", Doc: "The description of the metric."},
				{Name: "boundaries", Doc: "The boundaries of the histogram."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name, description string, boundaries []float64) error {
				_, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if ok {
					return errors.New("cannot call define_histogram from temporal workflow")
				}

				return definitions.defineFloatHistogram(name, description, boundaries)
			},
			scriptrt.AllowDuringValidation(),
		),
		"record_float_histogram": scriptrt.MakeStarFn(
			"Records a value in a float histogram metric.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the metric."},
				{Name: "value", Doc: "The value to record."},
				{Name: "attrs", Doc: "A dict of attribute key-value pairs.", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The recorded value."},
			},
			func(ctx workflow.Context, name string, value float64, attrMap map[string]string) (float64, error) {
				resp, err := m.recordFloatHistogramFromWorkflow(ctx, definitions, RecordFloatHistogramArgs{
					HistogramName:   name,
					Value:           value,
					AttributeValues: attrMap,
				})
				if err != nil {
					return 0, fmt.Errorf("failed to record float histogram: %w", err)
				}
				return resp.Value, err
			},
		),
	}
}

// DefineIntGauge defines a new integer metric of type gauge.
// A gauge value can go up or down.
//
// Please conform to the naming convention at
// https://opentelemetry.io/docs/specs/semconv/general/metrics/
func (m *Module) DefineIntGauge(name, description string) error {
	return m.defs.defineIntGauge(name, description)
}

type (
	// SetIntGaugeArgs is the activity payload. GaugeDescription is populated
	// from the resolved definition before scheduling so the activity worker can
	// lazily register the OTEL instrument.
	SetIntGaugeArgs struct {
		GaugeName        string
		GaugeDescription string
		GaugeValue       int64
		AttributeValues  map[string]string
	}
	SetIntGaugeResult struct {
		Count int64
	}
)

// SetIntGauge is the activity entry point. Lazily creates the OTEL gauge on
// first use using args.GaugeDescription (populated before scheduling or by
// direct callers via lookup of Go-native module definitions).
//
// Please conform to the naming convention at
// https://opentelemetry.io/docs/specs/semconv/general/metrics/
func (m *Module) SetIntGauge(ctx context.Context, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
	if m == nil {
		// This nil check is only for test workaround. We don't expect this to be nil in production.
		// Ideally we should log, but we don't have any logger accessible here.
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	gauge, err := m.ensureIntGauge(args.GaugeName, args.GaugeDescription)
	if err != nil {
		return nil, err
	}
	attrs := []attribute.KeyValue{}
	for attributeName, attributeValue := range args.AttributeValues {
		attrs = append(attrs, attribute.String(attributeName, attributeValue))
	}
	attrs = append(attrs, attribute.String("datacenter_name", m.datacenter), tenantAttr(ctx))
	gauge.Record(ctx, args.GaugeValue, metric.WithAttributes(attrs...))
	return &SetIntGaugeResult{Count: args.GaugeValue}, nil
}

// ensureIntGauge returns a registered OTEL gauge for this module instance,
// creating it on demand. description is used only on first registration.
// If description is empty, falls back to the module's Go-native definitions
// (covering in-process direct callers that don't pass a description).
func (m *Module) ensureIntGauge(name, description string) (*telemetry.TimestampedIntGauge, error) {
	if description == "" {
		m.instrumentsLock.Lock()
		g, ok := m.intGauges[name]
		m.instrumentsLock.Unlock()
		if ok {
			return g, nil
		}
		def, ok := m.defs.lookupIntGauge(name)
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", name)
		}
		description = def.description
	}
	return m.ensureIntGaugeWithDef(name, intGaugeDef{description: description})
}

// ensureIntGaugeWithDef registers an OTEL gauge using an already-resolved
// definition so empty descriptions do not fall back to m.defs.
func (m *Module) ensureIntGaugeWithDef(name string, def intGaugeDef) (*telemetry.TimestampedIntGauge, error) {
	m.instrumentsLock.Lock()
	defer m.instrumentsLock.Unlock()
	if g, ok := m.intGauges[name]; ok {
		return g, nil
	}
	g, err := telemetry.NewTimestampedIntGauge(m.meter, telemetry.TimestampedIntGaugeConfig{
		GaugeName:        name,
		GaugeDescription: def.description,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to register int gauge %q: %w", name, err)
	}
	m.intGauges[name] = g
	return g, nil
}

// shouldBypassActivityScheduling returns true on workflow runs that may record
// metrics directly through OTel instead of scheduling the metrics/* activity.
//
// The shared change-ID makes the rollout atomic per workflow run: pre-gate
// in-flight runs return DefaultVersion at every prior call site and re-issue
// the historic ExecuteActivity command, while post-gate runs record a single
// MarkerRecorded event on the first metric call and bypass activity scheduling
// for that and every subsequent call.
func (m *Module) shouldBypassActivityScheduling(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, "metrics-bypass-activity", workflow.DefaultVersion, 1) == 1
}

// setIntGaugeBypass records a gauge directly through the underlying OTel
// instrument, skipping activity scheduling. workflow.DeterministicKeys gives
// sorted iteration that workflowcheck accepts; an explicit timestamp through
// TimestampedIntGauge.RecordAt avoids the time.Now call inside the default
// Record path that workflowcheck would otherwise flag.
//
// IsReplaying runs before lookup and lazy instrument registration so replaying
// workflows never register instruments or lock stale metadata into m.intGauges.
// Lookup and registration failures are logged-and-skipped rather than errored,
// because worker process state could legitimately differ between original
// execution and replay.
func (m *Module) setIntGaugeBypass(ctx workflow.Context, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
	return m.setIntGaugeBypassWithDefs(ctx, nil, args)
}

func (m *Module) setIntGaugeBypassWithDefs(ctx workflow.Context, sessionDefs *metricDefinitions, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
	if workflow.IsReplaying(ctx) {
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	def, ok := m.resolveIntGauge(sessionDefs, args.GaugeName)
	if !ok {
		workflow.GetLogger(ctx).Error("metric not defined, skipping bypass emission", "name", args.GaugeName, "error", fmt.Errorf("metric %q not defined", args.GaugeName))
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	gauge, err := m.ensureIntGaugeWithDef(args.GaugeName, def)
	if err != nil {
		workflow.GetLogger(ctx).Error("failed to register int gauge, skipping bypass emission", "name", args.GaugeName, "error", err)
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	attrs := make([]attribute.KeyValue, 0, len(args.AttributeValues)+3)
	for _, k := range workflow.DeterministicKeys(args.AttributeValues) {
		attrs = append(attrs, attribute.String(k, args.AttributeValues[k]))
	}
	attrs = append(attrs, attribute.String("datacenter_name", m.datacenter), tenantAttrFromWorkflow(ctx))
	gauge.RecordAt(m.bgCtx, args.GaugeValue, workflow.Now(ctx), metric.WithAttributes(attrs...))
	return &SetIntGaugeResult{Count: args.GaugeValue}, nil
}

// SetIntGaugeFromWorkflow records a gauge from a Temporal workflow.
//
// Post-gate runs bypass activity scheduling and record through the same OTel
// instrument used by SetIntGauge, including the TimestampedIntGauge companion
// "_last_updated_timestamp" series. The bypass path uses workflow.Now(ctx) for
// the timestamp so emission is deterministic across replays. The bypass
// helper itself owns the IsReplaying suppression so the workflow function's
// observable behaviour stays consistent across runs.
//
// Pre-gate in-flight runs continue to schedule the metrics/set_int_gauge
// activity so their history matches on replay.
func (m *Module) SetIntGaugeFromWorkflow(ctx workflow.Context, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
	return m.setIntGaugeFromWorkflow(ctx, nil, args)
}

func (m *Module) setIntGaugeFromWorkflow(ctx workflow.Context, sessionDefs *metricDefinitions, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
	if m == nil {
		workflow.GetLogger(ctx).Error("metrics module is nil, skipping set_int_gauge from workflow", "args", args)
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	if !m.shouldBypassActivityScheduling(ctx) {
		def, ok := m.resolveIntGauge(sessionDefs, args.GaugeName)
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", args.GaugeName)
		}
		args.GaugeDescription = def.description
		return m.setIntGaugeFn(ctx, args).Get(ctx)
	}
	return m.setIntGaugeBypassWithDefs(ctx, sessionDefs, args)
}

func (m *Module) DefineIntCounter(name, description string) error {
	return m.defs.defineIntCounter(name, description)
}

type (
	IncrementIntCounterArgs struct {
		CounterName        string
		CounterDescription string
		IncrementValue     int64
		AttributeValues    map[string]string
	}
	IncrementIntCounterResult struct {
		Count int64
	}
)

// IncrementIntCounter is the activity entry point. Lazily creates the OTEL
// counter on first use using args.CounterDescription (populated before
// scheduling or by direct callers via lookup of Go-native module definitions).
//
// Please conform to the naming convention at
// https://opentelemetry.io/docs/specs/semconv/general/metrics/
func (m *Module) IncrementIntCounter(ctx context.Context, args IncrementIntCounterArgs) (*IncrementIntCounterResult, error) {
	if m == nil {
		// This nil check is only for test workaround. We don't expect this to be nil in production.
		// Ideally we should log, but we don't have any logger accessible here.
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	if args.IncrementValue < 0 {
		return nil, fmt.Errorf("Metric %s is a counter and cannot be decremented, negative value %v is not allowed", args.CounterName, args.IncrementValue)
	}
	counter, err := m.ensureIntCounter(args.CounterName, args.CounterDescription)
	if err != nil {
		return nil, err
	}
	attrs := []attribute.KeyValue{}
	for attributeName, attributeValue := range args.AttributeValues {
		attrs = append(attrs, attribute.String(attributeName, attributeValue))
	}
	attrs = append(attrs, attribute.String("datacenter_name", m.datacenter), tenantAttr(ctx))
	counter.Add(ctx, args.IncrementValue, metric.WithAttributes(attrs...))
	return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
}

// ensureIntCounter — see ensureIntGauge.
func (m *Module) ensureIntCounter(name, description string) (metric.Int64Counter, error) {
	if description == "" {
		m.instrumentsLock.Lock()
		c, ok := m.intCounters[name]
		m.instrumentsLock.Unlock()
		if ok {
			return c, nil
		}
		def, ok := m.defs.lookupIntCounter(name)
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", name)
		}
		description = def.description
	}
	return m.ensureIntCounterWithDef(name, intCounterDef{description: description})
}

// ensureIntCounterWithDef registers an OTEL counter using an already-resolved
// definition so empty descriptions do not fall back to m.defs.
func (m *Module) ensureIntCounterWithDef(name string, def intCounterDef) (metric.Int64Counter, error) {
	m.instrumentsLock.Lock()
	defer m.instrumentsLock.Unlock()
	if c, ok := m.intCounters[name]; ok {
		return c, nil
	}
	c, err := m.meter.Int64Counter(name, metric.WithDescription(def.description))
	if err != nil {
		return nil, fmt.Errorf("failed to register int counter %q: %w", name, err)
	}
	m.intCounters[name] = c
	return c, nil
}

// incrementIntCounterBypass increments a counter directly through the underlying
// OTel instrument, skipping activity scheduling. workflow.DeterministicKeys
// gives sorted iteration that workflowcheck accepts.
//
// The negative-value check runs first so the error outcome depends only on
// args (deterministic across replays). IsReplaying runs before lookup and lazy
// instrument registration so replaying workflows never register instruments.
// Lookup and registration failures are logged-and-skipped rather than errored.
func (m *Module) incrementIntCounterBypass(ctx workflow.Context, args IncrementIntCounterArgs) (*IncrementIntCounterResult, error) {
	return m.incrementIntCounterBypassWithDefs(ctx, nil, args)
}

func (m *Module) incrementIntCounterBypassWithDefs(ctx workflow.Context, sessionDefs *metricDefinitions, args IncrementIntCounterArgs) (*IncrementIntCounterResult, error) {
	if args.IncrementValue < 0 {
		return nil, fmt.Errorf("Metric %s is a counter and cannot be decremented, negative value %v is not allowed", args.CounterName, args.IncrementValue)
	}
	if workflow.IsReplaying(ctx) {
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	def, ok := m.resolveIntCounter(sessionDefs, args.CounterName)
	if !ok {
		workflow.GetLogger(ctx).Error("counter not defined, skipping bypass emission", "name", args.CounterName, "error", fmt.Errorf("metric %q not defined", args.CounterName))
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	counter, err := m.ensureIntCounterWithDef(args.CounterName, def)
	if err != nil {
		workflow.GetLogger(ctx).Error("failed to register int counter, skipping bypass emission", "name", args.CounterName, "error", err)
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	attrs := make([]attribute.KeyValue, 0, len(args.AttributeValues)+3)
	for _, k := range workflow.DeterministicKeys(args.AttributeValues) {
		attrs = append(attrs, attribute.String(k, args.AttributeValues[k]))
	}
	attrs = append(attrs, attribute.String("datacenter_name", m.datacenter), tenantAttrFromWorkflow(ctx))
	counter.Add(m.bgCtx, args.IncrementValue, metric.WithAttributes(attrs...))
	return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
}

// IncrementIntCounterFromWorkflow increments a counter from a Temporal
// workflow.
//
// Post-gate runs bypass activity scheduling and record on the same OTel
// instrument used by IncrementIntCounter, with the same datacenter_name/tenant
// tag injection. The bypass helper owns the IsReplaying suppression so error
// semantics stay consistent across replays.
//
// Pre-gate in-flight runs continue to schedule the metrics/increment_int_counter
// activity so their history matches on replay.
func (m *Module) IncrementIntCounterFromWorkflow(ctx workflow.Context, args IncrementIntCounterArgs) (*IncrementIntCounterResult, error) {
	return m.incrementIntCounterFromWorkflow(ctx, nil, args)
}

func (m *Module) incrementIntCounterFromWorkflow(ctx workflow.Context, sessionDefs *metricDefinitions, args IncrementIntCounterArgs) (*IncrementIntCounterResult, error) {
	if m == nil {
		workflow.GetLogger(ctx).Error("metrics module is nil, skipping increment_int_counter from workflow", "args", args)
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	if !m.shouldBypassActivityScheduling(ctx) {
		def, ok := m.resolveIntCounter(sessionDefs, args.CounterName)
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", args.CounterName)
		}
		args.CounterDescription = def.description
		return m.incrementIntCounterFn(ctx, args).Get(ctx)
	}
	return m.incrementIntCounterBypassWithDefs(ctx, sessionDefs, args)
}

// DefineFloatHistogram defines a new histogram metric with float64 values.
// A histogram records the distribution of values over time.
//
// Please conform to the naming convention at
// https://opentelemetry.io/docs/specs/semconv/general/metrics/
func (m *Module) DefineFloatHistogram(name, description string, boundaries []float64) error {
	return m.defs.defineFloatHistogram(name, description, boundaries)
}

type (
	RecordFloatHistogramArgs struct {
		HistogramName        string
		HistogramDescription string
		HistogramBoundaries  []float64
		Value                float64
		AttributeValues      map[string]string
	}
	RecordFloatHistogramResult struct {
		Value float64
	}
)

// RecordFloatHistogram is the activity entry point. Lazily creates the OTEL
// histogram on first use using args.HistogramDescription and
// args.HistogramBoundaries (populated before scheduling or by direct callers
// via lookup of Go-native module definitions).
//
// Please conform to the naming convention at
// https://opentelemetry.io/docs/specs/semconv/general/metrics/
func (m *Module) RecordFloatHistogram(ctx context.Context, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	if m == nil {
		// This nil check is only for test workaround. We don't expect this to be nil in production.
		// Ideally we should log, but we don't have any logger accessible here.
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	histogram, err := m.ensureFloatHistogram(args.HistogramName, args.HistogramDescription, args.HistogramBoundaries)
	if err != nil {
		return nil, err
	}
	attrs := []attribute.KeyValue{}
	for attributeName, attributeValue := range args.AttributeValues {
		attrs = append(attrs, attribute.String(attributeName, attributeValue))
	}
	attrs = append(attrs, attribute.String("datacenter_name", m.datacenter), tenantAttr(ctx))
	histogram.Record(ctx, args.Value, metric.WithAttributes(attrs...))
	return &RecordFloatHistogramResult{Value: args.Value}, nil
}

// ensureFloatHistogram — see ensureIntGauge.
func (m *Module) ensureFloatHistogram(name, description string, boundaries []float64) (metric.Float64Histogram, error) {
	if description == "" || len(boundaries) == 0 {
		m.instrumentsLock.Lock()
		h, ok := m.floatHistograms[name]
		m.instrumentsLock.Unlock()
		if ok {
			return h, nil
		}
		def, ok := m.defs.lookupFloatHistogram(name)
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", name)
		}
		if description == "" {
			description = def.description
		}
		if len(boundaries) == 0 {
			boundaries = def.boundaries
		}
	}
	return m.ensureFloatHistogramWithDef(name, floatHistogramDef{
		description: description,
		boundaries:  boundaries,
	})
}

// ensureFloatHistogramWithDef registers an OTEL histogram using an
// already-resolved definition so empty descriptions do not fall back to m.defs.
func (m *Module) ensureFloatHistogramWithDef(name string, def floatHistogramDef) (metric.Float64Histogram, error) {
	m.instrumentsLock.Lock()
	defer m.instrumentsLock.Unlock()
	if h, ok := m.floatHistograms[name]; ok {
		return h, nil
	}
	h, err := m.meter.Float64Histogram(
		name,
		metric.WithDescription(def.description),
		metric.WithExplicitBucketBoundaries(def.boundaries...),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to register float histogram %q: %w", name, err)
	}
	m.floatHistograms[name] = h
	return h, nil
}

// recordFloatHistogramBypass records a histogram value directly through the
// underlying OTel instrument, skipping activity scheduling.
// workflow.DeterministicKeys gives sorted iteration that workflowcheck accepts.
//
// IsReplaying runs before lookup and lazy instrument registration so replaying
// workflows never register instruments. Lookup and registration failures are
// logged-and-skipped rather than errored.
func (m *Module) recordFloatHistogramBypass(ctx workflow.Context, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	return m.recordFloatHistogramBypassWithDefs(ctx, nil, args)
}

func (m *Module) recordFloatHistogramBypassWithDefs(ctx workflow.Context, sessionDefs *metricDefinitions, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	if workflow.IsReplaying(ctx) {
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	def, ok := m.resolveFloatHistogram(sessionDefs, args.HistogramName)
	if !ok {
		workflow.GetLogger(ctx).Error("histogram not defined, skipping bypass emission", "name", args.HistogramName, "error", fmt.Errorf("metric %q not defined", args.HistogramName))
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	histogram, err := m.ensureFloatHistogramWithDef(args.HistogramName, def)
	if err != nil {
		workflow.GetLogger(ctx).Error("failed to register float histogram, skipping bypass emission", "name", args.HistogramName, "error", err)
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	attrs := make([]attribute.KeyValue, 0, len(args.AttributeValues)+3)
	for _, k := range workflow.DeterministicKeys(args.AttributeValues) {
		attrs = append(attrs, attribute.String(k, args.AttributeValues[k]))
	}
	attrs = append(attrs, attribute.String("datacenter_name", m.datacenter), tenantAttrFromWorkflow(ctx))
	histogram.Record(m.bgCtx, args.Value, metric.WithAttributes(attrs...))
	return &RecordFloatHistogramResult{Value: args.Value}, nil
}

// RecordFloatHistogramFromWorkflow records a histogram value from a Temporal
// workflow.
//
// Post-gate runs bypass activity scheduling and record on the same OTel
// instrument used by RecordFloatHistogram, with the same datacenter_name/tenant
// tag injection and custom bucket boundaries. The bypass helper owns the
// IsReplaying suppression so error semantics stay consistent across replays.
//
// Pre-gate in-flight runs continue to schedule the metrics/record_float_histogram
// activity so their history matches on replay.
func (m *Module) RecordFloatHistogramFromWorkflow(ctx workflow.Context, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	return m.recordFloatHistogramFromWorkflow(ctx, nil, args)
}

func (m *Module) recordFloatHistogramFromWorkflow(ctx workflow.Context, sessionDefs *metricDefinitions, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	if m == nil {
		workflow.GetLogger(ctx).Error("metrics module is nil, skipping record_float_histogram from workflow", "args", args)
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	if !m.shouldBypassActivityScheduling(ctx) {
		def, ok := m.resolveFloatHistogram(sessionDefs, args.HistogramName)
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", args.HistogramName)
		}
		args.HistogramDescription = def.description
		args.HistogramBoundaries = def.boundaries
		return m.recordFloatHistogramFn(ctx, args).Get(ctx)
	}
	return m.recordFloatHistogramBypassWithDefs(ctx, sessionDefs, args)
}
