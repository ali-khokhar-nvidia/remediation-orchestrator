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
	"reflect"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Per-instrument-type definition records carried by Go-native defined* maps and
// per-root-session Starlark metricDefinitions. Each holds the metadata needed
// to lazily register the OTEL instrument on first use.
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
)

type instrumentKind string

const (
	instrumentKindIntGauge       instrumentKind = "int_gauge"
	instrumentKindIntCounter     instrumentKind = "int_counter"
	instrumentKindFloatHistogram instrumentKind = "float_histogram"
)

type exportedInstrument struct {
	kind           instrumentKind
	description    string
	boundaries     []float64
	intGauge       *telemetry.TimestampedIntGauge
	intCounter     metric.Int64Counter
	floatHistogram metric.Float64Histogram
}

// exportedInstrumentRegistry enforces one exported OTel instrument per
// (meterProvider, name) family across sessions and module instances sharing
// the same MeterProvider so Prometheus never sees conflicting duplicate families.
type exportedInstrumentRegistry struct {
	// lock guards instruments. It is acquired from both the activity path
	// (Set/Increment/Record via ensure*) and, since the *FromWorkflow bypass
	// path also registers instruments through ensure*, from workflow code.
	// Using sync.Mutex from workflow code carries the same caveat documented
	// on definitionsLock: workflow.Mutex would be the strictly correct
	// primitive, but it needs a workflow.Context unavailable at construction
	// time. It is safe in practice because the lock is only held briefly
	// across pure-Go map operations plus a one-time instrument registration,
	// with no scheduling decisions; revisit if that changes.
	lock        sync.Mutex
	instruments map[string]*exportedInstrument
}

func newExportedInstrumentRegistry() *exportedInstrumentRegistry {
	return &exportedInstrumentRegistry{
		instruments: map[string]*exportedInstrument{},
	}
}

var (
	providerRegistriesMu sync.Mutex
	providerRegistries   = map[metric.MeterProvider]*exportedInstrumentRegistry{}
)

func isComparableMeterProvider(mp metric.MeterProvider) bool {
	if mp == nil {
		return false
	}
	return reflect.ValueOf(mp).Comparable()
}

func exportedRegistryFor(mp metric.MeterProvider) *exportedInstrumentRegistry {
	if !isComparableMeterProvider(mp) {
		return newExportedInstrumentRegistry()
	}
	if _, isNoop := mp.(noop.MeterProvider); isNoop {
		// noop.MeterProvider is a stateless zero-size value singleton shared
		// across unrelated tests and exports nothing; keep each module isolated.
		return newExportedInstrumentRegistry()
	}
	providerRegistriesMu.Lock()
	defer providerRegistriesMu.Unlock()
	if reg, ok := providerRegistries[mp]; ok {
		return reg
	}
	reg := newExportedInstrumentRegistry()
	providerRegistries[mp] = reg
	return reg
}

// metricDefinitions holds Starlark define_* declarations scoped to a single
// root LoadScript session (and shared with its load() dependencies).
type metricDefinitions struct {
	// lock guards the per-session definition maps. Note: using sync.Mutex here
	// is technically incorrect for the script-side path because define_* runs
	// inside a workflow goroutine and workflow code is supposed to be
	// deterministic — workflow.Mutex is the correct primitive. We use
	// sync.Mutex because workflow.Mutex requires a workflow.Context to
	// initialize, which isn't available when constructing session state. In
	// practice this is safe because the lock is only held briefly across
	// pure-Go map operations with no scheduling decisions; if that changes
	// (or the determinism checker becomes stricter), revisit.
	lock            sync.Mutex
	intGauges       map[string]intGaugeDef
	intCounters     map[string]intCounterDef
	floatHistograms map[string]floatHistogramDef
}

func newMetricDefinitions() *metricDefinitions {
	return &metricDefinitions{
		intGauges:       map[string]intGaugeDef{},
		intCounters:     map[string]intCounterDef{},
		floatHistograms: map[string]floatHistogramDef{},
	}
}

func (d *metricDefinitions) defineIntGauge(name, description string) error {
	d.lock.Lock()
	defer d.lock.Unlock()
	if _, exists := d.intGauges[name]; exists {
		return nil
	}
	d.intGauges[name] = intGaugeDef{description: description}
	return nil
}

func (d *metricDefinitions) defineIntCounter(name, description string) error {
	d.lock.Lock()
	defer d.lock.Unlock()
	if _, exists := d.intCounters[name]; exists {
		return nil
	}
	d.intCounters[name] = intCounterDef{description: description}
	return nil
}

func (d *metricDefinitions) defineFloatHistogram(name, description string, boundaries []float64) error {
	if err := validateHistogramBoundaries(boundaries); err != nil {
		return err
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	if _, exists := d.floatHistograms[name]; exists {
		return nil
	}
	d.floatHistograms[name] = floatHistogramDef{
		description: description,
		boundaries:  slices.Clone(boundaries),
	}
	return nil
}

func validateHistogramBoundaries(boundaries []float64) error {
	if len(boundaries) == 0 {
		return fmt.Errorf("boundaries must be set")
	}
	for i, b := range boundaries {
		if math.IsNaN(b) || math.IsInf(b, 0) {
			return fmt.Errorf("histogram boundary at index %d must be finite, got %v", i, b)
		}
		if i > 0 && b <= boundaries[i-1] {
			return fmt.Errorf("histogram boundaries must be strictly increasing: boundary[%d]=%v <= boundary[%d]=%v", i, b, i-1, boundaries[i-1])
		}
	}
	return nil
}

type sessionDefsKey struct {
	mod *Module
}

// Module represents the metrics module.
//
// State is split across three scopes:
//
//   - Go-native definition tracking (defined*): populated only by Go callers
//     via Define*, read first when resolving declarations so native callers
//     retain construction-time precedence on shared runtimes.
//
//   - Script-side definition tracking (per root *scriptrt.Session): populated
//     by Starlark define_* and shared between a root script and its load()
//     dependencies without mutating *Module across sessions.
//
//   - Exported OTel instrument registry (shared per MeterProvider): populated
//     lazily on first live emission across activities and workflow bypasses so
//     duplicate metric families never collide in Prometheus.
type Module struct {
	setIntGaugeFn          temporalutil.ExecuteActivityFunc[SetIntGaugeArgs, SetIntGaugeResult]
	incrementIntCounterFn  temporalutil.ExecuteActivityFunc[IncrementIntCounterArgs, IncrementIntCounterResult]
	recordFloatHistogramFn temporalutil.ExecuteActivityFunc[RecordFloatHistogramArgs, RecordFloatHistogramResult]
	definedIntGauges       map[string]intGaugeDef
	definedIntCounters     map[string]intCounterDef
	definedFloatHistograms map[string]floatHistogramDef
	// definitionsLock guards the defined* maps. Note: using sync.Mutex here is
	// technically incorrect for the script-side path because define_* runs
	// inside a workflow goroutine and workflow code is supposed to be
	// deterministic — workflow.Mutex is the correct primitive. We use
	// sync.Mutex because workflow.Mutex requires a workflow.Context to
	// initialize, which isn't available at module construction time. In
	// practice this is safe because the lock is only held briefly across
	// pure-Go map operations with no scheduling decisions; if that changes
	// (or the determinism checker becomes stricter), revisit.
	definitionsLock sync.Mutex

	registry   *exportedInstrumentRegistry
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
		definedIntGauges:       map[string]intGaugeDef{},
		definedIntCounters:     map[string]intCounterDef{},
		definedFloatHistograms: map[string]floatHistogramDef{},
		registry:               exportedRegistryFor(mp),
		meter:                  meter,
		datacenter:             datacenter,
		logger:                 logger.With("module", "metrics"),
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

func (m *Module) sessionDefs(s *scriptrt.Session) *metricDefinitions {
	return s.GetOrInitRootValue(sessionDefsKey{mod: m}, func() any {
		return newMetricDefinitions()
	}).(*metricDefinitions)
}

func (m *Module) lookupIntGauge(name string, sessionDefs *metricDefinitions) (intGaugeDef, bool) {
	m.definitionsLock.Lock()
	def, ok := m.definedIntGauges[name]
	m.definitionsLock.Unlock()
	if ok {
		return def, true
	}
	if sessionDefs == nil {
		return intGaugeDef{}, false
	}
	sessionDefs.lock.Lock()
	def, ok = sessionDefs.intGauges[name]
	sessionDefs.lock.Unlock()
	return def, ok
}

func (m *Module) lookupIntCounter(name string, sessionDefs *metricDefinitions) (intCounterDef, bool) {
	m.definitionsLock.Lock()
	def, ok := m.definedIntCounters[name]
	m.definitionsLock.Unlock()
	if ok {
		return def, true
	}
	if sessionDefs == nil {
		return intCounterDef{}, false
	}
	sessionDefs.lock.Lock()
	def, ok = sessionDefs.intCounters[name]
	sessionDefs.lock.Unlock()
	return def, ok
}

func (m *Module) lookupFloatHistogram(name string, sessionDefs *metricDefinitions) (floatHistogramDef, bool) {
	m.definitionsLock.Lock()
	def, ok := m.definedFloatHistograms[name]
	m.definitionsLock.Unlock()
	if ok {
		return def, true
	}
	if sessionDefs == nil {
		return floatHistogramDef{}, false
	}
	sessionDefs.lock.Lock()
	def, ok = sessionDefs.floatHistograms[name]
	sessionDefs.lock.Unlock()
	return def, ok
}

func (m *Module) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	definitions := m.sessionDefs(s)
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
				resp, err := m.setIntGaugeFromWorkflow(ctx, SetIntGaugeArgs{
					GaugeName:       name,
					GaugeValue:      value,
					AttributeValues: attrMap,
				}, definitions)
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
				resp, err := m.incrementIntCounterFromWorkflow(ctx, IncrementIntCounterArgs{
					CounterName:     name,
					IncrementValue:  value,
					AttributeValues: attrMap,
				}, definitions)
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
				resp, err := m.recordFloatHistogramFromWorkflow(ctx, RecordFloatHistogramArgs{
					HistogramName:   name,
					Value:           value,
					AttributeValues: attrMap,
				}, definitions)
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
	m.definitionsLock.Lock()
	defer m.definitionsLock.Unlock()
	if _, exists := m.definedIntGauges[name]; exists {
		return nil
	}
	m.definedIntGauges[name] = intGaugeDef{description: description}
	return nil
}

type (
	// SetIntGaugeArgs is the activity payload. GaugeDescription and
	// DescriptionDefined are populated by SetIntGaugeFromWorkflow from the
	// resolved definition so the activity-side worker can lazy-register the
	// OTEL instrument even when the declared description is empty.
	SetIntGaugeArgs struct {
		GaugeName          string
		GaugeDescription   string
		DescriptionDefined bool `json:",omitempty"`
		GaugeValue         int64
		AttributeValues    map[string]string
	}
	SetIntGaugeResult struct {
		Count int64
	}
)

// SetIntGauge is the activity entry point. Lazily creates or reuses the shared
// OTEL gauge on first use using args.GaugeDescription (populated either by
// SetIntGaugeFromWorkflow or by direct callers via lookup of the module's
// Go-native defined map).
//
// Please conform to the naming convention at
// https://opentelemetry.io/docs/specs/semconv/general/metrics/
func (m *Module) SetIntGauge(ctx context.Context, args SetIntGaugeArgs) (*SetIntGaugeResult, error) {
	if m == nil {
		// This nil check is only for test workaround. We don't expect this to be nil in production.
		// Ideally we should log, but we don't have any logger accessible here.
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	gauge, err := m.ensureIntGauge(args.GaugeName, args.GaugeDescription, args.DescriptionDefined)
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

// ensureIntGauge returns the shared exported OTEL gauge for (meterProvider, name),
// registering it on demand. When descDefined is false and description is empty,
// it falls back to the module's Go-native defined map.
func (m *Module) ensureIntGauge(name, description string, descDefined bool) (*telemetry.TimestampedIntGauge, error) {
	if !descDefined && description == "" {
		m.definitionsLock.Lock()
		def, ok := m.definedIntGauges[name]
		m.definitionsLock.Unlock()
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", name)
		}
		description = def.description
	}

	m.registry.lock.Lock()
	defer m.registry.lock.Unlock()
	if existing, ok := m.registry.instruments[name]; ok {
		if existing.kind != instrumentKindIntGauge {
			return nil, fmt.Errorf("metric %q already registered as %s, cannot register as %s", name, existing.kind, instrumentKindIntGauge)
		}
		if existing.description != description && m.logger != nil {
			m.logger.Warn("reusing exported metric instrument with different metadata",
				"name", name,
				"kind", instrumentKindIntGauge,
				"established_description", existing.description,
				"incoming_description", description,
			)
		}
		return existing.intGauge, nil
	}
	g, err := telemetry.NewTimestampedIntGauge(m.meter, telemetry.TimestampedIntGaugeConfig{
		GaugeName:        name,
		GaugeDescription: description,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to register int gauge %q: %w", name, err)
	}
	m.registry.instruments[name] = &exportedInstrument{
		kind:        instrumentKindIntGauge,
		description: description,
		intGauge:    g,
	}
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
// instrument, skipping activity scheduling. IsReplaying runs before lookup and
// instrument registration so replaying workflows never establish OTel
// instruments or lock in stale metadata. Lookup or cross-kind conflict errors
// are logged-and-skipped so workflow outcomes never depend on process-global
// OTel state.
func (m *Module) setIntGaugeBypass(ctx workflow.Context, args SetIntGaugeArgs, sessionDefs *metricDefinitions) (*SetIntGaugeResult, error) {
	if workflow.IsReplaying(ctx) {
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	def, ok := m.lookupIntGauge(args.GaugeName, sessionDefs)
	if !ok {
		workflow.GetLogger(ctx).Error("metric not defined, skipping bypass emission", "name", args.GaugeName)
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	gauge, err := m.ensureIntGauge(args.GaugeName, def.description, true)
	if err != nil {
		workflow.GetLogger(ctx).Error("failed to resolve int gauge, skipping bypass emission", "name", args.GaugeName, "error", err)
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

func (m *Module) setIntGaugeActivity(ctx workflow.Context, args SetIntGaugeArgs, sessionDefs *metricDefinitions) (*SetIntGaugeResult, error) {
	def, ok := m.lookupIntGauge(args.GaugeName, sessionDefs)
	if !ok {
		return nil, fmt.Errorf("metric %q not defined", args.GaugeName)
	}
	args.GaugeDescription = def.description
	args.DescriptionDefined = true
	return m.setIntGaugeFn(ctx, args).Get(ctx)
}

func (m *Module) setIntGaugeFromWorkflow(ctx workflow.Context, args SetIntGaugeArgs, sessionDefs *metricDefinitions) (*SetIntGaugeResult, error) {
	if m == nil {
		workflow.GetLogger(ctx).Error("metrics module is nil, skipping set_int_gauge from workflow", "args", args)
		return &SetIntGaugeResult{Count: args.GaugeValue}, nil
	}
	if !m.shouldBypassActivityScheduling(ctx) {
		return m.setIntGaugeActivity(ctx, args, sessionDefs)
	}
	return m.setIntGaugeBypass(ctx, args, sessionDefs)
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
	return m.setIntGaugeFromWorkflow(ctx, args, nil)
}

func (m *Module) DefineIntCounter(name, description string) error {
	m.definitionsLock.Lock()
	defer m.definitionsLock.Unlock()
	if _, exists := m.definedIntCounters[name]; exists {
		return nil
	}
	m.definedIntCounters[name] = intCounterDef{description: description}
	return nil
}

type (
	IncrementIntCounterArgs struct {
		CounterName        string
		CounterDescription string
		DescriptionDefined bool `json:",omitempty"`
		IncrementValue     int64
		AttributeValues    map[string]string
	}
	IncrementIntCounterResult struct {
		Count int64
	}
)

// IncrementIntCounter is the activity entry point. Lazily creates or reuses the
// shared OTEL counter on first use using args.CounterDescription (populated
// either by IncrementIntCounterFromWorkflow or by direct callers via lookup of
// the module's Go-native defined map).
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
	counter, err := m.ensureIntCounter(args.CounterName, args.CounterDescription, args.DescriptionDefined)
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
func (m *Module) ensureIntCounter(name, description string, descDefined bool) (metric.Int64Counter, error) {
	if !descDefined && description == "" {
		m.definitionsLock.Lock()
		def, ok := m.definedIntCounters[name]
		m.definitionsLock.Unlock()
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", name)
		}
		description = def.description
	}

	m.registry.lock.Lock()
	defer m.registry.lock.Unlock()
	if existing, ok := m.registry.instruments[name]; ok {
		if existing.kind != instrumentKindIntCounter {
			return nil, fmt.Errorf("metric %q already registered as %s, cannot register as %s", name, existing.kind, instrumentKindIntCounter)
		}
		if existing.description != description && m.logger != nil {
			m.logger.Warn("reusing exported metric instrument with different metadata",
				"name", name,
				"kind", instrumentKindIntCounter,
				"established_description", existing.description,
				"incoming_description", description,
			)
		}
		return existing.intCounter, nil
	}
	c, err := m.meter.Int64Counter(name, metric.WithDescription(description))
	if err != nil {
		return nil, fmt.Errorf("failed to register int counter %q: %w", name, err)
	}
	m.registry.instruments[name] = &exportedInstrument{
		kind:        instrumentKindIntCounter,
		description: description,
		intCounter:  c,
	}
	return c, nil
}

// incrementIntCounterBypass increments a counter directly through the underlying
// OTel instrument, skipping activity scheduling. The negative-value check runs
// first so error outcomes remain deterministic across replays; IsReplaying runs
// before lookup and instrument registration so replaying workflows never
// establish OTel instruments.
func (m *Module) incrementIntCounterBypass(ctx workflow.Context, args IncrementIntCounterArgs, sessionDefs *metricDefinitions) (*IncrementIntCounterResult, error) {
	if args.IncrementValue < 0 {
		return nil, fmt.Errorf("Metric %s is a counter and cannot be decremented, negative value %v is not allowed", args.CounterName, args.IncrementValue)
	}
	if workflow.IsReplaying(ctx) {
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	def, ok := m.lookupIntCounter(args.CounterName, sessionDefs)
	if !ok {
		workflow.GetLogger(ctx).Error("counter not defined, skipping bypass emission", "name", args.CounterName)
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	counter, err := m.ensureIntCounter(args.CounterName, def.description, true)
	if err != nil {
		workflow.GetLogger(ctx).Error("failed to resolve int counter, skipping bypass emission", "name", args.CounterName, "error", err)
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

func (m *Module) incrementIntCounterActivity(ctx workflow.Context, args IncrementIntCounterArgs, sessionDefs *metricDefinitions) (*IncrementIntCounterResult, error) {
	def, ok := m.lookupIntCounter(args.CounterName, sessionDefs)
	if !ok {
		return nil, fmt.Errorf("metric %q not defined", args.CounterName)
	}
	args.CounterDescription = def.description
	args.DescriptionDefined = true
	return m.incrementIntCounterFn(ctx, args).Get(ctx)
}

func (m *Module) incrementIntCounterFromWorkflow(ctx workflow.Context, args IncrementIntCounterArgs, sessionDefs *metricDefinitions) (*IncrementIntCounterResult, error) {
	if m == nil {
		workflow.GetLogger(ctx).Error("metrics module is nil, skipping increment_int_counter from workflow", "args", args)
		return &IncrementIntCounterResult{Count: args.IncrementValue}, nil
	}
	if !m.shouldBypassActivityScheduling(ctx) {
		return m.incrementIntCounterActivity(ctx, args, sessionDefs)
	}
	return m.incrementIntCounterBypass(ctx, args, sessionDefs)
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
	return m.incrementIntCounterFromWorkflow(ctx, args, nil)
}

// DefineFloatHistogram defines a new histogram metric with float64 values.
// A histogram records the distribution of values over time.
//
// Please conform to the naming convention at
// https://opentelemetry.io/docs/specs/semconv/general/metrics/
func (m *Module) DefineFloatHistogram(name, description string, boundaries []float64) error {
	if err := validateHistogramBoundaries(boundaries); err != nil {
		return err
	}
	m.definitionsLock.Lock()
	defer m.definitionsLock.Unlock()
	if _, exists := m.definedFloatHistograms[name]; exists {
		return nil
	}
	m.definedFloatHistograms[name] = floatHistogramDef{
		description: description,
		boundaries:  slices.Clone(boundaries),
	}
	return nil
}

type (
	RecordFloatHistogramArgs struct {
		HistogramName        string
		HistogramDescription string
		DescriptionDefined   bool `json:",omitempty"`
		HistogramBoundaries  []float64
		Value                float64
		AttributeValues      map[string]string
	}
	RecordFloatHistogramResult struct {
		Value float64
	}
)

// RecordFloatHistogram is the activity entry point. Lazily creates or reuses
// the shared OTEL histogram on first use using args.HistogramDescription and
// args.HistogramBoundaries (populated either by RecordFloatHistogramFromWorkflow
// or by direct callers via lookup of the module's Go-native defined map).
//
// Please conform to the naming convention at
// https://opentelemetry.io/docs/specs/semconv/general/metrics/
func (m *Module) RecordFloatHistogram(ctx context.Context, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	if m == nil {
		// This nil check is only for test workaround. We don't expect this to be nil in production.
		// Ideally we should log, but we don't have any logger accessible here.
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	histogram, err := m.ensureFloatHistogram(args.HistogramName, args.HistogramDescription, args.DescriptionDefined, args.HistogramBoundaries)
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
func (m *Module) ensureFloatHistogram(name, description string, descDefined bool, boundaries []float64) (metric.Float64Histogram, error) {
	if (!descDefined && description == "") || len(boundaries) == 0 {
		m.definitionsLock.Lock()
		def, ok := m.definedFloatHistograms[name]
		m.definitionsLock.Unlock()
		if !ok {
			return nil, fmt.Errorf("metric %q not defined", name)
		}
		if !descDefined && description == "" {
			description = def.description
		}
		if len(boundaries) == 0 {
			boundaries = def.boundaries
		}
	}
	if err := validateHistogramBoundaries(boundaries); err != nil {
		return nil, fmt.Errorf("invalid boundaries for float histogram %q: %w", name, err)
	}

	m.registry.lock.Lock()
	defer m.registry.lock.Unlock()
	if existing, ok := m.registry.instruments[name]; ok {
		if existing.kind != instrumentKindFloatHistogram {
			return nil, fmt.Errorf("metric %q already registered as %s, cannot register as %s", name, existing.kind, instrumentKindFloatHistogram)
		}
		if (existing.description != description || !slices.Equal(existing.boundaries, boundaries)) && m.logger != nil {
			m.logger.Warn("reusing exported metric instrument with different metadata",
				"name", name,
				"kind", instrumentKindFloatHistogram,
				"established_description", existing.description,
				"incoming_description", description,
				"established_boundaries", existing.boundaries,
				"incoming_boundaries", boundaries,
			)
		}
		return existing.floatHistogram, nil
	}
	h, err := m.meter.Float64Histogram(
		name,
		metric.WithDescription(description),
		metric.WithExplicitBucketBoundaries(boundaries...),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to register float histogram %q: %w", name, err)
	}
	m.registry.instruments[name] = &exportedInstrument{
		kind:           instrumentKindFloatHistogram,
		description:    description,
		boundaries:     slices.Clone(boundaries),
		floatHistogram: h,
	}
	return h, nil
}

// recordFloatHistogramBypass records a histogram value directly through the
// underlying OTel instrument, skipping activity scheduling. IsReplaying runs
// before lookup and instrument registration so replaying workflows never
// establish OTel instruments or lock in stale metadata.
func (m *Module) recordFloatHistogramBypass(ctx workflow.Context, args RecordFloatHistogramArgs, sessionDefs *metricDefinitions) (*RecordFloatHistogramResult, error) {
	if workflow.IsReplaying(ctx) {
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	def, ok := m.lookupFloatHistogram(args.HistogramName, sessionDefs)
	if !ok {
		workflow.GetLogger(ctx).Error("histogram not defined, skipping bypass emission", "name", args.HistogramName)
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	histogram, err := m.ensureFloatHistogram(args.HistogramName, def.description, true, def.boundaries)
	if err != nil {
		workflow.GetLogger(ctx).Error("failed to resolve float histogram, skipping bypass emission", "name", args.HistogramName, "error", err)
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

func (m *Module) recordFloatHistogramActivity(ctx workflow.Context, args RecordFloatHistogramArgs, sessionDefs *metricDefinitions) (*RecordFloatHistogramResult, error) {
	def, ok := m.lookupFloatHistogram(args.HistogramName, sessionDefs)
	if !ok {
		return nil, fmt.Errorf("metric %q not defined", args.HistogramName)
	}
	args.HistogramDescription = def.description
	args.DescriptionDefined = true
	args.HistogramBoundaries = def.boundaries
	return m.recordFloatHistogramFn(ctx, args).Get(ctx)
}

func (m *Module) recordFloatHistogramFromWorkflow(ctx workflow.Context, args RecordFloatHistogramArgs, sessionDefs *metricDefinitions) (*RecordFloatHistogramResult, error) {
	if m == nil {
		workflow.GetLogger(ctx).Error("metrics module is nil, skipping record_float_histogram from workflow", "args", args)
		return &RecordFloatHistogramResult{Value: args.Value}, nil
	}
	if !m.shouldBypassActivityScheduling(ctx) {
		return m.recordFloatHistogramActivity(ctx, args, sessionDefs)
	}
	return m.recordFloatHistogramBypass(ctx, args, sessionDefs)
}

// RecordFloatHistogramFromWorkflow records a histogram value from a Temporal
// workflow.
//
// Post-gate runs bypass activity scheduling and record on the same OTel
// instrument used by RecordFloatHistogram, with the same datacenter_name/tenant
// tag injection and the same custom bucket boundaries from DefineFloatHistogram.
// The bypass helper owns the IsReplaying suppression so error semantics stay
// consistent across replays.
//
// Pre-gate in-flight runs continue to schedule the metrics/record_float_histogram
// activity so their history matches on replay.
func (m *Module) RecordFloatHistogramFromWorkflow(ctx workflow.Context, args RecordFloatHistogramArgs) (*RecordFloatHistogramResult, error) {
	return m.recordFloatHistogramFromWorkflow(ctx, args, nil)
}
