// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"reflect"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestHistogramGetsItsBoundariesFromTheRecording(t *testing.T) {
	got, err := recordHistograms(t, `
    metrics.record_float_histogram("defined", 0.5, boundaries = [1.0, 5.0])
    metrics.record_float_histogram("not_defined", 0.5, boundaries = [1.0, 5.0])
`)
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string][]float64{"defined": {7}, "not_defined": {1, 5}}; !reflect.DeepEqual(got, want) {
		t.Errorf("histograms have boundaries %v, want %v", got, want)
	}
}

// Also for a name that has a definition: every worker has to give a script the same answer.
func TestHistogramRefusesBadBoundaries(t *testing.T) {
	for name, boundaries := range map[string]string{"falling": "[5.0, 1.0]", "twice": "[1.0, 1.0]", "not a number": `[float("nan")]`, "infinite": `[1.0, float("inf")]`, "negative infinite": `[float("-inf"), 1.0]`} {
		t.Run(name, func(t *testing.T) {
			_, err := recordHistograms(t, `
    metrics.record_float_histogram("defined", 0.5, boundaries = `+boundaries+`)
`)
			if err == nil || !strings.Contains(err.Error(), "the boundaries of defined must be finite and rise") {
				t.Errorf("got %v, want an error", err)
			}
		})
	}
}

// recordHistograms runs calls in a workflow and returns the boundaries of the histograms.
func recordHistograms(t *testing.T, calls string) (map[string][]float64, error) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	m := NewModule(worker.NewMockWorker(), sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), "test-datacenter", slogt.New(t))
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("metrics", m)))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "a.star", Contents: `
metrics.define_float_histogram("defined", "Defined.", [7.0])

def main():` + calls})
	if err != nil {
		t.Fatal(err)
	}
	main, err := session.GetGlobal("main")
	if err != nil {
		t.Fatal(err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, runErr := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return runErr
	})
	if err := env.GetWorkflowError(); err != nil {
		return nil, err
	}
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatal(err)
	}
	got := map[string][]float64{}
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			got[metric.Name] = metric.Data.(metricdata.Histogram[float64]).DataPoints[0].Bounds
		}
	}
	return got, nil
}
