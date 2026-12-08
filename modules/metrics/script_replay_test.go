// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"log/slog"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	temporallog "go.temporal.io/sdk/log"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestWorkflowMetricReplay(t *testing.T) {
	const declaration = `metrics.define_int_gauge("probe", "declared by A")`
	const record = `def record():
    return metrics.set_int_gauge("probe", 5)
`
	for _, tc := range []struct {
		name, fixture                                     string
		seed, declare, wantOnRuntime, wantMissingActivity bool
	}{
		{name: "activity with own declaration", fixture: "activity", declare: true, wantOnRuntime: true},
		{name: "activity with warm declaration", fixture: "activity", seed: true, wantOnRuntime: true},
		{name: "activity missing on a cold worker", fixture: "activity", wantMissingActivity: true},
		{name: "direct recording before isolation", fixture: "direct", declare: true, wantOnRuntime: true},
		{name: "direct recording after isolation", fixture: "scoped", declare: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			rt, module := metricsRuntime(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
			if tc.seed {
				if _, err := rt.LoadScript(&scriptrt.Script{Name: "a.star", Contents: declaration}); err != nil {
					t.Fatal(err)
				}
			}
			replayer := sdkworker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
				src := record
				if tc.declare {
					src = declaration + "\n" + src
				}
				root, err := rt.LoadScript(&scriptrt.Script{Name: "b.star", Contents: src}, scriptrt.WithWorkflowContext(ctx))
				if err != nil {
					return err
				}
				return runMetricScript(ctx, root)
			}, workflow.RegisterOptions{Name: "metricProbe"})
			err := replayer.ReplayWorkflowHistoryFromJSONFile(temporallog.NewStructuredLogger(slog.Default()), "testdata/"+tc.fixture+"_history.json")
			if tc.wantMissingActivity {
				if err == nil || !strings.Contains(err.Error(), "TMPRL1100") {
					t.Fatalf("expected a missing recorded command, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if _, ok := module.script.gauges.lookup("probe"); ok != tc.wantOnRuntime {
				t.Errorf("runtime contains replayed declaration = %v, want %v", ok, tc.wantOnRuntime)
			}
			if got := collectMetricAttrs(t, reader); len(got) != 0 {
				t.Errorf("replay emitted samples: %v", got)
			}
		})
	}
}
