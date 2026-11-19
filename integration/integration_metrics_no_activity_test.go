// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"strings"
	"testing"

	enums "go.temporal.io/api/enums/v1"
)

// TestMetricsGaugeNoActivityScheduling verifies that calling
// metrics.set_int_gauge from a Starlark workflow does NOT schedule the
// metrics/set_int_gauge activity. The *FromWorkflow path must record directly
// through OTel instead of going through workflow.ExecuteActivity, both to
// remove workflow-history bloat and to make it safe to add/remove metric calls
// without Temporal version branches.
func TestMetricsGaugeNoActivityScheduling(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("metrics", ``),
		WithScript("metrics_gauge_no_activity_test.star", `
def test_gauge_no_activity():
	metrics.set_int_gauge('no_activity_gauge', 1, attrs={"k": "v"})

register_workflow(test_gauge_no_activity)
metrics.define_int_gauge('no_activity_gauge', 'no_activity_gauge_desc')
`),
	)

	workflowRun := env.RunWorkflow("metrics_gauge_no_activity_test.star", "test_gauge_no_activity", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	assertNoMetricsActivityInHistory(t, env, workflowRun.GetID(), workflowRun.GetRunID())
}

// TestMetricsCounterNoActivityScheduling verifies that calling
// metrics.increment_int_counter from a Starlark workflow does NOT schedule
// the metrics/increment_int_counter activity on post-gate workflow runs.
func TestMetricsCounterNoActivityScheduling(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("metrics", ``),
		WithScript("metrics_counter_no_activity_test.star", `
def test_counter_no_activity():
	metrics.increment_int_counter('no_activity_counter', 1, attrs={"k": "v"})

register_workflow(test_counter_no_activity)
metrics.define_int_counter('no_activity_counter', 'no_activity_counter_desc')
`),
	)

	workflowRun := env.RunWorkflow("metrics_counter_no_activity_test.star", "test_counter_no_activity", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	assertNoMetricsActivityInHistory(t, env, workflowRun.GetID(), workflowRun.GetRunID())
}

// TestMetricsHistogramNoActivityScheduling verifies that calling
// metrics.record_float_histogram from a Starlark workflow does NOT schedule
// the metrics/record_float_histogram activity on post-gate workflow runs.
func TestMetricsHistogramNoActivityScheduling(t *testing.T) {
	t.Parallel()
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("metrics", ``),
		WithScript("metrics_histogram_no_activity_test.star", `
def test_histogram_no_activity():
	metrics.record_float_histogram('no_activity_histogram', 0.5, attrs={"k": "v"})

register_workflow(test_histogram_no_activity)
metrics.define_float_histogram('no_activity_histogram', 'no_activity_histogram_desc', [0.1, 0.5, 1.0])
`),
	)

	workflowRun := env.RunWorkflow("metrics_histogram_no_activity_test.star", "test_histogram_no_activity", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	assertNoMetricsActivityInHistory(t, env, workflowRun.GetID(), workflowRun.GetRunID())
}

// assertNoMetricsActivityInHistory walks the workflow history and fails the
// test if any ActivityTaskScheduled event references an activity whose type
// starts with "metrics/".
func assertNoMetricsActivityInHistory(t *testing.T, env *TestEnvironment, workflowID, runID string) {
	t.Helper()
	iter := env.TemporalService.GetClient().GetWorkflowHistory(
		t.Context(),
		workflowID,
		runID,
		false, // isLongPoll
		enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
	)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			t.Fatalf("failed to read history: %v", err)
		}
		attrs := event.GetActivityTaskScheduledEventAttributes()
		if attrs == nil {
			continue
		}
		if name := attrs.GetActivityType().GetName(); strings.HasPrefix(name, "metrics/") {
			t.Errorf("workflow scheduled metrics activity %q in history event %d; expected no metrics/* activity scheduling",
				name, event.GetEventId())
		}
	}
}
