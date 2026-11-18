// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type dcgmRecordedMetric struct {
	name string
	tags map[string]string
}

type dcgmRecordingMetricsState struct {
	mu       sync.Mutex
	counters []dcgmRecordedMetric
	timers   []dcgmRecordedMetric
}

type dcgmRecordingMetricsHandler struct {
	state *dcgmRecordingMetricsState
	tags  map[string]string
}

func (handler dcgmRecordingMetricsHandler) WithTags(tags map[string]string) client.MetricsHandler {
	merged := make(map[string]string, len(handler.tags)+len(tags))
	for name, value := range handler.tags {
		merged[name] = value
	}
	for name, value := range tags {
		merged[name] = value
	}
	return dcgmRecordingMetricsHandler{state: handler.state, tags: merged}
}

func (handler dcgmRecordingMetricsHandler) Counter(name string) client.MetricsCounter {
	return dcgmRecordingCounter(func(int64) {
		handler.state.mu.Lock()
		defer handler.state.mu.Unlock()
		handler.state.counters = append(handler.state.counters, dcgmRecordedMetric{name: name, tags: cloneDCGMMetricTags(handler.tags)})
	})
}

func (dcgmRecordingMetricsHandler) Gauge(string) client.MetricsGauge {
	return dcgmRecordingGauge(func(float64) {})
}

func (handler dcgmRecordingMetricsHandler) Timer(name string) client.MetricsTimer {
	return dcgmRecordingTimer(func(time.Duration) {
		handler.state.mu.Lock()
		defer handler.state.mu.Unlock()
		handler.state.timers = append(handler.state.timers, dcgmRecordedMetric{name: name, tags: cloneDCGMMetricTags(handler.tags)})
	})
}

type dcgmRecordingCounter func(int64)

func (counter dcgmRecordingCounter) Inc(value int64) { counter(value) }

type dcgmRecordingGauge func(float64)

func (gauge dcgmRecordingGauge) Update(value float64) { gauge(value) }

type dcgmRecordingTimer func(time.Duration)

func (timer dcgmRecordingTimer) Record(value time.Duration) { timer(value) }

func TestDCGMValidationEmitsBoundedReplacementMetrics(t *testing.T) {
	t.Parallel()

	const pass = `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`
	const fail = `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]}]}}`
	timeoutErr := temporal.NewTimeoutError(
		enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		errors.New("synthetic execution timeout"),
	)
	tests := []struct {
		name              string
		executor          *recordingDCGMExecutor
		wantWorkflowError bool
		wantExecutionTags map[string]string
		wantAttemptTags   []map[string]string
	}{
		{
			name: "pass",
			executor: &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
				result: &command.ExecuteCommandResult{Stdout: pass},
			}}},
			wantExecutionTags: dcgmMetricTags("pass", "eud", "none"),
			wantAttemptTags:   []map[string]string{dcgmMetricTags("pass", "eud", "none")},
		},
		{
			name: "fail",
			executor: &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
				result: &command.ExecuteCommandResult{Stdout: fail},
			}}},
			wantExecutionTags: dcgmMetricTags("fail", "eud", "none"),
			wantAttemptTags:   []map[string]string{dcgmMetricTags("fail", "eud", "none")},
		},
		{
			name:              "error",
			executor:          &recordingDCGMExecutor{preflightErr: errors.New("synthetic preflight error")},
			wantWorkflowError: true,
			wantExecutionTags: dcgmMetricTags("error", "other", "execution_error"),
		},
		{
			name: "cancel",
			executor: &recordingDCGMExecutor{responses: []dcgmCommandResponse{{
				err: temporal.NewCanceledError("synthetic cancellation"),
			}}},
			wantWorkflowError: true,
			wantExecutionTags: dcgmMetricTags("error", "other", "canceled"),
			wantAttemptTags:   []map[string]string{dcgmMetricTags("error", "transport", "ssh_error")},
		},
		{
			name: "timeout",
			executor: &recordingDCGMExecutor{responses: []dcgmCommandResponse{
				{err: timeoutErr}, {err: timeoutErr}, {err: timeoutErr},
			}},
			wantWorkflowError: true,
			wantExecutionTags: dcgmMetricTags("error", "other", "timeout"),
			wantAttemptTags: []map[string]string{
				dcgmMetricTags("error", "transport", "ssh_error"),
				dcgmMetricTags("error", "transport", "ssh_error"),
				dcgmMetricTags("error", "transport", "ssh_error"),
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			state := &dcgmRecordingMetricsState{}
			testSuite := &testsuite.WorkflowTestSuite{}
			testSuite.SetMetricsHandler(dcgmRecordingMetricsHandler{state: state})
			env := testSuite.NewTestWorkflowEnvironment()
			env.OnGetVersion("runbooks-dcgm-direct-ssh", workflow.DefaultVersion, 2).Return(workflow.Version(1))
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := dcgmValidationImpl(ctx, directDCGMTestModule(test.executor), &DcgmValidationArgs{
					config: &ClusterConfig{}, nodeID: "fake-node", runLevel: 2,
				})
				return err
			})
			if gotWorkflowError := env.GetWorkflowError() != nil; gotWorkflowError != test.wantWorkflowError {
				t.Fatalf("workflow error present = %t, want %t", gotWorkflowError, test.wantWorkflowError)
			}

			state.mu.Lock()
			defer state.mu.Unlock()
			assertDCGMMetrics(t, state.counters, "maestro_runbooks_dcgm_execution_total", test.wantExecutionTags)
			assertDCGMMetrics(t, state.timers, "maestro_runbooks_dcgm_duration_seconds", test.wantExecutionTags)
			assertDCGMMetrics(t, state.counters, "maestro_runbooks_dcgm_attempt_total", test.wantAttemptTags...)
		})
	}
}

func cloneDCGMMetricTags(tags map[string]string) map[string]string {
	cloned := make(map[string]string, len(tags))
	for name, value := range tags {
		cloned[name] = value
	}
	return cloned
}

func dcgmMetricTags(outcome, category, failureReason string) map[string]string {
	return map[string]string{
		"outcome": outcome, "category": category, "failure_reason": failureReason,
	}
}

func assertDCGMMetrics(t *testing.T, metrics []dcgmRecordedMetric, name string, wantTags ...map[string]string) {
	t.Helper()
	matching := make([]dcgmRecordedMetric, 0, len(wantTags))
	for _, metric := range metrics {
		if metric.name == name {
			matching = append(matching, metric)
		}
	}
	if len(matching) != len(wantTags) {
		t.Fatalf("metric %s count = %d, want %d: %v", name, len(matching), len(wantTags), matching)
	}
	for index, metric := range matching {
		applicationTags := make(map[string]string, len(wantTags))
		for tag, value := range metric.tags {
			if tag == "activity_type" || tag == "task_queue" || tag == "workflow_type" {
				continue
			}
			applicationTags[tag] = value
		}
		if len(applicationTags) != 3 || !maps.Equal(applicationTags, wantTags[index]) {
			t.Fatalf("metric %s[%d] application tags = %v, want exactly %v", name, index, applicationTags, wantTags[index])
		}
	}
}
