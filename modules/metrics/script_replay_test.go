// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"fmt"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestMetrics_ReplayPreAndPostBypassWithoutNewMarker(t *testing.T) {
	const scriptSrc = `
metrics.define_int_gauge("wf_gauge", "workflow gauge")
metrics.define_int_counter("wf_counter", "workflow counter")
metrics.define_float_histogram("wf_hist", "workflow histogram", [1, 5])

def run():
    metrics.set_int_gauge("wf_gauge", 7)
    metrics.increment_int_counter("wf_counter", 2)
    metrics.record_float_histogram("wf_hist", 3.0)
`
	runCase := func(t *testing.T, workflowName string, history *historypb.History) {
		t.Helper()
		logger := slogt.New(t)
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		m := NewModule(worker.NewMockWorker(), mp, "test-dc", logger)
		rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("metrics", m)))

		replayer := temporalworker.NewWorkflowReplayer()
		replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
			s, err := rt.LoadScript(&scriptrt.Script{Name: "replay.star", Contents: scriptSrc}, scriptrt.WithWorkflowContext(ctx))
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

		if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(logger), history); err != nil {
			t.Fatalf("replay %s failed: %v", workflowName, err)
		}
	}

	t.Run("pre_bypass_activity_history", func(t *testing.T) {
		const wfName = "metrics-pre-bypass-replay"
		runCase(t, wfName, preBypassMetricsHistory(t, wfName))
	})

	t.Run("post_bypass_marker_history", func(t *testing.T) {
		const wfName = "metrics-post-bypass-replay"
		runCase(t, wfName, postBypassMetricsHistory(t, wfName))
	})
}

func preBypassMetricsHistory(t *testing.T, workflowName string) *historypb.History {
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

	addActivityRound := func(activityName string, input, result any) int64 {
		taskSched := add(&historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
				WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{},
			},
		})
		taskStart := add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED})
		taskDone := add(&historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{
				WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
					ScheduledEventId: taskSched,
					StartedEventId:   taskStart,
				},
			},
		})
		actSched := add(&historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
			Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
				ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
					ActivityId:                   fmt.Sprint(len(h.Events) + 1),
					ActivityType:                 &commonpb.ActivityType{Name: activityName},
					TaskQueue:                    &taskqueuepb.TaskQueue{Name: "metrics-replay"},
					StartToCloseTimeout:          durationpb.New(time.Minute),
					ScheduleToCloseTimeout:       durationpb.New(5 * time.Minute),
					WorkflowTaskCompletedEventId: taskDone,
					Input:                        payloads(input),
				},
			},
		})
		actStart := add(&historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
			Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
				ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{
					ScheduledEventId: actSched,
				},
			},
		})
		add(&historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
			Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
				ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
					ScheduledEventId: actSched,
					StartedEventId:   actStart,
					Result:           payloads(result),
				},
			},
		})
		return taskDone
	}

	addActivityRound("metrics/set_int_gauge",
		SetIntGaugeArgs{GaugeName: "wf_gauge", GaugeDescription: "workflow gauge", GaugeValue: 7},
		&SetIntGaugeResult{Count: 7},
	)
	addActivityRound("metrics/increment_int_counter",
		IncrementIntCounterArgs{CounterName: "wf_counter", CounterDescription: "workflow counter", IncrementValue: 2},
		&IncrementIntCounterResult{Count: 2},
	)
	addActivityRound("metrics/record_float_histogram",
		RecordFloatHistogramArgs{HistogramName: "wf_hist", HistogramDescription: "workflow histogram", HistogramBoundaries: []float64{1, 5}, Value: 3.0},
		&RecordFloatHistogramResult{Value: 3.0},
	)

	finalSched := add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
			WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{},
		},
	})
	finalStart := add(&historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED})
	finalDone := add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{
			WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
				ScheduledEventId: finalSched,
				StartedEventId:   finalStart,
			},
		},
	})
	add(&historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
			WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
				WorkflowTaskCompletedEventId: finalDone,
			},
		},
	})
	return h
}
