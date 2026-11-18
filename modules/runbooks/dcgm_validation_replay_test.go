// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
)

func TestDCGMValidationVersionGateReplaysOldAndNewHistories(t *testing.T) {
	t.Parallel()

	const (
		workflowName = "dcgm-validation-version-replay"
		taskQueue    = "dcgm-validation-replay"
	)

	t.Run("history before marker takes exact legacy path", func(t *testing.T) {
		module := &Module{wfrunExecImpl: dcgmReplayLegacyExec}
		history := dcgmPreMarkerHistory(t, workflowName, taskQueue)
		assertDCGMReplayActivities(t, history, []dcgmReplayActivityExpectation{{
			name: dcgmReplayLegacyActivityName,
			input: dcgmReplayLegacyActivityArgs{
				NodeID: "fake-node",
				Options: WfrunOptions{
					Name:            "dcgm",
					Command:         `PATH=/opt/bin/shims:$PATH; dcgmi diag -r 2 -p "nvbandwidth.is_allowed=false" -j -v > /logs/dcgmi.json; python3 /opt/dcgm_diag/dcgmdiag.py -v -r 2`,
					Image:           "docker://registry.example.test/fake-org/fake-team/dcgm:latest",
					Timeout:         180 * time.Minute,
					EnvironmentVars: map[string]string{},
				},
			},
		}})
		replayer := worker.NewWorkflowReplayer()
		replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
			result, err := dcgmValidationImpl(ctx, module, dcgmReplayArgs())
			if err != nil {
				return err
			}
			if result.Results.Result != "PASS" {
				return fmt.Errorf("legacy replay result = %#v", result)
			}
			return nil
		}, workflow.RegisterOptions{Name: workflowName})

		if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
			t.Fatalf("replaying pre-marker DCGM history: %v", err)
		}
	})

	t.Run("version one marker takes direct path", func(t *testing.T) {
		executor := &dcgmReplayActivityExecutor{}
		history := dcgmVersionOneHistory(t, workflowName, taskQueue)
		assertDCGMReplayActivities(t, history, []dcgmReplayActivityExpectation{
			{name: dcgmReplaySSHActivityName, input: dcgmRuntimePreflightCommandArgs("fake-node")},
			{
				name: dcgmReplaySSHActivityName,
				input: command.ExecuteCommandArgs{
					NodeID: "fake-node", Command: "timeout",
					Args:        []string{"--signal=TERM", "--kill-after=30s", "10740s", "dcgmi", "diag", "-r", "2", "-p", "'nvbandwidth.is_allowed=false'", "-j", "-v"},
					Environment: map[string]string{}, Timeout: 179 * time.Minute,
				},
			},
		})
		replayer := worker.NewWorkflowReplayer()
		replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
			args := dcgmReplayArgs()
			// A missing publication marker must preserve the already-recorded
			// direct activity sequence, even if the caller now requests a report.
			args.publishResults = true
			result, err := dcgmValidationImpl(ctx, directDCGMTestModule(executor), args)
			if err != nil {
				return err
			}
			if result.Results.Result != "PASS" {
				return fmt.Errorf("direct replay result = %#v", result)
			}
			return nil
		}, workflow.RegisterOptions{Name: workflowName})

		if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
			t.Fatalf("replaying version-one DCGM history: %v", err)
		}
	})
}

const (
	dcgmReplayLegacyActivityName = "dcgm-replay/wfrun-exec"
	dcgmReplaySSHActivityName    = "dcgm-replay/ssh-execute"
)

func TestDCGMValidationReplaysRecordedWarningArrayRetries(t *testing.T) {
	t.Parallel()

	const workflowName = "dcgm-warning-array-replay"
	const taskQueue = "dcgm-validation-replay"
	history := dcgmVersionOneHistory(t, workflowName, taskQueue)
	history.Events = history.Events[:16]
	history.Events[15] = dcgmReplayActivityCompletedEvent(t, 16, 14, 15, command.ExecuteCommandResult{
		Stdout: dcgmWarningArrayOutput,
	})
	for attempt := 0; attempt < 4; attempt++ {
		nextID := int64(len(history.Events) + 1)
		history.Events = append(history.Events,
			dcgmReplayWorkflowTaskScheduledEvent(nextID),
			dcgmReplayWorkflowTaskStartedEvent(nextID+1),
			dcgmReplayWorkflowTaskCompletedEvent(nextID+2, nextID, nextID+1),
		)
		if attempt == 3 {
			history.Events = append(history.Events, dcgmReplayWorkflowCompletedEvent(nextID+3, nextID+2))
			break
		}
		timerID := fmt.Sprintf("%d", nextID+3)
		history.Events = append(history.Events,
			&historypb.HistoryEvent{
				EventId: nextID + 3, EventType: enumspb.EVENT_TYPE_TIMER_STARTED,
				Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{
					TimerId: timerID, StartToFireTimeout: durationpb.New(30 * time.Second), WorkflowTaskCompletedEventId: nextID + 2,
				}},
			},
			&historypb.HistoryEvent{
				EventId: nextID + 4, EventType: enumspb.EVENT_TYPE_TIMER_FIRED,
				Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{
					TimerId: timerID, StartedEventId: nextID + 3,
				}},
			},
			dcgmReplayWorkflowTaskScheduledEvent(nextID+5),
			dcgmReplayWorkflowTaskStartedEvent(nextID+6),
			dcgmReplayWorkflowTaskCompletedEvent(nextID+7, nextID+5, nextID+6),
			dcgmReplayActivityScheduledEvent(t, nextID+8, nextID+7, taskQueue, dcgmReplaySSHActivityName,
				dcgmExecuteCommandArgs(dcgmReplayArgs(), 179*time.Minute)),
			dcgmReplayActivityStartedEvent(nextID+9, nextID+8),
			dcgmReplayActivityCompletedEvent(t, nextID+10, nextID+8, nextID+9,
				command.ExecuteCommandResult{Stdout: dcgmWarningArrayOutput}),
		)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		result, err := dcgmValidationImpl(ctx, directDCGMTestModule(&dcgmReplayActivityExecutor{}), dcgmReplayArgs())
		if err != nil {
			return err
		}
		if result.Results.Result != "FAIL" || !result.Results.Retryable || len(result.Results.Attempts) != 4 || result.Results.Message != "DCGMI diag output unclassifiable" {
			return fmt.Errorf("recorded warning-array classification changed: %#v", result.Results)
		}
		return nil
	}, workflow.RegisterOptions{Name: workflowName})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
		t.Fatalf("replaying recorded warning-array retries: %v", err)
	}
}

var dcgmReplayActivityOptions = workflow.ActivityOptions{
	StartToCloseTimeout: time.Minute,
	RetryPolicy: &temporal.RetryPolicy{
		InitialInterval:    time.Second,
		BackoffCoefficient: 2,
		MaximumInterval:    100 * time.Second,
		MaximumAttempts:    1,
	},
}

type dcgmReplayLegacyActivityArgs struct {
	NodeID  string
	Options WfrunOptions
}

type dcgmReplayLegacyActivityResult struct {
	Results *report.Report
}

func dcgmReplayLegacyExec(ctx workflow.Context, _ *Module, args *wfrunExecArgs) (*wfrunExecResult, error) {
	ctx = workflow.WithActivityOptions(ctx, dcgmReplayActivityOptions)
	var activityResult dcgmReplayLegacyActivityResult
	err := workflow.ExecuteActivity(ctx, dcgmReplayLegacyActivityName, dcgmReplayLegacyActivityArgs{
		NodeID: string(args.nodeID), Options: args.options,
	}).Get(ctx, &activityResult)
	if err != nil {
		return nil, err
	}
	return &wfrunExecResult{resultsReport: activityResult.Results}, nil
}

type dcgmReplayActivityExecutor struct{}

func (*dcgmReplayActivityExecutor) ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	ctx = workflow.WithActivityOptions(ctx, dcgmReplayActivityOptions)
	var result command.ExecuteCommandResult
	if err := workflow.ExecuteActivity(ctx, dcgmReplaySSHActivityName, args).Get(ctx, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (*dcgmReplayActivityExecutor) WaitForResponse(workflow.Context, command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
	return nil, fmt.Errorf("unexpected WaitForResponse call")
}

func dcgmReplayArgs() *DcgmValidationArgs {
	return &DcgmValidationArgs{
		config: &ClusterConfig{DcgmImage: &ImageConfig{
			Host: "registry.example.test", Org: "fake-org", Team: "fake-team", Name: "dcgm", Tag: "latest",
		}},
		nodeID: "fake-node", runLevel: 2,
	}
}

func dcgmPreMarkerHistory(t *testing.T, workflowName, taskQueue string) *historypb.History {
	t.Helper()
	legacyInput := dcgmReplayLegacyActivityArgs{
		NodeID: "fake-node",
		Options: WfrunOptions{
			Name:            "dcgm",
			Command:         `PATH=/opt/bin/shims:$PATH; dcgmi diag -r 2 -p "nvbandwidth.is_allowed=false" -j -v > /logs/dcgmi.json; python3 /opt/dcgm_diag/dcgmdiag.py -v -r 2`,
			Image:           "docker://registry.example.test/fake-org/fake-team/dcgm:latest",
			Timeout:         180 * time.Minute,
			EnvironmentVars: map[string]string{},
		},
	}
	return &historypb.History{Events: []*historypb.HistoryEvent{
		dcgmReplayStartedEvent(1, workflowName, taskQueue),
		dcgmReplayWorkflowTaskScheduledEvent(2),
		dcgmReplayWorkflowTaskStartedEvent(3),
		dcgmReplayWorkflowTaskCompletedEvent(4, 2, 3),
		dcgmReplayActivityScheduledEvent(t, 5, 4, taskQueue, dcgmReplayLegacyActivityName, legacyInput),
		dcgmReplayActivityStartedEvent(6, 5),
		dcgmReplayActivityCompletedEvent(t, 7, 5, 6, dcgmReplayLegacyActivityResult{
			Results: report.NewReport(report.Report{Result: "PASS"}),
		}),
		dcgmReplayWorkflowTaskScheduledEvent(8),
		dcgmReplayWorkflowTaskStartedEvent(9),
		dcgmReplayWorkflowTaskCompletedEvent(10, 8, 9),
		dcgmReplayWorkflowCompletedEvent(11, 10),
	}}
}

func dcgmVersionOneHistory(t *testing.T, workflowName, taskQueue string) *historypb.History {
	t.Helper()
	const workflowTaskCompletedEventID = int64(4)
	return &historypb.History{Events: []*historypb.HistoryEvent{
		dcgmReplayStartedEvent(1, workflowName, taskQueue),
		dcgmReplayWorkflowTaskScheduledEvent(2),
		dcgmReplayWorkflowTaskStartedEvent(3),
		dcgmReplayWorkflowTaskCompletedEvent(workflowTaskCompletedEventID, 2, 3),
		{
			EventId: 5, EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
			Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
				MarkerName: "Version", WorkflowTaskCompletedEventId: workflowTaskCompletedEventID,
				Details: map[string]*commonpb.Payloads{
					"change-id": dcgmReplayPayloads(t, "runbooks-dcgm-direct-ssh"),
					"version":   dcgmReplayPayloads(t, workflow.Version(1)),
				},
			}},
		},
		{
			EventId: 6, EventType: enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
			Attributes: &historypb.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &historypb.UpsertWorkflowSearchAttributesEventAttributes{
				SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
					"TemporalChangeVersion": dcgmReplayPayloads(t, []string{"runbooks-dcgm-direct-ssh-1"}).Payloads[0],
				}},
				WorkflowTaskCompletedEventId: workflowTaskCompletedEventID,
			}},
		},
		dcgmReplayActivityScheduledEvent(t, 7, workflowTaskCompletedEventID, taskQueue, dcgmReplaySSHActivityName,
			dcgmRuntimePreflightCommandArgs("fake-node")),
		dcgmReplayActivityStartedEvent(8, 7),
		dcgmReplayActivityCompletedEvent(t, 9, 7, 8, command.ExecuteCommandResult{}),
		dcgmReplayWorkflowTaskScheduledEvent(10),
		dcgmReplayWorkflowTaskStartedEvent(11),
		dcgmReplayWorkflowTaskCompletedEvent(12, 10, 11),
		{
			EventId: 13, EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
			Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
				MarkerName: "SideEffect", WorkflowTaskCompletedEventId: 12,
				Details: map[string]*commonpb.Payloads{
					"side-effect-id": dcgmReplayPayloads(t, int64(1)),
					"data": dcgmReplayPayloads(t, dcgmOuterRetryPolicy{
						TotalGroups: 3, InitialInterval: 15 * time.Minute, BackoffFactor: 2,
					}),
				},
			}},
		},
		dcgmReplayActivityScheduledEvent(t, 14, 12, taskQueue, dcgmReplaySSHActivityName, command.ExecuteCommandArgs{
			NodeID: "fake-node", Command: "timeout",
			Args:        []string{"--signal=TERM", "--kill-after=30s", "10740s", "dcgmi", "diag", "-r", "2", "-p", "'nvbandwidth.is_allowed=false'", "-j", "-v"},
			Environment: map[string]string{}, Timeout: 179 * time.Minute,
		}),
		dcgmReplayActivityStartedEvent(15, 14),
		dcgmReplayActivityCompletedEvent(t, 16, 14, 15, command.ExecuteCommandResult{
			Stdout: `{"DCGM Diagnostic":{"test_categories":[{"category":"Fake deployment","tests":[]},{"category":"Fake integration","tests":[]}]}}`,
		}),
		dcgmReplayWorkflowTaskScheduledEvent(17),
		dcgmReplayWorkflowTaskStartedEvent(18),
		dcgmReplayWorkflowTaskCompletedEvent(19, 17, 18),
		dcgmReplayWorkflowCompletedEvent(20, 19),
	}}
}

type dcgmReplayActivityExpectation struct {
	name  string
	input any
}

func assertDCGMReplayActivities(t *testing.T, history *historypb.History, want []dcgmReplayActivityExpectation) {
	t.Helper()
	var scheduled []*historypb.ActivityTaskScheduledEventAttributes
	for _, event := range history.Events {
		if attributes := event.GetActivityTaskScheduledEventAttributes(); attributes != nil {
			scheduled = append(scheduled, attributes)
		}
	}
	if len(scheduled) != len(want) {
		t.Fatalf("scheduled activities = %d, want %d", len(scheduled), len(want))
	}
	for index, expectation := range want {
		attributes := scheduled[index]
		if attributes.ActivityType.GetName() != expectation.name {
			t.Errorf("activity %d type = %q, want %q", index, attributes.ActivityType.GetName(), expectation.name)
		}
		var got any
		switch expectation.input.(type) {
		case dcgmReplayLegacyActivityArgs:
			got = new(dcgmReplayLegacyActivityArgs)
		case command.ExecuteCommandArgs:
			got = new(command.ExecuteCommandArgs)
		default:
			t.Fatalf("activity %d has unsupported expected input type %T", index, expectation.input)
		}
		if err := converter.GetDefaultDataConverter().FromPayloads(attributes.Input, got); err != nil {
			t.Fatalf("decoding activity %d input: %v", index, err)
		}
		gotValue := reflect.ValueOf(got).Elem().Interface()
		if !reflect.DeepEqual(gotValue, expectation.input) {
			t.Errorf("activity %d input = %#v, want %#v", index, gotValue, expectation.input)
		}
	}
}

func dcgmReplayPayloads(t *testing.T, values ...any) *commonpb.Payloads {
	t.Helper()
	payloads, err := converter.GetDefaultDataConverter().ToPayloads(values...)
	if err != nil {
		t.Fatalf("encoding DCGM replay payloads: %v", err)
	}
	return payloads
}

func dcgmReplayStartedEvent(eventID int64, workflowName, taskQueue string) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
			WorkflowType: &commonpb.WorkflowType{Name: workflowName}, TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue},
		}},
	}
}

func dcgmReplayWorkflowTaskScheduledEvent(eventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{}},
	}
}

func dcgmReplayWorkflowTaskStartedEvent(eventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{EventId: eventID, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED}
}

func dcgmReplayWorkflowTaskCompletedEvent(eventID, scheduledEventID, startedEventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
			ScheduledEventId: scheduledEventID, StartedEventId: startedEventID,
		}},
	}
}

func dcgmReplayActivityScheduledEvent(
	t *testing.T,
	eventID int64,
	workflowTaskCompletedEventID int64,
	taskQueue string,
	activityName string,
	input any,
) *historypb.HistoryEvent {
	t.Helper()
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
			ActivityId:                   fmt.Sprintf("%d", eventID),
			ActivityType:                 &commonpb.ActivityType{Name: activityName},
			TaskQueue:                    &taskqueuepb.TaskQueue{Name: taskQueue},
			Input:                        dcgmReplayPayloads(t, input),
			StartToCloseTimeout:          durationpb.New(time.Minute),
			WorkflowTaskCompletedEventId: workflowTaskCompletedEventID,
			RetryPolicy: &commonpb.RetryPolicy{
				InitialInterval:    durationpb.New(time.Second),
				BackoffCoefficient: 2,
				MaximumInterval:    durationpb.New(100 * time.Second),
				MaximumAttempts:    1,
			},
		}},
	}
}

func dcgmReplayActivityStartedEvent(eventID, scheduledEventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{
			ScheduledEventId: scheduledEventID,
		}},
	}
}

func dcgmReplayActivityCompletedEvent(
	t *testing.T,
	eventID int64,
	scheduledEventID int64,
	startedEventID int64,
	result any,
) *historypb.HistoryEvent {
	t.Helper()
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
			ScheduledEventId: scheduledEventID,
			StartedEventId:   startedEventID,
			Result:           dcgmReplayPayloads(t, result),
		}},
	}
}

func dcgmReplayWorkflowCompletedEvent(eventID, workflowTaskCompletedEventID int64) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
			WorkflowTaskCompletedEventId: workflowTaskCompletedEventID,
		}},
	}
}
