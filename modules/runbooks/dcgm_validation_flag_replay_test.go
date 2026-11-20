// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	workerimpl "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestDCGMValidationReplaysVersionOneFlagActivities(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		enabled bool
		failed  bool
	}{
		{name: "disabled selects legacy"},
		{name: "lookup failure selects legacy", failed: true},
		{name: "enabled selects SSH", enabled: true},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const workflowName = "dcgm-flag-activity-replay"
			logger := slogt.New(t)
			mockWorker := workerimpl.NewMockWorker()
			meter := metrics.NewModule(mockWorker, noop.NewMeterProvider(), "test", logger)
			// The real getter must consume the recorded activity; a plain boolean
			// stub would hide removal of a historical command during replay.
			flags, err := featureflags.NewModule(&featureflags.ModuleConfig{}, mockWorker, nil, meter, logger)
			if err != nil {
				t.Fatal(err)
			}
			module := directDCGMTestModule(&dcgmReplayActivityExecutor{})
			module.featureFlags = flags
			module.wfrunExecImpl = dcgmReplayLegacyExec
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
				result, err := dcgmValidationImpl(ctx, module, dcgmReplayArgs())
				if err != nil {
					return err
				}
				if result.Results.Result != "PASS" || result.StartedAt.IsZero() == tc.enabled {
					return fmt.Errorf("replayed wrong execution route: %#v", result)
				}
				return nil
			}, workflow.RegisterOptions{Name: workflowName})
			history := dcgmVersionOneFlagHistory(t, workflowName, tc.enabled, tc.failed)
			if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(logger), history); err != nil {
				t.Fatalf("replay recorded feature-flag activity: %v", err)
			}
		})
	}
}

func TestDCGMValidationReplaysVersionTwoWithoutFeatureFlags(t *testing.T) {
	t.Parallel()
	const workflowName = "dcgm-default-ssh-replay"
	history := dcgmVersionOneHistory(t, workflowName, "dcgm-validation-replay")
	history.Events[4].GetMarkerRecordedEventAttributes().Details["version"] = dcgmReplayPayloads(t, workflow.Version(2))
	history.Events[5].GetUpsertWorkflowSearchAttributesEventAttributes().SearchAttributes.IndexedFields["TemporalChangeVersion"] = dcgmReplayPayloads(t, []string{"runbooks-dcgm-direct-ssh-2"}).Payloads[0]
	module := directDCGMTestModule(&dcgmReplayActivityExecutor{})
	module.featureFlags = nil
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		result, err := dcgmValidationImpl(ctx, module, dcgmReplayArgs())
		if err != nil {
			return err
		}
		if result.Results.Result != "PASS" || result.StartedAt.IsZero() {
			return fmt.Errorf("replayed wrong execution route: %#v", result)
		}
		return nil
	}, workflow.RegisterOptions{Name: workflowName})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
		t.Fatalf("replay default-on SSH without feature flags: %v", err)
	}
}

func TestDCGMValidationReplaysVersionThreeWfrunFlagLookup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		failed bool
	}{
		{name: "false selects SSH"},
		{name: "lookup failure selects SSH", failed: true},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const workflowName = "dcgm-wfrun-flag-replay"
			logger := slogt.New(t)
			meter := metrics.NewModule(workerimpl.NewMockWorker(), noop.NewMeterProvider(), "test", logger)
			// No backing store: replay must consume the recorded flag activity.
			flags, err := featureflags.NewModule(&featureflags.ModuleConfig{}, workerimpl.NewMockWorker(), nil, meter, logger)
			if err != nil {
				t.Fatal(err)
			}
			module := directDCGMTestModule(&dcgmReplayActivityExecutor{})
			module.featureFlags = flags
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
				result, err := dcgmValidationImpl(ctx, module, dcgmReplayArgs())
				if err != nil {
					return err
				}
				if result.Results.Result != "PASS" || result.StartedAt.IsZero() {
					return fmt.Errorf("replayed wrong execution route: %#v", result)
				}
				return nil
			}, workflow.RegisterOptions{Name: workflowName})
			history := dcgmVersionThreeFlagHistory(t, workflowName, tc.failed)
			if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(logger), history); err != nil {
				t.Fatalf("replay recorded wfrun flag lookup: %v", err)
			}
		})
	}
}

// dcgmVersionThreeFlagHistory records the dcgm_validation_via_wfrun lookup
// that version 3 made before it ran the diagnostic over SSH.
func dcgmVersionThreeFlagHistory(t *testing.T, workflowName string, failed bool) *historypb.History {
	t.Helper()
	history := dcgmVersionOneFlagHistory(t, workflowName, true, failed)
	history.Events[4].GetMarkerRecordedEventAttributes().Details["version"] = dcgmReplayPayloads(t, workflow.Version(3))
	history.Events[5].GetUpsertWorkflowSearchAttributesEventAttributes().SearchAttributes.IndexedFields["TemporalChangeVersion"] = dcgmReplayPayloads(t, []string{"runbooks-dcgm-direct-ssh-3"}).Payloads[0]
	history.Events[6].GetActivityTaskScheduledEventAttributes().Input = dcgmReplayPayloads(t, map[string]any{"FlagName": "dcgm_validation_via_wfrun"})
	if !failed {
		history.Events[8].GetActivityTaskCompletedEventAttributes().Result = dcgmReplayPayloads(t, map[string]any{"Enabled": false})
	}
	return history
}

// dcgmVersionOneFlagHistory includes the real featureflags/is_enabled command
// omitted by older synthetic DCGM replay fixtures. All payloads are synthetic.
func dcgmVersionOneFlagHistory(t *testing.T, workflowName string, enabled, failed bool) *historypb.History {
	t.Helper()
	const queue = "dcgm-validation-replay"
	history := dcgmVersionOneHistory(t, workflowName, queue)
	history.Events = history.Events[:6]
	lookup := dcgmReplayActivityScheduledEvent(t, 7, 4, queue, "featureflags/is_enabled", map[string]any{"FlagName": "dcgm_validation_via_ssh"})
	lookupAttrs := lookup.GetActivityTaskScheduledEventAttributes()
	lookupAttrs.ScheduleToCloseTimeout = durationpb.New(5 * time.Minute)
	lookupAttrs.RetryPolicy = &commonpb.RetryPolicy{
		InitialInterval: durationpb.New(5 * time.Second), BackoffCoefficient: 1.8,
		MaximumInterval: durationpb.New(10 * time.Minute),
	}
	completion := dcgmReplayActivityCompletedEvent(t, 9, 7, 8, map[string]any{"Enabled": enabled})
	if failed {
		completion = &historypb.HistoryEvent{
			EventId: 9, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
			Attributes: &historypb.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &historypb.ActivityTaskFailedEventAttributes{
				ScheduledEventId: 7, StartedEventId: 8, RetryState: enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE,
				Failure: &failurepb.Failure{Message: "synthetic flag lookup failure", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
					ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "SyntheticFlagFailure", NonRetryable: true},
				}},
			}},
		}
	}
	history.Events = append(history.Events, lookup, dcgmReplayActivityStartedEvent(8, 7), completion,
		dcgmReplayWorkflowTaskScheduledEvent(10), dcgmReplayWorkflowTaskStartedEvent(11), dcgmReplayWorkflowTaskCompletedEvent(12, 10, 11))
	if !enabled {
		legacy := dcgmPreMarkerHistory(t, workflowName, queue)
		scheduled := dcgmReplayActivityScheduledEvent(t, 13, 12, queue, dcgmReplayLegacyActivityName, nil)
		scheduled.GetActivityTaskScheduledEventAttributes().Input = legacy.Events[4].GetActivityTaskScheduledEventAttributes().Input
		completed := dcgmReplayActivityCompletedEvent(t, 15, 13, 14, nil)
		completed.GetActivityTaskCompletedEventAttributes().Result = legacy.Events[6].GetActivityTaskCompletedEventAttributes().Result
		history.Events = append(history.Events, scheduled, dcgmReplayActivityStartedEvent(14, 13), completed,
			dcgmReplayWorkflowTaskScheduledEvent(16), dcgmReplayWorkflowTaskStartedEvent(17), dcgmReplayWorkflowTaskCompletedEvent(18, 16, 17),
			dcgmReplayWorkflowCompletedEvent(19, 18))
		return history
	}
	history.Events = append(history.Events,
		dcgmReplayActivityScheduledEvent(t, 13, 12, queue, dcgmReplaySSHActivityName, dcgmRuntimePreflightCommandArgs("fake-node")),
		dcgmReplayActivityStartedEvent(14, 13), dcgmReplayActivityCompletedEvent(t, 15, 13, 14, command.ExecuteCommandResult{}),
		dcgmReplayWorkflowTaskScheduledEvent(16), dcgmReplayWorkflowTaskStartedEvent(17), dcgmReplayWorkflowTaskCompletedEvent(18, 16, 17),
		&historypb.HistoryEvent{
			EventId: 19, EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
			Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
				MarkerName: "SideEffect", WorkflowTaskCompletedEventId: 18,
				Details: map[string]*commonpb.Payloads{
					"side-effect-id": dcgmReplayPayloads(t, int64(1)),
					"data":           dcgmReplayPayloads(t, dcgmOuterRetryPolicy{TotalGroups: 3, InitialInterval: 15 * time.Minute, BackoffFactor: 2}),
				},
			}},
		},
		dcgmReplayActivityScheduledEvent(t, 20, 18, queue, dcgmReplaySSHActivityName, dcgmExecuteCommandArgs(dcgmReplayArgs(), 179*time.Minute)),
		dcgmReplayActivityStartedEvent(21, 20), dcgmReplayActivityCompletedEvent(t, 22, 20, 21, command.ExecuteCommandResult{Stdout: dcgmPublicationPassOutput}),
		dcgmReplayWorkflowTaskScheduledEvent(23), dcgmReplayWorkflowTaskStartedEvent(24), dcgmReplayWorkflowTaskCompletedEvent(25, 23, 24),
		dcgmReplayWorkflowCompletedEvent(26, 25))
	return history
}
