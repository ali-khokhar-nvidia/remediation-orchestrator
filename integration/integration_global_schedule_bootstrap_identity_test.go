// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func TestModuleScheduleSyncBootstrap_WorkflowIdentityIsMaestroSchedulerWorkflowActor(t *testing.T) {
	t.Parallel()

	var testEnvironment *TestEnvironment
	var temporalClient client.Client
	var workflowRun client.WorkflowRun
	testEnvironment = NewTestEnvironment(t, WithMockDB())
	temporalClient = testEnvironment.TemporalService.GetClient()
	workflowRun = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), temporalClient, "moduleloader_sync_module_schedules")

	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("triggered module schedule sync error = %v", err)
	}
	got := identityFromWorkflowExecutionStartedHeader(t, temporalClient, workflowRun)
	want := identity.ForWorkflow("maestro-scheduler")
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func identityFromWorkflowExecutionStartedHeader(t *testing.T, temporalClient client.Client, workflowRun client.WorkflowRun) identity.Identity {
	t.Helper()
	historyEventIterator := temporalClient.GetWorkflowHistory(t.Context(), workflowRun.GetID(), workflowRun.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for historyEventIterator.HasNext() {
		event, err := historyEventIterator.Next()
		if err != nil {
			t.Fatalf("GetWorkflowHistory() error = %v", err)
		}
		if event.GetEventType() == enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			return retrieveIdentityFromEvent(t, event)
		}
	}
	t.Fatal("no WorkflowExecutionStarted event found in history")
	return identity.Identity{}
}

func retrieveIdentityFromEvent(t *testing.T, event *history.HistoryEvent) identity.Identity {
	t.Helper()
	var identityPayload *commonpb.Payload
	var identityPayloadFound bool
	var decodeError error
	var identity identity.Identity
	identityPayload, identityPayloadFound = event.GetWorkflowExecutionStartedEventAttributes().GetHeader().GetFields()["identity"]
	if !identityPayloadFound {
		t.Fatalf("WorkflowExecutionStarted header %q is missing", "identity")
	}
	decodeError = converter.GetDefaultDataConverter().FromPayload(identityPayload, &identity)
	if decodeError != nil {
		t.Fatalf("decode identity header: %v", decodeError)
	}
	return identity
}
