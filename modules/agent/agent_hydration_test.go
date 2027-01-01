// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestHydratedAgentUsagePreservesPresence(t *testing.T) {
	for _, tc := range []struct {
		name, payload string
		model         *string
		input, output *int64
	}{
		{"current", `{"model":"test-model","tokens_input":1240,"tokens_output":287}`, ptr("test-model"), ptr(int64(1240)), ptr(int64(287))},
		{"omitted zero with model", `{"model":"test-model"}`, ptr("test-model"), ptr(int64(0)), ptr(int64(0))},
		{"legacy", `{"choice":"DONE"}`, nil, nil, nil},
		{"explicit zero", `{"tokens_input":0,"tokens_output":0}`, nil, ptr(int64(0)), ptr(int64(0))},
		{"partial", `{"tokens_input":17}`, nil, ptr(int64(17)), nil},
		{"empty model", `{"model":""}`, nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, compressed := range []bool{false, true} {
				body := tc.payload[:len(tc.payload)-1] + `,"description":"` + strings.Repeat("result ", 100) + `"}`
				payload, err := temporalcodec.NewDataConverter(compressed).ToPayload(json.RawMessage(body))
				if err != nil {
					t.Fatal(err)
				}
				if compressed && string(payload.Metadata["encoding"]) != "binary/zlib" {
					t.Fatal("fixture was not compressed")
				}
				_, usage, err := decodeAgentWorkflowResult(payload)
				if err != nil {
					t.Fatal(err)
				}
				if !equalOptional(usage.Model, tc.model) || !equalOptional(usage.TokensInput, tc.input) || !equalOptional(usage.TokensOutput, tc.output) {
					t.Fatalf("compressed=%v: unexpected usage %+v", compressed, usage)
				}
			}
		})
	}
}

func equalOptional[T comparable](a, b *T) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

func ptr[T any](v T) *T { return &v }

// Exercise the activity's history decoding and SQL update together, including rehydration.
func TestHydratedAgentUsagePersistence(t *testing.T) {
	for _, tc := range []struct {
		name, result    string
		terminal        enumspb.EventType
		want            AgentRunUsage
		completionUsage bool
	}{
		{"current", `{"model":"test-model","tokens_input":23,"tokens_output":7}`, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, recordedAgentUsage("test-model", 23, 7), true},
		{"omitted zero", `{"model":"test-model"}`, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, recordedAgentUsage("test-model", 0, 0), false},
		{"legacy", `{"choice":"DONE"}`, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, AgentRunUsage{}, false},
		{"early completion", `{"choice":"ERROR"}`, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, recordedAgentUsage("", 0, 0), true},
		{"failed", "", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, AgentRunUsage{}, true},
		{"timed out", "", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT, AgentRunUsage{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
			mod := &Module{indexStore: store, logger: slogt.New(t)}
			dc := temporalcodec.NewDataConverter(true)
			input, err := dc.ToPayload(AgentWorkflowArgs{InitialPrompt: "test", Label: "usage"})
			if err != nil {
				t.Fatal(err)
			}
			end := &historypb.HistoryEvent{EventType: tc.terminal, EventTime: timestamppb.Now()}
			if tc.terminal == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
				body := tc.result[:len(tc.result)-1] + `,"description":"` + strings.Repeat("result ", 100) + `"}`
				payload, err := dc.ToPayload(json.RawMessage(body))
				if err != nil {
					t.Fatal(err)
				}
				end.Attributes = &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{payload}}}}
			}
			c := &usageHistoryClient{events: []*historypb.HistoryEvent{
				{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, EventTime: timestamppb.New(time.Now().Add(-time.Minute)), Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{input}}}}},
			}}
			if tc.completionUsage {
				payload, err := dc.ToPayload(indexCompleteArgs{WorkflowID: "usage", RunID: "run", AgentRunUsage: recordedAgentUsage("", 0, 0)})
				if err != nil {
					t.Fatal(err)
				}
				c.events = append(c.events, &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{ActivityType: &commonpb.ActivityType{Name: "agent/index_complete"}, Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{payload}}}}})
			}
			c.events = append(c.events, end)
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{temporaltest.ActivityClient(c)}})
			hydrate := func(ctx context.Context) error {
				return mod.hydrateOneWorkflow(ctx, "usage", "run")
			}
			env.RegisterActivity(hydrate)
			check := func(want AgentRunUsage) {
				t.Helper()
				if _, err := env.ExecuteActivity(hydrate); err != nil {
					t.Fatal(err)
				}
				var got AgentRunUsage
				if err := store.Pool().QueryRow(t.Context(), `SELECT model, tokens_input, tokens_output FROM agent_runs WHERE workflow_id='usage' AND run_id='run'`).Scan(&got.Model, &got.TokensInput, &got.TokensOutput); err != nil {
					t.Fatal(err)
				}
				if !equalOptional(got.Model, want.Model) || !equalOptional(got.TokensInput, want.TokensInput) || !equalOptional(got.TokensOutput, want.TokensOutput) {
					t.Fatalf("hydrated usage=%+v want=%+v", got, want)
				}
			}
			check(tc.want)
			check(tc.want)
			if tc.want.TokensInput == nil {
				known := recordedAgentUsage("recorded-model", 50, 10)
				if err := store.UpdateRunCompletion(t.Context(), "usage", "run", "COMPLETED", time.Now(), nil, nil, nil, nil, known); err != nil {
					t.Fatal(err)
				}
				check(known)
			}
		})
	}
}

// Temporal's workflow list lags behind a run's history, so it can still show a closed run as running.
func TestHydratedAgentStatusComesFromHistory(t *testing.T) {
	for _, tc := range []struct {
		name       string
		closeEvent enumspb.EventType
		want       string
	}{
		{"completed", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, "COMPLETED"},
		{"failed", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, "FAILED"},
		{"timed out", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT, "TIMED_OUT"},
		{"canceled", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED, "CANCELLED"},
		{"terminated", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, "TERMINATED"},
		{"running", enumspb.EVENT_TYPE_UNSPECIFIED, "RUNNING"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewAgentIndexStore(dbtest.NewMaestroTestDB(t))
			mod := &Module{indexStore: store, logger: slogt.New(t)}
			input, err := temporalcodec.NewDataConverter(true).ToPayload(AgentWorkflowArgs{InitialPrompt: "test", Label: "status"})
			if err != nil {
				t.Fatal(err)
			}
			c := &usageHistoryClient{
				listed: []*workflowpb.WorkflowExecutionInfo{{
					Execution: &commonpb.WorkflowExecution{WorkflowId: "status", RunId: "run"},
					Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				}},
				events: []*historypb.HistoryEvent{
					{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, EventTime: timestamppb.New(time.Now().Add(-time.Minute)), Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{input}}}}},
				},
			}
			if tc.closeEvent != enumspb.EVENT_TYPE_UNSPECIFIED {
				c.events = append(c.events, &historypb.HistoryEvent{EventType: tc.closeEvent, EventTime: timestamppb.Now()})
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{temporaltest.ActivityClient(c)}})
			env.RegisterActivity(mod.hydratePageActivity)
			encoded, err := env.ExecuteActivity(mod.hydratePageActivity, hydratePageArgs{})
			if err != nil {
				t.Fatal(err)
			}
			var page hydratePageResult
			if err := encoded.Get(&page); err != nil {
				t.Fatal(err)
			}
			if page.ProcessedCount != 1 {
				t.Fatalf("hydrated page = %+v, want one processed run", page)
			}
			var got string
			if err := store.Pool().QueryRow(t.Context(), `SELECT status FROM agent_runs WHERE workflow_id='status' AND run_id='run'`).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("hydrated status = %q, want %q", got, tc.want)
			}
		})
	}
}

type usageHistoryClient struct {
	client.Client
	listed []*workflowpb.WorkflowExecutionInfo
	events []*historypb.HistoryEvent
}

func (c *usageHistoryClient) ListWorkflow(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	return &workflowservice.ListWorkflowExecutionsResponse{Executions: c.listed}, nil
}

func (c *usageHistoryClient) GetWorkflowHistory(context.Context, string, string, bool, enumspb.HistoryEventFilterType) client.HistoryEventIterator {
	return &usageHistoryIterator{events: c.events}
}

type usageHistoryIterator struct{ events []*historypb.HistoryEvent }

func (i *usageHistoryIterator) HasNext() bool { return len(i.events) > 0 }
func (i *usageHistoryIterator) Next() (*historypb.HistoryEvent, error) {
	e := i.events[0]
	i.events = i.events[1:]
	return e, nil
}

func TestAgentHydrationVisibilityQuery(t *testing.T) {
	tenantUUID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	for _, tc := range []struct {
		name       string
		tenantUUID uuid.UUID
		want       string
	}{
		{
			name:       "default tenant includes legacy workflows",
			tenantUUID: tenant.DefaultTenantUUID,
			want:       "(WorkflowType = 'agent-workflow' OR WorkflowType = 'agent/agent-workflow')",
		},
		{
			name:       "non-default tenant requires explicit ownership",
			tenantUUID: tenantUUID,
			want:       `(WorkflowType = 'agent-workflow' OR WorkflowType = 'agent/agent-workflow') AND TenantUUID = "11111111-1111-1111-1111-111111111111"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := agentHydrationVisibilityQuery(tc.tenantUUID); got != tc.want {
				t.Fatalf("agentHydrationVisibilityQuery() = %q, want %q", got, tc.want)
			}
		})
	}
}
