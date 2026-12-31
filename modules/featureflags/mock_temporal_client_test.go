// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package featureflags

import (
	"context"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
)

var _ client.Client = (*mockTemporalClient)(nil)

// mockTemporalClient implements client.Client for unit testing.
// ListWorkflowFunc, QueryWorkflowFunc, DescribeWorkflowExecutionFunc, and
// StartBatchOperationFunc are configurable; all other methods are no-ops.
type mockTemporalClient struct {
	// Methods a test never sets up are promoted from this nil interface and
	// panic if called, so a new SDK method does not need a stub here.
	client.Client

	ListWorkflowFunc              func(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error)
	QueryWorkflowFunc             func(ctx context.Context, workflowID string, runID string, queryType string, args ...interface{}) (converter.EncodedValue, error)
	DescribeWorkflowExecutionFunc func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	StartBatchOperationFunc       func(ctx context.Context, req *workflowservice.StartBatchOperationRequest) (*workflowservice.StartBatchOperationResponse, error)
}

func (m *mockTemporalClient) ListWorkflow(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	if m.ListWorkflowFunc != nil {
		return m.ListWorkflowFunc(ctx, request)
	}
	return &workflowservice.ListWorkflowExecutionsResponse{}, nil
}

func (m *mockTemporalClient) QueryWorkflow(ctx context.Context, workflowID string, runID string, queryType string, args ...interface{}) (converter.EncodedValue, error) {
	if m.QueryWorkflowFunc != nil {
		return m.QueryWorkflowFunc(ctx, workflowID, runID, queryType, args...)
	}
	return nil, nil
}

func (m *mockTemporalClient) ExecuteWorkflow(_ context.Context, _ client.StartWorkflowOptions, _ interface{}, _ ...interface{}) (client.WorkflowRun, error) {
	return nil, nil
}

func (m *mockTemporalClient) GetWorkflow(_ context.Context, _ string, _ string) client.WorkflowRun {
	return nil
}

func (m *mockTemporalClient) SignalWorkflow(_ context.Context, _ string, _ string, _ string, _ interface{}) error {
	return nil
}

func (m *mockTemporalClient) SignalWithStartWorkflow(_ context.Context, _ string, _ string, _ interface{}, _ client.StartWorkflowOptions, _ interface{}, _ ...interface{}) (client.WorkflowRun, error) {
	return nil, nil
}

func (m *mockTemporalClient) NewWithStartWorkflowOperation(_ client.StartWorkflowOptions, _ interface{}, _ ...interface{}) client.WithStartWorkflowOperation {
	return nil
}

func (m *mockTemporalClient) CancelWorkflow(_ context.Context, _ string, _ string) error { return nil }

func (m *mockTemporalClient) TerminateWorkflow(_ context.Context, _ string, _ string, _ string, _ ...interface{}) error {
	return nil
}

func (m *mockTemporalClient) QueryWorkflowWithOptions(_ context.Context, _ *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) DescribeWorkflow(_ context.Context, _ string, _ string) (*client.WorkflowExecutionDescription, error) {
	return nil, nil
}

func (m *mockTemporalClient) DescribeWorkflowExecution(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if m.DescribeWorkflowExecutionFunc != nil {
		return m.DescribeWorkflowExecutionFunc(ctx, workflowID, runID)
	}
	return nil, nil
}

func (m *mockTemporalClient) ListArchivedWorkflow(_ context.Context, _ *workflowservice.ListArchivedWorkflowExecutionsRequest) (*workflowservice.ListArchivedWorkflowExecutionsResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) CountWorkflow(_ context.Context, _ *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) GetSearchAttributes(_ context.Context) (*workflowservice.GetSearchAttributesResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) GetWorkflowHistory(_ context.Context, _ string, _ string, _ bool, _ enumspb.HistoryEventFilterType) client.HistoryEventIterator {
	return nil
}

func (m *mockTemporalClient) CompleteActivity(_ context.Context, _ []byte, _ interface{}, _ error) error {
	return nil
}

func (m *mockTemporalClient) CompleteActivityByID(_ context.Context, _, _, _, _ string, _ interface{}, _ error) error {
	return nil
}

func (m *mockTemporalClient) RecordActivityHeartbeat(_ context.Context, _ []byte, _ ...interface{}) error {
	return nil
}

func (m *mockTemporalClient) RecordActivityHeartbeatByID(_ context.Context, _, _, _, _ string, _ ...interface{}) error {
	return nil
}

func (m *mockTemporalClient) ListOpenWorkflow(_ context.Context, _ *workflowservice.ListOpenWorkflowExecutionsRequest) (*workflowservice.ListOpenWorkflowExecutionsResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) ListClosedWorkflow(_ context.Context, _ *workflowservice.ListClosedWorkflowExecutionsRequest) (*workflowservice.ListClosedWorkflowExecutionsResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) ResetWorkflowExecution(_ context.Context, _ *workflowservice.ResetWorkflowExecutionRequest) (*workflowservice.ResetWorkflowExecutionResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) UpdateWorkflow(_ context.Context, _ client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	return nil, nil
}

func (m *mockTemporalClient) UpdateWorkflowExecutionOptions(_ context.Context, _ client.UpdateWorkflowExecutionOptionsRequest) (client.WorkflowExecutionOptions, error) {
	return client.WorkflowExecutionOptions{}, nil
}

func (m *mockTemporalClient) UpdateWithStartWorkflow(_ context.Context, _ client.UpdateWithStartWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	return nil, nil
}

func (m *mockTemporalClient) GetWorkflowUpdateHandle(_ client.GetWorkflowUpdateHandleOptions) client.WorkflowUpdateHandle {
	return nil
}

func (m *mockTemporalClient) ScheduleClient() client.ScheduleClient { return nil }
func (m *mockTemporalClient) WorkflowService() workflowservice.WorkflowServiceClient {
	if m.StartBatchOperationFunc == nil {
		return nil
	}
	return &mockWorkflowService{startBatch: m.StartBatchOperationFunc}
}
func (m *mockTemporalClient) OperatorService() operatorservice.OperatorServiceClient { return nil }
func (m *mockTemporalClient) WorkerDeploymentClient() client.WorkerDeploymentClient  { return nil }
func (m *mockTemporalClient) CheckHealth(_ context.Context, _ *client.CheckHealthRequest) (*client.CheckHealthResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) DescribeTaskQueue(_ context.Context, _ string, _ enumspb.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
	return nil, nil
}

func (m *mockTemporalClient) DescribeTaskQueueEnhanced(_ context.Context, _ client.DescribeTaskQueueEnhancedOptions) (client.TaskQueueDescription, error) {
	return client.TaskQueueDescription{}, nil
}
func (m *mockTemporalClient) Close() {}

// mockWorkflowService embeds WorkflowServiceClient so unimplemented methods
// panic if unexpectedly called; only StartBatchOperation is delegated.
type mockWorkflowService struct {
	workflowservice.WorkflowServiceClient
	startBatch func(ctx context.Context, req *workflowservice.StartBatchOperationRequest) (*workflowservice.StartBatchOperationResponse, error)
}

func (m *mockWorkflowService) StartBatchOperation(ctx context.Context, req *workflowservice.StartBatchOperationRequest, _ ...grpc.CallOption) (*workflowservice.StartBatchOperationResponse, error) {
	return m.startBatch(ctx, req)
}
