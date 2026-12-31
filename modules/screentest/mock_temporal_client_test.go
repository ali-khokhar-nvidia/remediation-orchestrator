// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"
)

// mockTemporalClient is a mock implementation of the Temporal client.Client interface for testing
type mockTemporalClient struct {
	// Methods this mock does not define go to the SDK's generated mock. Built
	// with mocks.NewClient(t), a call to one the test did not expect fails the
	// test with the method's name, so a new SDK method needs no stub here.
	*mocks.Client

	// ExecuteWorkflow mocks
	ExecuteWorkflowFunc func(ctx context.Context, options client.StartWorkflowOptions, workflow interface{}, args ...interface{}) (client.WorkflowRun, error)

	// GetWorkflow mocks
	GetWorkflowFunc func(ctx context.Context, workflowID string, runID string) client.WorkflowRun

	// SignalWorkflow mocks
	SignalWorkflowFunc func(ctx context.Context, workflowID string, runID string, signalName string, arg interface{}) error

	// SignalWithStartWorkflow mocks
	SignalWithStartWorkflowFunc func(ctx context.Context, workflowID string, signalName string, signalArg interface{}, options client.StartWorkflowOptions, workflow interface{}, workflowArgs ...interface{}) (client.WorkflowRun, error)

	// NewWithStartWorkflowOperation mocks
	NewWithStartWorkflowOperationFunc func(options client.StartWorkflowOptions, workflow interface{}, args ...interface{}) client.WithStartWorkflowOperation

	// CancelWorkflow mocks
	CancelWorkflowFunc func(ctx context.Context, workflowID string, runID string) error

	// TerminateWorkflow mocks
	TerminateWorkflowFunc func(ctx context.Context, workflowID string, runID string, reason string, details ...interface{}) error

	// QueryWorkflow mocks
	QueryWorkflowFunc func(ctx context.Context, workflowID string, runID string, queryType string, args ...interface{}) (converter.EncodedValue, error)

	// QueryWorkflowWithOptions mocks
	QueryWorkflowWithOptionsFunc func(ctx context.Context, request *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error)

	// DescribeWorkflow mocks
	DescribeWorkflowFunc func(ctx context.Context, workflowID string, runID string) (*client.WorkflowExecutionDescription, error)

	// DescribeWorkflowExecution mocks
	DescribeWorkflowExecutionFunc func(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)

	// ListWorkflow mocks
	ListWorkflowFunc func(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error)

	// ListArchivedWorkflow mocks
	ListArchivedWorkflowFunc func(ctx context.Context, request *workflowservice.ListArchivedWorkflowExecutionsRequest) (*workflowservice.ListArchivedWorkflowExecutionsResponse, error)

	// CountWorkflow mocks
	CountWorkflowFunc func(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error)

	// GetSearchAttributes mocks
	GetSearchAttributesFunc func(ctx context.Context) (*workflowservice.GetSearchAttributesResponse, error)

	// GetWorkflowHistory mocks
	GetWorkflowHistoryFunc func(ctx context.Context, workflowID string, runID string, isLongPoll bool, filterType enumspb.HistoryEventFilterType) client.HistoryEventIterator

	// CompleteActivity mocks
	CompleteActivityFunc func(ctx context.Context, taskToken []byte, result interface{}, err error) error

	// CompleteActivityByID mocks
	CompleteActivityByIDFunc func(ctx context.Context, namespace, workflowID, runID, activityID string, result interface{}, err error) error

	// RecordActivityHeartbeat mocks
	RecordActivityHeartbeatFunc func(ctx context.Context, taskToken []byte, details ...interface{}) error

	// RecordActivityHeartbeatByID mocks
	RecordActivityHeartbeatByIDFunc func(ctx context.Context, namespace, workflowID, runID, activityID string, details ...interface{}) error

	// ListOpenWorkflow mocks
	ListOpenWorkflowFunc func(ctx context.Context, request *workflowservice.ListOpenWorkflowExecutionsRequest) (*workflowservice.ListOpenWorkflowExecutionsResponse, error)

	// ListClosedWorkflow mocks
	ListClosedWorkflowFunc func(ctx context.Context, request *workflowservice.ListClosedWorkflowExecutionsRequest) (*workflowservice.ListClosedWorkflowExecutionsResponse, error)

	// ResetWorkflowExecution mocks
	ResetWorkflowExecutionFunc func(ctx context.Context, request *workflowservice.ResetWorkflowExecutionRequest) (*workflowservice.ResetWorkflowExecutionResponse, error)

	// UpdateWorkflow mocks
	UpdateWorkflowFunc func(ctx context.Context, options client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error)

	// UpdateWorkflowWithOptions mocks
	UpdateWorkflowExecutionOptionsFunc func(ctx context.Context, request client.UpdateWorkflowExecutionOptionsRequest) (client.WorkflowExecutionOptions, error)

	// UpdateWithStartWorkflow mocks
	UpdateWithStartWorkflowFunc func(ctx context.Context, options client.UpdateWithStartWorkflowOptions) (client.WorkflowUpdateHandle, error)

	// GetWorkflowUpdateHandle mocks
	GetWorkflowUpdateHandleFunc func(ref client.GetWorkflowUpdateHandleOptions) client.WorkflowUpdateHandle

	// ScheduleClient mocks
	ScheduleClientFunc func() client.ScheduleClient

	// WorkflowService mocks
	WorkflowServiceFunc func() workflowservice.WorkflowServiceClient

	// OperatorService mocks
	OperatorServiceFunc func() operatorservice.OperatorServiceClient

	// WorkerDeploymentClient mocks
	WorkerDeploymentClientFunc func() client.WorkerDeploymentClient

	// CheckHealth mocks
	CheckHealthFunc func(ctx context.Context, request *client.CheckHealthRequest) (*client.CheckHealthResponse, error)

	// DescribeTaskQueue mocks
	DescribeTaskQueueFunc func(ctx context.Context, taskqueue string, taskqueueType enumspb.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error)

	// DescribeTaskQueueEnhanced mocks
	DescribeTaskQueueEnhancedFunc func(ctx context.Context, options client.DescribeTaskQueueEnhancedOptions) (client.TaskQueueDescription, error)

	// Close mocks
	CloseFunc func()
}

// ExecuteWorkflow executes a workflow
func (m *mockTemporalClient) ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow interface{}, args ...interface{}) (client.WorkflowRun, error) {
	if m.ExecuteWorkflowFunc != nil {
		return m.ExecuteWorkflowFunc(ctx, options, workflow, args...)
	}
	return nil, nil
}

// GetWorkflow gets a workflow run
func (m *mockTemporalClient) GetWorkflow(ctx context.Context, workflowID string, runID string) client.WorkflowRun {
	if m.GetWorkflowFunc != nil {
		return m.GetWorkflowFunc(ctx, workflowID, runID)
	}
	return nil
}

// SignalWorkflow signals a workflow
func (m *mockTemporalClient) SignalWorkflow(ctx context.Context, workflowID string, runID string, signalName string, arg interface{}) error {
	if m.SignalWorkflowFunc != nil {
		return m.SignalWorkflowFunc(ctx, workflowID, runID, signalName, arg)
	}
	return nil
}

// SignalWithStartWorkflow signals a workflow with start
func (m *mockTemporalClient) SignalWithStartWorkflow(ctx context.Context, workflowID string, signalName string, signalArg interface{}, options client.StartWorkflowOptions, workflow interface{}, workflowArgs ...interface{}) (client.WorkflowRun, error) {
	if m.SignalWithStartWorkflowFunc != nil {
		return m.SignalWithStartWorkflowFunc(ctx, workflowID, signalName, signalArg, options, workflow, workflowArgs...)
	}
	return nil, nil
}

// NewWithStartWorkflowOperation returns a WithStartWorkflowOperation for use with UpdateWithStartWorkflow
func (m *mockTemporalClient) NewWithStartWorkflowOperation(options client.StartWorkflowOptions, workflow interface{}, args ...interface{}) client.WithStartWorkflowOperation {
	if m.NewWithStartWorkflowOperationFunc != nil {
		return m.NewWithStartWorkflowOperationFunc(options, workflow, args...)
	}
	return nil
}

// CancelWorkflow cancels a workflow
func (m *mockTemporalClient) CancelWorkflow(ctx context.Context, workflowID string, runID string) error {
	if m.CancelWorkflowFunc != nil {
		return m.CancelWorkflowFunc(ctx, workflowID, runID)
	}
	return nil
}

// TerminateWorkflow terminates a workflow
func (m *mockTemporalClient) TerminateWorkflow(ctx context.Context, workflowID string, runID string, reason string, details ...interface{}) error {
	if m.TerminateWorkflowFunc != nil {
		return m.TerminateWorkflowFunc(ctx, workflowID, runID, reason, details...)
	}
	return nil
}

// QueryWorkflow queries a workflow
func (m *mockTemporalClient) QueryWorkflow(ctx context.Context, workflowID string, runID string, queryType string, args ...interface{}) (converter.EncodedValue, error) {
	if m.QueryWorkflowFunc != nil {
		return m.QueryWorkflowFunc(ctx, workflowID, runID, queryType, args...)
	}
	return nil, nil
}

// QueryWorkflowWithOptions queries a workflow with options
func (m *mockTemporalClient) QueryWorkflowWithOptions(ctx context.Context, request *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error) {
	if m.QueryWorkflowWithOptionsFunc != nil {
		return m.QueryWorkflowWithOptionsFunc(ctx, request)
	}
	return nil, nil
}

// DescribeWorkflow describes a workflow
func (m *mockTemporalClient) DescribeWorkflow(ctx context.Context, workflowID string, runID string) (*client.WorkflowExecutionDescription, error) {
	if m.DescribeWorkflowFunc != nil {
		return m.DescribeWorkflowFunc(ctx, workflowID, runID)
	}
	return nil, nil
}

// DescribeWorkflowExecution describes a workflow execution
func (m *mockTemporalClient) DescribeWorkflowExecution(ctx context.Context, workflowID string, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if m.DescribeWorkflowExecutionFunc != nil {
		return m.DescribeWorkflowExecutionFunc(ctx, workflowID, runID)
	}
	return nil, nil
}

// ListWorkflow lists workflows
func (m *mockTemporalClient) ListWorkflow(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	if m.ListWorkflowFunc != nil {
		return m.ListWorkflowFunc(ctx, request)
	}
	return nil, nil
}

// ListArchivedWorkflow lists archived workflows
func (m *mockTemporalClient) ListArchivedWorkflow(ctx context.Context, request *workflowservice.ListArchivedWorkflowExecutionsRequest) (*workflowservice.ListArchivedWorkflowExecutionsResponse, error) {
	if m.ListArchivedWorkflowFunc != nil {
		return m.ListArchivedWorkflowFunc(ctx, request)
	}
	return nil, nil
}

// CountWorkflow counts workflows
func (m *mockTemporalClient) CountWorkflow(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	if m.CountWorkflowFunc != nil {
		return m.CountWorkflowFunc(ctx, request)
	}
	return nil, nil
}

// GetSearchAttributes gets search attributes
func (m *mockTemporalClient) GetSearchAttributes(ctx context.Context) (*workflowservice.GetSearchAttributesResponse, error) {
	if m.GetSearchAttributesFunc != nil {
		return m.GetSearchAttributesFunc(ctx)
	}
	return nil, nil
}

// GetWorkflowHistory gets workflow history
func (m *mockTemporalClient) GetWorkflowHistory(ctx context.Context, workflowID string, runID string, isLongPoll bool, filterType enumspb.HistoryEventFilterType) client.HistoryEventIterator {
	if m.GetWorkflowHistoryFunc != nil {
		return m.GetWorkflowHistoryFunc(ctx, workflowID, runID, isLongPoll, filterType)
	}
	return nil
}

// CompleteActivity completes an activity
func (m *mockTemporalClient) CompleteActivity(ctx context.Context, taskToken []byte, result interface{}, err error) error {
	if m.CompleteActivityFunc != nil {
		return m.CompleteActivityFunc(ctx, taskToken, result, err)
	}
	return nil
}

// CompleteActivityByID completes an activity by ID
func (m *mockTemporalClient) CompleteActivityByID(ctx context.Context, namespace, workflowID, runID, activityID string, result interface{}, err error) error {
	if m.CompleteActivityByIDFunc != nil {
		return m.CompleteActivityByIDFunc(ctx, namespace, workflowID, runID, activityID, result, err)
	}
	return nil
}

// RecordActivityHeartbeat records an activity heartbeat
func (m *mockTemporalClient) RecordActivityHeartbeat(ctx context.Context, taskToken []byte, details ...interface{}) error {
	if m.RecordActivityHeartbeatFunc != nil {
		return m.RecordActivityHeartbeatFunc(ctx, taskToken, details...)
	}
	return nil
}

// RecordActivityHeartbeatByID records an activity heartbeat by ID
func (m *mockTemporalClient) RecordActivityHeartbeatByID(ctx context.Context, namespace, workflowID, runID, activityID string, details ...interface{}) error {
	if m.RecordActivityHeartbeatByIDFunc != nil {
		return m.RecordActivityHeartbeatByIDFunc(ctx, namespace, workflowID, runID, activityID, details...)
	}
	return nil
}

// ListOpenWorkflow lists open workflows
func (m *mockTemporalClient) ListOpenWorkflow(ctx context.Context, request *workflowservice.ListOpenWorkflowExecutionsRequest) (*workflowservice.ListOpenWorkflowExecutionsResponse, error) {
	if m.ListOpenWorkflowFunc != nil {
		return m.ListOpenWorkflowFunc(ctx, request)
	}
	return nil, nil
}

// ListClosedWorkflow lists closed workflows
func (m *mockTemporalClient) ListClosedWorkflow(ctx context.Context, request *workflowservice.ListClosedWorkflowExecutionsRequest) (*workflowservice.ListClosedWorkflowExecutionsResponse, error) {
	if m.ListClosedWorkflowFunc != nil {
		return m.ListClosedWorkflowFunc(ctx, request)
	}
	return nil, nil
}

// ResetWorkflowExecution resets a workflow execution
func (m *mockTemporalClient) ResetWorkflowExecution(ctx context.Context, request *workflowservice.ResetWorkflowExecutionRequest) (*workflowservice.ResetWorkflowExecutionResponse, error) {
	if m.ResetWorkflowExecutionFunc != nil {
		return m.ResetWorkflowExecutionFunc(ctx, request)
	}
	return nil, nil
}

// UpdateWorkflow updates a workflow
func (m *mockTemporalClient) UpdateWorkflow(ctx context.Context, options client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	if m.UpdateWorkflowFunc != nil {
		return m.UpdateWorkflowFunc(ctx, options)
	}
	return nil, nil
}

// UpdateWorkflowWithOptions updates a workflow with options
func (m *mockTemporalClient) UpdateWorkflowExecutionOptions(ctx context.Context, request client.UpdateWorkflowExecutionOptionsRequest) (client.WorkflowExecutionOptions, error) {
	if m.UpdateWorkflowExecutionOptionsFunc != nil {
		return m.UpdateWorkflowExecutionOptionsFunc(ctx, request)
	}
	return client.WorkflowExecutionOptions{}, nil
}

// UpdateWithStartWorkflow issues an update-with-start request
func (m *mockTemporalClient) UpdateWithStartWorkflow(ctx context.Context, options client.UpdateWithStartWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	if m.UpdateWithStartWorkflowFunc != nil {
		return m.UpdateWithStartWorkflowFunc(ctx, options)
	}
	return nil, nil
}

// GetWorkflowUpdateHandle gets a workflow update handle
func (m *mockTemporalClient) GetWorkflowUpdateHandle(ref client.GetWorkflowUpdateHandleOptions) client.WorkflowUpdateHandle {
	if m.GetWorkflowUpdateHandleFunc != nil {
		return m.GetWorkflowUpdateHandleFunc(ref)
	}
	return nil
}

// ScheduleClient returns a schedule client
func (m *mockTemporalClient) ScheduleClient() client.ScheduleClient {
	if m.ScheduleClientFunc != nil {
		return m.ScheduleClientFunc()
	}
	return nil
}

// WorkflowService returns the workflow service client
func (m *mockTemporalClient) WorkflowService() workflowservice.WorkflowServiceClient {
	if m.WorkflowServiceFunc != nil {
		return m.WorkflowServiceFunc()
	}
	return nil
}

// OperatorService returns the operator service client
func (m *mockTemporalClient) OperatorService() operatorservice.OperatorServiceClient {
	if m.OperatorServiceFunc != nil {
		return m.OperatorServiceFunc()
	}
	return nil
}

// WorkerDeploymentClient creates a new worker deployment client
func (m *mockTemporalClient) WorkerDeploymentClient() client.WorkerDeploymentClient {
	if m.WorkerDeploymentClientFunc != nil {
		return m.WorkerDeploymentClientFunc()
	}
	return nil
}

// CheckHealth checks the health of the Temporal service
func (m *mockTemporalClient) CheckHealth(ctx context.Context, request *client.CheckHealthRequest) (*client.CheckHealthResponse, error) {
	if m.CheckHealthFunc != nil {
		return m.CheckHealthFunc(ctx, request)
	}
	return nil, nil
}

// DescribeTaskQueue returns information about the target task queue
func (m *mockTemporalClient) DescribeTaskQueue(ctx context.Context, taskqueue string, taskqueueType enumspb.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
	if m.DescribeTaskQueueFunc != nil {
		return m.DescribeTaskQueueFunc(ctx, taskqueue, taskqueueType)
	}
	return nil, nil
}

// DescribeTaskQueueEnhanced returns enhanced information about the target task queue
func (m *mockTemporalClient) DescribeTaskQueueEnhanced(ctx context.Context, options client.DescribeTaskQueueEnhancedOptions) (client.TaskQueueDescription, error) {
	if m.DescribeTaskQueueEnhancedFunc != nil {
		return m.DescribeTaskQueueEnhancedFunc(ctx, options)
	}
	return client.TaskQueueDescription{}, nil
}

// Close closes the client
func (m *mockTemporalClient) Close() {
	if m.CloseFunc != nil {
		m.CloseFunc()
	}
}
