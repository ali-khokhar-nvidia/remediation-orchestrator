// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"context"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

type TemporalWorker struct {
	taskQueue string
	worker    worker.Worker
}

// NewTemporalWorker returns a new instance of a Temporal worker.
func NewTemporalWorker(client client.Client, taskQueue string, options ...TemporalWorkerOption) Worker {
	workerOptions := worker.Options{}
	for _, o := range options {
		o(&workerOptions)
	}
	workerOptions.Interceptors = append(workerOptions.Interceptors, ModuleInterceptors()...)

	w := worker.New(client, taskQueue, workerOptions)
	return &TemporalWorker{
		taskQueue: taskQueue,
		worker:    w,
	}
}

type TemporalWorkerOption func(*worker.Options)

// WithBackgroundActivityContext supplies process dependencies to activity contexts.
func WithBackgroundActivityContext(ctx context.Context) TemporalWorkerOption {
	return func(o *worker.Options) { o.BackgroundActivityContext = ctx }
}

func WithInterceptors(interceptors ...interceptor.WorkerInterceptor) TemporalWorkerOption {
	return func(o *worker.Options) {
		o.Interceptors = interceptors
	}
}

func WithTuner(tuner worker.WorkerTuner) TemporalWorkerOption {
	return func(o *worker.Options) {
		o.Tuner = tuner
	}
}

// WithTaskPollerAutoscaling scales workflow and activity task pollers within one
// shared range so task intake follows load independently from execution
// concurrency. The SDK scales the normal and sticky workflow task pollers
// separately within the range.
func WithTaskPollerAutoscaling(pollerRange worker.PollerBehaviorAutoscalingOptions) TemporalWorkerOption {
	return func(o *worker.Options) {
		behavior := worker.NewPollerBehaviorAutoscaling(pollerRange)
		o.WorkflowTaskPollerBehavior = behavior
		o.ActivityTaskPollerBehavior = behavior
	}
}

// WithEnableSessions opts the Temporal worker into running session-related activity routing
// (required for workflow.CreateSession and activities pinned to the session worker).
func WithEnableSessions() TemporalWorkerOption {
	return func(o *worker.Options) {
		o.EnableSessionWorker = true
	}
}

func (tw *TemporalWorker) RegisterWorkflow(workflowName string, wf any) {
	tw.worker.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{
		Name: workflowName,
	})
}

func (tw *TemporalWorker) RegisterActivity(activityName string, act any) {
	tw.worker.RegisterActivityWithOptions(act, activity.RegisterOptions{
		Name: activityName,
	})
}

func (tw *TemporalWorker) RegisterDynamicActivity(act any) {
	tw.worker.RegisterDynamicActivity(act, activity.DynamicRegisterOptions{})
}

func (tw *TemporalWorker) RegisterDynamicWorkflow(wf any) {
	tw.worker.RegisterDynamicWorkflow(wf, workflow.DynamicRegisterOptions{})
}

// Run runs the worker in a blocking fashion.
func (tw *TemporalWorker) Run(interruptCh <-chan any) error {
	return tw.worker.Run(interruptCh)
}

// Start starts the worker in a non-blocking fashion.
func (tw *TemporalWorker) Start() (func(), error) {
	err := tw.worker.Start()
	if err != nil {
		return nil, err
	}
	return tw.worker.Stop, nil
}

// Stop stops the worker.
func (tw *TemporalWorker) Stop() {
	tw.worker.Stop()
}

// TaskQueue returns the task queue of the worker.
func (tw *TemporalWorker) TaskQueue() string {
	return tw.taskQueue
}
