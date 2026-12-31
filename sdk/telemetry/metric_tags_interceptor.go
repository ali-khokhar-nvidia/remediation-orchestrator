// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"
)

// ExtractWorkflowAttrs extracts attributes from a Temporal workflow context.
type ExtractWorkflowAttrs func(workflow.Context) []attribute.KeyValue

// MetricTagsInterceptor adds context attributes to metrics and logs requested
// through workflow and activity context helpers. SDK-owned metrics use the
// worker's handler directly and bypass these interceptors. Explicit log fields
// and metric tags take precedence over context attributes.
type MetricTagsInterceptor struct {
	interceptor.WorkerInterceptorBase
	workflowAttrs ExtractWorkflowAttrs
	activityAttrs ExtractAttrs
}

// NewMetricTagsInterceptor adds workflowAttrs to workflow metrics and logs,
// and activityAttrs to activity metrics and logs.
func NewMetricTagsInterceptor(workflowAttrs ExtractWorkflowAttrs, activityAttrs ExtractAttrs) *MetricTagsInterceptor {
	return &MetricTagsInterceptor{workflowAttrs: workflowAttrs, activityAttrs: activityAttrs}
}

func (i *MetricTagsInterceptor) InterceptWorkflow(
	ctx workflow.Context,
	next interceptor.WorkflowInboundInterceptor,
) interceptor.WorkflowInboundInterceptor {
	in := &metricTagsWorkflowInbound{root: i}
	in.Next = next
	return in
}

func (i *MetricTagsInterceptor) InterceptActivity(
	ctx context.Context,
	next interceptor.ActivityInboundInterceptor,
) interceptor.ActivityInboundInterceptor {
	in := &metricTagsActivityInbound{root: i}
	in.Next = next
	return in
}

type metricTagsWorkflowInbound struct {
	interceptor.WorkflowInboundInterceptorBase
	root *MetricTagsInterceptor
}

func (w *metricTagsWorkflowInbound) Init(outbound interceptor.WorkflowOutboundInterceptor) error {
	out := &metricTagsWorkflowOutbound{root: w.root}
	out.Next = outbound
	return w.Next.Init(out)
}

type metricTagsWorkflowOutbound struct {
	interceptor.WorkflowOutboundInterceptorBase
	root *MetricTagsInterceptor
}

func (w *metricTagsWorkflowOutbound) GetMetricsHandler(ctx workflow.Context) client.MetricsHandler {
	return withAttributeTags(w.Next.GetMetricsHandler(ctx), w.root.workflowAttrs(ctx))
}

func (w *metricTagsWorkflowOutbound) GetLogger(ctx workflow.Context) log.Logger {
	return withLogAttributeTags(w.Next.GetLogger(ctx), w.root.workflowAttrs(ctx))
}

type metricTagsActivityInbound struct {
	interceptor.ActivityInboundInterceptorBase
	root *MetricTagsInterceptor
}

func (a *metricTagsActivityInbound) Init(outbound interceptor.ActivityOutboundInterceptor) error {
	out := &metricTagsActivityOutbound{root: a.root}
	out.Next = outbound
	return a.Next.Init(out)
}

type metricTagsActivityOutbound struct {
	interceptor.ActivityOutboundInterceptorBase
	root *MetricTagsInterceptor
}

func (a *metricTagsActivityOutbound) GetMetricsHandler(ctx context.Context) client.MetricsHandler {
	return withAttributeTags(a.Next.GetMetricsHandler(ctx), a.root.activityAttrs(ctx))
}

func (a *metricTagsActivityOutbound) GetLogger(ctx context.Context) log.Logger {
	return withLogAttributeTags(a.Next.GetLogger(ctx), a.root.activityAttrs(ctx))
}

func withLogAttributeTags(logger log.Logger, attrs []attribute.KeyValue) log.Logger {
	if len(attrs) == 0 {
		return logger
	}
	keyvals := make([]any, 0, 2*len(attrs))
	for _, kv := range attrs {
		keyvals = append(keyvals, string(kv.Key), kv.Value.AsInterface())
	}
	return log.With(logger, keyvals...)
}

func withAttributeTags(handler client.MetricsHandler, attrs []attribute.KeyValue) client.MetricsHandler {
	if len(attrs) == 0 {
		return handler
	}
	tags := make(map[string]string, len(attrs))
	for _, kv := range attrs {
		tags[string(kv.Key)] = kv.Value.String()
	}
	return handler.WithTags(tags)
}
