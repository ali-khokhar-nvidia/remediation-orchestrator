// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporaltest

import (
	"context"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
)

// ActivityClient returns a worker interceptor that hands every activity c as
// its activity.GetClient, so a test can see the workflows an activity starts.
// Pass it in the activity environment's worker options.
func ActivityClient(c client.Client) interceptor.WorkerInterceptor {
	return &activityClientInterceptor{client: c}
}

type activityClientInterceptor struct {
	interceptor.WorkerInterceptorBase
	client client.Client
}

func (i *activityClientInterceptor) InterceptActivity(_ context.Context, next interceptor.ActivityInboundInterceptor) interceptor.ActivityInboundInterceptor {
	return &activityClientInbound{ActivityInboundInterceptorBase: interceptor.ActivityInboundInterceptorBase{Next: next}, client: i.client}
}

type activityClientInbound struct {
	interceptor.ActivityInboundInterceptorBase
	client client.Client
}

func (a *activityClientInbound) Init(outbound interceptor.ActivityOutboundInterceptor) error {
	return a.Next.Init(newActivityClientOutbound(activity.GetClient, a.client, outbound))
}

// activityClientOutbound is generic because GetClient must return the SDK's
// internal client type, which only activity.GetClient's signature can name.
type activityClientOutbound[C any] struct {
	interceptor.ActivityOutboundInterceptorBase
	client C
}

func newActivityClientOutbound[C any](_ func(context.Context) C, c client.Client, next interceptor.ActivityOutboundInterceptor) *activityClientOutbound[C] {
	return &activityClientOutbound[C]{ActivityOutboundInterceptorBase: interceptor.ActivityOutboundInterceptorBase{Next: next}, client: any(c).(C)}
}

func (a *activityClientOutbound[C]) GetClient(context.Context) C { return a.client }
