// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Function tracing contains names and execution identities only. Arguments,
// return values and error text can include secrets and must not become telemetry.
//
//workflowcheck:ignore observation-only OTEL spans use stdlib context without issuing workflow commands
func functionTracingHooks(ctx workflow.Context) (scriptrt.FunctionHook, scriptrt.FunctionReturnHook) {
	root, ok := opentelemetry.SpanFromWorkflowContext(ctx)
	if !ok || !root.IsRecording() {
		return nil, nil
	}
	tracer := root.TracerProvider().Tracer("maestro-script-functions")
	// Functions that run side by side are in different coroutines, and each of those has its own context
	stacks := map[workflow.Context][]trace.Span{}
	before := func(ctx workflow.Context, name string, _ starlark.Tuple, _ []starlark.Tuple, _ string) error {
		var span trace.Span
		if !workflow.IsReplaying(ctx) {
			parent := root
			stack := stacks[ctx]
			if len(stack) > 0 && stack[len(stack)-1] != nil {
				parent = stack[len(stack)-1]
			}
			info := workflow.GetInfo(ctx)
			_, span = tracer.Start(trace.ContextWithSpan(context.Background(), parent), "Starlark:"+name, trace.WithTimestamp(workflow.Now(ctx)), trace.WithAttributes(
				attribute.String("temporalWorkflowID", info.WorkflowExecution.ID), attribute.String("temporalRunID", info.WorkflowExecution.RunID), attribute.String("tenant", tenantcontext.FromWorkflowContext(ctx)),
			))
		}
		// Keep replay entries so a function spanning the replay/live boundary cannot
		// accidentally finish another function's span.
		stacks[ctx] = append(stacks[ctx], span)
		return nil
	}
	after := func(ctx workflow.Context, _ string, _ starlark.Value, err error) {
		stack := stacks[ctx]
		if len(stack) == 0 {
			return
		}
		span := stack[len(stack)-1]
		if len(stack) == 1 {
			delete(stacks, ctx)
		} else {
			stacks[ctx] = stack[:len(stack)-1]
		}
		if span != nil {
			if err != nil {
				span.SetStatus(codes.Error, "script function failed")
			}
			span.End(trace.WithTimestamp(workflow.Now(ctx)))
		}
	}
	return before, after
}
