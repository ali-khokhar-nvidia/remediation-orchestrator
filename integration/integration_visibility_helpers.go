// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"
	"time"

	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
)

// RequireWorkflowExecutions waits for Temporal visibility to list want
// executions matching query and returns them. Visibility is updated after the
// execution itself, so a single list right after a workflow starts or closes
// can miss it.
func RequireWorkflowExecutions(t *testing.T, env *TestEnvironment, query string, want int) []*workflowpb.WorkflowExecutionInfo {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		resp, err := env.TemporalService.GetClient().ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: query})
		if err != nil {
			t.Fatalf("failed to list workflow executions for %q: %v", query, err)
		}
		if got := len(resp.Executions); got == want {
			return resp.Executions
		} else if got > want {
			t.Fatalf("expected %d workflow executions for %q, got %d", want, query, got)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("expected %d workflow executions for %q, got %d", want, query, len(resp.Executions))
		case <-time.After(25 * time.Millisecond):
		}
	}
}
