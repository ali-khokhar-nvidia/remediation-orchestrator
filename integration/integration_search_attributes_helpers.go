// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
)

func describeWorkflowRun(t *testing.T, env *TestEnvironment, workflowID, runID string) *workflowservice.DescribeWorkflowExecutionResponse {
	t.Helper()

	execution, err := env.TemporalService.GetClient().DescribeWorkflowExecution(t.Context(), workflowID, runID)
	if err != nil {
		t.Fatalf("failed to describe workflow execution %s/%s: %v", workflowID, runID, err)
	}

	return execution
}

func DescribeWorkflowExecution(t *testing.T, env *TestEnvironment, workflowRun client.WorkflowRun) *workflowservice.DescribeWorkflowExecutionResponse {
	t.Helper()
	return describeWorkflowRun(t, env, workflowRun.GetID(), workflowRun.GetRunID())
}

func keywordSearchAttribute(t *testing.T, execution *workflowservice.DescribeWorkflowExecutionResponse, key string) (string, bool) {
	t.Helper()

	if execution.GetWorkflowExecutionInfo() == nil {
		t.Fatal("workflow execution info is nil")
	}

	searchAttributes := execution.GetWorkflowExecutionInfo().GetSearchAttributes()
	if searchAttributes == nil {
		return "", false
	}

	payload, ok := searchAttributes.GetIndexedFields()[key]
	if !ok {
		return "", false
	}

	var value string
	if err := converter.GetDefaultDataConverter().FromPayload(payload, &value); err != nil {
		t.Fatalf("failed to decode search attribute %q: %v", key, err)
	}

	return value, true
}

func RequireKeywordSearchAttributes(t *testing.T, execution *workflowservice.DescribeWorkflowExecutionResponse, want map[string]string) {
	t.Helper()

	for key, wantValue := range want {
		if gotValue, ok := keywordSearchAttribute(t, execution, key); !ok {
			t.Fatalf("expected search attribute %q to be present", key)
		} else if gotValue != wantValue {
			t.Fatalf("expected search attribute %q to be %q, got %q", key, wantValue, gotValue)
		}
	}
}

func requireKeywordSearchAttributeAbsent(t *testing.T, execution *workflowservice.DescribeWorkflowExecutionResponse, key string) {
	t.Helper()

	if _, ok := keywordSearchAttribute(t, execution, key); ok {
		t.Fatalf("expected search attribute %q to be absent", key)
	}
}
