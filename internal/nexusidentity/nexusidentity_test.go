// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexusidentity

import (
	"strings"
	"testing"
	"time"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const tenantUUID = "6f1b9a1e-0000-4000-8000-000000000001"

// A handler distinguishes "the caller had no tenant id" from "the tenant id was
// empty", so empty values must not be sent at all.
func TestEmptyValuesAreNotSent(t *testing.T) {
	headers := nexusrpc.Header{}
	Write(headers, Caller{TenantUUID: tenantUUID})

	if _, ok := headers[KeyTenantID]; ok {
		t.Fatalf("expected no %s header when the tenant id is empty", KeyTenantID)
	}
	if got := Read(headers); got != (Caller{TenantUUID: tenantUUID}) {
		t.Fatalf("Read() = %+v, want only the tenant uuid", got)
	}
}

// Whatever a header already claims, Write leaves only the caller it was given:
// that is what keeps a forged identity from reaching a handler.
func TestWriteReplacesWhatWasThere(t *testing.T) {
	headers := nexusrpc.Header{KeyTenantID: "forged", KeyTenantUUID: "forged"}
	Write(headers, Caller{TenantUUID: tenantUUID})

	if got := Read(headers); got != (Caller{TenantUUID: tenantUUID}) {
		t.Fatalf("Read() = %+v, want the forged values gone", got)
	}
}

// A script that fans out too wide gets an error for the call past the limit, and
// can call again as soon as an operation closes.
func TestOperationPastTheServerLimitIsRefused(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{NewInterceptor()}})
	env.OnNexusOperation("service", nexusrpc.NewOperationReference[string, string]("op"), "", mock.Anything).
		Return(&nexusrpc.HandlerStartOperationResultAsync{OperationToken: "open"}, nil)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		client := workflow.NewNexusClient("endpoint", "service")
		call := func(ctx workflow.Context, timeout time.Duration) workflow.NexusOperationFuture {
			return client.ExecuteOperation(ctx, "op", "", workflow.NexusOperationOptions{ScheduleToCloseTimeout: timeout})
		}
		first := call(ctx, time.Second)
		for range maxOpenOperations - 1 {
			call(ctx, time.Hour)
		}
		refused := call(ctx, time.Hour)
		for name, future := range map[string]workflow.Future{"result": refused, "start": refused.GetNexusOperationExecution()} {
			if !future.IsReady() {
				t.Errorf("%s of the refused operation is still open", name)
			} else if err := future.Get(ctx, nil); err == nil || !strings.Contains(err.Error(), "already has 30 Nexus calls in flight") {
				t.Errorf("%s of the refused operation: %v, want the limit", name, err)
			}
		}
		if err := first.Get(ctx, nil); err == nil {
			t.Error("the first operation did not time out")
		}
		if next := call(ctx, time.Hour); next.IsReady() {
			t.Errorf("refused after an operation closed: %v", next.Get(ctx, nil))
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
