// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestOperationMetricsUseDiscoveredRegisteredMethods(t *testing.T) {
	tenant := testTenantUUID
	var calls []countedCall
	var suite testsuite.WorkflowTestSuite
	suite.SetMetricsHandler(countingHandler{mu: &sync.Mutex{}, tags: map[string]string{}, calls: &calls})
	env := suite.NewTestWorkflowEnvironment()
	registerAdmission(env)
	registerEndpointCheck(env, false)
	loads := 0
	env.SetOnNexusOperationStartedListener(func(_ string, operation string, _ converter.EncodedValue) {
		if operation == nexusdiscovery.Operation {
			loads++
		}
	})
	get := nexusrpc.NewSyncOperation(testOperation, func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
		return map[string]any{"ok": true}, nil
	})
	failed := nexusrpc.NewSyncOperation("failed_method", func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
		return nil, nexusrpc.NewHandlerErrorf(nexusrpc.HandlerErrorTypeNotFound, "no such part")
	})
	if err := nexusdiscovery.RegisterService(env, testService, get, failed); err != nil {
		t.Fatal(err)
	}
	names := []string{testOperation, "failed_method"}
	for i := range 2 {
		names = append(names, fmt.Sprintf("invalid_method_%d", i))
	}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = tenantcontext.WithTenantUUID(ctx, tenant)
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		for _, name := range names {
			args := validArgs()
			args.Operation = name
			_, err := testModule.call(ctx, args)
			if (err != nil) != (name != testOperation) {
				return fmt.Errorf("operation %q error=%v", name, err)
			}
			if err != nil && !strings.Contains(err.Error(), name) {
				return fmt.Errorf("original operation %q missing from error: %w", name, err)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if loads != 0 {
		t.Fatalf("loads=%d, want no discovery during workflow calls", loads)
	}
	for _, metric := range []string{metricCallTotal, metricCallDuration} {
		var labels []string
		for _, call := range calls {
			if call.name == metric {
				labels = append(labels, call.tags["nexus_operation"])
			}
		}
		if len(labels) != len(names) {
			t.Fatalf("metric %s samples=%d, want %d", metric, len(labels), len(names))
		}
		for i, name := range names {
			want := name
			if strings.HasPrefix(name, "invalid_method_") {
				want = nexusdiscovery.UnknownOperation
			}
			if labels[i] != want {
				t.Errorf("metric %s operation %q label=%q, want %q", metric, name, labels[i], want)
			}
		}
	}
}
